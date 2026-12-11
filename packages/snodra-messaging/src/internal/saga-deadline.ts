import { randomUUID } from 'node:crypto';
import type { ResolvedSettings } from '../settings.js';
import { type DeadlineStore, NO_TRANSACTION, runInTransaction } from '../store.js';
import type { Telemetry } from '../telemetry.js';
import { type Clock, scheduleDelay, storedTimeAfter } from './clock.js';
import type { SagaStage } from './saga-stage.js';

const BATCH_SIZE = 100;

interface SchedulerDeps {
  readonly deadlines: DeadlineStore;
  readonly stage: Pick<SagaStage, 'applyDeadline'>;
  readonly clock: Clock;
  readonly telemetry: Pick<Telemetry, 'countsSagas'>;
  readonly settings: Pick<ResolvedSettings, 'deadlinePollIntervalMs' | 'deadlineLeaseMs'>;
}

/** Claims one deadline at a time; the stage owns the firing transaction and its committed metrics. */
export class SagaDeadlineScheduler {
  private readonly owner = randomUUID();
  private readonly shutdown = new AbortController();
  private readonly counts: boolean;
  private sample: ReadonlyMap<string, number> = new Map();
  private running = false;
  private poll: Promise<void> | undefined;
  private cancelDelay: (() => void) | undefined;

  constructor(private readonly deps: SchedulerDeps) {
    this.counts = deps.telemetry.countsSagas === true;
  }

  get deadlinesDue(): ReadonlyMap<string, number> {
    return this.sample;
  }

  start(): void {
    if (this.running || this.shutdown.signal.aborted) return;
    this.running = true;
    this.tick();
  }

  async stop(): Promise<void> {
    this.cancelDelay?.();
    this.cancelDelay = undefined;
    this.shutdown.abort();
    await this.poll;
  }

  runOnce(): Promise<void> {
    if (this.shutdown.signal.aborted) return Promise.resolve();
    // Track the poll before calling any store code, including synchronous adapter code.
    this.poll ??= Promise.resolve()
      .then(() => runInTransaction(NO_TRANSACTION, () => this.pollDeadlines()))
      .finally(() => {
        this.poll = undefined;
      });
    return this.poll;
  }

  private tick(): void {
    this.cancelDelay = undefined;
    void this.runOnce().then(() => {
      if (!this.shutdown.signal.aborted) {
        this.cancelDelay = scheduleDelay(this.deps.clock, this.deps.settings.deadlinePollIntervalMs, () => this.tick());
      }
    });
  }

  private async pollDeadlines(): Promise<void> {
    const { deadlines, stage, clock, settings } = this.deps;
    const signal = this.shutdown.signal;
    try {
      for (let claimed = 0; claimed < BATCH_SIZE && !signal.aborted; claimed += 1) {
        const now = clock.now();
        const deadline = await deadlines.claimDue(this.owner, now, storedTimeAfter(now, settings.deadlineLeaseMs));
        // The claim cannot be cancelled. Leave it to expire if shutdown began while it was issued.
        if (deadline === undefined || signal.aborted) break;
        try {
          await stage.applyDeadline(deadline, signal);
        } catch (error) {
          warn(`deadline ${deadline.id} (${deadline.name}) failed; its claim will expire`, error);
        }
      }
    } catch (error) {
      warn('deadline poll failed', error);
    }
    if (!this.counts || signal.aborted) return;
    try {
      const overdue = await deadlines.countOverdueByName(clock.now());
      const sample = new Map([...this.sample.keys()].map((name) => [name, 0]));
      for (const [name, count] of Object.entries(overdue)) sample.set(name, count);
      this.sample = sample;
    } catch (error) {
      warn('counting overdue deadlines failed', error);
    }
  }
}

function warn(message: string, error: unknown): void {
  process.emitWarning(message, {
    code: 'SNODRA_SAGA_DEADLINE',
    detail: error instanceof Error ? error.message || error.name : String(error),
  });
}

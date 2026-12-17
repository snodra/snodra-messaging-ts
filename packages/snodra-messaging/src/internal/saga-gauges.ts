import { NO_TRANSACTION, runInTransaction, type SagaStores } from '../store.js';
import { type Clock, scheduleDelay } from './clock.js';

const SAMPLE_INTERVAL_MS = 15_000;

interface SagaGaugeSample {
  readonly active: ReadonlyMap<string, number>;
  readonly pending: number;
}

/** Takes store snapshots independently of metric collection and the deadline scheduler. */
export class SagaGaugeSampler {
  private stopped = false;
  private work: Promise<void> | undefined;
  private cancelDelay: (() => void) | undefined;
  private latest: SagaGaugeSample;

  constructor(
    private readonly store: SagaStores,
    private readonly types: readonly string[],
    private readonly clock: Clock,
  ) {
    // The registered types are known from the start: their gauges exist at zero before the first sample.
    const active = new Map<string, number>();
    for (const type of types) active.set(type, 0);
    this.latest = { active, pending: 0 };
  }

  get sample(): SagaGaugeSample | undefined {
    return this.latest;
  }

  start(): void {
    if (this.stopped || this.work !== undefined) return;
    this.tick();
  }

  async stop(): Promise<void> {
    this.stopped = true;
    try {
      this.cancelDelay?.();
    } finally {
      this.cancelDelay = undefined;
      await this.work;
    }
  }

  private tick(): void {
    this.cancelDelay = undefined;
    // Install the drain promise before calling a store adapter that may synchronously stop the app.
    this.work = Promise.resolve()
      .then(() => runInTransaction(NO_TRANSACTION, () => this.count()))
      .catch((error: unknown) => warn('sampling the saga gauges failed; keeping the last sample', error))
      .then(() => {
        if (this.stopped) return;
        const cancel = scheduleDelay(this.clock, SAMPLE_INTERVAL_MS, () => this.tick());
        if (this.stopped) cancel();
        else this.cancelDelay = cancel;
      })
      .catch((error: unknown) => warn('automatic saga gauge sampling stopped', error));
  }

  private async count(): Promise<void> {
    if (this.stopped) return;
    const live = await this.store.sagas.countLiveByType();
    if (this.stopped) return;
    const pending = await this.store.dispatch.pending();
    if (this.stopped) return;
    const active = new Map<string, number>();
    for (const type of this.latest?.active.keys() ?? this.types) active.set(type, 0);
    for (const [type, count] of Object.entries(live)) active.set(type, count);
    this.latest = { active, pending };
  }
}

function warn(message: string, error: unknown): void {
  let detail: string;
  try {
    detail = String(error instanceof Error ? error.message || error.name : error);
  } catch {
    detail = 'unprintable error';
  }
  process.emitWarning(message, { code: 'SNODRA_SAGA_GAUGES', detail });
}

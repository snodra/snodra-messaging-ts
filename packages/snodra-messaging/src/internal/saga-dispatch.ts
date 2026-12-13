import { randomUUID } from 'node:crypto';
import { InvalidRequestError, SnodraError } from '../errors.js';
import { EVENT_HEADERS } from '../eventstore.js';
import { IDEMPOTENCY_KEY_HEADER, isRetryable, isUnknownOutcome } from '../external.js';
import { encodeMessageValue } from '../message.js';
import { SagaCommandFailed } from '../saga.js';
import type { ResolvedSettings } from '../settings.js';
import {
  type FailureReason,
  type MessageStore,
  MessageStoreInvalidMessageError,
  NO_TRANSACTION,
  runInTransaction,
  type SagaDispatchDocument,
} from '../store.js';
import type { Telemetry } from '../telemetry.js';
import { untilAborted } from './abort.js';
import { jitterMs } from './backoff.js';
import { type Clock, scheduleDelay, storedTimeAfter } from './clock.js';
import type { LocalDispatcher } from './local-dispatch.js';
import { checkOutboxPayload } from './outbox-payload.js';
import { validTraceparent } from './trace.js';
import { headerVersion, malformed, PAYLOAD_VERSION_HEADER, RESPONSE_VERSION_HEADER } from './versions.js';

const BATCH_SIZE = 100;
const PARALLEL_SAGAS = 4;
/** How long shutdown waits for saga handlers before abandoning them. */
export const DRAIN_MS = 5000;
const MIN_HEARTBEAT_MS = 10;
const encoder = new TextEncoder();

export interface RawSagaCommand {
  readonly type: string;
  readonly payload: Uint8Array;
  readonly headers: Record<string, string>;
  readonly routingKey: string | undefined;
}

export interface RawSagaRoute {
  readonly throughHub: boolean;
  readonly timeoutMs: number;
  send(request: RawSagaCommand, signal: AbortSignal): Promise<void>;
}

interface RelayDeps {
  readonly store: MessageStore;
  readonly clock: Clock;
  readonly telemetry: Telemetry;
  readonly random?: () => number;
  readonly settings: Pick<
    ResolvedSettings,
    | 'sagaRelayPollIntervalMs'
    | 'sagaRelayLeaseMs'
    | 'sagaRelaySendTimeoutMs'
    | 'sagaRelayMaxAttempts'
    | 'sagaRelayInitialBackoffMs'
    | 'sagaRelayMaxBackoffMs'
  >;
  readonly local: Pick<LocalDispatcher, 'dispatch'>;
  readonly command: (type: string) => RawSagaRoute;
  readonly nextOutboxSeq: () => number;
}

function describe(error: unknown): string {
  return error instanceof Error ? error.message || error.name : String(error);
}

/** Undefined denotes a transient failure. The hub's NO_HANDLER can be a redeploy. */
function permanentReason(error: unknown, throughHub: boolean): FailureReason | undefined {
  if (!(error instanceof SnodraError)) return undefined;
  switch (error.code) {
    case 'NEVER_SENT':
    case 'OUTCOME_UNKNOWN':
    case 'TIMEOUT':
    case 'HANDLER_DISCONNECTED':
    case 'RESOURCE_EXHAUSTED':
      return undefined;
    case 'NO_HANDLER':
      return throughHub ? undefined : 'NO_HANDLER';
    case 'UNAUTHENTICATED':
    case 'PERMISSION_DENIED':
      return 'DENIED';
    case 'INVALID_REQUEST':
      return 'INVALID';
    case 'HANDLER_ERROR':
      if (isRetryable(error)) return undefined;
      return isUnknownOutcome(error) ? 'UNKNOWN_OUTCOME' : 'FAILED';
    default:
      return 'FAILED';
  }
}

function correlationOf(entry: SagaDispatchDocument): string {
  return entry.headers['correlation-id'] || entry.id;
}

function traceOf(entry: SagaDispatchDocument): Record<string, string> {
  const traceparent = validTraceparent(entry.headers.traceparent);
  return traceparent === undefined ? {} : { traceparent };
}

function versionOf(entry: SagaDispatchDocument, name: string): string {
  const version = headerVersion(entry.headers, name);
  if (version === undefined) throw new InvalidRequestError(`dispatch ${entry.id}: ${malformed(entry.headers, name)}`);
  return entry.headers[name] ?? String(version);
}

/** A committed saga-side outbox, with per-saga leases and a separate failure-notice delivery. */
export class SagaDispatchRelay {
  private readonly queue;
  private readonly owner = randomUUID();
  private readonly clock;
  private readonly leaseMs;
  private readonly drain = new AbortController();
  private readonly scheduledSagas = new Set<string>();
  private readonly deliveringNotices = new Set<string>();
  private readonly workers = new Set<Promise<void>>();
  private poll: Promise<readonly Promise<void>[]> | undefined;
  private nextPoll: (() => void) | undefined;
  private noticeWorker: Promise<void> | undefined;
  private running = false;
  private stopping: Promise<void> | undefined;

  constructor(private readonly deps: RelayDeps) {
    this.queue = deps.store.sagas.dispatch;
    this.clock = deps.clock;
    // TODO(spec-gap): SG-39. A 1 ms lease expires before the 10 ms heartbeat floor.
    // Keep at least three heartbeat ticks in the effective lease, without refusing small settings.
    this.leaseMs = Math.max(deps.settings.sagaRelayLeaseMs, 3 * MIN_HEARTBEAT_MS);
  }

  start(): void {
    if (this.running || this.stopping !== undefined) return;
    this.running = true;
    this.tick();
  }

  async runOnce(): Promise<void> {
    await Promise.all(await this.pollOnce());
  }

  stop(): Promise<void> {
    if (this.stopping !== undefined) return this.stopping;
    this.running = false;
    this.nextPoll?.();
    this.stopping = this.finish();
    return this.stopping;
  }

  private async finish(): Promise<void> {
    // Bound the wait on handlers, not store operations: an issued write must settle before stop returns.
    const cancelDrain = scheduleDelay(this.clock, DRAIN_MS, () => this.drain.abort());
    try {
      await this.poll;
      await Promise.all([...this.workers, this.noticeWorker]);
    } finally {
      cancelDrain();
    }
  }

  private tick(): void {
    // Polls don't await active sends: a slow adapter leaves the other worker slots available.
    void this.pollOnce().then(() => {
      if (this.running)
        this.nextPoll = scheduleDelay(this.clock, this.deps.settings.sagaRelayPollIntervalMs, () => this.tick());
    });
  }

  private pollOnce(): Promise<readonly Promise<void>[]> {
    if (this.stopping !== undefined) return Promise.resolve([]);
    this.poll ??= Promise.resolve()
      .then(() => (this.stopping === undefined ? runInTransaction(NO_TRANSACTION, () => this.loadWork()) : []))
      .finally(() => {
        this.poll = undefined;
      });
    return this.poll;
  }

  private async loadWork(): Promise<readonly Promise<void>[]> {
    if (this.noticeWorker === undefined) {
      this.noticeWorker = this.deliverDueNotices()
        .catch((error: unknown) => this.warn('failure notice poll failed', error))
        .finally(() => {
          this.noticeWorker = undefined;
        });
    }
    const work = [this.noticeWorker, ...this.workers];
    if (this.workers.size >= PARALLEL_SAGAS) return work;
    try {
      const ids = await this.queue.dueSagas(this.clock.now(), [...this.scheduledSagas], BATCH_SIZE);
      if (this.stopping !== undefined) return work;
      const pending = [...ids];
      for (const id of ids) this.scheduledSagas.add(id);
      const slots = Math.min(PARALLEL_SAGAS - this.workers.size, ids.length);
      for (let slot = 0; slot < slots; slot += 1) {
        const worker = this.work(pending).finally(() => {
          this.workers.delete(worker);
        });
        this.workers.add(worker);
        work.push(worker);
      }
    } catch (error) {
      this.warn('dispatch poll failed', error);
    }
    return work;
  }

  private async work(pending: string[]): Promise<void> {
    for (let id = pending.shift(); id !== undefined; id = pending.shift()) {
      try {
        if (this.stopping === undefined) await this.dispatchSaga(id);
      } catch (error) {
        this.warn(`dispatch for saga ${id} failed; it is retried at the next poll`, error);
      } finally {
        this.scheduledSagas.delete(id);
      }
    }
  }

  private async dispatchSaga(id: string): Promise<void> {
    const now = this.clock.now();
    const expiresAt = this.at(now, this.leaseMs);
    if (!(await this.queue.claimLease(id, this.owner, now, expiresAt))) return;
    const lost = new AbortController();
    const heartbeat = this.keepLease(id, lost, expiresAt);
    try {
      while (this.stopping === undefined && !lost.signal.aborted) {
        const entry = await this.queue.nextPending(id);
        if (entry === undefined || (entry.nextAttemptAtMs ?? 0) > this.clock.now()) break;
        if (!(await heartbeat.renew()) || this.stopping !== undefined) break;
        const more =
          entry.kind === 'EVENT'
            ? await this.appendEvent(entry, heartbeat)
            : await this.send(entry, lost.signal, heartbeat.renew);
        if (!more) break;
      }
    } finally {
      await heartbeat.stop();
      try {
        await this.queue.releaseLease(id, this.owner);
      } catch (error) {
        this.warn(`could not release the dispatch lease of saga ${id}; it will expire`, error);
      }
    }
  }

  private keepLease(
    id: string,
    lost: AbortController,
    expiresAt: number,
  ): {
    renew(): Promise<boolean>;
    current(): boolean;
    stop(): Promise<void>;
  } {
    const period = Math.max(Math.floor(this.leaseMs / 3), MIN_HEARTBEAT_MS);
    let cancel: (() => void) | undefined;
    let renewal: Promise<boolean> | undefined;
    let stopped = false;
    const lose = (): false => {
      if (!lost.signal.aborted) {
        this.warn(`lost the dispatch lease of saga ${id}`);
        lost.abort();
      }
      return false;
    };
    const current = () => !stopped && !lost.signal.aborted && (this.clock.now() < expiresAt || lose());
    const renew = async (): Promise<boolean> => {
      if (stopped || lost.signal.aborted) return false;
      if (renewal === undefined && this.clock.now() >= expiresAt) return lose();
      renewal ??= (async () => {
        const requestedExpiry = this.at(this.clock.now(), this.leaseMs);
        try {
          const held = await this.queue.renewLease(id, this.owner, requestedExpiry);
          if (stopped || lost.signal.aborted) return false;
          if (!held || this.clock.now() >= requestedExpiry) return lose();
          expiresAt = requestedExpiry;
          return true;
        } catch (error) {
          this.warn(`could not confirm the dispatch lease of saga ${id}`, error);
          return lose();
        }
      })().finally(() => {
        renewal = undefined;
      });
      return (await renewal) && current();
    };
    const beat = () => {
      cancel = scheduleDelay(this.clock, period, () => {
        void renew().then((held) => {
          if (held && !stopped) beat();
        });
      });
    };
    beat();
    return {
      renew,
      current,
      stop: async () => {
        stopped = true;
        cancel?.();
        await renewal;
      },
    };
  }

  private async appendEvent(
    entry: SagaDispatchDocument,
    lease: { current(): boolean; renew(): Promise<boolean> },
  ): Promise<boolean> {
    const leaseLost = new Error('dispatch lease expired during the outbox transaction');
    const verify = () => {
      if (!lease.current()) throw leaseLost;
    };
    try {
      const version = versionOf(entry, PAYLOAD_VERSION_HEADER);
      const payload = encoder.encode(entry.payload);
      checkOutboxPayload(entry.type, payload);
      await this.deps.store.transaction(async (tx) => {
        verify();
        await this.deps.store.outbox.append(
          {
            id: randomUUID(),
            type: entry.type,
            key: entry.routingKey,
            payload,
            headers: {
              correlationId: correlationOf(entry),
              userId: '',
              [PAYLOAD_VERSION_HEADER]: version,
              ...traceOf(entry),
            },
            createdAtMs: this.clock.now(),
            seq: this.deps.nextOutboxSeq(),
            attempts: 0,
          },
          tx,
        );
        verify();
        await this.queue.markDispatched(entry.id, this.clock.now(), tx);
        verify();
      });
    } catch (error) {
      if (error === leaseLost) return false;
      if (!(error instanceof MessageStoreInvalidMessageError || error instanceof InvalidRequestError)) throw error;
      if (!(await lease.renew())) return false;
      await this.queue.markFailed(entry.id, {
        attempts: undefined,
        reason: 'INVALID',
        message: describe(error),
        failedAtMs: this.clock.now(),
        noticeAtMs: undefined,
      });
      if (lease.current()) this.unhandled(entry, 'INVALID', `event could not be appended: ${describe(error)}`);
    }
    return true;
  }

  private async send(entry: SagaDispatchDocument, lost: AbortSignal, renew: () => Promise<boolean>): Promise<boolean> {
    const drain = this.drain.signal;
    const abandoned = AbortSignal.any([drain, lost]);
    if (abandoned.aborted) return false;
    let route: RawSagaRoute | undefined;
    try {
      const headers = {
        [IDEMPOTENCY_KEY_HEADER]: entry.id,
        'saga-id': entry.sagaId,
        correlationId: correlationOf(entry),
        [PAYLOAD_VERSION_HEADER]: versionOf(entry, PAYLOAD_VERSION_HEADER),
        [RESPONSE_VERSION_HEADER]: versionOf(entry, RESPONSE_VERSION_HEADER),
        ...traceOf(entry),
      };
      route = this.deps.command(entry.type);
      await this.sendBounded(
        route,
        { type: entry.type, payload: encoder.encode(entry.payload), headers, routingKey: entry.routingKey },
        abandoned,
      );
    } catch (error) {
      if (abandoned.aborted || !(await renew()) || abandoned.aborted) return false;
      const message = describe(error);
      const reason = permanentReason(error, route?.throughHub ?? false);
      if (reason !== undefined) {
        await this.failCommand(entry, reason, message);
        return true;
      }
      const attempts = entry.attempts + 1;
      if (attempts >= this.deps.settings.sagaRelayMaxAttempts) {
        await this.failCommand(entry, 'EXHAUSTED', `gave up after ${attempts} attempts: ${message}`, attempts);
        return true;
      }
      await this.queue.scheduleRetry(entry.id, attempts, this.retryAt(attempts));
      return false;
    }
    if (abandoned.aborted || !(await renew()) || abandoned.aborted) return false;
    await this.queue.markDispatched(entry.id, this.clock.now());
    return true;
  }

  private async sendBounded(route: RawSagaRoute, request: RawSagaCommand, abandoned: AbortSignal): Promise<void> {
    const timeout = new AbortController();
    const signal = AbortSignal.any([abandoned, timeout.signal]);
    const cancel = scheduleDelay(this.clock, route.timeoutMs, () => {
      timeout.abort(new Error(`no answer after ${route.timeoutMs} ms: send abandoned`));
    });
    try {
      await untilAborted(signal, () => route.send(request, signal));
    } finally {
      cancel();
    }
  }

  private async failCommand(
    entry: SagaDispatchDocument,
    reason: FailureReason,
    message: string,
    attempts?: number,
  ): Promise<void> {
    const now = this.clock.now();
    const reservedUntil = this.at(now, this.leaseMs);
    await this.queue.markFailed(entry.id, {
      attempts,
      reason,
      message,
      failedAtMs: now,
      noticeAtMs: reservedUntil,
    });
    await this.deliverNotice(
      { ...entry, failureReason: reason, failureMessage: message, noticeAttempts: 0 },
      reservedUntil,
    );
  }

  private async deliverDueNotices(): Promise<void> {
    for (let count = 0; count < BATCH_SIZE && this.stopping === undefined; count += 1) {
      const now = this.clock.now();
      const reservedUntil = this.at(now, this.leaseMs);
      const notice = await this.queue.claimDueNotice(now, reservedUntil);
      if (notice === undefined) break;
      if (this.stopping === undefined) await this.deliverNotice(notice, reservedUntil);
      // An expired attempt is left for another poll or relay. Don't immediately reserve it again.
      if (this.clock.now() >= reservedUntil) break;
    }
  }

  private async deliverNotice(entry: SagaDispatchDocument, reservedUntil: number): Promise<void> {
    // The port does not fence these writes; skip bookkeeping we already know would be stale.
    const canSettle = () => !this.drain.signal.aborted && this.clock.now() < reservedUntil;
    if (!canSettle() || this.deliveringNotices.has(entry.id)) return;
    this.deliveringNotices.add(entry.id);
    try {
      const reason = entry.failureReason;
      if (entry.kind === 'COMMAND' && reason !== undefined) {
        const id = `failed:${entry.id}`;
        const { type, version } = SagaCommandFailed;
        const notice = SagaCommandFailed({
          sagaId: entry.sagaId,
          commandType: entry.type,
          idempotencyKey: entry.id,
          reason,
          message: entry.failureMessage ?? '',
        });
        try {
          const outcome = await this.dispatchNotice(
            id,
            type,
            encodeMessageValue(SagaCommandFailed, notice),
            {
              [EVENT_HEADERS.id]: id,
              [EVENT_HEADERS.type]: type,
              [EVENT_HEADERS.correlationId]: correlationOf(entry),
              [PAYLOAD_VERSION_HEADER]: String(version),
            },
            reservedUntil,
          );
          if (!canSettle()) return;
          if (outcome === 'no-interest') this.unhandled(entry, reason, 'no handler is interested in the notice');
          if (outcome === 'unclaimed') this.unhandled(entry, reason, 'no live saga instance took the notice');
        } catch (error) {
          if (!canSettle()) return;
          const attempts = (entry.noticeAttempts ?? 0) + 1;
          if (attempts < this.deps.settings.sagaRelayMaxAttempts) {
            await this.queue.scheduleNoticeRetry(entry.id, attempts, this.retryAt(attempts));
            return;
          }
          this.unhandled(entry, reason, `notice delivery failed after ${attempts} attempts: ${describe(error)}`);
        }
      }
      if (canSettle()) await this.queue.clearNotice(entry.id);
    } catch (error) {
      this.warn(`notice for ${entry.id} could not be settled; it is retried after its reservation expires`, error);
    } finally {
      this.deliveringNotices.delete(entry.id);
    }
  }

  private async dispatchNotice(
    id: string,
    type: string,
    payload: Uint8Array,
    headers: Readonly<Record<string, string>>,
    reservedUntil: number,
  ) {
    // Leave half the reservation for rollback and bookkeeping. A late claim acknowledgement
    // consumes the handler's budget; it must not start a fresh wait near expiry.
    const deadline = reservedUntil - Math.ceil(this.leaseMs / 2);
    const timeout = new AbortController();
    const signal = AbortSignal.any([this.drain.signal, timeout.signal]);
    const error = new Error('failure notice delivery timed out');
    const checkDeadline = () => {
      if (this.clock.now() >= deadline) timeout.abort(error);
      signal.throwIfAborted();
    };
    const remaining = deadline - this.clock.now();
    if (remaining <= 0) throw error;
    const cancel = scheduleDelay(this.clock, remaining, () => timeout.abort(error));
    try {
      const outcome = await this.deps.local.dispatch(id, type, payload, headers, signal, checkDeadline);
      checkDeadline();
      return outcome;
    } finally {
      cancel();
    }
  }

  private retryAt(attempts: number): number {
    const { sagaRelayInitialBackoffMs: initial, sagaRelayMaxBackoffMs: max } = this.deps.settings;
    // Beyond 53 doublings even the smallest positive setting has reached the largest cap.
    const base = Math.min(initial * 2 ** Math.min(attempts - 1, 53), max);
    return this.at(this.clock.now(), Math.round(jitterMs(base, max, (this.deps.random ?? Math.random)())));
  }

  private at(now: number, delay: number): number {
    return storedTimeAfter(now, delay);
  }

  private warn(message: string, error?: unknown): void {
    process.emitWarning(message, {
      code: 'SNODRA_SAGA_DISPATCH',
      ...(error === undefined ? {} : { detail: describe(error) }),
    });
  }

  private unhandled(entry: SagaDispatchDocument, reason: FailureReason, message: string): void {
    this.deps.telemetry.sagaCommandFailure?.(entry.type, reason);
    console.error(`Saga ${entry.sagaId} dispatch ${entry.id} (${entry.type}) failed with ${reason}: ${message}`);
  }
}

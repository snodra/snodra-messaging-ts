import { randomUUID } from 'node:crypto';
import { InvalidRequestError } from '../errors.js';
import { EVENT_HEADERS } from '../eventstore.js';
import {
  decodeMessageValue,
  decodeShapeValue,
  definitionOfValue,
  encodeMessageValue,
  encodeShapeValue,
  type MessageDefinitionLike,
} from '../message.js';
import {
  SAGA_COMMAND_FAILED_TYPE,
  SagaCommandFailed,
  type SagaCommandFailedValue,
  type SagaContext,
  SagaError,
  type SagaHandler,
  sagaStartKey,
} from '../saga.js';
import {
  type Association,
  type DeadlineDocument,
  type MessageStore,
  MessageStoreConflictError,
  MessageStoreFailedError,
  MessageStoreInvalidMessageError,
  NO_TRANSACTION,
  runInTransaction,
  type SagaDispatchDocument,
  type SagaDocument,
  type SagaFailureDocument,
  type Tx,
} from '../store.js';
import type { Telemetry } from '../telemetry.js';
import { untilAborted } from './abort.js';
import { jitterMs, nextBackoff } from './backoff.js';
import type { Clock } from './clock.js';
import { checkOutboxPayload } from './outbox-payload.js';
import type { RegisteredSaga, SagaRegistry } from './saga-registry.js';
import { runInSagaHandler } from './saga-scope.js';
import { validTraceparent } from './trace.js';
import { runRevocableHandler } from './transaction.js';
import { headerVersion, PAYLOAD_VERSION_HEADER, RESPONSE_VERSION_HEADER } from './versions.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const CONFLICT_INITIAL_MS = 200;
const CONFLICT_MAX_MS = 5000;
const HANDLER_RETRY_MS = 50;
const SEQ_STRIDE = 1000;
const DISPATCH_CORRELATION = 'correlation-id';

export interface SagaEventContext {
  readonly abortHandler?: boolean;
  /** Abandons a handler that ignores `signal`; `signal` itself when absent. */
  readonly abandonSignal?: AbortSignal;
  readonly retrySignal?: AbortSignal;
  readonly deadlineSignal?: AbortSignal;
  /** The event types the outbox refused in the current attempt, counted once the outcome is final. */
  readonly refusals?: Set<string>;
  readonly checkDeadline?: (() => void) | undefined;
  readonly eventId: string;
  readonly correlationId: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly signal: AbortSignal;
}

interface SagaStageDeps {
  readonly store: MessageStore;
  readonly registry: SagaRegistry;
  readonly clock: Clock;
  readonly telemetry: Telemetry;
  readonly maxAttempts: number;
  readonly random?: () => number;
  readonly replyVersion?: (type: string) => number | undefined;
  readonly signal?: AbortSignal;
}

interface Invocation {
  readonly run: (state: unknown, context: SagaContext) => void | Promise<void>;
  readonly end: boolean;
}

interface Start {
  readonly association: Association;
  readonly startKey: string | undefined;
}

interface EventAttempt {
  readonly saga: RegisteredSaga;
  readonly type: string;
  readonly payload: Uint8Array;
  readonly context: SagaEventContext;
  readonly failure?: SagaFailureDocument;
}

// Order local retries of one row through bookkeeping. The store still arbitrates every write.
const parkedRetries = new WeakMap<MessageStore['sagas']['failures'], Map<string, Promise<void>>>();

function sameParkedEvent(
  expected: SagaFailureDocument,
  current: SagaFailureDocument | undefined,
): current is SagaFailureDocument {
  return (
    current !== undefined &&
    expected.id === current.id &&
    expected.sagaType === current.sagaType &&
    expected.eventId === current.eventId &&
    expected.eventType === current.eventType &&
    expected.payload === current.payload &&
    expected.firstFailedAtMs === current.firstFailedAtMs &&
    Object.keys(expected.headers).length === Object.keys(current.headers).length &&
    Object.entries(expected.headers).every(
      ([name, value]) => Object.hasOwn(current.headers, name) && current.headers[name] === value,
    )
  );
}

class Duplicate {}
class UnclaimedNotice {}
class StaleDeadline {}
class AttemptsExhausted {
  constructor(
    readonly error: unknown,
    readonly attempts: number,
  ) {}
}

/** The second event stage and the transactional application of local notices and deadlines. */
export class SagaStage {
  private readonly ports;
  private readonly signal;

  constructor(private readonly deps: SagaStageDeps) {
    this.ports = deps.store.sagas;
    this.signal = deps.signal ?? new AbortController().signal;
  }

  interested(type: string): boolean {
    return this.version(type) !== undefined;
  }

  version(type: string): number | undefined {
    return this.deps.registry.eventVersion(type);
  }

  interestedInNotice(): boolean {
    return this.deps.registry.hasNoticeHandler();
  }

  async apply(type: string, payload: Uint8Array, context: SagaEventContext): Promise<boolean> {
    const version = this.version(type);
    if (version === undefined || version !== headerVersion(context.headers)) return false;
    let applied = false;
    for (const saga of this.deps.registry.forEvent(type)) {
      if (await this.deliver({ saga, type, payload, context })) applied = true;
    }
    return applied;
  }

  async applyNotice(payload: Uint8Array, context: SagaEventContext): Promise<boolean> {
    context.checkDeadline?.();
    if (!this.interestedInNotice() || headerVersion(context.headers) !== SagaCommandFailed.version) return false;
    const notice = decodeMessageValue(SagaCommandFailed, payload) as SagaCommandFailedValue;
    const owner = await this.ports.sagas.findById(notice.sagaId, NO_TRANSACTION);
    context.checkDeadline?.();
    const saga = owner === undefined ? undefined : this.deps.registry.get(owner.type);
    if (saga === undefined || saga.data.failure === undefined) return false;
    return this.deliver({ saga, type: SAGA_COMMAND_FAILED_TYPE, payload, context });
  }

  async applyDeadline(
    claimed: DeadlineDocument,
    signal: AbortSignal = this.signal,
    owner?: string,
    abandon: AbortSignal = signal,
  ): Promise<'fired' | 'cancelled' | 'gone'> {
    this.requireSaga(claimed.sagaType);
    const check = (deadline: DeadlineDocument) => {
      signal.throwIfAborted();
      if (
        owner !== undefined &&
        (deadline.claimedBy !== owner ||
          deadline.claimedUntilMs === undefined ||
          deadline.claimedUntilMs < this.deps.clock.now())
      )
        throw new StaleDeadline();
    };
    const refusals = new Set<string>();
    try {
      const result = await this.retry(
        signal,
        () => {},
        () =>
          this.transaction(async (tx) => {
            refusals.clear();
            check(claimed);
            const deadline = await this.ports.deadlines.findScheduled(claimed.id, tx);
            check(claimed);
            if (deadline === undefined) return { outcome: 'gone' } as const;
            const checkDeadline = () => check(deadline);
            checkDeadline();
            const saga = this.requireSaga(deadline.sagaType);
            const now = this.deps.clock.now();
            const doc = await this.ports.sagas.findById(deadline.sagaId, tx);
            checkDeadline();
            const handler = saga.data.deadlines.find(({ name }) => name === deadline.name);
            if (doc === undefined || doc.ended || doc.type !== saga.name || handler === undefined) {
              await this.ports.deadlines.cancel(deadline.sagaId, deadline.id, now, tx);
              checkDeadline();
              return {
                outcome: 'cancelled',
                missingHandler: doc !== undefined && !doc.ended && handler === undefined,
              } as const;
            }
            const value =
              handler.payload === undefined || deadline.payload === undefined
                ? undefined
                : decodeMessageValue(handler.payload, encoder.encode(deadline.payload));
            const context = {
              eventId: deadline.id,
              correlationId: deadline.correlationId || deadline.id,
              headers: {},
              signal,
              abandonSignal: abandon,
              deadlineSignal: signal,
              abortHandler: true,
              refusals,
              checkDeadline,
            };
            // Mark before running end's cancellation so the firing itself remains FIRED.
            checkDeadline();
            if (!(await this.ports.deadlines.markFired(deadline.id, now, tx))) {
              throw new MessageStoreConflictError(`deadline ${deadline.id} changed while firing`);
            }
            checkDeadline();
            const ended = await this.invoke(
              tx,
              saga,
              context,
              now,
              [invocationOf(handler, value)],
              doc,
              undefined,
              true,
            );
            checkDeadline();
            return { outcome: 'fired', ended } as const;
          }),
        () => check(claimed),
      );
      if (result.outcome === 'fired') {
        this.countRefusals(refusals);
        if (result.ended) this.deps.telemetry.sagaEnded?.(claimed.sagaType);
        this.deps.telemetry.deadlineFired?.(claimed.name);
      } else if (result.outcome === 'cancelled' && result.missingHandler) {
        console.error(`saga ${claimed.sagaType} has no handler for deadline ${claimed.name}; cancelled ${claimed.id}`);
      }
      return result.outcome;
    } catch (error) {
      if (error instanceof StaleDeadline) return 'gone';
      if (error instanceof AttemptsExhausted) {
        this.countRefusals(refusals);
        throw error.error;
      }
      throw error;
    }
  }

  async reapply(
    failure: SagaFailureDocument,
    signal: AbortSignal = this.signal,
    abandon: AbortSignal = signal,
  ): Promise<boolean> {
    const saga = this.requireSaga(failure.sagaType);
    if (!this.compatible(saga, failure)) return false;
    const context = {
      eventId: failure.eventId,
      correlationId: failure.headers[EVENT_HEADERS.correlationId] || failure.eventId,
      headers: failure.headers,
      signal,
      abandonSignal: abandon,
      abortHandler: true,
      retrySignal: signal,
      checkDeadline: () => signal.throwIfAborted(),
    };
    const port = this.ports.failures;
    let retries = parkedRetries.get(port);
    if (retries === undefined) {
      retries = new Map();
      parkedRetries.set(port, retries);
    }
    const previous = retries.get(failure.id) ?? Promise.resolve();
    const done = Promise.withResolvers<void>();
    const tail = previous.then(() => done.promise);
    retries.set(failure.id, tail);
    try {
      // Only waiting for the local queue is abortable; all issued store work is drained.
      await untilAborted(signal, () => previous);
      return await this.deliver({
        saga,
        type: failure.eventType,
        payload: encoder.encode(failure.payload),
        context,
        failure,
      });
    } finally {
      done.resolve();
      void tail.then(() => {
        if (retries.get(failure.id) === tail) retries.delete(failure.id);
      });
    }
  }

  private compatible(saga: RegisteredSaga, failure: SagaFailureDocument): boolean {
    const version = headerVersion(failure.headers);
    return failure.eventType === SAGA_COMMAND_FAILED_TYPE
      ? saga.data.failure !== undefined && version === SagaCommandFailed.version
      : saga.data.events.some(({ event }) => event.type === failure.eventType && event.version === version);
  }

  private async applyParked<Result>(
    failure: SagaFailureDocument,
    saga: RegisteredSaga,
    check: () => void,
    apply: (tx: Tx) => Promise<Result>,
  ): Promise<Result | undefined> {
    const { failures } = this.ports;
    return this.transaction(async (tx) => {
      const current = await failures.find(failure.id, tx);
      check();
      if (!sameParkedEvent(failure, current) || !this.compatible(saga, current)) return undefined;
      if (!(await failures.delete(failure.id, tx))) return undefined;
      check();
      return apply(tx);
    }, check);
  }

  private async recordRetryFailure(
    failure: SagaFailureDocument,
    saga: RegisteredSaga,
    execution: { attempts: number; error: unknown; at: number },
    signal: AbortSignal,
  ): Promise<void> {
    const { failures } = this.ports;
    const reason = describe(execution.error);
    const now = execution.at;
    const check = () => signal.throwIfAborted();
    let wait = CONFLICT_INITIAL_MS;
    for (let attempt = 0; ; attempt += 1) {
      check();
      try {
        await this.transaction(async (tx) => {
          const current = await failures.find(failure.id, tx);
          check();
          if (!sameParkedEvent(failure, current) || !this.compatible(saga, current)) return;
          const newer =
            current.lastFailedAtMs > now || (current.lastFailedAtMs === now && current.attempts !== failure.attempts);
          await failures.failedAgain(
            failure.id,
            newer ? current.error : reason,
            execution.attempts,
            Math.max(now, current.lastFailedAtMs),
            tx,
          );
        }, check);
        return;
      } catch (error) {
        if (!(error instanceof MessageStoreConflictError)) throw error;
        check();
        const current = await failures.find(failure.id, NO_TRANSACTION);
        if (!sameParkedEvent(failure, current)) return;
        if (attempt === 2) throw error;
        check();
        await sleep(this.deps.clock, jitterMs(wait, CONFLICT_MAX_MS, (this.deps.random ?? Math.random)()), signal);
        wait = nextBackoff(wait, CONFLICT_INITIAL_MS, CONFLICT_MAX_MS);
      }
    }
  }

  private requireSaga(type: string): RegisteredSaga {
    const saga = this.deps.registry.get(type);
    if (saga === undefined) throw new InvalidRequestError(`saga type '${type}' does not run in this app`);
    return saga;
  }

  private async deliver(event: EventAttempt): Promise<boolean> {
    const { saga, context, type, failure } = event;
    const marker = `saga:${saga.name}:${context.eventId}`;
    const telemetry = this.deps.telemetry;
    const execution = { attempts: 0, error: undefined as unknown, at: 0 };
    let applying = false;
    const refusals = new Set<string>();
    const attempt = { ...event, context: { ...context, refusals } };
    const apply = (tx: Tx, now = this.deps.clock.now()) => {
      refusals.clear();
      return type === SAGA_COMMAND_FAILED_TYPE ? this.notice(attempt, now, tx) : this.event(attempt, now, tx);
    };
    try {
      const result = await this.retry(
        context.signal,
        () => telemetry.sagaEvent?.(saga.name, 'conflict'),
        () =>
          failure === undefined
            ? this.transaction(async (tx) => {
                const now = this.deps.clock.now();
                if (await this.ports.markers.exists(marker, tx)) throw new Duplicate();
                await this.ports.markers.insert(marker, type, now, tx);
                return apply(tx, now);
              }, context.checkDeadline)
            : this.applyParked(
                failure,
                saga,
                () => context.signal.throwIfAborted(),
                (tx) => {
                  applying = true;
                  return apply(tx);
                },
              ).catch((error: unknown) => {
                if (applying) {
                  execution.attempts += 1;
                  execution.error = error;
                  execution.at = this.deps.clock.now();
                }
                applying = false;
                throw error;
              }),
        context.checkDeadline,
      );
      if (result === undefined) return false;
      const { handled, started, ended } = result;
      this.countRefusals(refusals);
      for (let index = 0; index < started; index += 1) telemetry.sagaStarted?.(saga.name);
      for (let index = 0; index < ended; index += 1) telemetry.sagaEnded?.(saga.name);
      telemetry.sagaEvent?.(saga.name, handled ? 'handled' : 'no_match');
      return handled || failure !== undefined;
    } catch (error) {
      context.checkDeadline?.();
      if (error instanceof Duplicate) return true;
      if (error instanceof UnclaimedNotice) {
        telemetry.sagaEvent?.(saga.name, 'no_match');
        return false;
      }
      if (!(error instanceof AttemptsExhausted)) throw error;
      if (failure !== undefined) {
        if (execution.attempts > 0) {
          await this.recordRetryFailure(failure, saga, execution, context.signal);
          this.countRefusals(refusals);
        }
        if (error.error instanceof MessageStoreConflictError || execution.attempts === 0) {
          const current = await this.ports.failures.find(failure.id, NO_TRANSACTION);
          context.signal.throwIfAborted();
          if (sameParkedEvent(failure, current)) throw error.error;
        }
        return false;
      }
      const reason = describe(error.error);
      const now = this.deps.clock.now();
      try {
        await this.transaction(async (tx) => {
          if (await this.ports.markers.exists(marker, tx)) throw new Duplicate();
          await this.ports.markers.insert(marker, type, now, tx);
          await this.ports.failures.save(
            {
              id: `${saga.name}:${context.eventId}`,
              sagaType: saga.name,
              eventId: context.eventId,
              eventType: type,
              payload: decoder.decode(event.payload),
              headers: { ...context.headers, [EVENT_HEADERS.correlationId]: context.correlationId },
              error: reason,
              attempts: error.attempts,
              firstFailedAtMs: now,
              lastFailedAtMs: now,
            },
            tx,
          );
        }, context.checkDeadline);
      } catch (parkingError) {
        if (parkingError instanceof Duplicate) return true;
        // A concurrent delivery may have won the marker between our read and the insert/commit.
        if (
          parkingError instanceof MessageStoreConflictError &&
          (await this.ports.markers.exists(marker, NO_TRANSACTION))
        )
          return true;
        throw parkingError;
      }
      this.countRefusals(refusals);
      telemetry.sagaEvent?.(saga.name, 'parked');
      warn(`saga ${saga.name} parked ${type} event ${context.eventId} after ${error.attempts} attempts`, reason);
      return true;
    }
  }

  private countRefusals(refusals: ReadonlySet<string>): void {
    for (const type of refusals) this.deps.telemetry.sagaCommandFailure?.(type, 'INVALID');
  }

  private async notice(event: EventAttempt, now: number, tx: Tx) {
    const { saga, context } = event;
    const value = decodeMessageValue(SagaCommandFailed, event.payload) as SagaCommandFailedValue;
    const owner = await this.ports.sagas.findById(value.sagaId, tx);
    context.checkDeadline?.();
    const handler = saga.data.failure;
    if (owner === undefined || owner.ended || owner.type !== saga.name || handler === undefined) {
      // Do not turn a redelivery of an unclaimed notice into an apparent successful delivery.
      if (event.failure === undefined) throw new UnclaimedNotice();
      return { handled: false, started: 0, ended: 0 };
    }
    const ended = await this.invoke(tx, saga, context, now, [invocationOf(handler, value)], owner, undefined, true);
    return { handled: true, started: 0, ended: Number(ended) };
  }

  private async event(input: EventAttempt, now: number, tx: Tx) {
    const { saga, type, context, payload } = input;
    const version = headerVersion(context.headers);
    const routes = saga.data.events.filter(({ event }) => event.type === type && event.version === version);
    const decoded = new Map<MessageDefinitionLike, unknown>();
    const matched = new Map<string, { doc: SagaDocument; handlers: Invocation[] }>();
    const routed: { association: Association; invocation: Invocation }[] = [];
    const starts: Start[] = [];
    let normalStart: Association | undefined;
    for (const route of routes) {
      if (!decoded.has(route.event)) decoded.set(route.event, decodeMessageValue(route.event, payload));
      const value = decoded.get(route.event);
      const associated = route.value(value, context.headers);
      if (associated === undefined) continue;
      const association = { key: route.key, value: associated };
      const invocation = invocationOf(route, value);
      routed.push({ association, invocation });
      context.checkDeadline?.();
      const live = await this.ports.sagas.findLive(saga.name, association.key, association.value, tx);
      context.checkDeadline?.();
      if (route.forceNew) {
        starts.push({ association, startKey: undefined });
      } else if (route.start) {
        normalStart ??= association;
      }
      for (const doc of live) {
        const existing = matched.get(doc.id);
        if (existing === undefined) matched.set(doc.id, { doc, handlers: [invocation] });
        else existing.handlers.push(invocation);
      }
    }

    let ended = 0;
    // Local deliveries with a guard may abandon a handler; ordinary consumer delivery keeps its existing wait.
    const abortHandler = context.abortHandler === true;
    for (const { doc, handlers } of matched.values()) {
      ended += Number(await this.invoke(tx, saga, context, now, handlers, doc, undefined, abortHandler));
    }
    if (matched.size === 0 && normalStart !== undefined) {
      starts.push({ association: normalStart, startKey: sagaStartKey(saga.name, normalStart.key, normalStart.value) });
    }
    for (const start of starts) {
      const handlers = routed.filter(({ association }) => sameAssociation(association, start.association));
      ended += Number(
        await this.invoke(
          tx,
          saga,
          context,
          now,
          handlers.map(({ invocation }) => invocation),
          undefined,
          start,
          abortHandler,
        ),
      );
    }
    return { handled: matched.size > 0 || starts.length > 0, started: starts.length, ended };
  }

  private async invoke(
    tx: Tx,
    saga: RegisteredSaga,
    context: SagaEventContext,
    now: number,
    handlers: readonly Invocation[],
    doc?: SagaDocument,
    start?: Start,
    abortHandler = false,
  ): Promise<boolean> {
    const id = doc?.id ?? randomUUID();
    const version = doc === undefined ? 0 : doc.version + 1;
    const associations = [...(doc?.associations ?? (start === undefined ? [] : [start.association]))];
    const recording = new Recording(saga.name, id, version, context, now, associations, this.deps);
    const state =
      doc === undefined ? saga.data.initial() : decodeShapeValue(saga.data.shape, encoder.encode(doc.state));
    for (const invocation of handlers) {
      context.checkDeadline?.();
      const run = () =>
        runInSagaHandler(() => invocation.run(state, recording.context), context.retrySignal, context.deadlineSignal);
      if (abortHandler) {
        const check = () => {
          context.checkDeadline?.();
          context.signal.throwIfAborted();
        };
        await runRevocableHandler(context.abandonSignal ?? context.signal, check, run);
      } else await run();
      if (invocation.end) recording.context.end();
      if (recording.ended) break;
    }
    context.checkDeadline?.();
    context.signal.throwIfAborted();
    const encoded = encodeShapeValue(saga.data.shape, state);
    // Validate the actual stored bytes, including values the encoder accepts but the decoder cannot read.
    decodeShapeValue(saga.data.shape, encoded);
    const startKey = start?.startKey ?? doc?.startKey;
    const keep =
      startKey !== undefined && associations.some(({ key, value }) => sagaStartKey(saga.name, key, value) === startKey);
    const ended = recording.ended;
    const next: SagaDocument = {
      id,
      type: saga.name,
      state: decoder.decode(encoded),
      associations,
      startKey: keep ? startKey : undefined,
      ended,
      endedAtMs: ended ? now : undefined,
      version,
      createdAtMs: doc?.createdAtMs ?? now,
      updatedAtMs: now,
    };
    context.checkDeadline?.();
    if (doc === undefined) await this.ports.sagas.insert(next, tx);
    else if (!(await this.ports.sagas.update(next, doc.version, tx))) {
      throw new MessageStoreConflictError(`saga ${id} is no longer at version ${doc.version}`);
    }
    for (const op of recording.deadlineOps) {
      context.checkDeadline?.();
      await op(this.ports.deadlines, tx);
    }
    if (recording.entries.length > 0) {
      context.checkDeadline?.();
      await this.ports.dispatch.record(recording.entries, tx);
    }
    if (ended) {
      context.checkDeadline?.();
      await this.ports.deadlines.cancelAll(id, now, tx);
    }
    return ended;
  }

  private async retry<Result>(
    signal: AbortSignal,
    conflict: () => void,
    attempt: () => Promise<Result>,
    checkDeadline?: () => void,
  ): Promise<Result> {
    let wait = CONFLICT_INITIAL_MS;
    let handlerFailures = 0;
    for (let made = 1; ; made += 1) {
      checkDeadline?.();
      signal.throwIfAborted();
      try {
        return await attempt();
      } catch (error) {
        checkDeadline?.();
        if (error instanceof Duplicate || error instanceof UnclaimedNotice || error instanceof StaleDeadline)
          throw error;
        signal.throwIfAborted();
        // A store that failed (not a conflict) is the caller's/consumer's to retry: never run the
        // handler again as if it threw and never park the event as a saga failure.
        if (error instanceof MessageStoreFailedError) throw error;
        if (error instanceof MessageStoreConflictError) {
          conflict();
          if (made >= this.deps.maxAttempts) throw new AttemptsExhausted(error, made);
          await sleep(this.deps.clock, jitterMs(wait, CONFLICT_MAX_MS, (this.deps.random ?? Math.random)()), signal);
          wait = nextBackoff(wait, CONFLICT_INITIAL_MS, CONFLICT_MAX_MS);
        } else {
          handlerFailures += 1;
          if (made >= this.deps.maxAttempts || handlerFailures >= 2) throw new AttemptsExhausted(error, made);
          await sleep(this.deps.clock, HANDLER_RETRY_MS, signal);
        }
      }
    }
  }

  /** Stage 2 never joins an ambient transaction, including one surrounding local dispatch. */
  private transaction<Result>(body: (tx: Tx) => Promise<Result>, checkDeadline?: () => void): Promise<Result> {
    return runInTransaction(NO_TRANSACTION, () =>
      this.deps.store.transaction(
        checkDeadline === undefined
          ? body
          : async (tx) => {
              checkDeadline();
              const result = await body(tx);
              checkDeadline();
              return result;
            },
      ),
    );
  }
}

/** One attempt's effects, buffered in call order until the optimistic state write succeeds. */
class Recording {
  readonly context: SagaContext;
  readonly entries: SagaDispatchDocument[] = [];
  readonly deadlineOps: ((deadlines: MessageStore['sagas']['deadlines'], tx: Tx) => Promise<void>)[] = [];
  ended = false;

  constructor(
    sagaType: string,
    sagaId: string,
    version: number,
    event: SagaEventContext,
    now: number,
    associations: Association[],
    deps: SagaStageDeps,
  ) {
    const traceparent = validTraceparent(event.headers[EVENT_HEADERS.traceparent]);
    const dispatch = (kind: 'COMMAND' | 'EVENT', value: unknown, routingKey: string | undefined, reply?: number) => {
      const definition = definitionOfValue(value);
      if (definition === undefined) throw new TypeError('saga dispatch needs a value built by its message definition');
      const index = this.entries.length;
      if (index >= SEQ_STRIDE - 1) throw new SagaError('a saga handling may send and publish at most 999 messages');
      const payload = encodeMessageValue(definition, value);
      if (kind === 'EVENT') {
        try {
          checkOutboxPayload(definition.type, payload);
        } catch (error) {
          if (error instanceof MessageStoreInvalidMessageError) event.refusals?.add(definition.type);
          throw error;
        }
      }
      const seq = version * SEQ_STRIDE + index;
      this.entries.push({
        id: `${sagaId}:${seq}`,
        sagaId,
        seq,
        kind,
        type: definition.type,
        payload: decoder.decode(payload),
        headers: {
          [DISPATCH_CORRELATION]: event.correlationId,
          ...(traceparent === undefined ? {} : { traceparent }),
          [PAYLOAD_VERSION_HEADER]: String(definition.version),
          ...(kind === 'COMMAND'
            ? { [RESPONSE_VERSION_HEADER]: String(reply ?? deps.replyVersion?.(definition.type) ?? 1) }
            : {}),
        },
        routingKey,
        createdAtMs: now,
        dispatchedAtMs: undefined,
        attempts: 0,
        nextAttemptAtMs: undefined,
        failedAtMs: undefined,
        failureReason: undefined,
        failureMessage: undefined,
        noticePending: undefined,
        noticeAttempts: undefined,
        noticeNextAtMs: undefined,
      });
    };

    this.context = {
      sagaId,
      correlationId: event.correlationId,
      headers: event.headers,
      signal: event.signal,
      associateWith(key, value) {
        const association = { key, value };
        if (!associations.some((entry) => sameAssociation(entry, association))) associations.push(association);
      },
      removeAssociationWith(key, value) {
        const index = associations.findIndex((entry) => sameAssociation(entry, { key, value }));
        if (index >= 0) associations.splice(index, 1);
      },
      end: () => {
        this.ended = true;
      },
      send: (value, options) => dispatch('COMMAND', value, options?.routingKey, options?.reply?.version),
      publish: (value, options) => dispatch('EVENT', value, options?.key),
      deadlines: {
        schedule: (name, when, value) => {
          const dueAtMs = 'afterMs' in when ? now + when.afterMs : when.at.getTime();
          if (!Number.isFinite(dueAtMs)) throw new RangeError('a saga deadline needs a finite time');
          const definition = definitionOfValue(value);
          if (value !== undefined && definition === undefined) {
            throw new TypeError('a saga deadline payload must be built by its message definition');
          }
          const id = randomUUID();
          const deadline: DeadlineDocument = {
            id,
            sagaType,
            sagaId,
            name,
            payload: definition === undefined ? undefined : decoder.decode(encodeMessageValue(definition, value)),
            payloadType: definition?.type,
            dueAtMs,
            correlationId: event.correlationId,
            status: 'SCHEDULED',
            claimedBy: undefined,
            claimedUntilMs: undefined,
            finishedAtMs: undefined,
          };
          this.deadlineOps.push((deadlines, tx) => deadlines.insert(deadline, tx));
          return id;
        },
        cancel: (id) => {
          this.deadlineOps.push((deadlines, tx) => deadlines.cancel(sagaId, id, now, tx));
        },
        cancelAll: (name) => {
          this.deadlineOps.push((deadlines, tx) => deadlines.cancelByName(sagaId, name, now, tx));
        },
      },
    };
  }
}

function sameAssociation(left: Association, right: Association): boolean {
  return left.key === right.key && left.value === right.value;
}

function invocationOf<Value>(entry: { handler: SagaHandler<unknown, Value>; end: boolean }, value: Value): Invocation {
  return { end: entry.end, run: (state, context) => entry.handler(state, value, context) };
}

function sleep(clock: Clock, ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const timer = clock.setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      signal.removeEventListener('abort', onAbort);
      clock.clearTimeout(timer);
      resolve();
    };
    signal.addEventListener('abort', onAbort, { once: true });
    if (signal.aborted) onAbort();
  });
}

function describe(error: unknown): string {
  return (error instanceof Error ? `${error.name}: ${error.message}` : String(error)).slice(0, 2000);
}

function warn(message: string, detail?: string): void {
  process.emitWarning(message, { code: 'SNODRA_SAGAS', ...(detail === undefined ? {} : { detail }) });
}

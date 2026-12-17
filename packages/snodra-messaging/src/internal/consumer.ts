/**
 * The event consumer: one processor's subscription, read at least once with the stage-1 marker.
 *
 * For every record the event store delivers:
 *
 * - **A type no handler of this processor handles** is acknowledged and runs nothing, counted
 *   `skipped` under `other`.
 * - **A record of another `snodra-schema-version`** than the one this processor consumes is
 *   counted `skipped`, logged once per type and version, and acknowledged: a newer publisher and an
 *   older consumer coexist, and the position advances. An absent header reads as version 1; a
 *   malformed one makes the record invalid, which is counted `failed` and acknowledged.
 * - **A record that cannot be read** — no `type` header, a payload that is not a JSON object, or
 *   one whose value the handler's message cannot hold (a payload that does not decode, an integer
 *   outside ±(2^53 - 1)) — is logged, counted `failed` and acknowledged. No
 *   retry can change it, and a queue that redelivers it forever is the bug.
 * - **Otherwise** the consumer records the stage-1 marker `processor:<processor>:<eventId>` and runs
 *   the processor's handlers in one transaction of the message store: the marker and the handlers'
 *   writes (an event they publish included) commit together, and the record is acknowledged only
 *   after the commit. An existing marker makes the delivery a duplicate: the handlers are skipped
 *   and the record is acknowledged.
 * - **Sagas in `default`** run in a separate stage after stage 1, even if it failed or was
 *   sequenced. They never run for replayed records. An exhausted saga-stage infrastructure
 *   failure alone is logged and skipped; it does not become a dead letter.
 * - **A failing handler** is retried up to `maxAttempts`, one fixed second apart as every released
 *   consumer waits. A record that exhausts them goes where `SNODRA_EVENTS_DEAD_LETTER_MODE` says:
 *   `collection` (the default) parks it `HANDLER_FAILED` in the message store's dead letters,
 *   `event-store` publishes it to `deadLetterSource(source)` with the six `snodra-dlt-*` headers,
 *   and `log` logs it, counts it `failed` and acknowledges it as level 2 did. A record handed to
 *   the dead letters is counted `parked`, or `duplicate` when its own letter was parked already;
 *   every letter commits on its own, so a handler's rolled-back transaction never takes one back.
 * - **A record that cannot be handled** — no `type` header, a payload that is not a JSON object, or
 *   a malformed `snodra-schema-version` — goes to the same sink as an `INVALID` letter (`attempts`
 *   0), and an `INVALID` letter never blocks its key. A payload that is a JSON object whose value
 *   no handler's message can hold is parked `HANDLER_FAILED` with one attempt, as the references
 *   park their `InvalidMessageException`: no retry can change it.
 *
 * The collection mode sequences a key: while a letter of a key is live, a later record of that key
 * is parked `SEQUENCED` behind the head letter without running its handlers, and a redelivery of a
 * record whose own letter exists is acknowledged as a `duplicate`. The keys with a live letter are
 * loaded per segment when the subscription is assigned the segment (`parkedKeys`), so a record of
 * a key with no letter goes straight to the handlers; a load that failed makes every keyed record
 * of those segments confirm the head, and a revoked segment's table is dropped.
 *
 * A record is never acknowledged before its handling committed: a crash in between leaves the
 * record to the next subscription of the same name, whose marker skips what was handled already. A
 * subscription whose `next` fails is closed and joined again after a backoff (1 s doubling to 30 s),
 * which starts over after a subscription delivered a record or lived 30 s.
 *
 * **The pending read.** A JavaScript promise is hot: once `next()` is called the store's own work
 * runs to completion and an await that is dropped still takes the event. The consumer therefore
 * starts one read at a time and **carries** the pending promise across its read slices, never
 * re-issuing it: only the read left behind when the consumer is stopped is abandoned, and the event it may take was
 * not acknowledged, so it comes again to the next subscription of the name (Review Focus 2).
 *
 * Every record's final outcome in the processor goes to the telemetry once (`handled`, `duplicate`,
 * `skipped`, `failed` or `parked`), under its type when the processor handles it, else `other`;
 * each stage-1 attempt is timed, whether the handlers ran, failed or found the marker, and a payload
 * its handler's message cannot hold is timed once too, for the decode attempt no retry can change.
 *
 * `library-authors/writing-a-library.md`, "Level 2: Events".
 */

import type { HandlerContext } from '../context.js';
import {
  type Assigned,
  type Delivery,
  deadLetterSource,
  EVENT_HEADERS,
  type EventStore,
  type EventStoreSubscription,
  MAX_POSITION_BYTES,
  MAX_SEGMENT_BYTES,
  type ProcessedMarker,
  type ReplayRange,
  type Revoked,
  type SegmentStatus as StoreSegmentStatus,
  type SubscriptionEvent,
  segmentOrder,
} from '../eventstore.js';
import { SegmentStatus as HubSegmentStatus, ProcessorState, ProcessorStatus } from '../hubpb/hub.js';
import type { MessageDefinition } from '../message.js';
import { SAGA_COMMAND_FAILED_TYPE } from '../saga.js';
import type { DeadLetterMode } from '../settings.js';
import { type DeadLetter, letterId, type MessageStore } from '../store.js';
import type { EventConsumeOutcome, Telemetry } from '../telemetry.js';
import { nextBackoff } from './backoff.js';
import type { Clock, ClockTimer } from './clock.js';
import { durationText } from './duration.js';
import { DEFAULT_PROCESSOR, type EventRegistry, processorMarker, processorSubscription } from './event-registry.js';
import { deadLetterFailure, invalidError, LetterRuntime } from './letters.js';
import type { SagaStage } from './saga-stage.js';
import { runStageOne } from './stage1.js';
import { headerVersion, malformed } from './versions.js';

/** The label of a record whose type this processor does not handle, or that has no type. */
export const OTHER_TYPE = 'other';

/** How long one read may wait before the consumer checks its stop flag again, carrying the read. */
export const READ_SLICE_MS = 1000;

/** How long a `stop` waits for the record in hand before it leaves it behind. */
export const RECORD_DRAIN_MS = 5000;

/** How long a stop request lets the handler in hand run before cancelling its signal. */
export const HANDLER_CANCEL_DELAY_MS = 5000;

/** How long a `stop` waits for a subscription's `close` before it goes on. */
export const CLOSE_TIMEOUT_MS = 5000;

/** The most (type, version) pairs the consumer remembers as skipped, as every reference caps it. */
export const MAX_SKIPPED_VERSIONS = 1024;

/**
 * How long a processor reports FAILING after a record exhausted its attempts or its subscription
 * reported an error (`ProcessorState.PROCESSOR_FAILING`).
 */
export const FAILING_WINDOW_MS = 60_000;

/** `ProcessorStatus.lastError` is cut to this many UTF-8 bytes. */
export const MAX_LAST_ERROR_BYTES = 512;

/** `ProcessorStatus.eventStore` and each capability are cut to this many UTF-8 bytes (hub bounds). */
export const MAX_NAME_BYTES = 64;

/** `ProcessorStatus.subscription` and `source` are cut to this many UTF-8 bytes. */
export const MAX_SUBSCRIPTION_BYTES = 256;

/** An event type of `ProcessorStatus.eventTypes` is cut to this many UTF-8 bytes. */
export const MAX_EVENT_TYPE_BYTES = 256;

/** The most capabilities a status lists (hub bounds). */
export const MAX_CAPABILITIES = 16;

/** The waits of the consumer: one record's retry, and the schedule of a failed subscription. */
export interface BackoffSettings {
  /**
   * The wait between two attempts of one record: a fixed 1 s, the wait Kotlin, Python, Go and Rust
   * all use.
   */
  readonly attemptMs: number;
  /** The first wait after a failed subscription, and the floor after a reset. */
  readonly minMs: number;
  /** The longest re-subscribe wait, reached by doubling. */
  readonly maxMs: number;
  /** A subscription that delivered a record or lived this long starts its re-subscribe wait over. */
  readonly stableMs: number;
}

/**
 * The consumer's timings unless an app passes its own: a fixed 1 s between two attempts, and the
 * re-subscribe schedule of 1 s doubling to 30 s, reset after a record or 30 s of life.
 */
export const DEFAULT_EVENT_BACKOFF: BackoffSettings = Object.freeze({
  attemptMs: 1000,
  minMs: 1000,
  maxMs: 30_000,
  stableMs: 30_000,
});

/** What one consumer needs from the app. */
export interface EventConsumerDeps {
  /** The processor whose subscription this consumer reads (`<prefix>.<processor>`). */
  readonly processor: string;
  /** The subscription-name prefix: the service, or `SNODRA_EVENTS_SUBSCRIPTION_PREFIX`. */
  readonly prefix: string;
  /** The event store's source the processor reads. */
  readonly source: string;
  readonly store: MessageStore;
  readonly events: EventStore;
  readonly registry: EventRegistry;
  readonly sagaStage?: SagaStage;
  /** The attempts one record's handlers get in all (`SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS`, 5). */
  readonly maxAttempts: number;
  /** Where a record the processor cannot handle goes (`SNODRA_EVENTS_DEAD_LETTER_MODE`, `collection`). */
  readonly deadLetterMode: DeadLetterMode;
  /** How long a parked letter is kept (`SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS`, 30 days). */
  readonly deadLetterRetentionMs: number;
  readonly backoff: BackoffSettings;
  readonly clock: Clock;
  readonly telemetry: Telemetry;
  /** Reads a payload as one handler's message; the app passes `decodeMessageValue`. */
  readonly decode: (definition: MessageDefinition, bytes: Uint8Array) => unknown;
}

/** What one read gave: the event, its failure, a slice that ended, or the stop that abandoned it. */
type ReadOutcome =
  | { readonly kind: 'event'; readonly event: SubscriptionEvent }
  | { readonly kind: 'error'; readonly error: unknown }
  | { readonly kind: 'slice' }
  | { readonly kind: 'stop' };

/** One processor's consumer: its subscription on the event store, its handlers and its attempts. */
const decoder = new TextDecoder('utf-8', { fatal: true });
const encoder = new TextEncoder();

/** One processor's consumer: its subscription on the event store, its handlers and its attempts. */
export class EventConsumer {
  private readonly processor: string;
  private readonly subscriptionName: string;
  private readonly source: string;
  private readonly store: MessageStore;
  private readonly events: EventStore;
  private readonly registry: EventRegistry;
  private readonly sagaStage: SagaStage | undefined;
  private readonly maxAttempts: number;
  private readonly deadLetterMode: DeadLetterMode;
  private readonly letters: LetterRuntime;
  private readonly backoff: BackoffSettings;
  private readonly clock: Clock;
  private readonly telemetry: Telemetry;
  private readonly decode: (definition: MessageDefinition, bytes: Uint8Array) => unknown;

  private readonly stopController = new AbortController();
  /** The signal handlers see: aborted 5s into a bounded stop, or at once on shutdown. */
  private readonly handlerController = new AbortController();
  private handlerCancelTimer: ClockTimer | undefined;
  private handlerCancelAt: number | undefined;
  /** The read started and not yet answered; carried across slices, never re-issued mid-run. */
  private pendingNext: Promise<SubscriptionEvent> | undefined;
  /** The delivery in hand: what a `stop` waits for, bounded. */
  private inHand: Promise<void> | undefined;
  private subscription: EventStoreSubscription | undefined;
  /** The subscriptions this consumer closed, so a stop and a read that ends together close one once. */
  private readonly closedSubscriptions = new WeakSet<EventStoreSubscription>();
  private startPromise: Promise<void> | undefined;
  private stopPromise: Promise<void> | undefined;
  /** The reader loop's promise; resolves once the reader and its last record ended. */
  private readerDone: Promise<void> | undefined;
  /** Whether the reader loop is still running (a stopped consumer left behind keeps it true). */
  private readerActive = false;
  /** The (type, version) pairs already reported as skipped, so one publisher is named once. */
  private readonly skippedVersions = new Set<string>();
  /** The table reached its cap: the "too many distinct skipped versions" sentence was reported. */
  private skippedVersionsFull = false;
  /** Per assigned segment, the keys with a live letter of this processor (mode collection). */
  private readonly parkedKeys = new Map<string, Set<string>>();
  /** The segments whose parked keys could not be loaded: every keyed record there confirms the head. */
  private readonly keysUnknown = new Set<string>();
  /** Whether consumption is paused: kept for the status and applied to every subscription this consumer joins. */
  private paused = false;
  /** The first assignment was seen; and a revocation is not yet followed by its assignment (STARTING). */
  private assignedOnce = false;
  private rebalancing = false;
  /** The open replay ranges of this processor's source (the control document's, its own source's only). */
  private openRanges: readonly ReplayRange[] = [];
  /** The reset operation holding the processor's lock, reported as `operationId`; empty when none. */
  private operation: string | undefined;
  /** Records whose stage 1 completed (handled or duplicate), and those that exhausted their attempts. */
  private processedTotal = 0n;
  private failedTotal = 0n;
  /** The processor's letters as the app last sampled them (mode collection only). */
  private deadLetterCount = 0n;
  /** A letter was parked since the last sample: the plane resamples at once. */
  private parkedSinceSample = false;
  /** What to tell when a letter is parked (the plane's at-once resample); undefined when nobody listens. */
  private parkedListener: (() => void) | undefined;
  /** The latest failure's message and time; never a payload or a stack. */
  private lastErrorText = '';
  private lastErrorAt = 0;
  /** When the processor started FAILING (undefined before the first failure); the status reads it. */
  private failingSinceMs: number | undefined;
  private started = false;

  constructor(deps: EventConsumerDeps) {
    if (!Number.isInteger(deps.maxAttempts) || deps.maxAttempts < 1) {
      throw new RangeError(`the event handler attempts must be at least 1, got ${String(deps.maxAttempts)}`);
    }
    this.processor = deps.processor;
    this.subscriptionName = processorSubscription(deps.prefix, deps.processor);
    this.source = deps.source;
    this.store = deps.store;
    this.events = deps.events;
    this.registry = deps.registry;
    this.sagaStage = deps.processor === DEFAULT_PROCESSOR ? deps.sagaStage : undefined;
    this.maxAttempts = deps.maxAttempts;
    this.deadLetterMode = deps.deadLetterMode;
    this.letters = new LetterRuntime({
      processor: deps.processor,
      source: deps.source,
      retentionMs: deps.deadLetterRetentionMs,
      clock: deps.clock,
    });
    this.backoff = deps.backoff;
    this.clock = deps.clock;
    this.telemetry = deps.telemetry;
    this.decode = deps.decode;
  }

  /** The processor this consumer reads. */
  get processorName(): string {
    return this.processor;
  }

  /** The subscription this consumer joins. */
  get spec(): { readonly name: string; readonly source: string } {
    return { name: this.subscriptionName, source: this.source };
  }

  /** Whether this consumer was started (also while it is stopping or stopped: it then reports STOPPED). */
  get wasStarted(): boolean {
    return this.started;
  }

  /**
   * Pauses consumption: the subscription delivers nothing more without being left (a record handed
   * out before the pause took effect is handed out again on the resume); the record in hand
   * finishes. Kept across a resubscribe. Idempotent.
   */
  pause(): void {
    this.paused = true;
    this.subscription?.pause();
  }

  /** Resumes consumption after `pause`, from where it stopped. Idempotent. */
  resume(): void {
    this.paused = false;
    this.subscription?.resume();
  }

  /**
   * Replaces the open replay ranges from the processor's control document; the ranges of another
   * source are ignored.
   */
  replay(ranges: readonly ReplayRange[]): void {
    this.openRanges = ranges.filter((range) => range.source === this.source);
  }

  /** The open replay ranges of this processor's source, as last set by `replay`. */
  replayRanges(): readonly ReplayRange[] {
    return this.openRanges;
  }

  /**
   * The open ranges of the assigned segments this instance's subscription is at or past the end of:
   * its committed position (its position while nothing is committed) reached `until`, by the event
   * store's order. Never a store call.
   */
  passedRanges(): readonly ReplayRange[] {
    const subscription = this.subscription;
    if (subscription === undefined) {
      return [];
    }
    let segments: readonly StoreSegmentStatus[];
    try {
      segments = subscription.segments();
    } catch {
      return [];
    }
    const bySegment = new Map(segments.map((segment) => [segment.segment, segment]));
    return this.openRanges.filter((range) => {
      const segment = bySegment.get(range.segment);
      return segment !== undefined && this.atOrAfter(segment.committed ?? segment.position, range.until);
    });
  }

  /** The reset operation holding the processor's lock, reported as `operationId`; empty when none. */
  set operationId(id: string | undefined) {
    this.operation = id === undefined || id.trim() === '' ? undefined : id;
  }

  get operationId(): string | undefined {
    return this.operation;
  }

  /** The processor's letters as the app's status path last sampled them; reported in mode collection only. */
  sampleDeadLetters(count: number | bigint): void {
    this.deadLetterCount = typeof count === 'bigint' ? count : BigInt(count);
    this.parkedSinceSample = false;
  }

  /** Whether a letter was parked since the last sample (the plane's at-once resample looks here). */
  get lettersParked(): boolean {
    return this.parkedSinceSample;
  }

  /** Asks to be told whenever this consumer parks a letter, so the plane resamples at once. */
  onLettersParked(listener: () => void): void {
    this.parkedListener = listener;
  }

  /**
   * This processor's status for the hub, built from memory only: it never calls the message store or
   * blocks. The dead-letter count is the last sample, the last error the consumer's own.
   */
  status(): ProcessorStatus {
    const now = this.clock.now();
    const state = this.stateAt(now);
    const status = ProcessorStatus.create({
      name: utf8Cut(this.processor, MAX_NAME_BYTES),
      subscription: utf8Cut(this.subscriptionName, MAX_SUBSCRIPTION_BYTES),
      source: utf8Cut(this.source, MAX_SUBSCRIPTION_BYTES),
      state,
      processedTotal: this.processedTotal,
      failedTotal: this.failedTotal,
      deadLetters: this.deadLetterMode === 'collection' ? this.deadLetterCount : 0n,
      lastError: utf8Cut(this.lastErrorText, MAX_LAST_ERROR_BYTES),
      lastErrorAtMs: BigInt(this.lastErrorAt),
      eventTypes: this.registry.types(this.processor).map((type) => utf8Cut(type, MAX_EVENT_TYPE_BYTES)),
      deadLetterMode: this.deadLetterMode,
      operationId: utf8Cut(this.operation ?? '', MAX_NAME_BYTES),
      eventStore: utf8Cut(this.events.name, MAX_NAME_BYTES),
      capabilities: [...this.events.capabilities]
        .map((capability) => utf8Cut(capability, MAX_NAME_BYTES))
        .sort(compare)
        .slice(0, MAX_CAPABILITIES),
    });
    const segments = this.stopController.signal.aborted ? [] : this.segmentStatuses();
    for (const segment of segments) {
      status.segments.push(segment);
    }
    status.replaying = segments.some((segment) => segment.replayUntil !== '');
    return status;
  }

  /** The assigned segments in segment order, bounded as the hub reads them, with their open replay end. */
  private segmentStatuses(): HubSegmentStatus[] {
    const subscription = this.subscription;
    if (subscription === undefined) {
      return [];
    }
    let segments: readonly StoreSegmentStatus[];
    try {
      segments = subscription.segments();
    } catch {
      return [];
    }
    const statuses: HubSegmentStatus[] = [];
    for (const segment of [...segments].sort((left, right) => segmentOrder(left.segment, right.segment))) {
      if (encoder.encode(segment.segment).length > MAX_SEGMENT_BYTES) {
        continue; // the hub drops a segment named in more than 128 bytes: so does the status
      }
      const progress = segment.committed ?? segment.position;
      let until = '';
      for (const range of this.openRanges) {
        if (range.segment !== segment.segment || range.until === '' || this.atOrAfter(progress, range.until)) {
          continue;
        }
        if (until === '' || this.before(until, range.until)) {
          until = range.until;
        }
      }
      statuses.push(
        HubSegmentStatus.create({
          segment: segment.segment,
          position: boundedPosition(segment.position),
          committed: boundedPosition(segment.committed),
          head: boundedPosition(segment.head),
          lag: segment.lag === undefined ? -1n : BigInt(Math.max(0, segment.lag)),
          replayUntil: boundedPosition(until === '' ? undefined : until),
        }),
      );
    }
    return statuses;
  }

  /** The processor's state, as Kotlin ranks it: stopped, paused, failing, starting, running. */
  private stateAt(now: number): ProcessorState {
    if (!this.started || this.stopController.signal.aborted || this.operation !== undefined) {
      return ProcessorState.PROCESSOR_STOPPED;
    }
    if (this.paused) {
      return ProcessorState.PROCESSOR_PAUSED;
    }
    if (this.failingSinceMs !== undefined && now - this.failingSinceMs < FAILING_WINDOW_MS) {
      return ProcessorState.PROCESSOR_FAILING;
    }
    if (!this.assignedOnce || this.rebalancing) {
      return ProcessorState.PROCESSOR_STARTING;
    }
    return ProcessorState.PROCESSOR_RUNNING;
  }

  /** Whether `at` (a position, empty unknown) is at or past `until` by the event store's order. */
  private atOrAfter(at: string | undefined, until: string): boolean {
    if (at === undefined || at === '' || until === '') {
      return false;
    }
    try {
      return this.events.compare(at, until) >= 0;
    } catch {
      return false;
    }
  }

  /** Whether `left` comes before `right`; a throwing compare reads as no order. */
  private before(left: string, right: string): boolean {
    try {
      return this.events.compare(left, right) < 0;
    } catch {
      return false;
    }
  }

  /** Whether a record at `position` of `segment` lies inside an open replay range (`[start, until)`). */
  private inReplay(segment: string, position: string): boolean {
    for (const range of this.openRanges) {
      if (range.segment !== segment || range.until === '') {
        continue;
      }
      try {
        if (this.events.compare(range.start, position) <= 0 && this.events.compare(position, range.until) < 0) {
          return true;
        }
      } catch {
        // A compare that throws reads as "not in replay", as Kotlin's runCatching does.
      }
    }
    return false;
  }

  /** Stamps the last error and starts the FAILING window (`lastError` is never a payload or a stack). */
  private failing(error: string): void {
    const now = this.clock.now();
    this.lastErrorText = utf8Cut(error, MAX_LAST_ERROR_BYTES);
    this.lastErrorAt = now;
    this.failingSinceMs = now;
  }

  /**
   * Starts reading: subscribes, and subscribes again after a backoff when a subscription fails. It
   * returns at once; a store that is not reachable now is retried rather than failing the app.
   */
  start(): Promise<void> {
    this.startPromise ??= this.startNow();
    return this.startPromise;
  }

  private async startNow(): Promise<void> {
    if (this.stopController.signal.aborted) {
      return;
    }
    this.started = true;
    this.readControl().catch(() => undefined);
    this.readerActive = true;
    // The read loop handles every failure it expects; anything else (a foreign store that resolves
    // no subscription, a Clock seam that throws) must be reported and end the consumer instead of
    // becoming an unhandled rejection that crashes the process.
    this.readerDone = this.run()
      .catch((error: unknown) => {
        warn(`the event processor ${this.processor} stopped with an unexpected error`, detail(error));
        this.failing(detail(error));
        this.stopController.abort();
      })
      .finally(() => {
        this.readerActive = false;
      });
  }

  /** Reads the processor's control document once: a pause another instance wrote holds this one too. */
  private async readControl(): Promise<void> {
    if (this.store.control === undefined) {
      return;
    }
    try {
      const state = await this.store.control.get(this.processor);
      if (state.paused) {
        this.pause();
      }
      if (state.replay.length > 0) {
        this.replay(state.replay);
      }
    } catch {
      // The control document is unreadable now; the plane's poll converges the processor later.
    }
  }

  /**
   * Stops reading: aborts the handler in hand (it is left behind, with one warning, when it does not
   * settle within the drain), closes the subscription so its acknowledgements flush, and abandons
   * the read it leaves behind. A second call returns the same promise.
   */
  stop(): Promise<void> {
    this.stopPromise ??= this.stopNow();
    return this.stopPromise;
  }

  /** True once the reader loop ended and no record is in hand (a handler that ignored the abort keeps it false). */
  get stopped(): boolean {
    return !this.readerActive && this.inHand === undefined;
  }

  /**
   * Stops reading within `boundMs` (from `arrivedAtMs` when given, else from now) and resolves true
   * only when the reader and the record in hand ended inside the bound. A handler or reader still
   * running at the bound is left behind, already told to stop, and false lets the control plane
   * refuse; a later call waits for it again, and nothing starts a new reader beside it.
   */
  stopWithin(boundMs: number, arrivedAtMs?: number): Promise<boolean> {
    if (!this.stopController.signal.aborted) {
      this.stopController.abort();
    }
    const now = this.clock.now();
    const arrived = arrivedAtMs ?? now;
    const deadline = arrived + boundMs;
    // Stop reading at once, but let the handler in hand run until 5s from arrival, capped by the
    // bound: a cancellation that arrives at 5s rolls a signal-respecting handler back.
    this.cancelHandlerAt(Math.min(arrived + HANDLER_CANCEL_DELAY_MS, deadline));
    return this.waitStopped(deadline, boundMs).finally(() => this.clearHandlerCancel());
  }

  /** Aborts the handler signal at `at` (already passed: now), keeping an earlier scheduled cancel. */
  private cancelHandlerAt(at: number): void {
    if (this.handlerController.signal.aborted) {
      return;
    }
    const now = this.clock.now();
    if (at <= now) {
      this.clearHandlerCancel();
      this.handlerController.abort();
      return;
    }
    if (this.handlerCancelAt !== undefined && this.handlerCancelAt <= at) {
      return;
    }
    this.clearHandlerCancel();
    this.handlerCancelAt = at;
    this.handlerCancelTimer = this.clock.setTimeout(() => {
      this.handlerCancelTimer = undefined;
      this.handlerCancelAt = undefined;
      if (!this.handlerController.signal.aborted) {
        this.handlerController.abort();
      }
    }, at - now);
  }

  private clearHandlerCancel(): void {
    if (this.handlerCancelTimer !== undefined) {
      this.clock.clearTimeout(this.handlerCancelTimer);
      this.handlerCancelTimer = undefined;
    }
    this.handlerCancelAt = undefined;
  }

  private async waitStopped(deadline: number, boundMs: number): Promise<boolean> {
    const remaining = (): number => Math.max(0, deadline - this.clock.now());
    const reader = this.readerDone;
    if (reader !== undefined) {
      if (await settleWithin(this.clock, reader, remaining())) {
        return true;
      }
      warn(
        `the event processor ${this.processor} did not stop within ${durationText(boundMs)}: a handler is still running (the reader is left behind, already told to stop)`,
      );
      return false;
    }
    const inHand = this.inHand;
    if (inHand !== undefined && !(await settleWithin(this.clock, inHand, remaining()))) {
      warn(
        `the event processor ${this.processor} did not stop within ${durationText(boundMs)}: a handler is still running (the reader is left behind, already told to stop)`,
      );
      return false;
    }
    return true;
  }

  private async stopNow(): Promise<void> {
    this.stopController.abort();
    this.clearHandlerCancel();
    if (!this.handlerController.signal.aborted) {
      this.handlerController.abort();
    }
    const inHand = this.inHand;
    if (inHand !== undefined && !(await settleWithin(this.clock, inHand, RECORD_DRAIN_MS))) {
      warn(
        `the event processor ${this.processor} stopped with a record still in hand: its handler ignored the abort and is left behind, the record is not acknowledged and comes again`,
      );
    }
    const subscription = this.subscription;
    this.subscription = undefined;
    if (subscription !== undefined) {
      await this.closeSubscription(subscription);
    }
    // The read task is not awaited: a next() that never answers is abandoned, and the event it may
    // take was not acknowledged, so it comes again to the next subscription of the name.
  }

  private async run(): Promise<void> {
    let wait = this.backoff.minMs;
    while (!this.stopController.signal.aborted) {
      let subscription: EventStoreSubscription;
      try {
        subscription = await this.events.subscribe(this.spec);
      } catch (error) {
        if (this.stopController.signal.aborted) {
          return;
        }
        warn(
          `the event processor ${this.processor} could not subscribe to ${this.subscriptionName}, retrying in ${durationText(wait)}`,
          detail(error),
        );
        if (!(await this.sleep(wait))) {
          return;
        }
        wait = nextBackoff(wait, this.backoff.minMs, this.backoff.maxMs);
        continue;
      }
      if (this.stopController.signal.aborted) {
        await this.closeSubscription(subscription);
        return;
      }
      this.subscription = subscription;
      if (this.paused) {
        subscription.pause();
      }
      const startedAt = this.clock.now();
      const read = { delivered: false };
      let failure: unknown;
      try {
        failure = await this.read(subscription, read);
      } catch (error) {
        failure = error;
      } finally {
        this.subscription = undefined;
        this.pendingNext = undefined;
        await this.closeSubscription(subscription);
      }
      if (this.stopController.signal.aborted) {
        return;
      }
      if (read.delivered || this.clock.now() - startedAt >= this.backoff.stableMs) {
        wait = this.backoff.minMs;
      }
      if (failure !== undefined) {
        warn(
          `the event processor ${this.processor} stopped reading ${this.subscriptionName}, subscribing again in ${durationText(wait)}`,
          detail(failure),
        );
        this.failing(`subscription: ${detail(failure)}`);
        this.rebalancing = true; // STARTING until the next subscription's assignment
      }
      if (!(await this.sleep(wait))) {
        return;
      }
      wait = nextBackoff(wait, this.backoff.minMs, this.backoff.maxMs);
    }
  }

  /**
   * Reads until the subscription fails or the consumer stops; `read.delivered` says whether it
   * delivered a record, and the return is the failure that ended it (`undefined` on a stop).
   */
  private async read(subscription: EventStoreSubscription, read: { delivered: boolean }): Promise<unknown> {
    for (;;) {
      if (this.stopController.signal.aborted) {
        return undefined;
      }
      let event: SubscriptionEvent | undefined;
      try {
        event = await this.nextEvent(subscription);
      } catch (failure) {
        return failure;
      }
      if (event === undefined) {
        return undefined;
      }
      if (this.stopController.signal.aborted) {
        // The event arrived together with the stop: it is not handled and not acknowledged, so it
        // comes again to the next subscription of the name.
        return undefined;
      }
      if (event.kind !== 'delivery') {
        await this.assignment(event);
        continue;
      }
      read.delivered = true;
      const trouble0 = subscription.takeError();
      if (trouble0 !== undefined && !this.stopController.signal.aborted) {
        warn(`the event processor ${this.processor} reported a subscription error`, trouble0);
        this.failing(trouble0);
      }
      const handling = this.handle(subscription, event);
      this.inHand = handling;
      try {
        await handling;
      } finally {
        this.inHand = undefined;
      }
      const trouble = subscription.takeError();
      if (trouble !== undefined && !this.stopController.signal.aborted) {
        warn(`the event processor ${this.processor} reported a subscription error`, trouble);
        this.failing(trouble);
      }
    }
  }

  /**
   * The next event, or undefined when the consumer is stopping. One read at a time: a slice that
   * ends before the answer keeps the same promise for the next slice, so the event it takes is
   * never lost; only the read a stop leaves behind is abandoned.
   */
  private async nextEvent(subscription: EventStoreSubscription): Promise<SubscriptionEvent | undefined> {
    for (;;) {
      if (this.stopController.signal.aborted) {
        return undefined;
      }
      let pending = this.pendingNext;
      if (pending === undefined) {
        pending = subscription.next();
        // A read may fail while no slice waits for it (a slice that does gets the failure again).
        pending.catch(() => undefined);
        this.pendingNext = pending;
      }
      const outcome = await this.raceRead(pending);
      if (outcome.kind === 'stop') {
        // Abandoned: the event it may take was not acknowledged and comes again.
        return undefined;
      }
      if (outcome.kind === 'slice') {
        continue;
      }
      this.pendingNext = undefined;
      if (outcome.kind === 'error') {
        throw outcome.error;
      }
      return outcome.event;
    }
  }

  /**
   * Keeps the parked-key table of the assigned segments current (mode collection): the new segments
   * load their keys and the revoked ones drop theirs, so a revoked segment's stale key never skips
   * a record and a reassigned segment confirms the head directly until its load succeeds.
   *
   * The new segments are added to `keysUnknown` **before** the await, so that any keyed record
   * arriving while the load is in-flight sees its segment as unknown and confirms the head from the
   * store rather than bypassing the sequencing check. On success the segments move from
   * `keysUnknown` into `parkedKeys`; on failure they stay in `keysUnknown`.
   */
  private async assignment(change: Assigned | Revoked): Promise<void> {
    if (change.kind === 'revoked') {
      this.rebalancing = true;
      for (const segment of change.segments) {
        this.keysUnknown.delete(segment);
        this.parkedKeys.delete(segment);
      }
    } else {
      // Any assignment ends the change (an empty one when nothing new came); an instance that
      // joined and holds nothing is a member, idle, RUNNING.
      this.assignedOnce = true;
      this.rebalancing = false;
    }
    if (this.deadLetterMode !== 'collection') {
      return;
    }
    if (change.kind !== 'assigned' || change.segments.length === 0) {
      return;
    }
    // Guard the in-flight window: mark segments unknown so keyed records arriving
    // before parkedKeys() resolves confirm the head rather than bypassing sequencing.
    for (const segment of change.segments) {
      this.keysUnknown.add(segment);
    }
    try {
      const keys = await this.store.deadLetters.parkedKeys(this.processor, this.source, change.segments);
      for (const segment of change.segments) {
        this.parkedKeys.set(segment, new Set());
        this.keysUnknown.delete(segment);
      }
      for (const key of keys) {
        this.rememberKey(key);
      }
    } catch {
      // The store could not answer: the segments stay in keysUnknown so every keyed record
      // of them confirms the head directly, as the references' "keys unknown" rule.
      warn(
        `the event processor ${this.processor} could not load the keys of its dead letters for segments ${change.segments.join(', ')}; every keyed record will confirm`,
      );
    }
  }

  /** A key of a live letter: one record of it confirms the head before its handlers run. */
  private rememberKey(key: string): void {
    for (const keys of this.parkedKeys.values()) {
      keys.add(key);
    }
  }

  private raceRead(pending: Promise<SubscriptionEvent>): Promise<ReadOutcome> {
    return new Promise((resolve) => {
      let settled = false;
      let timer: ClockTimer | undefined;
      const onStop = () => finish({ kind: 'stop' });
      const finish = (outcome: ReadOutcome) => {
        if (settled) {
          return;
        }
        settled = true;
        if (timer !== undefined) {
          this.clock.clearTimeout(timer);
        }
        this.stopController.signal.removeEventListener('abort', onStop);
        resolve(outcome);
      };
      if (this.stopController.signal.aborted) {
        finish({ kind: 'stop' });
        return;
      }
      this.stopController.signal.addEventListener('abort', onStop, { once: true });
      timer = this.clock.setTimeout(() => finish({ kind: 'slice' }), READ_SLICE_MS);
      pending.then(
        (event) => finish({ kind: 'event', event }),
        (error: unknown) => finish({ kind: 'error', error }),
      );
    });
  }

  /** Handles one delivery and acknowledges it once its outcome is committed or skipped. */
  private async handle(subscription: EventStoreSubscription, delivery: Delivery): Promise<void> {
    const type = delivery.headers[EVENT_HEADERS.type]?.trim();
    const eventId = eventIdOf(delivery, this.source);
    if (type === undefined || type === '') {
      await this.cannotHandle(subscription, delivery, OTHER_TYPE, 'record without type header');
      return;
    }
    const handlers = type === SAGA_COMMAND_FAILED_TYPE ? [] : this.registry.handlers(this.processor, type);
    const sagaVersion = this.sagaStage?.version(type);
    if (handlers.length === 0 && sagaVersion === undefined) {
      this.consumed(OTHER_TYPE, 'skipped');
      await this.ack(subscription, delivery);
      return;
    }
    const version = headerVersion(delivery.headers);
    if (version === undefined) {
      await this.cannotHandle(subscription, delivery, type, malformed(delivery.headers));
      return;
    }
    const registered = this.registry.version(this.processor, type) ?? sagaVersion;
    if (registered !== undefined && registered !== version) {
      this.skipVersion(delivery, type, eventId, version, registered);
      this.consumed(type, 'skipped');
      await this.ack(subscription, delivery);
      return;
    }
    if (!isJsonObject(delivery.payload)) {
      await this.cannotHandle(subscription, delivery, type, 'payload is not a JSON object');
      return;
    }
    const replaying = this.inReplay(delivery.segment, delivery.position);
    const context = this.contextOf(delivery, eventId);
    const stage = replaying ? undefined : this.sagaStage;
    const stageTwo =
      stage !== undefined && sagaVersion === version
        ? () => stage.apply(type, delivery.payload, { ...context, eventId })
        : undefined;
    if (handlers.length === 0 && stageTwo === undefined) {
      this.consumed(type, 'skipped');
      await this.ack(subscription, delivery);
      return;
    }
    // A keyed record waiting behind a live letter must not attempt ordinary decoding yet.
    if (handlers.length > 0 && this.deadLetterMode === 'collection' && delivery.key !== undefined) {
      const sequenced = await this.sequenced(subscription, delivery, type, replaying, stageTwo);
      if (sequenced !== undefined) {
        await sequenced();
        return;
      }
    }
    let payloads: unknown[];
    const decodeStartedAt = performance.now();
    try {
      payloads = handlers.map((handler) => this.decode(handler.definition, delivery.payload));
    } catch (error) {
      // A payload no handler's message can hold (a shape mismatch, an integer above 2^53): another
      // attempt cannot change it, so it is parked HANDLER_FAILED with one attempt, as every
      // released consumer parks its InvalidMessageException. The decode is timed like a stage-1
      // attempt: every released consumer records one handler duration for a record it cannot
      // decode, so the histogram sees the attempt, not only the count.
      this.telemetry.eventHandled(this.processor, type, (performance.now() - decodeStartedAt) / 1000);
      // The stage-1 decode error is permanent, but it does not hide this record from sagas.
      if (stageTwo !== undefined && !(await this.runStageTwoAlone(stageTwo, type, eventId))) return;
      const letter = this.letters.park(delivery, deadLetterFailure(error), 1, replaying);
      this.failedTotal += 1n;
      this.failing(detail(error));
      warn(
        `the payload of the ${type} record at ${this.source}-${delivery.segment}@${delivery.position} cannot be read by its handlers in processor ${this.processor}; parked as dead letter ${letter.id}`,
        detail(error),
      );
      await this.sink(subscription, delivery, type, this.parkWork(delivery, letter));
      return;
    }
    const running = handlers.filter((handler) => handler.replay || !replaying);
    const userId = delivery.headers[EVENT_HEADERS.userId] ?? '';
    const marker = markerOf(this.processor, this.source, delivery, type, eventId, this.clock.now());
    const stageOne =
      handlers.length === 0
        ? undefined
        : async () => {
            const startedAt = performance.now();
            try {
              return await runStageOne({
                store: this.store,
                marker,
                handlers,
                running,
                payloads,
                context,
                userId,
                skipping: replaying && running.length < handlers.length,
              });
            } finally {
              this.telemetry.eventHandled(this.processor, type, (performance.now() - startedAt) / 1000);
            }
          };
    await this.attempt(subscription, delivery, type, eventId, replaying, stageOne, stageTwo);
  }

  /** Runs the handlers with the record's attempts and backoff, then acknowledges it. */
  private async attempt(
    subscription: EventStoreSubscription,
    delivery: Delivery,
    type: string,
    eventId: string,
    replaying: boolean,
    stageOne: (() => Promise<boolean>) | undefined,
    stageTwo: (() => Promise<boolean>) | undefined,
  ): Promise<void> {
    for (let attempt = 1; ; attempt += 1) {
      let duplicate = false;
      let failed: { error: unknown; stage: 'ordinary' | 'saga' } | undefined;
      try {
        duplicate = (await stageOne?.()) ?? false;
      } catch (error) {
        failed = { error, stage: 'ordinary' };
      }
      try {
        if (stageTwo !== undefined && (await stageTwo())) duplicate = false;
      } catch (error) {
        failed ??= { error, stage: 'saga' };
      }
      if (failed !== undefined) {
        if (this.stopController.signal.aborted) {
          // Stopping: the record is not acknowledged and comes again to the next subscription.
          return;
        }
        if (attempt >= this.maxAttempts) {
          if (failed.stage === 'ordinary') {
            await this.exhausted(subscription, delivery, type, failed.error, attempt, replaying);
          } else {
            this.sagaExhausted(type, eventId, failed.error, attempt);
            this.consumed(type, 'failed');
            await this.ack(subscription, delivery);
          }
          return;
        }
        warn(
          `the ${type} event ${eventId} failed on attempt ${attempt} in processor ${this.processor}, retrying in ${durationText(this.backoff.attemptMs)}`,
          detail(failed.error),
        );
        // One fixed second between two attempts, as every released consumer waits: the
        // retries run in place on the read loop, so a doubling wait would stall the segment longer
        // than any other library's.
        if (!(await this.sleep(this.backoff.attemptMs))) {
          return;
        }
        continue;
      }
      this.consumed(type, duplicate ? 'duplicate' : 'handled');
      this.processedTotal += 1n;
      await this.ack(subscription, delivery);
      return;
    }
  }

  /** Stage 1 is sequenced or cannot decode; stage 2 still has its own consumer attempts. */
  private async runStageTwoAlone(run: () => Promise<boolean>, type: string, eventId: string): Promise<boolean> {
    for (let attempt = 1; ; attempt += 1) {
      try {
        await run();
        return true;
      } catch (error) {
        if (this.stopController.signal.aborted) return false;
        if (attempt >= this.maxAttempts) {
          this.sagaExhausted(type, eventId, error, attempt);
          return true;
        }
        if (!(await this.sleep(this.backoff.attemptMs))) return false;
      }
    }
  }

  private sagaExhausted(type: string, eventId: string, error: unknown, attempts: number): void {
    this.failedTotal += 1n;
    this.failing(detail(error));
    warn(
      `the saga stage of ${type} event ${eventId} failed on every one of its ${attempts} attempts; skipping it`,
      detail(error),
    );
  }

  /** The level-1 handler context of a delivered event: its headers, no caller, the stop's signal. */
  private contextOf(delivery: Delivery, eventId: string): HandlerContext {
    const correlationId = delivery.headers[EVENT_HEADERS.correlationId];
    return {
      signal: this.handlerController.signal,
      correlationId: correlationId === undefined || correlationId === '' ? eventId : correlationId,
      caller: undefined,
      headers: delivery.headers,
    };
  }

  private skipVersion(delivery: Delivery, type: string, eventId: string, version: number, consumes: number): void {
    const key = `${type}:${version}`;
    if (this.skippedVersions.has(key)) {
      return;
    }
    if (this.skippedVersions.size >= MAX_SKIPPED_VERSIONS) {
      // A publisher (or a reset reading a wide range) can name any uint32: the table stops growing
      // here, and the references' sentence is reported once.
      if (!this.skippedVersionsFull) {
        this.skippedVersionsFull = true;
        warn('too many distinct skipped event versions; further first skips are not reported');
      }
      return;
    }
    this.skippedVersions.add(key);
    warn(
      `the event processor ${this.processor} skips the records of ${type} that are version ${version}: it consumes version ${consumes} (first one: ${eventId} at ${this.source}-${delivery.segment}@${delivery.position})`,
    );
  }

  /**
   * A record that exhausted its attempts goes where the dead-letter mode says: `collection` parks
   * a `HANDLER_FAILED` letter, `event-store` publishes to the dead-letter source, `log` keeps
   * level 2's path. The log mode acknowledges at once; the other two only once their sink took it.
   */
  private async exhausted(
    subscription: EventStoreSubscription,
    delivery: Delivery,
    type: string,
    failure: unknown,
    attempts: number,
    replaying: boolean,
  ): Promise<void> {
    const eventId = eventIdOf(delivery, this.source);
    if (this.deadLetterMode === 'log') {
      this.consumed(type, 'failed');
      this.failedTotal += 1n;
      this.failing(detail(failure));
      warn(
        `the ${type} event ${eventId} failed on every one of its ${attempts} attempts in processor ${this.processor}; it is acknowledged and skipped (the dead-letter mode is log)`,
        detail(failure),
      );
      await this.ack(subscription, delivery);
      return;
    }
    if (this.deadLetterMode === 'event-store') {
      this.failedTotal += 1n;
      this.failing(detail(failure));
      warn(
        `the ${type} event ${eventId} failed on every one of its ${attempts} attempts in processor ${this.processor}; sending it to ${deadLetterSource(this.source)}`,
        detail(failure),
      );
      await this.sink(subscription, delivery, type, async () => {
        await this.letters.publishDlt(this.events, delivery, 'HANDLER_FAILED', deadLetterFailure(failure));
        return 'parked';
      });
      return;
    }
    const letter = this.letters.park(delivery, deadLetterFailure(failure), attempts, replaying);
    this.failedTotal += 1n;
    this.failing(detail(failure));
    warn(
      `the ${type} event ${eventId} failed on every one of its ${attempts} attempts in processor ${this.processor}; parked as dead letter ${letter.id}`,
      detail(failure),
    );
    await this.sink(subscription, delivery, type, this.parkWork(delivery, letter));
  }

  /**
   * A record that can never be handled (INVALID, attempts 0): the same sinks, with a warning that
   * names why. An `INVALID` letter never blocks its key, so a later record of the same key is not
   * sequenced behind it.
   */
  private async cannotHandle(
    subscription: EventStoreSubscription,
    delivery: Delivery,
    type: string,
    why: string,
  ): Promise<void> {
    const where = `${this.source}-${delivery.segment}@${delivery.position}`;
    if (this.deadLetterMode === 'log') {
      this.consumed(type, 'failed');
      this.failedTotal += 1n;
      this.failing(`cannot be handled (${why})`);
      warn(`the record at ${where} of type ${type} cannot be handled (${why}); it is acknowledged and skipped`);
      await this.ack(subscription, delivery);
      return;
    }
    if (this.deadLetterMode === 'event-store') {
      this.failedTotal += 1n;
      this.failing(`cannot be handled (${why})`);
      warn(
        `the record at ${where} of type ${type} cannot be handled (${why}); sending it to ${deadLetterSource(this.source)}`,
      );
      await this.sink(subscription, delivery, type, async () => {
        await this.letters.publishDlt(this.events, delivery, 'INVALID', invalidError(why));
        return 'parked';
      });
      return;
    }
    const letter = this.letters.parkInvalid(delivery, why, this.inReplay(delivery.segment, delivery.position));
    this.failedTotal += 1n;
    this.failing(`cannot be handled (${why})`);
    warn(`the record at ${where} of type ${type} cannot be handled (${why}); parked as dead letter ${letter.id}`);
    await this.sink(subscription, delivery, type, this.parkWork(delivery, letter));
  }

  /** The sink work of a letter: its store's park, once, and the outcome the record ends as. */
  private parkWork(_delivery: Delivery, letter: DeadLetter): () => Promise<EventConsumeOutcome> {
    return async () => {
      const parked = await this.store.deadLetters.park(letter);
      if (parked === 'new') {
        // The count moved: the status path samples it again at once, not at its next 30 s tick.
        this.parkedSinceSample = true;
        this.parkedListener?.();
      }
      if (letter.key !== undefined && letter.reason !== 'INVALID') {
        // An INVALID letter blocks no key: adding one would only cost a useless head check on
        // every later record of that key.
        this.rememberKey(letter.key);
      }
      return parked === 'new' ? 'parked' : 'duplicate';
    };
  }

  /**
   * Hands one record to its dead-letter sink and acknowledges it once the sink took it, counting
   * the outcome `work` returns; a sink that fails is one failed attempt, and the record is left
   * unacknowledged so the redelivery runs the sink again without the handlers.
   */
  private async sink(
    subscription: EventStoreSubscription,
    delivery: Delivery,
    type: string,
    work: () => Promise<EventConsumeOutcome>,
  ): Promise<void> {
    let outcome: EventConsumeOutcome;
    try {
      outcome = await work();
    } catch (error) {
      warn(
        `could not hand the record at ${this.source}-${delivery.segment}@${delivery.position} of processor ${this.processor} to the dead letters (${this.deadLetterMode}): ${detail(error)}; not acknowledging it`,
        detail(error),
      );
      try {
        await subscription.redeliver(delivery.segment, delivery.position);
      } catch (redeliverError) {
        warn(
          `could not redeliver the record at ${this.source}-${delivery.segment}@${delivery.position} of processor ${this.processor}`,
          detail(redeliverError),
        );
      }
      await this.sleep(this.backoff.attemptMs);
      return;
    }
    this.consumed(type, outcome);
    await this.ack(subscription, delivery);
  }

  /**
   * The collection mode's sequencing check of one keyed record: `undefined` when its key has no
   * live letter (its handlers run), else the acknowledgement of the record parked `SEQUENCED`
   * behind the head, or of a duplicate whose own letter was parked already.
   */
  private async sequenced(
    subscription: EventStoreSubscription,
    delivery: Delivery,
    type: string,
    replaying: boolean,
    stageTwo: (() => Promise<boolean>) | undefined,
  ): Promise<(() => Promise<void>) | undefined> {
    const key = delivery.key as string;
    const known = !this.keysUnknown.has(delivery.segment);
    if (known && !(this.parkedKeys.get(delivery.segment)?.has(key) === true)) {
      return undefined;
    }
    let head: string | undefined;
    try {
      head = await this.store.deadLetters.head(this.processor, key);
    } catch (error) {
      warn(
        `could not check the dead letters of key at ${this.source}-${delivery.segment}@${delivery.position} in processor ${this.processor}; the record is not acknowledged and comes again`,
        detail(error),
      );
      throw error;
    }
    if (head === undefined) {
      // Retied, discarded or expired, here or on another instance: the key is free again.
      for (const keys of this.parkedKeys.values()) {
        keys.delete(key);
      }
      return undefined;
    }
    const own = letterId(this.processor, this.source, delivery.segment, delivery.position);
    if (head === own || (await this.store.deadLetters.get(own)) !== undefined) {
      // Its own letter is parked already: this delivery is a duplicate.
      return async () => {
        this.consumed(type, 'duplicate');
        await this.ack(subscription, delivery);
      };
    }
    return async () => {
      if (stageTwo !== undefined && !(await this.runStageTwoAlone(stageTwo, type, eventIdOf(delivery, this.source))))
        return;
      const letter = this.letters.parkSequenced(delivery, head, replaying);
      warn(
        `the record at ${this.source}-${delivery.segment}@${delivery.position} of type ${type} is parked SEQUENCED in processor ${this.processor} behind ${head}`,
      );
      await this.sink(subscription, delivery, type, this.parkWork(delivery, letter));
    };
  }

  private consumed(type: string, outcome: EventConsumeOutcome): void {
    this.telemetry.eventConsumed(this.processor, type, outcome);
  }

  /** Acknowledges a record after its outcome; a failure is logged and the record comes again. */
  private async ack(subscription: EventStoreSubscription, delivery: Delivery): Promise<void> {
    try {
      await subscription.ack(delivery.segment, delivery.position);
    } catch (error) {
      warn(
        `acknowledging ${this.source}-${delivery.segment}@${delivery.position} of processor ${this.processor} failed; it will come again`,
        detail(error),
      );
    }
  }

  private async closeSubscription(subscription: EventStoreSubscription): Promise<void> {
    if (typeof subscription !== 'object' || subscription === null) {
      // A foreign store's subscribe resolved no subscription; there is nothing to close.
      warn(`the event processor ${this.processor} was handed no subscription to close`);
      return;
    }
    if (this.closedSubscriptions.has(subscription)) {
      return;
    }
    this.closedSubscriptions.add(subscription);
    try {
      if (!(await settleWithin(this.clock, subscription.close(), CLOSE_TIMEOUT_MS))) {
        warn(
          `closing the subscription ${this.subscriptionName} of processor ${this.processor} did not answer within ${durationText(CLOSE_TIMEOUT_MS)}; going on`,
        );
      }
    } catch (error) {
      warn(`closing the subscription ${this.subscriptionName} of processor ${this.processor} failed`, detail(error));
    }
  }

  /** Waits `ms`, or less when the consumer stops; whether the whole wait passed. */
  private sleep(ms: number): Promise<boolean> {
    if (this.stopController.signal.aborted) {
      return Promise.resolve(false);
    }
    return new Promise((resolve) => {
      let settled = false;
      let timer: ClockTimer | undefined;
      const onStop = () => finish(false);
      const finish = (waited: boolean) => {
        if (settled) {
          return;
        }
        settled = true;
        if (timer !== undefined) {
          this.clock.clearTimeout(timer);
        }
        this.stopController.signal.removeEventListener('abort', onStop);
        resolve(waited);
      };
      this.stopController.signal.addEventListener('abort', onStop, { once: true });
      timer = this.clock.setTimeout(() => finish(true), ms);
    });
  }
}

/** The event's id, or `<source>-<segment>@<position>` when its header is absent or blank. */
function eventIdOf(delivery: Delivery, source: string): string {
  const id = delivery.headers[EVENT_HEADERS.id]?.trim();
  return id === undefined || id === '' ? `${source}-${delivery.segment}-${delivery.position}` : id;
}

/** The stage-1 marker of `delivery`, carrying its processor, source, segment and position. */
function markerOf(
  processor: string,
  source: string,
  delivery: Delivery,
  type: string,
  eventId: string,
  processedAtMs: number,
): ProcessedMarker {
  return {
    id: processorMarker(processor, eventId),
    type,
    processedAtMs,
    processor,
    source,
    segment: delivery.segment,
    position: delivery.position,
  };
}

/** Whether `payload` is UTF-8 text holding a JSON object (not an array, not a scalar). */
function isJsonObject(payload: Uint8Array): boolean {
  let text: string;
  try {
    text = decoder.decode(payload);
  } catch {
    return false;
  }
  let value: unknown;
  try {
    value = JSON.parse(text) as unknown;
  } catch {
    return false;
  }
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

/** Resolves true when `call` settles within `ms`, false when the bound passes first. */
export function settleWithin(clock: Clock, call: Promise<unknown>, ms: number): Promise<boolean> {
  return new Promise((resolve) => {
    let settled = false;
    let timer: ClockTimer | undefined;
    const finish = (inTime: boolean) => {
      if (settled) {
        return;
      }
      settled = true;
      if (timer !== undefined) {
        clock.clearTimeout(timer);
      }
      resolve(inTime);
    };
    timer = clock.setTimeout(() => finish(false), ms);
    call.then(
      () => finish(true),
      () => finish(true),
    );
  });
}

/** One warning of the consumer, under the `SNODRA_EVENTS` code. */
function warn(message: string, detail?: string): void {
  process.emitWarning(message, { code: 'SNODRA_EVENTS', ...(detail === undefined ? {} : { detail }) });
}

/** An error's text for a warning's detail. */
function detail(error: unknown): string {
  if (error instanceof Error) {
    return `${error.name}: ${error.message}`;
  }
  return String(error);
}

/** The order of two names of the status's bounded lists (capabilities, event types). */
function compare(left: string, right: string): number {
  if (left === right) return 0;
  return left < right ? -1 : 1;
}

/** A position as the status carries it: empty when unknown or longer than the hub's bound (never cut). */
function boundedPosition(position: string | undefined): string {
  if (position === undefined || position === '' || encoder.encode(position).length > MAX_POSITION_BYTES) {
    return '';
  }
  return position;
}

/** `text` cut to at most `maxBytes` UTF-8 bytes, at a code point boundary. */
export function utf8Cut(text: string, maxBytes: number): string {
  if (encoder.encode(text).length <= maxBytes) {
    return text;
  }
  let kept = '';
  let bytes = 0;
  for (const char of text) {
    const size = encoder.encode(char).length;
    if (bytes + size > maxBytes) {
      break;
    }
    kept += char;
    bytes += size;
  }
  return kept;
}

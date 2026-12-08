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
 *   outside ±(2^53 - 1)) — is logged, counted `failed` and acknowledged (Review Focus 3, SG-1). No
 *   retry can change it, and a queue that redelivers it forever is the bug.
 * - **Otherwise** the consumer records the stage-1 marker `processor:<processor>:<eventId>` and runs
 *   the processor's handlers in one transaction of the message store: the marker and the handlers'
 *   writes (an event they publish included) commit together, and the record is acknowledged only
 *   after the commit. An existing marker makes the delivery a duplicate: the handlers are skipped
 *   and the record is acknowledged.
 * - **A failing handler** is retried up to `maxAttempts`, one fixed second apart as every released
 *   consumer waits; a record that exhausts them is logged, counted `failed` and acknowledged (level
 *   2 has no dead letters, SG-23).
 *
 * A record is never acknowledged before its handling committed: a crash in between leaves the
 * record to the next subscription of the same name, whose marker skips what was handled already. A
 * subscription whose `next` fails is closed and joined again after a backoff (1 s doubling to 30 s),
 * which starts over after a subscription delivered a record or lived 30 s.
 *
 * **The pending read.** A JavaScript promise is hot: once `next()` is called the store's own work
 * runs to completion and an await that is dropped still takes the event. The consumer therefore
 * starts one read at a time and **carries** the pending promise across its read slices, never
 * re-issuing it: only the read a `stop()` leaves behind is abandoned, and the event it may take was
 * not acknowledged, so it comes again to the next subscription of the name (Review Focus 2).
 *
 * Every record's final outcome in the processor goes to the telemetry once (`handled`, `duplicate`,
 * `skipped` or `failed`), under its type when the processor handles it, else `other`; each stage-1
 * attempt is timed, whether the handlers ran, failed or found the marker, and a payload its
 * handler's message cannot hold is timed once too, for the decode attempt no retry can change.
 *
 * `library-authors/writing-a-library.md`, "Level 2: Events".
 */

import type { HandlerContext } from '../context.js';
import {
  type Delivery,
  EVENT_HEADERS,
  type EventStore,
  type EventStoreSubscription,
  type ProcessedMarker,
  type SubscriptionEvent,
} from '../eventstore.js';
import type { MessageDefinition } from '../message.js';
import type { MessageStore } from '../store.js';
import type { EventConsumeOutcome, Telemetry } from '../telemetry.js';
import { nextBackoff } from './backoff.js';
import type { Clock, ClockTimer } from './clock.js';
import { type EventRegistry, processorMarker, processorSubscription, type RegisteredEvent } from './event-registry.js';
import { runInEventHandler } from './scope.js';
import { headerVersion, malformed } from './versions.js';

/** The label of a record whose type this processor does not handle, or that has no type. */
export const OTHER_TYPE = 'other';

/** How long one read may wait before the consumer checks its stop flag again, carrying the read. */
export const READ_SLICE_MS = 1000;

/** How long a `stop` waits for the record in hand before it leaves it behind. */
export const RECORD_DRAIN_MS = 5000;

/** How long a `stop` waits for a subscription's `close` before it goes on. */
export const CLOSE_TIMEOUT_MS = 5000;

/** The most (type, version) pairs the consumer remembers as skipped, as every reference caps it. */
export const MAX_SKIPPED_VERSIONS = 1024;

/** The waits of the consumer: one record's retry, and the schedule of a failed subscription. */
export interface BackoffSettings {
  /**
   * The wait between two attempts of one record: a fixed 1 s, the wait Kotlin, Python, Go and Rust
   * all use (SG-23).
   */
  readonly attemptMs: number;
  /** The first wait after a failed subscription, and the floor after a reset. */
  readonly minMs: number;
  /** The longest re-subscribe wait, reached by doubling. */
  readonly maxMs: number;
  /** A subscription that delivered a record or lived this long starts its re-subscribe wait over. */
  readonly stableMs: number;
}

// TODO(spec-gap): SG-23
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
  /** The attempts one record's handlers get in all (`SNODRA_CONSUMER_MAX_ATTEMPTS`, 5). */
  readonly maxAttempts: number;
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

/** Raised inside the marker's transaction so a duplicate rolls it back (the port's contract). */
class Duplicate {}

const decoder = new TextDecoder('utf-8', { fatal: true });

/** One processor's consumer: its subscription on the event store, its handlers and its attempts. */
export class EventConsumer {
  private readonly processor: string;
  private readonly subscriptionName: string;
  private readonly source: string;
  private readonly store: MessageStore;
  private readonly events: EventStore;
  private readonly registry: EventRegistry;
  private readonly maxAttempts: number;
  private readonly backoff: BackoffSettings;
  private readonly clock: Clock;
  private readonly telemetry: Telemetry;
  private readonly decode: (definition: MessageDefinition, bytes: Uint8Array) => unknown;

  private readonly stopController = new AbortController();
  /** The read started and not yet answered; carried across slices, never re-issued mid-run. */
  private pendingNext: Promise<SubscriptionEvent> | undefined;
  /** The delivery in hand: what a `stop` waits for, bounded. */
  private inHand: Promise<void> | undefined;
  private subscription: EventStoreSubscription | undefined;
  /** The subscriptions this consumer closed, so a stop and a read that ends together close one once. */
  private readonly closedSubscriptions = new WeakSet<EventStoreSubscription>();
  private startPromise: Promise<void> | undefined;
  private stopPromise: Promise<void> | undefined;
  /** The (type, version) pairs already reported as skipped, so one publisher is named once. */
  private readonly skippedVersions = new Set<string>();
  /** The table reached its cap: the "too many distinct skipped versions" sentence was reported. */
  private skippedVersionsFull = false;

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
    this.maxAttempts = deps.maxAttempts;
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
    // The read loop handles every failure it expects; anything else (a foreign store that resolves
    // no subscription, a Clock seam that throws) must be reported and end the consumer instead of
    // becoming an unhandled rejection that crashes the process.
    void this.run().catch((error: unknown) => {
      warn(`the event processor ${this.processor} stopped with an unexpected error`, detail(error));
      this.stopController.abort();
    });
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

  private async stopNow(): Promise<void> {
    this.stopController.abort();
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
          `the event processor ${this.processor} could not subscribe to ${this.subscriptionName}, retrying in ${wait} ms`,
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
          `the event processor ${this.processor} stopped reading ${this.subscriptionName}, subscribing again in ${wait} ms`,
          detail(failure),
        );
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
        continue;
      }
      read.delivered = true;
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

  /** The read's outcome, or `slice` when the read slice ended first, or `stop` when a stop did. */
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
      this.invalid(delivery, OTHER_TYPE, 'record without type header');
      await this.ack(subscription, delivery);
      return;
    }
    const handlers = this.registry.handlers(this.processor, type);
    if (handlers.length === 0) {
      this.consumed(OTHER_TYPE, 'skipped');
      await this.ack(subscription, delivery);
      return;
    }
    const version = headerVersion(delivery.headers);
    if (version === undefined) {
      this.invalid(delivery, type, malformed(delivery.headers));
      await this.ack(subscription, delivery);
      return;
    }
    const registered = this.registry.version(this.processor, type);
    if (registered !== undefined && registered !== version) {
      this.skipVersion(delivery, type, eventId, version, registered);
      this.consumed(type, 'skipped');
      await this.ack(subscription, delivery);
      return;
    }
    if (!isJsonObject(delivery.payload)) {
      this.invalid(delivery, type, 'payload is not a JSON object');
      await this.ack(subscription, delivery);
      return;
    }
    let payloads: unknown[];
    const decodeStartedAt = performance.now();
    try {
      payloads = handlers.map((handler) => this.decode(handler.definition, delivery.payload));
    } catch (error) {
      // A payload no handler's message can hold (a shape mismatch, an integer above 2^53): another
      // attempt cannot change it, so it is counted failed and acknowledged (Review Focus 3, SG-1).
      // The decode is timed like a stage-1 attempt: every released consumer records one handler
      // duration for a record it cannot decode, so the histogram sees the attempt, not only the count.
      this.telemetry.eventHandled(this.processor, type, (performance.now() - decodeStartedAt) / 1000);
      this.invalid(delivery, type, detail(error));
      await this.ack(subscription, delivery);
      return;
    }
    await this.attempt(subscription, delivery, type, eventId, handlers, payloads);
  }

  /** Runs the handlers with the record's attempts and backoff, then acknowledges it. */
  private async attempt(
    subscription: EventStoreSubscription,
    delivery: Delivery,
    type: string,
    eventId: string,
    handlers: readonly RegisteredEvent[],
    payloads: readonly unknown[],
  ): Promise<void> {
    const context = this.contextOf(delivery, eventId);
    const userId = delivery.headers[EVENT_HEADERS.userId] ?? '';
    const marker = markerOf(this.processor, this.source, delivery, type, eventId, this.clock.now());
    for (let attempt = 1; ; attempt += 1) {
      const startedAt = performance.now();
      let duplicate = false;
      try {
        duplicate = await this.stageOne(marker, handlers, payloads, context, userId);
      } catch (error) {
        if (this.stopController.signal.aborted) {
          // Stopping: the record is not acknowledged and comes again to the next subscription.
          return;
        }
        if (attempt >= this.maxAttempts) {
          this.consumed(type, 'failed');
          warn(
            `the ${type} event ${eventId} failed on every one of its ${attempt} attempts in processor ${this.processor}; it is acknowledged and skipped (level 2 has no dead letters)`,
            detail(error),
          );
          await this.ack(subscription, delivery);
          return;
        }
        warn(
          `the ${type} event ${eventId} failed on attempt ${attempt} in processor ${this.processor}, retrying in ${this.backoff.attemptMs} ms`,
          detail(error),
        );
        // One fixed second between two attempts, as every released consumer waits (SG-23): the
        // retries run in place on the read loop, so a doubling wait would stall the segment longer
        // than any other library's.
        if (!(await this.sleep(this.backoff.attemptMs))) {
          return;
        }
        continue;
      } finally {
        this.telemetry.eventHandled(this.processor, type, (performance.now() - startedAt) / 1000);
      }
      this.consumed(type, duplicate ? 'duplicate' : 'handled');
      await this.ack(subscription, delivery);
      return;
    }
  }

  /**
   * Records the marker and runs the handlers in one transaction; whether the marker was there
   * already. A duplicate throws inside the transaction so it rolls back, as the port asks.
   */
  private async stageOne(
    marker: ProcessedMarker,
    handlers: readonly RegisteredEvent[],
    payloads: readonly unknown[],
    context: HandlerContext,
    userId: string,
  ): Promise<boolean> {
    try {
      await this.store.transaction(async () => {
        if (!(await this.store.processed.record(marker))) {
          throw new Duplicate();
        }
        for (let index = 0; index < handlers.length; index += 1) {
          const handler = handlers[index] as RegisteredEvent;
          await runInEventHandler(context, userId, () => handler.handler(payloads[index], context));
        }
      });
    } catch (error) {
      // The add-ons must rethrow the body's error unchanged: a SQL or MongoDB transaction wrapper
      // that wraps it in its own type turns every duplicate into maxAttempts retries and a `failed`
      // count (Tasks 13 and 14 pin `duplicate` and one stage-1 attempt, not only the ack).
      if (error instanceof Duplicate) {
        return true;
      }
      throw error;
    }
    return false;
  }

  /** The level-1 handler context of a delivered event: its headers, no caller, the stop's signal. */
  private contextOf(delivery: Delivery, eventId: string): HandlerContext {
    const correlationId = delivery.headers[EVENT_HEADERS.correlationId];
    return {
      signal: this.stopController.signal,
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

  private invalid(delivery: Delivery, type: string, why: string): void {
    this.consumed(type, 'failed');
    warn(
      `the record at ${this.source}-${delivery.segment}@${delivery.position} of type ${type} cannot be handled (${why}); it is acknowledged and skipped`,
    );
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
          `closing the subscription ${this.subscriptionName} of processor ${this.processor} did not answer within ${CLOSE_TIMEOUT_MS} ms; going on`,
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
function settleWithin(clock: Clock, call: Promise<unknown>, ms: number): Promise<boolean> {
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

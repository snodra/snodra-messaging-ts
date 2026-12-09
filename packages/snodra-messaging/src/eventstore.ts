/**
 * The event store: where a service's published events are kept and read from by its event
 * processors, behind one interface, with one add-on per event store (`EventStore`).
 *
 * Every event store owes the contract the conformance kit checks
 * (`library-authors/event-store-add-ons`):
 *
 * - **Publish**: the outbox relay hands it one `OutgoingEvent`; `publish` returns once the event
 *   store accepted it.
 * - **One subscription per processor**: every `SubscriptionSpec.name` receives every event of its
 *   source, whatever other processors and services do.
 * - **Competing instances**: the subscriptions of one name share its segments; adding one spreads
 *   them.
 * - **Order per key**: events with the same key go to one segment and reach a processor in publish
 *   order.
 * - **At-least-once with acknowledgement**: the core acknowledges after the handler and the
 *   processed-event record committed; what was not acknowledged comes again, and the message
 *   store's processed events skip it.
 * - **Pause and resume**: a subscription stops delivering without losing its place.
 * - **The headers**: the seven `STANDARD_EVENT_HEADERS` travel as the event store's native
 *   metadata.
 *
 * Segments and positions are opaque strings that only the event store reads, at most
 * `MAX_SEGMENT_BYTES` and `MAX_POSITION_BYTES` bytes; `compare` orders two positions of one
 * segment. Payloads are JSON bytes, carried as given. A new subscription name starts at the
 * earliest position of every segment.
 */

import { SnodraError, type StableCode } from './errors.js';

/** What an event store may offer beyond the required contract. */
export type Capability = 'replay' | 'browse' | 'lag' | 'native-dead-letter';

/**
 * The header names, keyed as the event's fields: `EVENT_HEADERS.type === 'type'`, and so on. The
 * schema version is not one of the seven standard headers: an event store carries it like any
 * other header.
 */
export const EVENT_HEADERS = {
  /** The event's type name. */
  type: 'type',
  /** The event's id. */
  id: 'id',
  /** The correlation id of the message that caused the event. */
  correlationId: 'correlationId',
  /** When the event was recorded, RFC 3339 in UTC with milliseconds. */
  timestamp: 'timestamp',
  /** The publishing service's name (not the event store's source). */
  source: 'source',
  /** The caller's user id; empty when none. */
  userId: 'userId',
  /** The W3C trace context of the message that caused the event. */
  traceparent: 'traceparent',
  /**
   * The version of the event's type, a positive integer as decimal text. Every event the library
   * publishes carries it; a consumer skips a record that names another version than the one
   * registered for its type, reads an absent one as 1 and treats a malformed one as invalid.
   */
  schemaVersion: 'snodra-schema-version',
} as const;

/** The seven standard headers, in the specification's order; the schema version comes on top. */
export const STANDARD_EVENT_HEADERS: readonly string[] = Object.freeze([
  EVENT_HEADERS.type,
  EVENT_HEADERS.id,
  EVENT_HEADERS.correlationId,
  EVENT_HEADERS.timestamp,
  EVENT_HEADERS.source,
  EVENT_HEADERS.userId,
  EVENT_HEADERS.traceparent,
]);

/** The most bytes of a segment's name; the hub drops a longer one. */
export const MAX_SEGMENT_BYTES = 128;

/** The most bytes of a position; the hub reads a longer one as unknown. */
export const MAX_POSITION_BYTES = 128;

/** The dead-letter source of `source`: `<source>.dlt`. */
export function deadLetterSource(source: string): string {
  return `${source}.dlt`;
}

const encoder = new TextEncoder();

/** The UTF-8 byte order of two strings. */
function compareBytes(left: string, right: string): number {
  const a = encoder.encode(left);
  const b = encoder.encode(right);
  const shared = Math.min(a.length, b.length);
  for (let index = 0; index < shared; index += 1) {
    const x = a[index] as number;
    const y = b[index] as number;
    if (x !== y) {
      return x < y ? -1 : 1;
    }
  }
  return a.length === b.length ? 0 : a.length < b.length ? -1 : 1;
}

/** `name` without its leading zeros when it is only ASCII digits (and not empty), else undefined. */
function decimalValue(name: string): string | undefined {
  if (name === '' || !/^[0-9]+$/.test(name)) {
    return undefined;
  }
  return name.replace(/^0+/, '');
}

/**
 * Orders two segment names as the hub lists them: ASCII-digit names by value (any length), before
 * every other name, which go by their bytes. `segments()` and a reset's ranges are in this order.
 */
export function segmentOrder(a: string, b: string): number {
  const first = decimalValue(a);
  const second = decimalValue(b);
  if (first !== undefined && second !== undefined) {
    if (first.length !== second.length) {
      return first.length < second.length ? -1 : 1;
    }
    if (first !== second) {
      return first < second ? -1 : 1;
    }
    return compareBytes(a, b);
  }
  if (first !== undefined) {
    return -1;
  }
  if (second !== undefined) {
    return 1;
  }
  return compareBytes(a, b);
}

/** One event the outbox relay hands the event store (`EventStore.publish`). */
export interface OutgoingEvent {
  /** The source it goes to: the service's events source, or its dead-letter source. */
  readonly source: string;
  /** The event's id, also in header `EVENT_HEADERS.id`. */
  readonly id: string;
  /** The event's type name, also in header `EVENT_HEADERS.type`. */
  readonly type: string;
  /**
   * The order key: events with one key reach a processor in publish order; `undefined` spreads
   * them as the event store does.
   */
  readonly key: string | undefined;
  /**
   * Carried as given, as the event store's native metadata: the seven standard headers and any
   * other (a dead letter's `snodra-dlt-*`). Headers are UTF-8 text, one value per name.
   */
  readonly headers: Readonly<Record<string, string>>;
  /** JSON bytes, carried as given. */
  readonly payload: Uint8Array;
}

/** One event a subscription delivers. */
export interface Delivery {
  readonly kind: 'delivery';
  /** The segment of the source it was read from: a unit of order per key. */
  readonly segment: string;
  /** Its position in `segment`, which `ack` takes. */
  readonly position: string;
  readonly key: string | undefined;
  readonly headers: Readonly<Record<string, string>>;
  readonly payload: Uint8Array;
  /** When the event store appended it, epoch milliseconds (its own clock). */
  readonly timestampMs: number;
}

/**
 * These segments became this subscription's (in addition to the ones it has). A new
 * subscription's first event, empty when it holds nothing.
 */
export interface Assigned {
  readonly kind: 'assigned';
  readonly segments: readonly string[];
}

/**
 * These segments are this subscription's no longer; what it delivered of them and did not
 * acknowledge comes again to whichever subscription gets them. Always followed by an `Assigned`
 * (possibly empty), which ends the change.
 */
export interface Revoked {
  readonly kind: 'revoked';
  readonly segments: readonly string[];
}

/** What `EventStoreSubscription.next` gives: an assignment change or a delivery. */
export type SubscriptionEvent = Assigned | Revoked | Delivery;

/**
 * A processor's subscription: every subscription of one `name` shares the events of `source`
 * (competing instances), and each name receives every event (one per processor).
 */
export interface SubscriptionSpec {
  /** `<service>.<processor>`: the name the event store knows the subscription by. */
  readonly name: string;
  /** The source read. */
  readonly source: string;
}

/**
 * The idempotency marker of a handled event: `id` is `processor:<name>:<eventId>`,
 * `saga:<type>:<eventId>` and so on. A marker of a delivered event also carries its `processor`,
 * `source`, `segment` and `position`, so a reset deletes exactly the markers of its replay range;
 * every other marker leaves them undefined.
 */
export interface ProcessedMarker {
  readonly id: string;
  readonly type: string;
  readonly processedAtMs: number;
  readonly processor?: string;
  readonly source?: string;
  readonly segment?: string;
  readonly position?: string;
}

/**
 * One segment assigned to a subscription, as `EventStoreSubscription.segments` reports it
 * (without the replay range, which is the core's). Positions as in `Delivery`; undefined when
 * unknown.
 */
export interface SegmentStatus {
  readonly segment: string;
  /** The next position this subscription delivers. */
  readonly position?: string;
  /** The subscription's committed position (the one after its last acknowledgement). */
  readonly committed?: string;
  /** The position of the next event appended to the segment. */
  readonly head?: string;
  /**
   * How many events lie between `committed` and `head` (between `position` and `head` when nothing
   * is committed): what is not acknowledged yet. Undefined when unknown, always undefined without
   * `Capability.lag`.
   */
  readonly lag?: number;
}

/**
 * One instance's subscription of a processor (`EventStore.subscribe`): the segments the event
 * store assigns it and their events, one at a time.
 *
 * - **Driven by** `next`. Nothing is delivered until it is called, and the core keeps calling it
 *   while paused: that keeps the subscription's membership alive and reports assignment changes.
 * - **Order per segment.** A segment's events come in their order, each after the `Assigned`
 *   naming its segment and before any `Revoked` of it.
 * - **The first event is an** `Assigned` (an empty one when the subscription holds no segment)
 *   within 10 s of joining: an instance that joined and holds nothing is a member, idle. An empty
 *   first `Assigned` may be followed by one naming segments; an `Assigned` naming segments is never
 *   followed by a late empty "first" one.
 * - **Every** `Revoked` is followed by an `Assigned` (an empty one when nothing new comes): the
 *   assignment change is over only then.
 * - **At-least-once.** An event is acknowledged with `ack` after its handling committed; one not
 *   acknowledged comes again to the next subscription of the same name that gets its segment
 *   (after a `close` or a crash), or to this one after `redeliver`.
 * - **A failure ends it.** An error from `next` means the subscription is broken: the caller closes
 *   it and subscribes again after a backoff.
 *
 * `next`, `ack` and `redeliver` called after `close` reject with
 * `EventStoreInvalidError('the subscription is closed')`; `pause`, `resume`, `segments` and
 * `takeError` keep reading local state and never throw.
 */
export interface EventStoreSubscription {
  /**
   * The next assignment change or delivery; waits for one. A promise is hot: the store's own work
   * runs to completion once this is called, and an await that is dropped still takes the event, so
   * the core starts one read at a time and carries the pending promise across its timers and status
   * ticks, never dropping it mid-run; only the read a `stop` leaves behind is abandoned, and the
   * event it may take was not acknowledged, so it comes again. An add-on's `next` owes a live
   * subscription each event once (again only after `close` or `redeliver`) and the at-least-once
   * redelivery of the contract, not cancel-safety.
   */
  next(): Promise<SubscriptionEvent>;
  /**
   * Acknowledges the delivery at `position` of `segment` and every earlier one of that segment: a
   * later subscription of this name resumes after it. May reach the event store after the call
   * returns; `close` flushes it.
   */
  ack(segment: string, position: string): Promise<void>;
  /**
   * Hands the delivery at `position` of `segment` out again, without leaving the subscription:
   * `next` delivers it and that segment's later events again. Other segments are unaffected.
   */
  redeliver(segment: string, position: string): Promise<void>;
  /**
   * Stops delivering without losing the place: `next` gives assignment changes only, and a segment
   * assigned while paused is paused at once. Idempotent; called before the first `next`, nothing
   * is ever delivered until `resume`.
   */
  pause(): void;
  /** Delivers again from where the pause stopped. Idempotent. */
  resume(): void;
  /**
   * The segments assigned now, in `segmentOrder`, with their positions and lag as last known; never
   * a blocking call.
   */
  segments(): readonly SegmentStatus[];
  /**
   * The latest trouble the subscription recovered from by itself since the last call, as text for
   * the processor's status; undefined when there was none. Never blocking.
   */
  takeError(): string | undefined;
  /**
   * Leaves the subscription after flushing the acknowledgements: its segments go to the other
   * subscriptions of the name.
   */
  close(): Promise<void>;
}

/** One segment and one position, as a reset target addresses them. */
export interface SegmentPosition {
  readonly segment: string;
  readonly position: string;
}

/** Every segment's first position: everything the event store still has is a replay. */
export interface Earliest {
  readonly kind: 'earliest';
}

/** Every segment's head: nothing is replayed. */
export interface Latest {
  readonly kind: 'latest';
}

/**
 * The first position at or after `timestampMs` (epoch milliseconds, the event store's append time)
 * per segment, else its head.
 */
export interface Timestamp {
  readonly kind: 'timestamp';
  readonly timestampMs: number;
}

/** These segments to these positions; a segment not listed keeps its committed position. */
export interface Positions {
  readonly kind: 'positions';
  readonly positions: readonly SegmentPosition[];
}

/** Where a reset moves a subscription (`Capability.replay`). */
export type ResetTarget = Earliest | Latest | Timestamp | Positions;

/**
 * Events of `segment` of `source` at a position `start <= position < until` are a replay.
 *
 * What `EventStoreAdmin.plan` gives is one per segment the target addresses: `start` is the
 * position it moves to, `until` the subscription's committed position before (empty when it had
 * none). Only a range with `until` set and `start` before it (by `EventStore.compare`) replays
 * anything; the others are moves without a replay.
 */
export interface ReplayRange {
  readonly source: string;
  readonly segment: string;
  readonly start: string;
  readonly until: string;
}

/**
 * The reset side of one subscription (`EventStore.admin`): declared now, behaviour at level 3.
 * Every call does its event-store work off the event loop: implementations that block run it on a
 * thread.
 */
export interface EventStoreAdmin {
  /** The members reading the subscription now (the event store's ids for them); empty when none does. */
  members(): Promise<readonly string[]>;
  /**
   * Where `target` moves each segment, from the event store's current positions; nothing moves yet.
   * Sorted by segment in `segmentOrder`. A target position the segment does not have (a segment the
   * source lacks, a position past the head) is an `EventStoreInvalidError`.
   */
  plan(target: ResetTarget): Promise<readonly ReplayRange[]>;
  /**
   * Moves the committed position of each range's segment to its `start` (`until` is not read), all
   * or nothing; `EventStoreSubscribersActiveError` naming the members while an instance reads the
   * subscription.
   */
  apply(ranges: readonly ReplayRange[]): Promise<void>;
}

/** An event-store add-on: the contract its module comment describes. */
export interface EventStore {
  /**
   * The add-on's name (`kafka`, `rabbitmq-streams`, `memory` or a third party's), reported to the
   * hub as the processors' event store.
   */
  readonly name: string;
  /** What it offers beyond the required contract. */
  readonly capabilities: ReadonlySet<Capability>;
  /** Whether it declares `capability`. */
  supports(capability: Capability): boolean;
  /**
   * Appends `event` to `event.source`; returns once the event store accepted it. Two publishes of
   * one key, the second called after the first returned, are delivered in that order.
   * `EventStoreRejectedError` when the event store will never take this event (the relay gives it
   * up at once), `EventStoreFailedError` when another try may succeed.
   */
  publish(event: OutgoingEvent): Promise<void>;
  /**
   * Joins the subscription `spec` as one more instance. The returned subscription is the caller's
   * to close; an add-on whose subscribe is cancelled after it built one closes it itself.
   */
  subscribe(spec: SubscriptionSpec): Promise<EventStoreSubscription>;
  /**
   * The reset side of the subscription `spec`, for a reset run while no instance reads it;
   * `EventStoreUnsupportedError('replay')` without `Capability.replay`. Never blocking: the calls
   * of the returned admin block.
   */
  admin(spec: SubscriptionSpec): EventStoreAdmin;
  /**
   * The order of two positions `a` and `b` of one segment: negative when `a` comes first, zero when
   * they are the same, positive otherwise.
   */
  compare(a: string, b: string): number;
}

/** The base of every event-store failure. */
export abstract class EventStoreError extends SnodraError {
  protected constructor(message: string, options: { readonly code: StableCode; readonly cause?: unknown }) {
    super(message, { code: options.code, cause: options.cause });
  }
}

/**
 * The event store refused the event for good (too large, not authorized, a destination it cannot
 * have): publishing it again cannot succeed, so the outbox relay gives it up at once.
 */
export class EventStoreRejectedError extends EventStoreError {
  override readonly code = 'EVENT_STORE_REJECTED' as const;

  /** `rejected by the event store: <why>` — never retried. */
  constructor(why: string, options: { readonly cause?: unknown } = {}) {
    super(`rejected by the event store: ${why}`, { code: 'EVENT_STORE_REJECTED', cause: options.cause });
  }
}

/** The event store failed or cannot be reached; trying again may succeed. */
export class EventStoreFailedError extends EventStoreError {
  override readonly code = 'EVENT_STORE_FAILED' as const;

  /** `event store: <why>` — may succeed later. */
  constructor(why: string, options: { readonly cause?: unknown } = {}) {
    super(`event store: ${why}`, { code: 'EVENT_STORE_FAILED', cause: options.cause });
  }
}

/** A bad argument: an unknown segment, a position the segment does not have. */
export class EventStoreInvalidError extends EventStoreError {
  override readonly code = 'EVENT_STORE_INVALID' as const;

  /** `invalid: <why>` — a bad argument. */
  constructor(why: string) {
    super(`invalid: ${why}`, { code: 'EVENT_STORE_INVALID' });
  }
}

/** The store lacks the feature; a port not yet at its level reports this. */
export class EventStoreUnsupportedError extends EventStoreError {
  override readonly code = 'EVENT_STORE_UNSUPPORTED' as const;

  /** The capability or feature the store lacks. */
  readonly feature: Capability | string;

  /** `unsupported: <feature>` */
  constructor(feature: Capability | string) {
    super(`unsupported: ${feature}`, { code: 'EVENT_STORE_UNSUPPORTED' });
    this.feature = feature;
  }
}

/**
 * A reset was refused: instances still read the subscription, so its positions cannot move
 * (`CONTROL_REFUSAL_SUBSCRIBERS_ACTIVE`). The members are the event store's ids for them; close
 * them and apply again.
 */
export class EventStoreSubscribersActiveError extends EventStoreError {
  override readonly code = 'EVENT_STORE_SUBSCRIBERS_ACTIVE' as const;

  /** The instances reading the subscription, as the event store names them. */
  readonly members: readonly string[];

  /** `subscribers are active: <members>` — the refusal names them. */
  constructor(members: readonly string[]) {
    super(`subscribers are active: ${members.join(', ')}`, { code: 'EVENT_STORE_SUBSCRIBERS_ACTIVE' });
    this.members = [...members];
  }
}

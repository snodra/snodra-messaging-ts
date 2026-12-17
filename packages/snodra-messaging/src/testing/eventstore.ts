/**
 * The event-store conformance kit: the checks every event-store add-on passes, a third party's
 * included. An add-on's own test hands the kit a source it prepared, a way to make the add-on (one
 * call per service instance) and the message store's processed-events port:
 *
 * ```ts
 * import { MemoryEventStore, MemoryStore } from 'snodra-messaging';
 * import { runEventStoreConformance } from 'snodra-messaging/testing';
 *
 * const events = new MemoryEventStore();
 * await runEventStoreConformance({
 *   source: 'conformance.events',
 *   open: () => events,
 *   markers: new MemoryStore().processed,
 * });
 * ```
 *
 * - **The source** has at least two segments (the competing-instances check spreads them over two
 *   instances), and when the event store declares `native-dead-letter` its dead-letter source
 *   exists too. The kit only appends to them, and must be their only publisher while it runs.
 * - **Each `open()`** is one service instance: a store reading the same event store (an in-process
 *   store returns the same one each time).
 * - **The checks run one after the other**, each on subscription names of its own; a new name starts
 *   at the earliest position, so each check reads what the earlier ones appended and looks only at
 *   its own events (by their `id` header). Every check is public, so a failing one can be run by
 *   itself on a kit.
 * - **The kit waits at most a minute** for what the event store does in the background (an
 *   assignment, a delivery); a publish, subscribe, acknowledge, redeliver or close that does not
 *   answer fails the check naming the step.
 *
 * The ids are the specification's, one to one, in the order `checks.txt` lists them (and, for the
 * six level-3 ones, `checks-l3.txt`):
 * <https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#the-conformance-kit>.
 */

import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import {
  type Assigned,
  type Delivery,
  EVENT_HEADERS,
  type EventStore,
  type EventStoreSubscription,
  MAX_POSITION_BYTES,
  MAX_SEGMENT_BYTES,
  type OutgoingEvent,
  type ProcessedMarker,
  type Revoked,
  type SegmentStatus,
  STANDARD_EVENT_HEADERS,
  type SubscriptionEvent,
  type SubscriptionSpec,
} from '../eventstore.js';
import { durationText } from '../internal/duration.js';
import type { ProcessedEvents } from '../store.js';
import { EVENT_STORE_L3_CHECKS } from './eventstore-l3.js';

/** The longest a check waits for what the event store does in the background. */
const WAIT_MS = 60_000;

/** How long a check watches a subscription that must deliver nothing. */
const QUIET_MS = 3_000;

/** One turn of reading a subscription. */
const SLICE_MS = 100;

/** How long a check waits for the assignment change a joining instance may cause. */
const JOIN_WINDOW_MS = 6_000;

/** How long a new subscription's first assignment may take. */
const FIRST_ASSIGNMENT_WITHIN_MS = 10_000;

/** The type of the kit's events. */
const EVENT_TYPE = 'conformance.Event';

/** What every check runs on. */
export interface EventStoreKit {
  /** The prepared source (module comment). */
  readonly source: string;
  /** One service instance per call. */
  open(): EventStore;
  /** The message store's processed-events port, for the at-least-once check's markers. */
  readonly markers: ProcessedEvents;
}

/** One conformance check: its id is the specification's, and it runs alone on a kit. */
export interface EventStoreCheck {
  readonly id: string;
  run(kit: EventStoreKit): Promise<void>;
}

/**
 * Every check, in the specification's order: the nine a level-2 event store passes.
 */
export const EVENT_STORE_CHECKS: readonly EventStoreCheck[] = Object.freeze([
  { id: 'headers_round_trip', run: headersRoundTrip },
  { id: 'same_key_arrives_in_publish_order', run: sameKeyArrivesInPublishOrder },
  { id: 'every_processor_gets_every_event', run: everyProcessorGetsEveryEvent },
  { id: 'instances_share_a_processor', run: instancesShareAProcessor },
  { id: 'a_joining_instance_announces_its_first_assignment', run: aJoiningInstanceAnnouncesItsFirstAssignment },
  { id: 'an_instance_left_without_segments_closes_its_change', run: anInstanceLeftWithoutSegmentsClosesItsChange },
  { id: 'unacked_delivery_is_redelivered', run: unackedDeliveryIsRedelivered },
  { id: 'redelivered_after_commit_is_skipped', run: redeliveredAfterCommitIsSkipped },
  {
    id: 'paused_subscription_receives_nothing_and_resumes_in_place',
    run: pausedSubscriptionReceivesNothingAndResumesInPlace,
  },
]);

/**
 * Runs every check in order; the first failing one rejects naming itself and the event store, with
 * the check's own failure as the cause. `level` is 2 (the nine level-2 checks, the default) or 3
 * (those nine, then the level-3 checks the store's declared capabilities pick: one of each of the
 * replay and lag pairs, `dead_letter_source_receives` with `native-dead-letter`, and
 * `no_browser_without_capability` only for a store without `browse`).
 */
export async function runEventStoreConformance(
  kit: EventStoreKit,
  options: { readonly level?: 2 | 3 } = {},
): Promise<void> {
  const level: number = options.level ?? 2;
  if (level !== 2 && level !== 3) {
    throw new Error(`the event-store kit runs level 2 or 3, not ${level}`);
  }
  const events = kit.open();
  const name = events.name;
  const checks: readonly EventStoreCheck[] =
    level === 3 ? [...EVENT_STORE_CHECKS, ...capabilityChecks(events)] : EVENT_STORE_CHECKS;
  for (const check of checks) {
    try {
      await check.run(kit);
    } catch (error) {
      throw new Error(
        `event store conformance check \`${check.id}\` failed on event store \`${name}\`: ${reason(error)}`,
        { cause: error },
      );
    }
  }
}

/**
 * The level-3 checks a store's declared capabilities pick: exactly one of the replay and lag pairs,
 * then the dead-letter check when the store declares `native-dead-letter`, and the no-browser one
 * only when the store does not declare `browse` (a store declaring it skips the browser checks).
 */
function capabilityChecks(events: EventStore): readonly EventStoreCheck[] {
  const checks: EventStoreCheck[] = [
    levelThree(
      events.supports('replay') ? 'replay_from_earliest_redelivers_history' : 'admin_without_replay_is_unsupported',
    ),
    levelThree(events.supports('lag') ? 'lag_counts_unacked' : 'lag_unknown_without_capability'),
  ];
  if (events.supports('native-dead-letter')) {
    checks.push(levelThree('dead_letter_source_receives'));
  }
  if (!events.supports('browse')) {
    checks.push(levelThree('no_browser_without_capability'));
  }
  return checks;
}

/** The level-3 check with `id`, which `checks-l3.txt` lists. */
function levelThree(id: string): EventStoreCheck {
  const check = EVENT_STORE_L3_CHECKS.find((one) => one.id === id);
  if (check === undefined) {
    throw new Error(`the level-3 event-store checks have no \`${id}\``);
  }
  return check;
}

// ---- the checks --------------------------------------------------------------------------------

/** The seven headers, any other header, the key (or none) and the payload arrive as published. */
async function headersRoundTrip(kit: EventStoreKit): Promise<void> {
  const events = kit.open();
  const keyed = event(kit.source, fresh('key'), { 'x-conformance': 'kept as given' });
  const unkeyed = event(kit.source, undefined);
  const sent = [keyed, unkeyed];
  await publishAll(events, sent);

  const reader = await Reader.join(events, spec(kit));
  try {
    const wanted = ids(sent);
    await reader.until('both events delivered', (r) => r.hasAll(wanted));
    for (const published of sent) {
      const got = reader.firstDelivery(published.id);
      for (const name of STANDARD_EVENT_HEADERS) {
        assert.ok(name in got.headers, `${reader.name}: header ${name} delivered`);
      }
      for (const [name, value] of Object.entries(published.headers)) {
        assert.equal(got.headers[name], value, `${reader.name}: header ${name}`);
      }
      assert.equal(got.key, published.key, `${reader.name}: the key`);
      assert.deepEqual(got.payload, published.payload, `${reader.name}: the payload`);
      assert.ok(got.timestampMs > 0, `${reader.name}: an append time: ${got.timestampMs}`);
    }
  } finally {
    await reader.close();
  }
}

/**
 * Events of one key arrive in publish order, all from one segment, each once; the positions of a
 * segment's deliveries increase by `EventStore.compare`.
 */
async function sameKeyArrivesInPublishOrder(kit: EventStoreKit): Promise<void> {
  const events = kit.open();
  const keys = [fresh('key'), fresh('key'), fresh('key'), fresh('key')];
  const sent: OutgoingEvent[] = [];
  for (let round = 0; round < 10; round += 1) {
    for (const key of keys) {
      sent.push(event(kit.source, key));
    }
  }
  await publishAll(events, sent);

  const reader = await Reader.join(events, spec(kit));
  try {
    const wanted = ids(sent);
    await reader.until('every event delivered', (r) => r.hasAll(wanted));
    const got = reader.mine(wanted);
    assert.equal(got.length, sent.length, 'each event once');
    for (const key of keys) {
      const published = sent.filter((outgoing) => outgoing.key === key).map((outgoing) => outgoing.id);
      const delivered = got.filter((delivery) => delivery.key === key);
      assert.deepEqual(delivered.map(idOf), published, `key ${key}: publish order`);
      const segments = new Set(delivered.map((delivery) => delivery.segment));
      assert.equal(segments.size, 1, `key ${key}: one segment, got ${[...segments].sort().join(', ')}`);
    }
    const last = new Map<string, string>();
    for (const delivery of got) {
      const before = last.get(delivery.segment);
      if (before !== undefined) {
        assert.ok(
          events.compare(before, delivery.position) < 0,
          `segment ${delivery.segment}: ${before} before ${delivery.position}`,
        );
      }
      last.set(delivery.segment, delivery.position);
    }
  } finally {
    await reader.close();
  }
}

/** Two subscription names (two processors) each receive every event. */
async function everyProcessorGetsEveryEvent(kit: EventStoreKit): Promise<void> {
  const events = kit.open();
  const sent = Array.from({ length: 10 }, () => event(kit.source, fresh('key')));
  await publishAll(events, sent);

  const a = await Reader.join(events, spec(kit));
  try {
    const b = await Reader.join(events, spec(kit));
    try {
      const wanted = ids(sent);
      await bothUntil(
        a,
        b,
        'both processors get every event',
        (left, right) => left.hasAll(wanted) && right.hasAll(wanted),
      );
    } finally {
      await b.close();
    }
  } finally {
    await a.close();
  }
}

/**
 * Two instances of one subscription split its segments (adding the second spreads them, every
 * revocation closed by an assignment, possibly empty) and share its events: each event goes to one
 * of them, and both get some.
 */
async function instancesShareAProcessor(kit: EventStoreKit): Promise<void> {
  const first = kit.open();
  const second = kit.open();
  const shared = spec(kit);
  const a = await Reader.join(first, shared);
  try {
    await a.until('the first instance holds segments', (r) => r.assigned.size > 0);
    const b = await Reader.join(second, shared);
    try {
      await bothUntil(
        a,
        b,
        'both instances hold segments, none held by both, every revocation closed by an assignment',
        (left, right) =>
          left.assigned.size > 0 &&
          right.assigned.size > 0 &&
          disjoint(left.assigned, right.assigned) &&
          !left.changing &&
          !right.changing,
      );
      const sent = Array.from({ length: 40 }, () => event(kit.source, fresh('key')));
      await publishAll(first, sent);
      const wanted = ids(sent);
      await bothUntil(a, b, 'every event delivered', (left, right) =>
        wanted.every((id) => left.has(id) || right.has(id)),
      );
      const toA = new Set(a.mine(wanted).map(idOf));
      const toB = new Set(b.mine(wanted).map(idOf));
      assert.ok(toA.size > 0, `the first instance gets events: ${toB.size} went to the second`);
      assert.ok(toB.size > 0, `the second instance gets events: ${toA.size} went to the first`);
      const twice = [...toA].filter((id) => toB.has(id));
      assert.deepEqual(twice, [], `delivered to both instances: ${JSON.stringify(twice)}`);
    } finally {
      await b.close();
    }
  } finally {
    await a.close();
  }
}

/**
 * Instances join one subscription one at a time, one more than its segments, each reading the whole
 * time: every newcomer's first event is an assignment (an empty one when it holds nothing, as the
 * last one may), within 10 s of joining.
 */
async function aJoiningInstanceAnnouncesItsFirstAssignment(kit: EventStoreKit): Promise<void> {
  const shared = spec(kit);
  const readers: Reader[] = [];
  try {
    readers.push(await Reader.join(kit.open(), shared));
    const first = element(readers, 0);
    await first.until('the first instance holds segments', (r) => r.assigned.size > 0);
    await first.pump(QUIET_MS);
    const segments = first.assigned.size;
    while (readers.length <= segments) {
      readers.push(await Reader.join(kit.open(), shared));
      const newcomer = element(readers, readers.length - 1);
      const deadline = performance.now() + FIRST_ASSIGNMENT_WITHIN_MS;
      while (newcomer.first === undefined) {
        assert.ok(
          performance.now() < deadline,
          `instance ${readers.length} of ${segments + 1} (assigned ${assignments(readers)}): its first ` +
            `assignment, possibly empty, within ${durationText(FIRST_ASSIGNMENT_WITHIN_MS)} of joining`,
        );
        await Promise.all(readers.map((reader) => reader.pump(SLICE_MS)));
      }
      assert.equal(
        newcomer.first,
        'assigned',
        `instance ${readers.length}: the first event of a new subscription is an assignment`,
      );
    }
  } finally {
    await closeAll(readers);
  }
}

/**
 * More instances than segments: instances join one at a time; after each join the segments are
 * spread (none held twice, every one held, and once there are two instances or more no former
 * holder keeps every segment) and every instance's last assignment change is closed (a revocation
 * followed by an assignment, an empty one for an instance left without segments). How the segments
 * spread beyond that is the event store's. The instances join until one that held segments holds
 * none (or there are twice as many instances as segments, two more); a run that reaches that cap
 * without such an instance says so on stderr, the check then proved less.
 */
async function anInstanceLeftWithoutSegmentsClosesItsChange(kit: EventStoreKit): Promise<void> {
  const shared = spec(kit);
  const readers: Reader[] = [];
  try {
    readers.push(await Reader.join(kit.open(), shared));
    const first = element(readers, 0);
    await first.until('the first instance holds segments', (r) => r.assigned.size > 0);
    // Alone, it holds every segment (in time: an assignment may come in parts).
    await first.pump(QUIET_MS);
    const every = new Set(first.assigned);

    const settled = (current: readonly Reader[], former: readonly number[]): boolean => {
      const held = current.flatMap((reader) => [...reader.assigned]);
      const unique = new Set(held);
      return (
        held.length === unique.size &&
        unique.size === every.size &&
        (current.length < 2 || former.every((index) => (current[index]?.assigned.size ?? 0) < every.size)) &&
        current.every((reader) => !reader.changing)
      );
    };

    const cap = 2 * every.size + 2;
    let emptied = false;
    while (!emptied && readers.length < cap) {
      const former = readers.flatMap((reader, index) => (reader.assigned.size > 0 ? [index] : []));
      const revokedBefore = readers.reduce((sum, reader) => sum + reader.revoked, 0);
      readers.push(await Reader.join(kit.open(), shared));
      const newcomer = element(readers, readers.length - 1);
      const deadline = performance.now() + JOIN_WINDOW_MS;
      while (
        readers.reduce((sum, reader) => sum + reader.revoked, 0) === revokedBefore &&
        performance.now() < deadline
      ) {
        const taken = (await Promise.all(readers.map((reader) => reader.pump(SLICE_MS)))).reduce(
          (sum, count) => sum + count,
          0,
        );
        if (taken === 0 && newcomer.changes > 0) {
          break;
        }
      }
      await allUntil(readers, 'the segments spread, every revocation closed by an assignment', (current) =>
        settled(current, former),
      );
      emptied = readers.some((reader) => reader.assigned.size === 0 && reader.revoked > 0);
    }
    if (!emptied) {
      process.stderr.write(
        'event store conformance check `an_instance_left_without_segments_closes_its_change`: ' +
          `${cap} instances and none that held segments was left without any (assigned ` +
          `${assignments(readers)}): the empty assignment that closes such a change was not seen\n`,
      );
    }
    assert.ok(
      readers.some((reader) => reader.assigned.size === 0),
      'more instances than segments leave one without segments',
    );
  } finally {
    await closeAll(readers);
  }
}

/**
 * What a subscription did not acknowledge comes again: to the next subscription of the name after a
 * close, and on a live one after `redeliver`; what it acknowledged does not.
 */
async function unackedDeliveryIsRedelivered(kit: EventStoreKit): Promise<void> {
  const events = kit.open();
  const shared = spec(kit);
  const key = fresh('key');
  const sent = [event(kit.source, key), event(kit.source, key), event(kit.source, key)];
  const wanted = ids(sent);
  const unacked = wanted.slice(1);
  await publishAll(events, sent);

  const first = await Reader.join(events, shared, { hold: unacked });
  try {
    await first.until('the three events delivered', (r) => r.hasAll(wanted));
  } finally {
    await first.close();
  }

  const second = await Reader.join(kit.open(), shared, { hold: unacked });
  try {
    await second.until('the unacknowledged events again', (r) => r.hasAll(unacked));
    assert.deepEqual(
      second.idsInOrder(wanted),
      unacked,
      'after a close: the unacknowledged ones, in order, not the acknowledged one',
    );
    const again = second.firstDelivery(element(unacked, 0));
    await second.redeliver(again);
    await second.until('the unacknowledged events once more', (r) => r.mine(unacked).length === 4);
    assert.deepEqual(
      second.idsInOrder(wanted),
      [...unacked, ...unacked],
      'after redeliver: from the redelivered one on, in order',
    );
    await second.ack(second.firstDelivery(element(unacked, 1)));
  } finally {
    await second.close();
  }
}

/**
 * A crash after the handler's transaction committed and before the acknowledgement: the event comes
 * again, its processed-event marker (recorded as if in that transaction, its id built from the
 * delivered `id` header as the core builds it) makes it a duplicate, and once acknowledged it does
 * not come again.
 */
async function redeliveredAfterCommitIsSkipped(kit: EventStoreKit): Promise<void> {
  const events = kit.open();
  const shared = spec(kit);
  const key = fresh('key');
  const handled = event(kit.source, key);
  await publishAll(events, [handled]);
  const only = [handled.id];
  const processed = kit.markers;

  const marker = (delivery: Delivery): ProcessedMarker => ({
    id: `processor:${shared.name}:${idOf(delivery)}`,
    type: EVENT_TYPE,
    processedAtMs: Date.now(),
    processor: shared.name,
  });

  const first = await Reader.join(events, shared, { hold: only });
  try {
    await first.until('the event delivered', (r) => r.hasAll(only));
    assert.equal(
      await bounded('record the first marker', processed.record(marker(first.firstDelivery(handled.id)))),
      true,
      'the first handling records its marker',
    );
  } finally {
    await first.close(); // the crash: committed, never acknowledged
  }

  const second = await Reader.join(kit.open(), shared, { hold: only });
  try {
    await second.until('the event again after the crash', (r) => r.hasAll(only));
    const again = second.firstDelivery(handled.id);
    assert.equal(
      await bounded('record the marker again', processed.record(marker(again))),
      false,
      'the redelivered event is a duplicate',
    );
    await second.ack(again);
  } finally {
    await second.close();
  }

  const fence = event(kit.source, key);
  await publishAll(events, [fence]);
  const third = await Reader.join(kit.open(), shared);
  try {
    await third.until('the next event of the key', (r) => r.has(fence.id));
    assert.equal(third.has(handled.id), false, 'the skipped event, acknowledged, does not come again');
  } finally {
    await third.close();
  }
}

/**
 * A paused subscription delivers nothing (paused before its first `next` too) while its assignment
 * goes on; resumed, it delivers from where it stopped, each event once, in order.
 */
async function pausedSubscriptionReceivesNothingAndResumesInPlace(kit: EventStoreKit): Promise<void> {
  const events = kit.open();
  const key = fresh('key');
  const before = [event(kit.source, key), event(kit.source, key), event(kit.source, key)];
  const during = [
    event(kit.source, key),
    event(kit.source, key),
    event(kit.source, key),
    event(kit.source, key),
    event(kit.source, key),
  ];
  const beforeIds = ids(before);
  const duringIds = ids(during);
  await publishAll(events, before);

  const reader = await Reader.join(events, spec(kit));
  try {
    reader.pause();
    await reader.pump(QUIET_MS);
    assert.equal(reader.seen.length, 0, `paused from the start: nothing delivered, got ${reader.seen.length}`);
    reader.resume();
    await reader.until('the events before the pause', (r) => r.hasAll(beforeIds));

    reader.pause();
    const delivered = reader.seen.length;
    await publishAll(events, during);
    await reader.pump(QUIET_MS);
    assert.equal(reader.seen.length, delivered, 'nothing delivered while paused');
    reader.resume();
    await reader.until('the events published while paused', (r) => r.hasAll(duringIds));
    const every = [...beforeIds, ...duringIds];
    assert.deepEqual(reader.idsInOrder(every), every, 'each once, in order');
  } finally {
    await reader.close();
  }
}

// ---- one subscription and what it gave ---------------------------------------------------------

/** One subscription and what it gave: its assignment and its deliveries, in order. */
export class Reader {
  readonly name: string;
  /** The segments this subscription holds. */
  readonly assigned = new Set<string>();
  /** Every delivery it gave, in order. */
  readonly seen: Delivery[] = [];
  /** The ids not acknowledged as they come. */
  readonly held = new Set<string>();
  /** The `Revoked` changes seen. */
  revoked = 0;
  /** The assignment changes seen (`assigned` and `revoked`). */
  changes = 0;
  /** The kind of the first event the subscription gave. */
  first: SubscriptionEvent['kind'] | undefined;
  /** A `Revoked` came and no `Assigned` after it yet. */
  changing = false;
  #inner: EventStoreSubscription | undefined;
  #holdEverything = false;
  /**
   * The read started and not yet answered. A slice that ends before the answer keeps it for the next
   * slice: dropping the await does not cancel a store's `next`, which would still take the event.
   */
  #pending: Promise<SubscriptionEvent> | undefined;

  private constructor(name: string, subscription: EventStoreSubscription) {
    this.name = name;
    this.#inner = subscription;
  }

  /** Subscribes `spec`; nothing is read until `pump`. */
  static async join(
    events: EventStore,
    subscription: SubscriptionSpec,
    options: { readonly hold?: Iterable<string>; readonly holdEverything?: boolean } = {},
  ): Promise<Reader> {
    const inner = await bounded(`subscribe ${subscription.name}`, events.subscribe(subscription));
    const reader = new Reader(subscription.name, inner);
    for (const id of options.hold ?? []) {
      reader.held.add(id);
    }
    reader.#holdEverything = options.holdEverything ?? false;
    return reader;
  }

  /** Takes what the subscription gives for `windowMs`; how many events it gave. */
  async pump(windowMs: number): Promise<number> {
    const deadline = performance.now() + windowMs;
    let taken = 0;
    for (;;) {
      const left = deadline - performance.now();
      if (left <= 0) {
        return taken;
      }
      let event: SubscriptionEvent | 'ended';
      try {
        event = await slice(this.#read(), left);
      } catch (error) {
        this.#pending = undefined;
        throw new Error(`${this.name}: next: ${reason(error)}`, { cause: error });
      }
      if (event === 'ended') {
        return taken;
      }
      this.#pending = undefined;
      taken += 1;
      await this.#take(event);
    }
  }

  /** Reads until `done`, at most a minute. */
  async until(what: string, done: (reader: Reader) => boolean): Promise<void> {
    const deadline = performance.now() + WAIT_MS;
    while (!done(this)) {
      assert.ok(
        performance.now() < deadline,
        `${this.name}: ${what} within ${durationText(WAIT_MS)} (assigned ${assignments([this])}, ` +
          `${this.seen.length} deliveries)`,
      );
      await this.pump(SLICE_MS);
    }
  }

  /** Stops delivering; the assignment goes on. */
  pause(): void {
    this.#subscription().pause();
  }

  /** Delivers again from where the pause stopped. */
  resume(): void {
    this.#subscription().resume();
  }

  /** Acknowledges `delivery` and every earlier one of its segment. */
  async ack(delivery: Delivery): Promise<void> {
    await bounded(
      `${this.name}: ack ${delivery.segment} ${delivery.position}`,
      this.#subscription().ack(delivery.segment, delivery.position),
    );
  }

  /** Hands `delivery` and its segment's later events out again. */
  async redeliver(delivery: Delivery): Promise<void> {
    await bounded(
      `${this.name}: redeliver ${delivery.segment} ${delivery.position}`,
      this.#subscription().redeliver(delivery.segment, delivery.position),
    );
  }

  /** Stops acknowledging the events of `ids` when they come. */
  hold(ids: Iterable<string>): void {
    for (const id of ids) {
      this.held.add(id);
    }
  }

  /** The segments assigned now, with what the subscription reports of each. */
  segments(): readonly SegmentStatus[] {
    return this.#subscription().segments();
  }

  /** Whether the event `id` was delivered. */
  has(id: string): boolean {
    return this.seen.some((delivery) => idOf(delivery) === id);
  }

  /** Whether every event of `wanted` was delivered. */
  hasAll(wanted: readonly string[]): boolean {
    return wanted.every((id) => this.has(id));
  }

  /** The deliveries of the events of `wanted`, in delivery order. */
  mine(wanted: readonly string[]): Delivery[] {
    return this.seen.filter((delivery) => wanted.includes(idOf(delivery)));
  }

  /** The ids of the deliveries of `wanted`, in delivery order. */
  idsInOrder(wanted: readonly string[]): string[] {
    return this.mine(wanted).map(idOf);
  }

  /** The first delivery of the event `id`. */
  firstDelivery(id: string): Delivery {
    for (const delivery of this.seen) {
      if (idOf(delivery) === id) {
        return delivery;
      }
    }
    throw new Error(`${this.name}: ${id} delivered`);
  }

  /** Closes the subscription; a second call does nothing. */
  async close(): Promise<void> {
    const inner = this.#inner;
    if (inner === undefined) {
      return;
    }
    this.#inner = undefined;
    this.#pending = undefined;
    await bounded(`close ${this.name}`, inner.close());
  }

  /** The subscription's next event: one read, carried until it answers. */
  #read(): Promise<SubscriptionEvent> {
    let pending = this.#pending;
    if (pending === undefined) {
      pending = this.#subscription().next();
      // The read may fail while no slice waits for it; a slice that does gets the failure again.
      pending.catch(() => undefined);
      this.#pending = pending;
    }
    return pending;
  }

  #subscription(): EventStoreSubscription {
    const inner = this.#inner;
    if (inner === undefined) {
      throw new Error(`${this.name}: closed`);
    }
    return inner;
  }

  async #take(event: SubscriptionEvent): Promise<void> {
    this.first ??= event.kind;
    if (event.kind === 'assigned') {
      this.#takeAssigned(event);
      return;
    }
    if (event.kind === 'revoked') {
      this.#takeRevoked(event);
      return;
    }
    assert.ok(
      this.assigned.has(event.segment),
      `${this.name}: a delivery of segment ${event.segment} it does not hold (${[...this.assigned].sort().join(', ')})`,
    );
    assert.ok(event.position.length > 0, `${this.name}: an empty position`);
    assert.ok(
      Buffer.byteLength(event.position) <= MAX_POSITION_BYTES,
      `${this.name}: a position of 1 to ${MAX_POSITION_BYTES} bytes: ${JSON.stringify(event.position)}`,
    );
    if (!this.#holdEverything && !this.held.has(idOf(event))) {
      await this.ack(event);
    }
    this.seen.push(event);
  }

  #takeAssigned(event: Assigned): void {
    this.changes += 1;
    this.changing = false;
    for (const segment of event.segments) {
      assert.ok(segment.length > 0, `${this.name}: an empty segment name`);
      assert.ok(
        Buffer.byteLength(segment) <= MAX_SEGMENT_BYTES,
        `${this.name}: a segment name of 1 to ${MAX_SEGMENT_BYTES} bytes: ${JSON.stringify(segment)}`,
      );
      this.assigned.add(segment);
    }
  }

  #takeRevoked(event: Revoked): void {
    this.changes += 1;
    this.revoked += 1;
    this.changing = true;
    for (const segment of event.segments) {
      this.assigned.delete(segment);
    }
  }
}

/** Reads all of `readers` until `done`, at most a minute. */
async function allUntil(
  readers: readonly Reader[],
  what: string,
  done: (readers: readonly Reader[]) => boolean,
): Promise<void> {
  const deadline = performance.now() + WAIT_MS;
  while (!done(readers)) {
    assert.ok(
      performance.now() < deadline,
      `${what} within ${durationText(WAIT_MS)} (assigned ${assignments(readers)}, ` +
        `revocations ${JSON.stringify(readers.map((reader) => reader.revoked))})`,
    );
    await Promise.all(readers.map((reader) => reader.pump(SLICE_MS)));
  }
}

/** Reads both until `done`, at most a minute. */
async function bothUntil(a: Reader, b: Reader, what: string, done: (a: Reader, b: Reader) => boolean): Promise<void> {
  const deadline = performance.now() + WAIT_MS;
  while (!done(a, b)) {
    assert.ok(
      performance.now() < deadline,
      `${what} within ${durationText(WAIT_MS)} (assigned ${assignments([a])} and ${assignments([b])}, ` +
        `${a.seen.length} and ${b.seen.length} deliveries)`,
    );
    await Promise.all([a.pump(SLICE_MS), b.pump(SLICE_MS)]);
  }
}

// ---- the kit's own material --------------------------------------------------------------------

/** `call`'s outcome, or `'ended'` when the slice ends first (the call is left running). */
async function slice<Result>(call: Promise<Result>, ms: number): Promise<Result | 'ended'> {
  let timer: NodeJS.Timeout | undefined;
  const ended = new Promise<'ended'>((resolve) => {
    timer = setTimeout(() => resolve('ended'), ms);
  });
  try {
    return await Promise.race([call, ended]);
  } finally {
    clearTimeout(timer);
  }
}

/** `call`'s outcome, or a failure naming `step` when it does not answer within a minute. */
export function bounded<Result>(step: string, call: Promise<Result>): Promise<Result> {
  return new Promise<Result>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${step}: no answer within ${durationText(WAIT_MS)}`)), WAIT_MS);
    call.then(
      (result) => {
        clearTimeout(timer);
        resolve(result);
      },
      (error: unknown) => {
        clearTimeout(timer);
        reject(new Error(`${step}: ${reason(error)}`, { cause: error }));
      },
    );
  });
}

/**
 * An event of the kit to `source`: the seven standard headers, a fresh id, a JSON object payload.
 * Exported for the level-3 checks, which publish to the dead-letter source too.
 */
export function event(
  source: string,
  key: string | undefined,
  extra?: Readonly<Record<string, string>>,
): OutgoingEvent {
  const id = randomUUID();
  const headers: Record<string, string> = {
    [EVENT_HEADERS.type]: EVENT_TYPE,
    [EVENT_HEADERS.id]: id,
    [EVENT_HEADERS.correlationId]: fresh('correlation'),
    [EVENT_HEADERS.timestamp]: new Date().toISOString(),
    [EVENT_HEADERS.source]: 'conformance',
    [EVENT_HEADERS.userId]: 'conformance-user',
    [EVENT_HEADERS.traceparent]: `00-${hex()}-${hex().slice(0, 16)}-01`,
  };
  return {
    source,
    id,
    type: EVENT_TYPE,
    key,
    headers: extra === undefined ? headers : { ...headers, ...extra },
    payload: new TextEncoder().encode(JSON.stringify({ id, amount: 42 })),
  };
}

/** Publishes `sent` in order. */
export async function publishAll(events: EventStore, sent: readonly OutgoingEvent[]): Promise<void> {
  for (const outgoing of sent) {
    await bounded(`publish ${outgoing.id}`, events.publish(outgoing));
  }
}

/** A subscription name nothing has used, on the kit's source. */
export function spec(kit: EventStoreKit): SubscriptionSpec {
  return { name: `conformance.${hex()}`, source: kit.source };
}

/** A fresh name: `<what>-<random hex>`. */
export function fresh(what: string): string {
  return `${what}-${hex()}`;
}

/** The ids of `sent`. */
function ids(sent: readonly OutgoingEvent[]): string[] {
  return sent.map((outgoing) => outgoing.id);
}

/** The `id` header of a delivery. */
function idOf(delivery: Delivery): string {
  return delivery.headers[EVENT_HEADERS.id] ?? '';
}

/** 32 random lowercase hex digits. */
function hex(): string {
  return randomUUID().replaceAll('-', '');
}

/** The element at `index`, which the kit put there. */
function element<Value>(list: readonly Value[], index: number): Value {
  const value = list[index];
  if (value === undefined) {
    throw new Error(`the kit's list has no element ${index}`);
  }
  return value;
}

/** Whether `a` and `b` share no element. */
function disjoint(a: ReadonlySet<string>, b: ReadonlySet<string>): boolean {
  for (const value of a) {
    if (b.has(value)) {
      return false;
    }
  }
  return true;
}

/** The readers' assignments, sorted, as a message reads them. */
function assignments(readers: readonly Reader[]): string {
  return JSON.stringify(readers.map((reader) => [...reader.assigned].sort()));
}

/** Closes every reader, the first failure winning. */
async function closeAll(readers: readonly Reader[]): Promise<void> {
  for (const reader of readers) {
    await reader.close();
  }
}

/** An error's message, or the value itself as text. */
export function reason(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

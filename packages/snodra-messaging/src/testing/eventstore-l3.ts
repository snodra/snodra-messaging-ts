/**
 * The event-store conformance kit's level-3 checks: the six every level-3 event-store add-on
 * passes, a third party's included, one form of each capability pair. They run after the nine of
 * `eventstore.ts` and use the same `EventStoreCheck`, the same `Reader` and the same failure
 * naming:
 *
 * ```ts
 * import { MemoryEventStore, MemoryStore } from 'snodra-messaging';
 * import { runEventStoreConformance } from 'snodra-messaging/testing';
 *
 * const events = new MemoryEventStore();
 * await runEventStoreConformance(
 *   { source: 'conformance.events', open: () => events, markers: new MemoryStore().processed },
 *   { level: 3 },
 * );
 * ```
 *
 * - **One form of each pair.** The runner picks `replay_from_earliest_redelivers_history` when the
 *   store declares `replay` and `admin_without_replay_is_unsupported` when it does not, the same
 *   for `lag_counts_unacked` and `lag_unknown_without_capability`; `dead_letter_source_receives`
 *   runs only with `native-dead-letter`, and `no_browser_without_capability` always. The array
 *   below lists all six, in the Rust kit's order, as `checks-l3.txt` does.
 * - **The reset.** `apply` moves nothing while an instance reads the subscription
 *   (`EventStoreSubscribersActiveError`, naming the members); with none, a reset to `earliest`
 *   replays what the subscription acknowledged, and each target's plan moves the segments as
 *   `EventStoreAdmin.plan` documents.
 * - **No event browser.** This kit has no browser at any level: a store that declares `browse`
 *   makes `no_browser_without_capability` say so on stderr (Go's kit skips it) rather than pass
 *   silently.
 *
 * The kit uses only `node:assert/strict`, `node:crypto` and the package's public modules: it
 * imports no store client, so a third-party store runs it as is.
 *
 * See <https://snodora.damoreira.com/docs/library-authors/event-store-add-ons/#the-conformance-kit>.
 */

import assert from 'node:assert/strict';
import { durationText } from '../internal/duration.js';
import {
  deadLetterSource,
  type EventStore,
  type EventStoreAdmin,
  EventStoreInvalidError,
  EventStoreSubscribersActiveError,
  EventStoreUnsupportedError,
  type OutgoingEvent,
  type ReplayRange,
  type ResetTarget,
  type SegmentPosition,
  type SubscriptionSpec,
  segmentOrder,
} from '../eventstore.js';
import {
  type EventStoreCheck,
  type EventStoreKit,
  event,
  fresh,
  publishAll,
  Reader,
  reason,
  spec,
} from './eventstore.js';

/** The longest a check waits for what the event store does in the background (the kit's). */
const WAIT_MS = 60_000;

/** One turn of reading a subscription (the kit's). */
const SLICE_MS = 100;

/** How long a check watches a subscription that must deliver nothing (the kit's). */
const QUIET_MS = 3_000;

/**
 * Every level-3 check, in the specification's order: the six an event-store add-on's level 3
 * needs, of which a run picks one form of each pair.
 */
export const EVENT_STORE_L3_CHECKS: readonly EventStoreCheck[] = Object.freeze([
  { id: 'replay_from_earliest_redelivers_history', run: replayFromEarliestRedeliversHistory },
  { id: 'admin_without_replay_is_unsupported', run: adminWithoutReplayIsUnsupported },
  { id: 'lag_counts_unacked', run: lagCountsUnacked },
  { id: 'lag_unknown_without_capability', run: lagUnknownWithoutCapability },
  { id: 'dead_letter_source_receives', run: deadLetterSourceReceives },
  { id: 'no_browser_without_capability', run: noBrowserWithoutCapability },
]);

// ---- the checks --------------------------------------------------------------------------------

/**
 * `replay`: while an instance reads the subscription its positions do not move; with none, a reset
 * to `earliest` replays what it had acknowledged, and the plan of each target moves the segments
 * as documented.
 */
async function replayFromEarliestRedeliversHistory(kit: EventStoreKit): Promise<void> {
  const events = kit.open();
  const subscription = spec(kit);
  const sent: OutgoingEvent[] = Array.from({ length: 3 }, () => event(kit.source, fresh('key')));
  const all = sent.map((outgoing) => outgoing.id);
  await publishAll(events, sent);

  const first = await Reader.join(events, subscription);
  try {
    await first.until('the events delivered', (reader) => reader.hasAll(all));
    const delivered = first.mine(all);
    assert.equal(delivered.length, sent.length, `every event delivered once: ${delivered.length}`);
    const admin = adminOf(events, subscription);
    await membersUntil(admin, 1, first);

    // While the reader reads, the positions do not move: the apply is refused, naming it.
    const whileActive = await planOf(admin, { kind: 'earliest' });
    let refused: unknown;
    try {
      await answered('apply', () => admin.apply(whileActive));
    } catch (error) {
      refused = error;
    }
    assert.ok(
      refused instanceof EventStoreSubscribersActiveError,
      `no move while an instance reads: ${shown(refused)}`,
    );
    assert.ok(refused.members.length > 0, `the refusal names the members: ${JSON.stringify(refused.members)}`);

    await first.close();
    await membersUntil(admin, 0);

    // The plan after the reader left sees the positions it committed; the one taken while it read
    // may predate the acknowledgements.
    const earliest = await planOf(admin, { kind: 'earliest' });
    for (const delivery of delivered) {
      assert.ok(
        earliest.some(
          (replay) =>
            replay.source === kit.source &&
            replay.segment === delivery.segment &&
            inRange(events, replay, delivery.position),
        ),
        `earliest replays ${delivery.position} of segment ${delivery.segment}: ${shown(earliest)}`,
      );
    }

    const latest = await planOf(admin, { kind: 'latest' });
    for (const delivery of delivered) {
      assert.ok(
        latest.some((replay) => replay.segment === delivery.segment),
        `latest moves segment ${delivery.segment}: ${shown(latest)}`,
      );
    }
    for (const replay of latest) {
      assert.ok(
        replay.until === '' || events.compare(replay.start, replay.until) >= 0,
        `latest replays nothing: ${shown(latest)}`,
      );
    }

    const oldest = element(delivered, 0);
    const at = await planOf(admin, { kind: 'timestamp', timestampMs: oldest.timestampMs });
    assert.ok(
      at.some((replay) => replay.segment === oldest.segment && events.compare(oldest.position, replay.start) >= 0),
      `a time moves to the first position at or after it: ${shown(at)}`,
    );

    const newest = Math.max(...delivered.map((delivery) => delivery.timestampMs));
    const past = await planOf(admin, { kind: 'timestamp', timestampMs: newest + 1 });
    for (const delivery of delivered) {
      assert.ok(
        past.some(
          (replay) => replay.segment === delivery.segment && events.compare(delivery.position, replay.start) < 0,
        ),
        `a time after every event of segment ${delivery.segment} moves past ${delivery.position}: ${shown(past)}`,
      );
    }

    const listed: SegmentPosition = { segment: oldest.segment, position: oldest.position };
    const positions = await planOf(admin, { kind: 'positions', positions: [listed] });
    assert.equal(positions.length, 1, `positions move the listed segments only: ${shown(positions)}`);
    const only = element(positions, 0);
    assert.equal(only.segment, oldest.segment, 'positions move the listed segment');
    assert.equal(only.start, oldest.position, 'positions move to the listed position');

    // A segment the source lacks, and a position the segment does not have (far past any head of a
    // store with decimal positions, not a position at all for the others).
    for (const target of [
      { kind: 'positions', positions: [{ segment: 'conformance-no-such-segment', position: oldest.position }] },
      { kind: 'positions', positions: [{ segment: oldest.segment, position: '9223372036854775807' }] },
    ] satisfies readonly ResetTarget[]) {
      let failure: unknown;
      try {
        await answered(`plan ${target.kind}`, () => admin.plan(target));
      } catch (error) {
        failure = error;
      }
      assert.ok(failure instanceof EventStoreInvalidError, `${shown(target)} is invalid: ${shown(failure)}`);
    }

    await answered('apply earliest', () => admin.apply(earliest));
  } finally {
    await first.close();
  }

  const restarted = kit.open(); // a new instance starts at the reset positions
  const second = await Reader.join(restarted, subscription);
  try {
    await second.until('the acknowledged events replayed', (reader) => reader.hasAll(all));
  } finally {
    await second.close();
  }
}

/** Without `replay`: the reset side of a subscription is refused as unsupported. */
async function adminWithoutReplayIsUnsupported(kit: EventStoreKit): Promise<void> {
  const events = kit.open();
  const subscription = spec(kit);
  let failure: unknown;
  try {
    events.admin(subscription);
  } catch (error) {
    failure = error;
  }
  assert.ok(
    failure instanceof EventStoreUnsupportedError,
    `admin without replay: ${shown(failure)}, want an EventStoreUnsupportedError`,
  );
  assert.equal(
    failure.feature,
    'replay',
    `admin without replay: the store named ${shown(failure.feature)}, want replay`,
  );
}

/**
 * `lag`: each segment's lag counts what the subscription has not acknowledged. Passes on an empty
 * source because it first gives every assigned segment an acknowledged event.
 */
async function lagCountsUnacked(kit: EventStoreKit): Promise<void> {
  const events = kit.open();
  const reader = await Reader.join(events, spec(kit));
  try {
    await reader.until('segments assigned', (current) => current.assigned.size > 0);

    // An acknowledged event on every assigned segment, so each lag counts from a committed position
    // even on a source that was empty.
    const primed = new Set<string>();
    const priming = performance.now() + WAIT_MS;
    while (!subset(primed, reader.assigned)) {
      assert.ok(
        performance.now() < priming,
        `an acknowledged event on every segment within ${durationText(WAIT_MS)} (primed ` +
          `${[...primed].sort(segmentOrder).join(', ')} of ${[...reader.assigned].sort(segmentOrder).join(', ')})`,
      );
      const prime = event(kit.source, fresh('key'));
      await publishAll(events, [prime]);
      await reader.until('the priming event delivered', (current) => current.has(prime.id));
      primed.add(reader.firstDelivery(prime.id).segment);
    }

    const draining = performance.now() + WAIT_MS;
    for (;;) {
      await reader.until(
        'everything acknowledged, lag 0',
        (current) => knownLag(current, [...current.assigned].sort(segmentOrder)) === 0,
      );
      const count = reader.seen.length;
      await reader.pump(QUIET_MS);
      if (reader.seen.length === count && knownLag(reader, [...reader.assigned].sort(segmentOrder)) === 0) {
        break;
      }
      assert.ok(performance.now() < draining, `the source drained within ${durationText(WAIT_MS)}`);
    }
    const listed = reader.segments().map((status) => status.segment);
    assert.deepEqual(
      listed,
      [...listed].sort(segmentOrder),
      `segments() lists them in segment order: ${listed.join(', ')}`,
    );
    assert.deepEqual(
      [...listed].sort(segmentOrder),
      [...reader.assigned].sort(segmentOrder),
      `segments() lists the assignment: ${listed.join(', ')}`,
    );

    const sent = Array.from({ length: 5 }, () => event(kit.source, fresh('key')));
    const all = sent.map((outgoing) => outgoing.id);
    reader.hold(all);
    await publishAll(events, sent);
    await reader.until('the held events delivered', (current) => current.hasAll(all));
    const held = [...new Set(reader.mine(all).map((delivery) => delivery.segment))].sort(segmentOrder);
    await reader.until('the lag counts the five unacknowledged events', (current) => knownLag(current, held) === 5);
    for (const delivery of [...reader.mine(all)]) {
      await reader.ack(delivery);
    }
    await reader.until('the lag back to 0 once acknowledged', (current) => knownLag(current, held) === 0);
  } finally {
    await reader.close();
  }
}

/** Without `lag`: no segment reports a lag. */
async function lagUnknownWithoutCapability(kit: EventStoreKit): Promise<void> {
  const events = kit.open();
  const sent = event(kit.source, fresh('key'));
  await publishAll(events, [sent]);
  const reader = await Reader.join(events, spec(kit));
  try {
    await reader.until('the event delivered', (current) => current.has(sent.id));
    const statuses = reader.segments();
    assert.ok(statuses.length > 0, 'segments() lists the assignment');
    for (const status of statuses) {
      assert.equal(status.lag, undefined, `no lag without the capability: ${shown(statuses)}`);
    }
  } finally {
    await reader.close();
  }
}

/** `native-dead-letter`: the dead-letter source takes a letter (its `snodra-dlt-*` headers included). */
async function deadLetterSourceReceives(kit: EventStoreKit): Promise<void> {
  const events = kit.open();
  const deadLetters = deadLetterSource(kit.source);
  const letter = event(deadLetters, fresh('key'), {
    'snodra-dlt-processor': 'conformance',
    'snodra-dlt-reason': 'FAILED',
    'snodra-dlt-error': 'the handler failed',
  });
  await publishAll(events, [letter]);
  const subscription: SubscriptionSpec = { ...spec(kit), source: deadLetters };
  const reader = await Reader.join(events, subscription);
  try {
    await reader.until('the letter delivered from the dead-letter source', (current) => current.has(letter.id));
    const got = reader.firstDelivery(letter.id);
    for (const [name, value] of Object.entries(letter.headers)) {
      assert.equal(got.headers[name], value, `header ${name}`);
    }
    assert.equal(got.key, letter.key, 'the key');
    assert.deepEqual(got.payload, letter.payload, 'the payload');
  } finally {
    await reader.close();
  }
}

/**
 * Without `browse`: no browser. This kit has no event browser at any level, so a store that
 * declares `browse` cannot be verified: the check says so on stderr rather than passing silently
 * (Go's kit skips it).
 */
async function noBrowserWithoutCapability(kit: EventStoreKit): Promise<void> {
  if (kit.open().supports('browse')) {
    process.stderr.write(
      'event store conformance check `no_browser_without_capability`: the store declares browse; ' +
        'this kit has no event browser, so the check cannot be verified (a kit difference)\n',
    );
  }
}

// ---- the kit's own material --------------------------------------------------------------------

/** The admin of `subscription`, or a failure naming the store's refusal. */
function adminOf(events: EventStore, subscription: SubscriptionSpec): EventStoreAdmin {
  let admin: EventStoreAdmin | undefined;
  try {
    admin = events.admin(subscription);
  } catch (error) {
    throw new Error(`admin ${subscription.name}: ${reason(error)}`, { cause: error });
  }
  if (admin === undefined) {
    throw new Error(`admin ${subscription.name}: a null admin`);
  }
  return admin;
}

/**
 * Waits until the subscription has `want` members, at most a minute; `reader` is pumped while
 * waiting so an active subscription keeps its membership.
 */
async function membersUntil(admin: EventStoreAdmin, want: number, reader?: Reader): Promise<void> {
  const deadline = performance.now() + WAIT_MS;
  for (;;) {
    const members = await answered('members', () => admin.members());
    if (members.length === want) {
      return;
    }
    assert.ok(
      performance.now() < deadline,
      `the subscription has ${members.length} members, want ${want} (${members.join(', ')})`,
    );
    if (reader === undefined) {
      await new Promise<void>((resolve) => {
        setTimeout(resolve, SLICE_MS);
      });
    } else {
      await reader.pump(SLICE_MS);
    }
  }
}

/** `admin.plan(target)`, bounded; its own failure as it was. */
function planOf(admin: EventStoreAdmin, target: ResetTarget): Promise<readonly ReplayRange[]> {
  return answered(`plan ${target.kind}`, () => admin.plan(target));
}

/** Whether `position` is inside `replay`'s `[start, until)` by the event store's own order. */
function inRange(events: EventStore, replay: ReplayRange, position: string): boolean {
  return (
    replay.until !== '' && events.compare(replay.start, position) <= 0 && events.compare(position, replay.until) < 0
  );
}

/**
 * `call`'s outcome, or a failure naming `step` when it does not answer within a minute. The store's
 * own failure comes through as it was, so a check can tell its class.
 */
async function answered<Result>(step: string, call: () => Promise<Result>): Promise<Result> {
  let timer: NodeJS.Timeout | undefined;
  const deadline = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`${step}: no answer within ${durationText(WAIT_MS)}`)), WAIT_MS);
  });
  try {
    return await Promise.race([call(), deadline]);
  } finally {
    clearTimeout(timer);
  }
}

/** The lag of `reader`'s segments, summing the known ones; undefined when a required one is unknown. */
function knownLag(reader: Reader, required: readonly string[]): number | undefined {
  const statuses = reader.segments();
  for (const needed of required) {
    if (!statuses.some((status) => status.segment === needed && status.lag !== undefined)) {
      return undefined;
    }
  }
  let sum = 0;
  let known = false;
  for (const status of statuses) {
    if (status.lag !== undefined) {
      sum += status.lag;
      known = true;
    }
  }
  return known ? sum : undefined;
}

/** Whether every element of `want` is in `have`. */
function subset(have: ReadonlySet<string>, want: ReadonlySet<string>): boolean {
  for (const value of want) {
    if (!have.has(value)) {
      return false;
    }
  }
  return true;
}

/** The element at `index`, which the kit put there. */
function element<Value>(list: readonly Value[], index: number): Value {
  const value = list[index];
  if (value === undefined) {
    throw new Error(`the kit's list has no element ${index}`);
  }
  return value;
}

/** A value as a failure message reads it. */
function shown(value: unknown): string {
  if (value instanceof Error) {
    return value.message;
  }
  if (value instanceof Set) {
    return JSON.stringify([...value]);
  }
  try {
    return JSON.stringify(value) ?? String(value);
  } catch {
    return String(value);
  }
}

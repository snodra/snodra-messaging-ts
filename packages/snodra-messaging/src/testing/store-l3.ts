/**
 * The message-store conformance kit's level-3 checks: the eight every level-3 message-store add-on
 * passes, a third party's included. They run after the nine of `store.ts` and use the same
 * `StoreCheck`, the same one-store-per-run rule and the same failure naming:
 *
 * ```ts
 * import { MemoryStore } from 'snodra-messaging';
 * import { runStoreConformance } from 'snodra-messaging/testing';
 *
 * await runStoreConformance(() => new MemoryStore(), { level: 3 });
 * ```
 *
 * - **Shared helpers.** `bounded`, `inTransaction` and `rolledBackTransaction` are exported from
 *   `./store.js` and reused here rather than copied. `fresh` is local (a random name).
 * - **Canonical positions.** Every position in a kit letter is a canonical decimal string (`"3"`,
 *   `"10"`), so a store that orders positions by the event store's `segmentOrder` (decimal names by
 *   value, other names after them) orders the kit's letters exactly as the reference kit does.
 * - **Explicit times.** Every time a check asserts is a fixed number (`1_800_000_000_000` and offsets),
 *   the caller's clock, never the wall clock, so the assertions are exact.
 * - **The ids are the specification's**, one to one, in the order `store-checks-l3.txt` lists them:
 *   the same eight checks, in the Rust kit's order.
 *
 * The kit uses only `node:assert/strict`, `node:crypto` and the package's public modules: it imports
 * no store client, so a third-party store runs it as is.
 *
 * See <https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#the-conformance-kit>.
 */

import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import type { ProcessedMarker, ReplayRange } from '../eventstore.js';
import {
  type ControlOperation,
  type DeadLetter,
  type DeadLetterError,
  type DeadLetterReason,
  type DeadLetterStore,
  type DeadLetterSummary,
  type Locked,
  letterId,
  type MessageStore,
  type Parked,
  type ProcessedStore,
  type ProcessorControlState,
  type ProcessorControlStore,
  RESET_KIND,
} from '../store.js';
import { bounded, inTransaction, rolledBackTransaction, type StoreCheck } from './store.js';

/** The fixed instant the control checks run at: the caller's clock, never the wall clock. */
const T0 = 1_800_000_000_000;

/** The source the kit's records and ranges name. */
const SOURCE = 'snodra.events';

/** The type of the kit's markers. */
const MARKER_TYPE = 'conformance.Happened';

/** A day in milliseconds: the dead letters' expiry is a day after they were parked. */
const DAY_MS = 86_400_000;

const encoder = new TextEncoder();

/**
 * Every level-3 check, in the specification's order: the eight a level-3 message store passes.
 */
export const MESSAGE_STORE_L3_CHECKS: readonly StoreCheck[] = Object.freeze([
  { id: 'delete_markers_removes_only_the_range', run: deleteMarkersRemovesOnlyTheRange },
  { id: 'dead_letters_sequence_per_key', run: deadLettersSequencePerKey },
  { id: 'an_expired_dead_letter_does_not_block_its_key', run: anExpiredDeadLetterDoesNotBlockItsKey },
  {
    id: 'dead_letter_parked_inside_rolled_back_transaction_is_kept',
    run: deadLetterParkedInsideRolledBackTransactionIsKept,
  },
  { id: 'dead_letter_deleted_in_a_transaction_goes_with_it', run: deadLetterDeletedInATransactionGoesWithIt },
  { id: 'control_lock_is_exclusive_until_lease_expires', run: controlLockIsExclusiveUntilLeaseExpires },
  { id: 'pause_state_round_trips', run: pauseStateRoundTrips },
  { id: 'replay_ranges_round_trip', run: replayRangesRoundTrip },
  {
    id: 'processor_control_write_inside_rolled_back_transaction_is_kept',
    run: processorControlWriteInsideRolledBackTransactionIsKept,
  },
]);

// ---- the checks --------------------------------------------------------------------------------

/**
 * A reset deletes the stage-1 markers of its processor in its ranges and nothing else: no other
 * position, segment, source or processor, no marker without a position. A second deletion of the
 * same range deletes nothing.
 */
async function deleteMarkersRemovesOnlyTheRange(store: MessageStore): Promise<void> {
  const processed = store.processed;
  const processor = fresh('conformance');
  const other = fresh('conformance');
  const inRange: string[] = [];
  for (const position of ['3', '4', '5']) {
    inRange.push(await recordMarker(processed, stageOne(processor, SOURCE, '0', position)));
  }
  inRange.push(await recordMarker(processed, stageOne(processor, SOURCE, '2', '7')));
  const kept: string[] = [];
  for (const position of ['0', '1', '2', '6']) {
    kept.push(await recordMarker(processed, stageOne(processor, SOURCE, '0', position)));
  }
  kept.push(
    await recordMarker(processed, stageOne(processor, SOURCE, '1', '4')),
    await recordMarker(processed, stageOne(processor, 'conformance.other', '0', '4')),
    await recordMarker(processed, stageOne(other, SOURCE, '0', '4')),
  );
  const noPosition = marker(T0);
  assert.equal(await recordMarker(processed, noPosition), noPosition.id, 'recorded a marker without a position');
  kept.push(noPosition.id);

  const rangeOf = (segment: string, from: string, until: string): ReplayRange => ({
    source: SOURCE,
    segment,
    start: from,
    until,
  });
  assert.equal(await deleteMarkers(processed, processor, []), 0, 'no ranges');
  assert.equal(await deleteMarkers(processed, processor, [rangeOf('0', '100', '200')]), 0, 'nothing there');
  assert.equal(
    await deleteMarkers(processed, processor, [rangeOf('0', '3', '6'), rangeOf('2', '7', '8')]),
    4,
    'the ranges delete exactly their four markers',
  );
  for (const id of inRange) {
    assert.equal(await markerExists(processed, id), false, `${id} was not deleted`);
  }
  for (const id of kept) {
    assert.equal(await markerExists(processed, id), true, `${id} was deleted`);
  }
  assert.equal(await deleteMarkers(processed, processor, [rangeOf('0', '3', '6')]), 0, 'deleted once');
}

/**
 * Letters are sequenced per `(processor, key)`: the head is the lowest position that is not
 * `INVALID`, an `INVALID` letter never blocks a retry, a second park of a record finds the first
 * letter, and a failed retry updates the letter in place (`attempts + 1`, `HANDLER_FAILED`, the new
 * last attempt, no `blockedBy`). Listing is by `parkedAtMs`, summaries by position, and
 * `recordFailure` of a letter that is gone is `false`.
 */
async function deadLettersSequencePerKey(store: MessageStore): Promise<void> {
  const letters = store.deadLetters;
  const processor = fresh('conformance');
  const otherProcessor = fresh('conformance');
  const head = letter(processor, '0', '5', 'k', 'HANDLER_FAILED', T0, 3);
  const sequenced: DeadLetter = {
    ...letter(processor, '0', '10', 'k', 'SEQUENCED', T0 + 1, 3),
    blockedBy: head.id,
    error: sequencedError(head.id),
  };
  const invalid: DeadLetter = {
    ...letter(processor, '0', '3', 'k', 'INVALID', T0 + 2, 3),
    payload: new Uint8Array([0xff, 0xfe, 0x00, 0x01]),
    error: { type: 'InvalidMessage', message: 'not a JSON object' },
  };
  const otherKey = letter(processor, '1', '6', 'k2', 'HANDLER_FAILED', T0 + 3, 3);
  const noKey = letter(processor, '0', '9', undefined, 'HANDLER_FAILED', T0 + 4, 3);
  const elsewhere = letter(otherProcessor, '0', '1', 'k', 'HANDLER_FAILED', T0, 3);

  for (const parked of [head, sequenced, invalid, otherKey, noKey, elsewhere]) {
    assert.equal(await parkLetter(letters, parked), 'new', `park ${parked.id}`);
  }
  assert.equal(await parkLetter(letters, head), 'already', 'a redelivery finds its first letter');

  assert.equal(await headOf(letters, processor, 'k'), head.id, 'the head is the lowest position that is not INVALID');
  assert.equal(await earlierOf(letters, processor, 'k', '7'), head.id, 'earlier than 7');
  assert.equal(await earlierOf(letters, processor, 'k', '5'), undefined, 'an INVALID letter blocked a retry');

  const bothKeys = await parkedKeys(letters, processor, SOURCE, ['0', '1']);
  assert.deepEqual(bothKeys, new Set(['k', 'k2']), `parked keys: ${[...bothKeys].join(', ')}`);
  assert.deepEqual(await parkedKeys(letters, processor, SOURCE, ['1']), new Set(['k2']), 'parked keys of segment 1');
  assert.deepEqual(await parkedKeys(letters, processor, SOURCE, []), new Set(), 'parked keys of no segments');

  const headBack = await getLetter(letters, head.id);
  assert.deepEqual(headBack, head, `get ${head.id}`);
  const invalidBack = await getLetter(letters, invalid.id);
  assert.ok(invalidBack !== undefined, `get ${invalid.id}`);
  assert.deepEqual(invalidBack.payload, invalid.payload, 'an invalid payload read back');

  const listed = await listLetters(letters, processor);
  assert.deepEqual(
    listed.map((one) => one.id),
    [head.id, sequenced.id, invalid.id, otherKey.id, noKey.id],
    'list by parkedAtMs',
  );
  assert.equal((await listLetters(letters, processor, 2)).length, 2, 'list with limit 2');
  assert.equal(await countLetters(letters, processor), 5, 'count');

  const wanted: ReadonlyArray<{ readonly letter: DeadLetter; readonly key: string | undefined }> = [
    { letter: invalid, key: 'k' },
    { letter: head, key: 'k' },
    { letter: otherKey, key: 'k2' },
    { letter: noKey, key: undefined },
    { letter: sequenced, key: 'k' },
  ];
  const summaries = await summariesOf(letters, processor);
  assert.equal(summaries.length, wanted.length, `summaries: ${summaries.map((one) => one.id).join(', ')}`);
  for (const [index, want] of wanted.entries()) {
    const summary = element(summaries, index);
    assert.equal(summary.id, want.letter.id, `summary ${index}: the id`);
    assert.equal(summary.position, want.letter.position, `summary ${index}: the position`);
    assert.equal(summary.reason, want.letter.reason, `summary ${index}: the reason`);
    assert.equal(summary.parkedAtMs, want.letter.parkedAtMs, `summary ${index}: the parked time`);
    assert.equal(summary.key, want.key, `summary ${index}: the key`);
  }

  assert.equal(await deleteLetter(letters, head.id), true, 'delete the head');
  assert.equal(await deleteLetter(letters, head.id), false, 'delete it again');
  assert.equal(await headOf(letters, processor, 'k'), sequenced.id, 'the next letter of the key');

  const failure: DeadLetterError = { type: 'RemoteHandler', message: 'failed again' };
  assert.equal(await recordFailure(letters, sequenced.id, failure, T0 + 60_000), true, 'record a failed retry');
  const updated = await getLetter(letters, sequenced.id);
  assert.ok(updated !== undefined, 'the letter after a failed retry');
  assert.equal(updated.attempts, sequenced.attempts + 1, 'the attempts grow by one');
  assert.equal(updated.reason, 'HANDLER_FAILED', 'the reason after a failed retry');
  assert.deepEqual(updated.error, failure, 'the error after a failed retry');
  assert.equal(updated.lastAttemptAtMs, T0 + 60_000, 'the last attempt after a failed retry');
  assert.equal(updated.blockedBy, undefined, 'no blockedBy after a failed retry');
  assert.equal(await recordFailure(letters, head.id, failure, T0), false, 'record a failure of a deleted letter');

  for (const gone of [sequenced, invalid, otherKey, noKey, elsewhere]) {
    assert.equal(await deleteLetter(letters, gone.id), true, `delete ${gone.id}`);
  }
  assert.equal(await countLetters(letters, processor), 0, 'count after deletes');
}

/**
 * A letter whose `expireAtMs` passed is gone for every read and write (head, earlier, keys, list,
 * summaries, count, get, a failed retry, a delete) before the database's own expiry removes it; its
 * id is free to park again.
 */
async function anExpiredDeadLetterDoesNotBlockItsKey(store: MessageStore): Promise<void> {
  const letters = store.deadLetters;
  const processor = fresh('conformance');
  const now = Date.now();
  const expired = {
    ...letter(processor, '0', '3', 'k1', 'HANDLER_FAILED', now - 48 * 3_600_000, 3),
    expireAtMs: now - 60_000,
  };
  const live = {
    ...letter(processor, '0', '5', 'k1', 'SEQUENCED', now, 0),
    blockedBy: expired.id,
    error: sequencedError(expired.id),
    expireAtMs: now + DAY_MS,
  };
  const expiredAlone = {
    ...letter(processor, '1', '4', 'k2', 'HANDLER_FAILED', now - 48 * 3_600_000, 3),
    expireAtMs: now - 60_000,
  };
  for (const one of [expired, live, expiredAlone]) {
    assert.equal(await parkLetter(letters, one), 'new', `park ${one.id}`);
  }
  assert.equal(await headOf(letters, processor, 'k1'), live.id, 'the expired head no longer blocks its key');
  assert.equal(await headOf(letters, processor, 'k2'), undefined);
  assert.equal(await earlierOf(letters, processor, 'k1', '5'), undefined);
  assert.equal(await getLetter(letters, expired.id), undefined);
  assert.deepEqual(await parkedKeys(letters, processor, SOURCE, ['0', '1']), new Set(['k1']));
  assert.equal(await countLetters(letters, processor), 1);
  assert.deepEqual(
    (await listLetters(letters, processor)).map((one) => one.id),
    [live.id],
  );
  assert.deepEqual(
    (await summariesOf(letters, processor)).map((one) => one.id),
    [live.id],
  );
  assert.equal(await recordFailure(letters, expired.id, { type: 'Boom', message: 'gone' }, now), false);
  assert.equal(await deleteLetter(letters, expired.id), false);
  const anew = { ...expired, expireAtMs: now + DAY_MS };
  assert.equal(await parkLetter(letters, anew), 'new', 'the id is free again');
  assert.equal(await headOf(letters, processor, 'k1'), expired.id);
  for (const id of [expired.id, live.id, expiredAlone.id]) await deleteLetter(letters, id);
}

/**
 * A dead letter commits on its own: parked, or its failure recorded, while a transaction that is
 * then rolled back is open, it stays.
 */
async function deadLetterParkedInsideRolledBackTransactionIsKept(store: MessageStore): Promise<void> {
  const letters = store.deadLetters;
  const processor = fresh('conformance');
  const parked = letter(processor, '0', '1', 'k1', 'HANDLER_FAILED', T0, 3);

  await rolledBackTransaction(store, async () => {
    assert.equal(await parkLetter(letters, parked), 'new', 'park in a transaction');
  });
  assert.deepEqual(await getLetter(letters, parked.id), parked, 'a dead letter did not commit on its own');
  assert.equal(await headOf(letters, processor, 'k1'), parked.id, 'the head');

  const failure: DeadLetterError = { type: 'Boom', message: 'failed again' };
  await rolledBackTransaction(store, async () => {
    assert.equal(
      await recordFailure(letters, parked.id, failure, T0 + 1_000),
      true,
      'record a failure in a transaction',
    );
  });
  const updated = await getLetter(letters, parked.id);
  assert.deepEqual(updated?.error, failure, "a retry's failure did not commit on its own");
  await deleteLetter(letters, parked.id);
}

/**
 * A retry deletes its letter in the record's transaction: a rollback keeps the letter, a commit
 * removes it, and a delete of a letter that is gone is `false`.
 */
async function deadLetterDeletedInATransactionGoesWithIt(store: MessageStore): Promise<void> {
  const letters = store.deadLetters;
  const processor = fresh('conformance');
  const parked = letter(processor, '0', '7', 'k1', 'HANDLER_FAILED', T0, 3);
  assert.equal(await parkLetter(letters, parked), 'new', 'park');

  await rolledBackTransaction(store, async () => {
    assert.equal(await deleteIn(letters, parked.id), true, 'delete in a transaction');
  });
  assert.deepEqual(await getLetter(letters, parked.id), parked, 'a rollback kept not the letter');

  await inTransaction(store, async () => {
    assert.equal(await deleteIn(letters, parked.id), true, 'delete in a committing transaction');
  });
  assert.equal(await getLetter(letters, parked.id), undefined, 'a committed delete left the letter');

  await rolledBackTransaction(store, async () => {
    assert.equal(await deleteIn(letters, parked.id), false, 'delete of a letter gone');
  });
}

/**
 * A reset lock is held by one operation until its lease passes: another operation is refused with
 * the holder, the holder renews (moving the lease only), and once the lease has passed another takes
 * it. Only the holder releases it; an expiry clears it only past the lease.
 */
async function controlLockIsExclusiveUntilLeaseExpires(store: MessageStore): Promise<void> {
  const control = store.control;
  const processor = fresh('conformance');

  assert.deepEqual(
    await controlGet(control, processor),
    {
      processor,
      paused: false,
      pausedAtMs: undefined,
      pausedBy: undefined,
      operation: undefined,
      replay: [],
      updatedAtMs: undefined,
    },
    'an absent processor',
  );

  assert.equal((await lock(control, processor, 'op-1', T0 + 5_000, T0)).taken, true, 'the first lock');
  const held: ControlOperation = { id: 'op-1', kind: RESET_KIND, leaseUntilMs: T0 + 5_000, preparedAtMs: T0 };
  const busy = await lock(control, processor, 'op-2', T0 + 6_000, T0 + 1_000);
  assert.equal(busy.taken, false, 'another operation while the lease runs');
  assert.deepEqual(busy.holder, held, 'another operation sees the holder');

  assert.equal((await lock(control, processor, 'op-1', T0 + 8_000, T0 + 2_000)).taken, true, 'the holder renews');
  const renewed = (await controlGet(control, processor)).operation;
  assert.equal(renewed?.leaseUntilMs, T0 + 8_000, 'the renewal moved the lease');
  assert.equal(renewed?.preparedAtMs, T0, 'the renewal kept the first prepare time');

  assert.equal(await extend(control, processor, 'op-1', T0 + 9_000, T0 + 3_000), true, 'extend the holder');
  assert.equal(await extend(control, processor, 'op-2', T0 + 9_000, T0 + 3_000), false, 'extend another operation');
  const beforeRenewed = await lock(control, processor, 'op-2', T0 + 10_000, T0 + 8_999);
  assert.equal(beforeRenewed.taken, false, 'another operation before the renewed lease passed');
  assert.equal(beforeRenewed.holder?.id, 'op-1', 'the renewed holder');
  assert.equal(beforeRenewed.holder?.leaseUntilMs, T0 + 9_000, 'the renewed lease');
  assert.equal(await expire(control, processor, 'op-1', T0 + 8_999), false, 'expire before the lease passed');

  assert.equal((await lock(control, processor, 'op-2', T0 + 15_000, T0 + 9_000)).taken, true, 'the lease has passed');
  assert.equal(await release(control, processor, 'op-1', T0 + 9_500), false, 'release by another operation');
  assert.equal(await release(control, processor, 'op-2', T0 + 9_500), true, 'release by the holder');
  assert.equal((await controlGet(control, processor)).operation, undefined, 'the operation after the release');

  assert.equal((await lock(control, processor, 'op-3', T0 + 20_000, T0 + 10_000)).taken, true, 'the next lock');
  assert.equal(await expire(control, processor, 'op-3', T0 + 20_000), true, 'expire at the lease');
  assert.equal((await controlGet(control, processor)).operation, undefined, 'the operation after the expiry');
}

/**
 * A pause round-trips with who paused it and when, idempotently; a resume clears both; a pause
 * leaves the reset lock alone, and the lock leaves the pause alone.
 */
async function pauseStateRoundTrips(store: MessageStore): Promise<void> {
  const control = store.control;
  const processor = fresh('conformance');

  await setPaused(control, processor, true, 'control-1', T0);
  await setPaused(control, processor, true, 'control-1', T0);
  assert.deepEqual(
    await controlGet(control, processor),
    {
      processor,
      paused: true,
      pausedAtMs: T0,
      pausedBy: 'control-1',
      operation: undefined,
      replay: [],
      updatedAtMs: T0,
    },
    'the paused state',
  );

  assert.equal((await lock(control, processor, 'op-1', T0 + 30_000, T0 + 1_000)).taken, true, 'lock while paused');
  assert.equal((await controlGet(control, processor)).paused, true, 'a lock cleared the pause');

  await setPaused(control, processor, false, 'control-2', T0 + 2_000);
  assert.deepEqual(
    await controlGet(control, processor),
    {
      processor,
      paused: false,
      pausedAtMs: undefined,
      pausedBy: undefined,
      operation: { id: 'op-1', kind: RESET_KIND, leaseUntilMs: T0 + 30_000, preparedAtMs: T0 + 1_000 },
      replay: [],
      updatedAtMs: T0 + 2_000,
    },
    'the resumed state',
  );

  const freshProcessor = fresh('conformance');
  await setPaused(control, freshProcessor, false, 'local', T0);
  assert.deepEqual(
    await controlGet(control, freshProcessor),
    {
      processor: freshProcessor,
      paused: false,
      pausedAtMs: undefined,
      pausedBy: undefined,
      operation: undefined,
      replay: [],
      updatedAtMs: T0,
    },
    'a resume of an unknown processor',
  );
}

/**
 * The replay ranges round-trip in order; a removal takes exactly that range of that processor, once;
 * a replacement replaces them all. The ranges leave the lock alone.
 */
async function replayRangesRoundTrip(store: MessageStore): Promise<void> {
  const control = store.control;
  const processor = fresh('conformance');
  const otherProcessor = fresh('conformance');
  const r1: ReplayRange = { source: SOURCE, segment: '0', start: '10', until: '20' };
  const r2: ReplayRange = { source: SOURCE, segment: '1', start: '0', until: '5' };
  const r3: ReplayRange = { source: 'conformance.other', segment: '0', start: '10', until: '20' };

  assert.equal((await lock(control, processor, 'op-1', T0 + 30_000, T0)).taken, true, 'lock');
  await setReplay(control, processor, [r1, r2, r3], T0 + 1_000);
  const locked: ControlOperation = { id: 'op-1', kind: RESET_KIND, leaseUntilMs: T0 + 30_000, preparedAtMs: T0 };
  assert.deepEqual(
    await controlGet(control, processor),
    {
      processor,
      paused: false,
      pausedAtMs: undefined,
      pausedBy: undefined,
      operation: locked,
      replay: [r1, r2, r3],
      updatedAtMs: T0 + 1_000,
    },
    'the ranges',
  );

  assert.equal(await removeRange(control, processor, r2, T0 + 2_000), true, 'the range was not removed');
  assert.equal(await removeRange(control, processor, r2, T0 + 2_000), false, 'the range was removed twice');
  assert.equal(
    await removeRange(control, processor, { ...r1, until: '21' }, T0 + 2_000),
    false,
    'a range that is not there was removed',
  );
  assert.equal(
    await removeRange(control, otherProcessor, r1, T0 + 2_000),
    false,
    "another processor's range was removed",
  );
  assert.deepEqual(
    await controlGet(control, processor),
    {
      processor,
      paused: false,
      pausedAtMs: undefined,
      pausedBy: undefined,
      operation: locked,
      replay: [r1, r3],
      updatedAtMs: T0 + 2_000,
    },
    'the ranges after a removal',
  );

  await setReplay(control, processor, [r2], T0 + 3_000);
  assert.deepEqual(
    await controlGet(control, processor),
    {
      processor,
      paused: false,
      pausedAtMs: undefined,
      pausedBy: undefined,
      operation: locked,
      replay: [r2],
      updatedAtMs: T0 + 3_000,
    },
    'the replacement',
  );

  await setReplay(control, processor, [], T0 + 4_000);
  assert.deepEqual(
    await controlGet(control, processor),
    {
      processor,
      paused: false,
      pausedAtMs: undefined,
      pausedBy: undefined,
      operation: locked,
      replay: [],
      updatedAtMs: T0 + 4_000,
    },
    'the cleared ranges',
  );
}

/**
 * A processor-control write commits on its own: a pause, a lock and a set of replay ranges made
 * while a transaction that is then rolled back is open all stay.
 */
async function processorControlWriteInsideRolledBackTransactionIsKept(store: MessageStore): Promise<void> {
  const control = store.control;
  const paused = fresh('conformance');
  const locked = fresh('conformance');
  const rangeOf: ReplayRange = { source: SOURCE, segment: '0', start: '1', until: '2' };

  await rolledBackTransaction(store, async () => {
    await setPaused(control, paused, true, 'control-1', T0);
    assert.equal((await lock(control, locked, 'op-1', T0 + 30_000, T0)).taken, true, 'lock in a transaction');
    await setReplay(control, locked, [rangeOf], T0);
  });

  assert.equal((await controlGet(control, paused)).paused, true, 'a pause did not commit on its own');
  const state = await controlGet(control, locked);
  assert.equal(state.operation?.id, 'op-1', 'a lock did not commit on its own');
  assert.deepEqual(state.replay, [rangeOf], 'a replay range did not commit on its own');
}

// ---- the kit's own material --------------------------------------------------------------------

/** A fresh name: `<what>-<random hex>`. */
function fresh(what: string): string {
  return `${what}-${randomUUID().replaceAll('-', '')}`;
}

/** A marker that carries no position. */
function marker(processedAtMs: number): ProcessedMarker {
  return { id: `processor:conformance:${randomUUID()}`, type: MARKER_TYPE, processedAtMs };
}

/** The stage-1 marker of the record at `position` of `segment` of `source`, handled by `processor`. */
function stageOne(processor: string, source: string, segment: string, position: string): ProcessedMarker {
  return {
    id: `processor:${processor}:${randomUUID()}`,
    type: MARKER_TYPE,
    processedAtMs: T0,
    processor,
    source,
    segment,
    position,
  };
}

/**
 * A letter of the seq per-key check: the fixed event, headers and expiry the reference kit builds.
 * Positions are canonical decimal strings, so every store orders them by value.
 */
function letter(
  processor: string,
  segment: string,
  position: string,
  key: string | undefined,
  reason: DeadLetterReason,
  parkedAtMs: number,
  attempts: number,
): DeadLetter {
  return {
    id: letterId(processor, SOURCE, segment, position),
    processor,
    source: SOURCE,
    segment,
    position,
    key,
    eventId: fresh('event'),
    eventType: 'conformance.Happened',
    headers: { type: 'conformance.Happened' },
    payload: encoder.encode('{"x":1}'),
    reason,
    error: { type: 'RemoteHandler', message: 'boom' },
    blockedBy: undefined,
    attempts,
    parkedAtMs,
    lastAttemptAtMs: parkedAtMs,
    expireAtMs: parkedAtMs + DAY_MS,
    replay: false,
  };
}

/** A `SEQUENCED` letter's error: the reference kits' text, naming the key's head letter. */
function sequencedError(headId: string): DeadLetterError {
  return { type: 'Sequenced', message: `an earlier letter for this key is parked: ${headId}` };
}

/** The element at `index`, which the kit put there. */
function element<Value>(list: readonly Value[], index: number): Value {
  const value = list[index];
  if (value === undefined) {
    throw new Error(`the kit's list has no element ${index}`);
  }
  return value;
}

// ---- the bounded port operations ---------------------------------------------------------------

async function recordMarker(processed: ProcessedStore, stage: ProcessedMarker): Promise<string> {
  assert.equal(await bounded(`processed.record ${stage.id}`, processed.record(stage)), true, `recorded ${stage.id}`);
  return stage.id;
}

function markerExists(processed: ProcessedStore, id: string): Promise<boolean> {
  return bounded(`processed.exists ${id}`, processed.exists(id));
}

function deleteMarkers(processed: ProcessedStore, processor: string, ranges: readonly ReplayRange[]): Promise<number> {
  return bounded('processed.deleteMarkers', processed.deleteMarkers(processor, ranges));
}

function parkLetter(letters: DeadLetterStore, parked: DeadLetter): Promise<Parked> {
  return bounded(`deadLetters.park ${parked.id}`, letters.park(parked));
}

function headOf(letters: DeadLetterStore, processor: string, key: string): Promise<string | undefined> {
  return bounded(`deadLetters.head ${processor}/${key}`, letters.head(processor, key));
}

function earlierOf(
  letters: DeadLetterStore,
  processor: string,
  key: string,
  position: string,
): Promise<string | undefined> {
  return bounded(`deadLetters.earlier ${processor}/${key} ${position}`, letters.earlier(processor, key, position));
}

function parkedKeys(
  letters: DeadLetterStore,
  processor: string,
  source: string,
  segments: readonly string[],
): Promise<ReadonlySet<string>> {
  return bounded(`deadLetters.parkedKeys ${processor}`, letters.parkedKeys(processor, source, segments));
}

function getLetter(letters: DeadLetterStore, id: string): Promise<DeadLetter | undefined> {
  return bounded(`deadLetters.get ${id}`, letters.get(id));
}

function listLetters(letters: DeadLetterStore, processor: string, limit?: number): Promise<readonly DeadLetter[]> {
  return bounded(`deadLetters.list ${processor}`, letters.list(processor, limit));
}

function summariesOf(letters: DeadLetterStore, processor: string): Promise<readonly DeadLetterSummary[]> {
  return bounded(`deadLetters.summaries ${processor}`, letters.summaries(processor));
}

function countLetters(letters: DeadLetterStore, processor: string): Promise<number> {
  return bounded(`deadLetters.count ${processor}`, letters.count(processor));
}

function deleteLetter(letters: DeadLetterStore, id: string): Promise<boolean> {
  return bounded(`deadLetters.delete ${id}`, letters.delete(id));
}

function deleteIn(letters: DeadLetterStore, id: string): Promise<boolean> {
  return bounded(`deadLetters.deleteIn ${id}`, letters.deleteIn(id));
}

function recordFailure(letters: DeadLetterStore, id: string, error: DeadLetterError, nowMs: number): Promise<boolean> {
  return bounded(`deadLetters.recordFailure ${id}`, letters.recordFailure(id, error, nowMs));
}

function controlGet(control: ProcessorControlStore, processor: string): Promise<ProcessorControlState> {
  return bounded(`control.get ${processor}`, control.get(processor));
}

function setPaused(
  control: ProcessorControlStore,
  processor: string,
  paused: boolean,
  by: string,
  nowMs: number,
): Promise<void> {
  return bounded(`control.setPaused ${processor}`, control.setPaused(processor, paused, by, nowMs));
}

function lock(
  control: ProcessorControlStore,
  processor: string,
  operation: string,
  leaseUntilMs: number,
  nowMs: number,
): Promise<Locked> {
  return bounded(`control.lock ${processor}/${operation}`, control.lock(processor, operation, leaseUntilMs, nowMs));
}

function extend(
  control: ProcessorControlStore,
  processor: string,
  operation: string,
  leaseUntilMs: number,
  nowMs: number,
): Promise<boolean> {
  return bounded(`control.extend ${processor}/${operation}`, control.extend(processor, operation, leaseUntilMs, nowMs));
}

function release(
  control: ProcessorControlStore,
  processor: string,
  operation: string,
  nowMs: number,
): Promise<boolean> {
  return bounded(`control.release ${processor}/${operation}`, control.release(processor, operation, nowMs));
}

function expire(control: ProcessorControlStore, processor: string, operation: string, nowMs: number): Promise<boolean> {
  return bounded(`control.expire ${processor}/${operation}`, control.expire(processor, operation, nowMs));
}

function setReplay(
  control: ProcessorControlStore,
  processor: string,
  ranges: readonly ReplayRange[],
  nowMs: number,
): Promise<void> {
  return bounded(`control.setReplay ${processor}`, control.setReplay(processor, ranges, nowMs));
}

function removeRange(
  control: ProcessorControlStore,
  processor: string,
  replayRange: ReplayRange,
  nowMs: number,
): Promise<boolean> {
  return bounded(`control.removeRange ${processor}`, control.removeRange(processor, replayRange, nowMs));
}

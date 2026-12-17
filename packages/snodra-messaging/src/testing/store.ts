/**
 * The message-store conformance kit: nine level-2 checks, eight more at level 3, and eleven more at
 * level 4. An add-on's own test hands the kit a factory over a store whose schema is ready and which
 * holds nothing:
 *
 * ```ts
 * import { MemoryStore } from 'snodra-messaging';
 * import { runStoreConformance } from 'snodra-messaging/testing';
 *
 * await runStoreConformance(() => new MemoryStore());
 * ```
 *
 * - **One store for the whole run.** `open()` is called once; the checks run one after the other on
 *   the store it returns, each on ids, processors and keys of its own. The outbox checks claim the
 *   whole outbox, so each first relays whatever another check left pending and leaves nothing
 *   pending itself: the store must be the kit's alone while it runs.
 * - **Every check is public**, so a failing one can be run by itself through
 *   `MESSAGE_STORE_CHECKS`, `MESSAGE_STORE_L3_CHECKS` and `MESSAGE_STORE_L4_CHECKS`; each takes the
 *   store and names itself in the runner's failure.
 * - **Bounded awaits.** A store call that does not answer fails its check naming the step after a
 *   minute (a racing check waits at most thirty seconds for the other relay); a store's own failure
 *   is rethrown as the store raised it, so a check can assert its error type.
 * - **The ids are the specification's**, one to one, in the order `store-checks.txt` lists them (and,
 *   for the higher levels, `store-checks-l3.txt` and `store-checks-l4.txt`). The level-2 list is the
 *   reference kit's nine: `delete_markers_removes_only_the_range`, the first level-3 check, is not one
 *   of them.
 *
 * The kit uses only `node:assert/strict`, `node:crypto` and the package's public modules: it imports
 * no store client, so a third-party store runs it as is.
 *
 * See <https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#the-conformance-kit>.
 */

import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import type { ProcessedMarker } from '../eventstore.js';
import { MAX_PAYLOAD_DEPTH } from '../index.js';
import { durationText } from '../internal/duration.js';
import {
  type MessageStore,
  MessageStoreInvalidMessageError,
  type OutboxEntry,
  type OutboxStore,
  type ProcessedStore,
  type Tx,
} from '../store.js';
import { MESSAGE_STORE_L3_CHECKS } from './store-l3.js';
import { MESSAGE_STORE_L4_CHECKS } from './store-l4.js';

/** The longest a store call may take before the check fails naming the step. */
const CALL_MS = 60_000;

/** The longest a racing check waits at a barrier for the other relay. */
const BARRIER_MS = 30_000;

/** The lease of a claim that must not run out while a check runs. */
const LONG_LEASE_MS = 60_000;

/** The lease of the expired-lease check. */
const LEASE_MS = 3_000;

/** How much longer than the lease the expired-lease check waits. */
const LEASE_MARGIN_MS = 1_000;

/** The gap the purge check leaves between a send before its bound and one after. */
const SENT_GAP_MS = 1_000;

/** The source the checks' records name. */
const TOPIC = 'snodra.events';

/** How many entries the concurrent-relay check appends. */
const ENTRIES = 200;

/** The claim size of each relay in the concurrent-relay check. */
const BATCH = 7;

/** The type of the checks' events and markers. */
const MARKER_TYPE = 'conformance.Happened';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: false });

/** One conformance check: its id is the specification's, and it runs alone on a store. */
export interface StoreCheck {
  readonly id: string;
  run(store: MessageStore): Promise<void>;
}

/**
 * Every check, in the specification's order: the nine a level-2 message store passes.
 */
export const MESSAGE_STORE_CHECKS: readonly StoreCheck[] = Object.freeze([
  { id: 'appended_entry_is_claimed_in_created_seq_order', run: appendedEntryIsClaimedInCreatedSeqOrder },
  { id: 'outbox_rejects_a_payload_that_is_not_a_json_object', run: outboxRejectsAPayloadThatIsNotAJsonObject },
  { id: 'pending_counts_entries_neither_sent_nor_failed', run: pendingCountsEntriesNeitherSentNorFailed },
  { id: 'rolled_back_transaction_leaves_no_outbox_entry', run: rolledBackTransactionLeavesNoOutboxEntry },
  { id: 'rolled_back_handler_leaves_no_processed_marker', run: rolledBackHandlerLeavesNoProcessedMarker },
  { id: 'processed_marker_records_once', run: processedMarkerRecordsOnce },
  { id: 'concurrent_relays_publish_each_entry_once', run: concurrentRelaysPublishEachEntryOnce },
  { id: 'expired_lease_is_reclaimed', run: expiredLeaseIsReclaimed },
  { id: 'purge_removes_only_sent_before', run: purgeRemovesOnlySentBefore },
]);

/**
 * Runs every check in order on the store `open()` returns (called once); the first failing one
 * rejects naming itself and the store, with the check's own failure as the cause. `level` is 2 (the
 * nine level-2 checks, the default), 3 (adds eight level-3 checks), or 4 (adds eleven more).
 */
export async function runStoreConformance(
  open: () => MessageStore,
  options: { readonly level?: 2 | 3 | 4 } = {},
): Promise<void> {
  const level: number = options.level ?? 2;
  if (level !== 2 && level !== 3 && level !== 4) {
    throw new Error(`the message-store kit runs level 2, 3 or 4, not ${level}`);
  }
  const store = open();
  const name = store.name;
  const checks = [...MESSAGE_STORE_CHECKS];
  if (level >= 3) checks.push(...MESSAGE_STORE_L3_CHECKS);
  if (level === 4) checks.push(...MESSAGE_STORE_L4_CHECKS);
  for (const check of checks) {
    try {
      await check.run(store);
    } catch (error) {
      throw new Error(
        `message store conformance check \`${check.id}\` failed on message store \`${name}\`: ${reason(error)}`,
        { cause: error },
      );
    }
  }
}

// ---- the checks --------------------------------------------------------------------------------

/**
 * Entries are claimed in `(createdAtMs, seq)` order however they were appended (in a transaction or
 * not); a claim skips what another owner holds, gives an owner back what it holds already, and
 * returns every field as appended. A retried entry keeps its place and counts the attempt.
 */
async function appendedEntryIsClaimedInCreatedSeqOrder(store: MessageStore): Promise<void> {
  const outbox = store.outbox;
  await drain(outbox);
  const base = Date.now() - 60_000;
  const e1 = entry('conformance.Ordered', base, 2);
  const e2 = entry('conformance.Ordered', base, 1);
  const e3 = entry('conformance.Ordered', base - 1_000, 9);
  const e4 = entry('conformance.Ordered', base + 1, 0);
  await inTransaction(store, async () => {
    await append(outbox, e1);
  });
  await appendNow(outbox, e2);
  await inTransaction(store, async () => {
    await append(outbox, e3);
  });
  await appendNow(outbox, e4);

  const first = await claim(outbox, 'relay-a', LONG_LEASE_MS, 2);
  assert.deepEqual(ids(first), ids([e3, e2]), `the oldest two, by (createdAtMs, seq): ${ids(first)}`);
  const second = await claim(outbox, 'relay-b', LONG_LEASE_MS, 10);
  assert.deepEqual(ids(second), ids([e1, e4]), `another owner gets what relay-a does not hold: ${ids(second)}`);
  const found = second.find((claimed) => claimed.id === e1.id);
  assert.ok(found !== undefined, `relay-b claimed e1: ${ids(second)}`);
  assert.equal(found.type, e1.type, 'the type as appended');
  assert.equal(found.key, e1.key, 'the key as appended');
  assert.deepEqual(found.headers, e1.headers, 'the headers as appended');
  assert.deepEqual(json(found.payload), json(e1.payload), 'the payload as appended');
  assert.equal(found.createdAtMs, e1.createdAtMs, 'createdAtMs as appended');
  assert.equal(found.seq, e1.seq, 'seq as appended');
  assert.equal(found.attempts, 0, "a new entry's attempts");

  await markAttemptFailed(outbox, e3.id, 'conformance: broker unavailable');
  const again = await claim(outbox, 'relay-a', LONG_LEASE_MS, 10);
  assert.deepEqual(ids(again), ids([e3, e2]), `relay-a's own entries, again: ${ids(again)}`);
  assert.equal(element(again, 0).attempts, 1, 'a retried entry counts the failed attempt');

  await markSent(outbox, ids([e1, e2, e3, e4]));
  assert.deepEqual(await claim(outbox, 'relay-c', LONG_LEASE_MS, 10), [], 'a sent entry is never claimed');
}

/**
 * An outbox payload is a JSON object whose integers fit in ±(2^53 - 1), at most `MAX_PAYLOAD_DEPTH`
 * deep (MySQL's `JSON_DEPTH`): anything else (not JSON, an array, a bare value, an integer outside
 * that range, a number no double holds, a lone surrogate escape, a leading byte order mark, bytes
 * that are not UTF-8, one deeper) is refused with `MessageStoreInvalidMessageError`, appended on its
 * own or in a transaction, and nothing is appended. The deepest payload allowed is kept by every
 * store.
 */
async function outboxRejectsAPayloadThatIsNotAJsonObject(store: MessageStore): Promise<void> {
  const outbox = store.outbox;
  await drain(outbox);
  const refused: readonly Uint8Array[] = [
    encoder.encode('not json'),
    encoder.encode('{"n":1e400}'),
    encoder.encode('{"n":-1e400}'),
    encoder.encode('{"s":"\\ud800"}'),
    encoder.encode('{"\\udc00":1}'),
    new Uint8Array([0xef, 0xbb, 0xbf, 0x7b, 0x7d]),
    new Uint8Array([0x7b, 0x22, 0x73, 0x22, 0x3a, 0x22, 0xff, 0x22, 0x7d]),
    encoder.encode(nested(MAX_PAYLOAD_DEPTH + 1)),
    encoder.encode('[1,2]'),
    encoder.encode('"text"'),
    encoder.encode('null'),
    encoder.encode('{"n":18446744073709551615}'),
    encoder.encode('{"n":-9223372036854775809}'),
    encoder.encode('{"n":18446744073709551616}'),
    encoder.encode('{"n":123456789012345678901234567890}'),
    encoder.encode('{"a":[1,{"b":[2,-99999999999999999999]}]}'),
  ];
  for (const payload of refused) {
    const shown = decoder.decode(payload);
    const bad: OutboxEntry = { ...entry('conformance.Invalid', Date.now(), 0), payload };
    await refusedOnItsOwn(outbox, bad, shown);
    await refusedInTransaction(store, bad, shown);
  }
  const claimed = await claim(outbox, 'relay-a', LONG_LEASE_MS, 100);
  assert.deepEqual(claimed, [], `nothing appended: ${ids(claimed)}`);

  // The same digits in a string, a decimal and an exponent are fine, as are the safe-integer bounds.
  const fine: OutboxEntry = {
    ...entry('conformance.Fine', Date.now(), 0),
    payload: encoder.encode(
      '{"s":"123456789012345678901234567890","d":1.5,"e":1e30,"max":9007199254740991,"min":-9007199254740991}',
    ),
  };
  await appendNow(outbox, fine);
  const within = await claim(outbox, 'relay-a', LONG_LEASE_MS, 100);
  assert.deepEqual(ids(within), ids([fine]), `a payload within the contract: ${ids(within)}`);
  await markSent(outbox, ids(within));

  // The deepest payload allowed is kept as appended, on every store.
  const deepest: OutboxEntry = {
    ...entry('conformance.Deep', Date.now(), 0),
    payload: encoder.encode(nested(MAX_PAYLOAD_DEPTH)),
  };
  await appendNow(outbox, deepest);
  const kept = await claim(outbox, 'relay-a', LONG_LEASE_MS, 100);
  assert.deepEqual(ids(kept), ids([deepest]), `the deepest payload allowed: ${ids(kept)}`);
  assert.deepEqual(json(element(kept, 0).payload), json(deepest.payload), 'the deepest payload, kept as appended');
  await markSent(outbox, ids(kept));
}

/**
 * `pending` counts the entries neither sent nor failed, held by a relay or not, and
 * `oldestPending` is the `createdAtMs` of the oldest of them.
 */
async function pendingCountsEntriesNeitherSentNorFailed(store: MessageStore): Promise<void> {
  const outbox = store.outbox;
  await drain(outbox);
  assert.equal(await pending(outbox), 0, 'drained');
  assert.equal(await oldestPending(outbox), undefined, 'none pending');
  const now = Date.now();
  const e1 = entry('conformance.Pending', now - 3_000, 1);
  const e2 = entry('conformance.Pending', now - 2_000, 2);
  const e3 = entry('conformance.Pending', now - 1_000, 3);
  for (const pendingEntry of [e3, e1, e2]) {
    await appendNow(outbox, pendingEntry);
  }
  assert.equal(await pending(outbox), 3, 'every appended entry is pending');
  assert.equal(await oldestPending(outbox), now - 3_000, 'the oldest pending time');
  const held = await claim(outbox, 'relay-a', LONG_LEASE_MS, 3);
  assert.equal(held.length, 3, `all three claimed: ${ids(held)}`);
  assert.equal(await pending(outbox), 3, 'held is pending');
  assert.equal(await oldestPending(outbox), now - 3_000, 'held is pending');
  await markSent(outbox, [e1.id]);
  assert.equal(await pending(outbox), 2, 'sent is not');
  assert.equal(await oldestPending(outbox), now - 2_000, 'sent is not');
  await markFailed(outbox, e2.id, 'conformance: rejected');
  assert.equal(await pending(outbox), 1, 'failed is not');
  assert.equal(await oldestPending(outbox), now - 1_000, 'failed is not');
  await markAttemptFailed(outbox, e3.id, 'conformance: retry');
  assert.equal(await pending(outbox), 1, 'a retried entry is still pending');
  await markSent(outbox, [e3.id]);
  assert.equal(await pending(outbox), 0, 'nothing left pending');
  assert.equal(await oldestPending(outbox), undefined);
}

/**
 * An entry appended in a transaction that is rolled back never reaches the relay; one appended in a
 * committed transaction does.
 */
async function rolledBackTransactionLeavesNoOutboxEntry(store: MessageStore): Promise<void> {
  const outbox = store.outbox;
  await drain(outbox);
  const rolledBack = entry('conformance.RolledBack', Date.now(), 1);
  const committed = entry('conformance.Committed', Date.now(), 2);
  await rolledBackTransaction(store, async () => {
    await append(outbox, rolledBack);
  });
  await inTransaction(store, async () => {
    await append(outbox, committed);
  });

  const claimed = await claim(outbox, 'relay', LONG_LEASE_MS, 100);
  assert.deepEqual(ids(claimed), [committed.id], `only the committed entry: ${ids(claimed)}`);
  await markSent(outbox, [committed.id]);
}

/**
 * A handler's transaction that is rolled back leaves neither its processed-event marker nor the
 * events it published: a redelivery handles the event again.
 */
async function rolledBackHandlerLeavesNoProcessedMarker(store: MessageStore): Promise<void> {
  const outbox = store.outbox;
  const processed = store.processed;
  await drain(outbox);
  const marker = processedMarker(Date.now());
  const published = entry('conformance.PublishedByHandler', Date.now(), 1);

  await rolledBackTransaction(store, async () => {
    assert.equal(await record(processed, marker), true, 'the first handling records its marker');
    await append(outbox, published);
  });

  assert.deepEqual(await claim(outbox, 'relay', LONG_LEASE_MS, 100), [], "the rolled-back handler's event is gone");
  assert.equal(await exists(processed, marker.id), false, 'the marker rolled back with the handler');
  await inTransaction(store, async () => {
    assert.equal(
      await record(processed, marker),
      true,
      "the rolled-back handler's marker is gone: the redelivery is recorded",
    );
    assert.equal(await exists(processed, marker.id), false, 'not committed yet');
  });
  assert.equal(await exists(processed, marker.id), true, 'the marker committed with the handler');
}

/**
 * A marker records once: a second record of its id (in a later transaction, whatever else it
 * carries) is false, until a purge past its time removes it. A purge keeps the markers recorded
 * after its bound. Outside any transaction a marker records at once, and a second record of its id,
 * outside or inside a transaction, is false.
 */
async function processedMarkerRecordsOnce(store: MessageStore): Promise<void> {
  const processed = store.processed;
  const now = Date.now();
  const first = stageOne(`conformance-${randomUUID()}`, TOPIC, 3, 42);
  assert.equal(await exists(processed, first.id), false, 'not recorded yet');
  await inTransaction(store, async () => {
    assert.equal(await record(processed, first), true, 'the first record wins');
  });
  assert.equal(await exists(processed, first.id), true, 'recorded');

  await rolledBackTransaction(store, async () => {
    assert.equal(await record(processed, first), false, 'a recorded id is a duplicate');
  });
  const sameId: ProcessedMarker = { id: first.id, type: 'conformance.Other', processedAtMs: now - 1 };
  await rolledBackTransaction(store, async () => {
    assert.equal(await record(processed, sameId), false, 'the id alone decides');
  });

  const other = processedMarker(now);
  await inTransaction(store, async () => {
    assert.equal(await record(processed, other), true, 'another id records');
  });

  const old = processedMarker(now - 3_600_000);
  await inTransaction(store, async () => {
    assert.equal(await record(processed, old), true, 'an old marker records');
  });
  const purged = await purgeProcessed(processed, now - 1_800_000);
  assert.ok(purged >= 1, `the old marker is purged (purged ${purged})`);
  assert.equal(await exists(processed, old.id), false, 'the old marker is gone');
  assert.equal(await exists(processed, first.id), true, 'the recent marker is kept');

  await inTransaction(store, async () => {
    assert.equal(await record(processed, old), true, 'a purged id records again');
  });
  await rolledBackTransaction(store, async () => {
    assert.equal(await record(processed, first), false, 'the purge kept the recent marker');
  });

  const outside: ProcessedMarker = {
    id: `ingress:conformance:${randomUUID()}`,
    type: MARKER_TYPE,
    processedAtMs: now,
  };
  assert.equal(await record(processed, outside), true, 'a marker with no position records outside a transaction');
  assert.equal(await exists(processed, outside.id), true, 'recorded at once, with no transaction to commit');
  assert.equal(await record(processed, outside), false, 'a second record outside a transaction is a duplicate');
  await rolledBackTransaction(store, async () => {
    assert.equal(await record(processed, outside), false, 'and inside one');
  });
  assert.equal(await exists(processed, outside.id), true, 'the duplicate changed nothing');
}

/**
 * Two relays claiming one outbox at the same time: every entry is claimed by exactly one of them,
 * and each claims some while the other holds its first batch (a barrier after both first claims,
 * before any entry is marked sent).
 */
async function concurrentRelaysPublishEachEntryOnce(store: MessageStore): Promise<void> {
  const outbox = store.outbox;
  await drain(outbox);
  const now = Date.now();
  const appended = new Set<string>();
  for (let seq = 0; seq < ENTRIES; seq += 1) {
    const pendingEntry = entry('conformance.Concurrent', now, seq);
    appended.add(pendingEntry.id);
    await appendNow(outbox, pendingEntry);
  }
  const start = rendezvous(2);
  const firstClaims = rendezvous(2);
  const relay = async (owner: string): Promise<string[]> => {
    const published: string[] = [];
    await start.arrive();
    let first = true;
    for (;;) {
      const batch = await claim(outbox, owner, LONG_LEASE_MS, BATCH);
      if (first) {
        first = false;
        // Both first claims are made before either relay marks anything sent: each claimed while
        // the other held its batch.
        await firstClaims.arrive();
      }
      if (batch.length === 0) {
        return published;
      }
      const claimed = ids(batch);
      await markSent(outbox, claimed);
      published.push(...claimed);
      await yieldToOthers();
    }
  };
  const [a, b] = await Promise.all([relay('relay-a'), relay('relay-b')]);

  const aSet = new Set(a);
  const bSet = new Set(b);
  assert.equal(aSet.size, a.length, 'relay-a published an entry twice');
  assert.equal(bSet.size, b.length, 'relay-b published an entry twice');
  assert.ok(a.length > 0, 'relay-a claimed entries');
  assert.ok(b.length > 0, 'relay-b claimed entries');
  const both = [...aSet].filter((id) => bSet.has(id));
  assert.deepEqual(both, [], `published by both relays: ${both.sort().join(', ')}`);
  const union = new Set([...aSet, ...bSet]);
  assert.deepEqual([...union].sort(), [...appended].sort(), 'every entry is published');
}

/**
 * A claimer that stops (crashes) holds its entries until its lease runs out; then another relay
 * claims them, in order, with the attempts counted and without the entry given up on.
 */
async function expiredLeaseIsReclaimed(store: MessageStore): Promise<void> {
  const outbox = store.outbox;
  await drain(outbox);
  const now = Date.now();
  const entries = [0, 1, 2].map((seq) => entry('conformance.Leased', now, seq));
  for (const leased of entries) {
    await appendNow(outbox, leased);
  }
  const crashed = await claim(outbox, 'crashed', LEASE_MS, 10);
  assert.deepEqual(ids(crashed), ids(entries), `all three claimed: ${ids(crashed)}`);
  await markAttemptFailed(outbox, element(entries, 0).id, 'conformance: broker unavailable');
  await markFailed(outbox, element(entries, 2).id, 'conformance: record too large');
  assert.deepEqual(await claim(outbox, 'survivor', LONG_LEASE_MS, 10), [], 'held while the lease runs');
  await sleep(LEASE_MS + LEASE_MARGIN_MS);
  const reclaimed = await claim(outbox, 'survivor', LONG_LEASE_MS, 10);
  assert.deepEqual(
    ids(reclaimed),
    ids([element(entries, 0), element(entries, 1)]),
    `reclaimed in order after the lease, without the failed entry: ${ids(reclaimed)}`,
  );
  assert.equal(element(reclaimed, 0).attempts, 1, 'the failed attempt is counted');
  assert.equal(element(reclaimed, 1).attempts, 0, 'an untouched entry has no failed attempt');
  assert.deepEqual(await claim(outbox, 'crashed', LONG_LEASE_MS, 10), [], 'the survivor holds them now');
  await markSent(outbox, ids(reclaimed));
}

/**
 * A purge removes the entries sent before its bound and nothing else: neither later sent ones, nor
 * pending ones, nor failed ones (a failed entry is never claimed again either).
 */
async function purgeRemovesOnlySentBefore(store: MessageStore): Promise<void> {
  const outbox = store.outbox;
  await drain(outbox);
  await purge(outbox, Date.now() + 86_400_000);
  const now = Date.now();
  const early = entry('conformance.Purged', now, 0);
  const late = entry('conformance.Purged', now, 1);
  const failed = entry('conformance.Purged', now, 2);
  const pendingEntry = entry('conformance.Purged', now, 3);
  for (const purged of [early, late, failed, pendingEntry]) {
    await appendNow(outbox, purged);
  }
  assert.equal((await claim(outbox, 'relay', LONG_LEASE_MS, 10)).length, 4, 'all four claimed');
  await markSent(outbox, [early.id]);
  await sleep(SENT_GAP_MS);
  const bound = Date.now();
  await sleep(SENT_GAP_MS);
  await markSent(outbox, [late.id]);
  await markFailed(outbox, failed.id, 'conformance: given up');

  assert.equal(await purge(outbox, bound), 1, 'only the early sent entry');
  assert.equal(await purge(outbox, bound), 0, 'purged once');
  const left = await claim(outbox, 'relay', LONG_LEASE_MS, 10);
  assert.deepEqual(
    ids(left),
    [pendingEntry.id],
    `the pending entry stays, the failed one is not claimed: ${ids(left)}`,
  );
  await markSent(outbox, [pendingEntry.id]);
  assert.equal(
    await purge(outbox, Date.now() + 60_000),
    2,
    'the late and the pending entry once sent; never the failed one',
  );
}

// ---- the kit's own material --------------------------------------------------------------------

/** Ends a kit transaction without committing it. */
class Rollback extends Error {}

/** The value thrown inside a kit transaction to roll it back. */
const ROLLBACK = new Rollback('conformance: roll back this transaction');

/** An outbox entry of the kit: a fresh id, a key, the correlation and user headers, and a JSON object payload. */
function entry(type: string, createdAtMs: number, seq: number): OutboxEntry {
  return {
    id: randomUUID(),
    type,
    key: `key-${seq}`,
    headers: { correlationId: randomUUID(), userId: '' },
    payload: encoder.encode(JSON.stringify({ seq, text: 'é', nested: { ok: true } })),
    createdAtMs,
    seq,
    attempts: 0,
  };
}

/** A marker that carries no position. */
function processedMarker(processedAtMs: number): ProcessedMarker {
  return { id: `processor:conformance:${randomUUID()}`, type: MARKER_TYPE, processedAtMs };
}

/** The stage-1 marker of the record at `position` of `segment` of `source`, handled by `processor`. */
function stageOne(processor: string, source: string, segment: number, position: number): ProcessedMarker {
  return {
    id: `processor:${processor}:${randomUUID()}`,
    type: MARKER_TYPE,
    processedAtMs: Date.now(),
    processor,
    source,
    segment: String(segment),
    position: String(position),
  };
}

/** A JSON object `depth` deep as MySQL's `JSON_DEPTH` counts it: `{"a":{"a":...{"a":1}...}}`, `{"a":1}` being depth 2. */
export function nested(depth: number): string {
  const objects = depth - 1;
  return `${'{"a":'.repeat(objects)}1${'}'.repeat(objects)}`;
}

/** The ids of `entries`. */
function ids(entries: readonly OutboxEntry[]): string[] {
  return entries.map((outboxEntry) => outboxEntry.id);
}

/** `payload` as a JSON value, for a comparison that ignores formatting. */
function json(payload: Uint8Array): unknown {
  return JSON.parse(decoder.decode(payload)) as unknown;
}

/** The element at `index`, which the kit put there. */
function element<Value>(list: readonly Value[], index: number): Value {
  const value = list[index];
  if (value === undefined) {
    throw new Error(`the kit's list has no element ${index}`);
  }
  return value;
}

/** Relays (marks sent) whatever another check left claimable, so the next claim sees only the calling check's entries. */
async function drain(outbox: OutboxStore): Promise<void> {
  const owner = `drain-${randomUUID()}`;
  for (;;) {
    const left = await claim(outbox, owner, LONG_LEASE_MS, 1_000);
    if (left.length === 0) {
      return;
    }
    await markSent(outbox, ids(left));
  }
}

/** Runs `body` in the store's transaction and commits it. Shared with the level-3 checks in `store-l3.ts`. */
export async function inTransaction(store: MessageStore, body: () => Promise<void>): Promise<void> {
  await bounded(
    'transaction',
    store.transaction(async () => {
      await body();
    }),
  );
}

/** Runs `body` in the store's transaction and rolls it back. Shared with the level-3 checks in `store-l3.ts`. */
export async function rolledBackTransaction(store: MessageStore, body: () => Promise<void>): Promise<void> {
  try {
    await bounded(
      'transaction (rolled back)',
      store.transaction(async () => {
        await body();
        throw ROLLBACK;
      }),
    );
  } catch (error) {
    if (!(error instanceof Rollback)) {
      throw error;
    }
  }
}

/** Asserts that `bad` is refused on its own. */
async function refusedOnItsOwn(outbox: OutboxStore, bad: OutboxEntry, shown: string): Promise<void> {
  try {
    await appendNow(outbox, bad);
  } catch (error) {
    assert.ok(error instanceof MessageStoreInvalidMessageError, `${shown} on its own: ${reason(error)}`);
    return;
  }
  assert.fail(`${shown} on its own: the store accepted a payload the contract refuses`);
}

/** Asserts that `bad` is refused inside a transaction, and that nothing of the attempt commits. */
async function refusedInTransaction(store: MessageStore, bad: OutboxEntry, shown: string): Promise<void> {
  try {
    await bounded(
      'transaction (refused payload)',
      store.transaction(async () => {
        await append(store.outbox, bad);
      }),
    );
  } catch (error) {
    assert.ok(error instanceof MessageStoreInvalidMessageError, `${shown} in a transaction: ${reason(error)}`);
    return;
  }
  assert.fail(`${shown} in a transaction: the store accepted a payload the contract refuses`);
}

/** A rendezvous of `parties` tasks: each `arrive()` resolves once all have arrived. */
function rendezvous(parties: number): { arrive(): Promise<void> } {
  let arrived = 0;
  let release: (() => void) | undefined;
  const all = new Promise<void>((resolve) => {
    release = resolve;
  });
  return {
    async arrive(): Promise<void> {
      arrived += 1;
      if (arrived === parties) {
        release?.();
      }
      await bounded('the other relay', all, BARRIER_MS);
    },
  };
}

/** Waits `ms`, for a lease or a sent-time gap that only the store's own clock can pass. */
function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Lets the other relay run before this one claims again. */
function yieldToOthers(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

/**
 * `call`'s outcome, or a failure naming `step` when it does not answer within `ms`. A store's own
 * failure is rethrown as it raised it. Shared with the level-3 checks in `store-l3.ts`.
 */
export function bounded<Result>(step: string, call: Promise<Result>, ms = CALL_MS): Promise<Result> {
  return new Promise<Result>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${step}: no answer within ${durationText(ms)}`)), ms);
    call.then(
      (result) => {
        clearTimeout(timer);
        resolve(result);
      },
      (error: unknown) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

// ---- the bounded port operations ---------------------------------------------------------------

function append(outbox: OutboxStore, outboxEntry: OutboxEntry): Promise<void> {
  return bounded(`outbox.append ${outboxEntry.id}`, outbox.append(outboxEntry));
}

function appendNow(outbox: OutboxStore, outboxEntry: OutboxEntry): Promise<void> {
  return bounded(`outbox.appendNow ${outboxEntry.id}`, outbox.appendNow(outboxEntry));
}

function claim(outbox: OutboxStore, owner: string, leaseMs: number, limit: number): Promise<readonly OutboxEntry[]> {
  return bounded(`outbox.claim ${owner}`, outbox.claim(owner, leaseMs, limit));
}

function markSent(outbox: OutboxStore, sent: readonly string[]): Promise<void> {
  return bounded('outbox.markSent', outbox.markSent(sent));
}

function markAttemptFailed(outbox: OutboxStore, id: string, error: string): Promise<void> {
  return bounded(`outbox.markAttemptFailed ${id}`, outbox.markAttemptFailed(id, error));
}

function markFailed(outbox: OutboxStore, id: string, error: string): Promise<void> {
  return bounded(`outbox.markFailed ${id}`, outbox.markFailed(id, error));
}

function purge(outbox: OutboxStore, sentBeforeMs: number): Promise<number> {
  return bounded('outbox.purge', outbox.purge(sentBeforeMs));
}

function pending(outbox: OutboxStore): Promise<number> {
  return bounded('outbox.pending', outbox.pending());
}

function oldestPending(outbox: OutboxStore): Promise<number | undefined> {
  return bounded('outbox.oldestPending', outbox.oldestPending());
}

function record(processed: ProcessedStore, marker: ProcessedMarker, tx?: Tx): Promise<boolean> {
  return bounded(`processed.record ${marker.id}`, processed.record(marker, tx));
}

function exists(processed: ProcessedStore, id: string): Promise<boolean> {
  return bounded(`processed.exists ${id}`, processed.exists(id));
}

function purgeProcessed(processed: ProcessedStore, beforeMs: number): Promise<number> {
  return bounded('processed.purge', processed.purge(beforeMs));
}

/** An error's message, or the value itself as text. */
function reason(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

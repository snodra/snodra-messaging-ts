import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { checkOutboxPayload, MemoryStore, MessageStoreUnsupportedError } from '../dist/index.js';
import * as storeKit from '../dist/testing/index.js';

const { MESSAGE_STORE_CHECKS, MESSAGE_STORE_L3_CHECKS, runStoreConformance } = storeKit;

// The message-store conformance kit: its nine level-2 ids and its eight level-3 ids, its runs against
// the in-memory message store, and its failure naming a broken store and the check that caught it.
// Every level-2 check also gets a store that breaks exactly what it asserts, so a check whose body
// was gutted cannot stay green.

// The specification's nine level-2 message-store check ids (`L2-STORE-KIT`), in its order: the
// reference kit's list without `delete_markers_removes_only_the_range`, its first level-3 check. A
// missing, renamed, reordered or level-3 check fails this test.
const REFERENCE_CHECKS = [
  'appended_entry_is_claimed_in_created_seq_order',
  'outbox_rejects_a_payload_that_is_not_a_json_object',
  'pending_counts_entries_neither_sent_nor_failed',
  'rolled_back_transaction_leaves_no_outbox_entry',
  'rolled_back_handler_leaves_no_processed_marker',
  'processed_marker_records_once',
  'concurrent_relays_publish_each_entry_once',
  'expired_lease_is_reclaimed',
  'purge_removes_only_sent_before',
];

// The specification's eight level-3 message-store check ids (`L3-STORE-KIT`), in the Rust kit's
// order. A missing, renamed or reordered check fails this test.
const REFERENCE_CHECKS_L3 = [
  'delete_markers_removes_only_the_range',
  'dead_letters_sequence_per_key',
  'dead_letter_parked_inside_rolled_back_transaction_is_kept',
  'dead_letter_deleted_in_a_transaction_goes_with_it',
  'control_lock_is_exclusive_until_lease_expires',
  'pause_state_round_trips',
  'replay_ranges_round_trip',
  'processor_control_write_inside_rolled_back_transaction_is_kept',
];

// Every level-4 id in the public message-store-add-ons.md check table, in the reference kit's order.
const REFERENCE_CHECKS_L4 = [
  'external_call_idempotency_returns_first_result',
  'saga_ports_round_trip',
  'two_transactions_starting_one_saga_key_leave_one_live_saga',
  'two_transactions_updating_one_saga_version_commit_once',
  'saga_dispatch_store_refuses_an_event_the_outbox_would_refuse',
  'due_deadline_is_claimed_once_until_its_lease_passes',
  'an_empty_deadline_correlation_id_reads_as_absent',
  'two_schedulers_claim_each_due_deadline_once',
  'dispatch_hands_out_each_saga_in_seq_order',
  'two_relays_never_hold_one_saga_lease',
  'concurrent_notice_claims_return_each_notice_once',
];

/** A port that delegates to `inner` and takes `overrides` in place of what it names. */
function port(inner, overrides) {
  return new Proxy(overrides, {
    get(target, key) {
      if (key in target) {
        return target[key];
      }
      const value = inner[key];
      return typeof value === 'function' ? value.bind(inner) : value;
    },
  });
}

/**
 * An in-memory store with one part replaced, for a negative fixture: `overrides` is an object of
 * `{ outbox, processed, transaction }`, or a function of the in-memory store returning one.
 */
function broken(overrides = {}) {
  const memory = new MemoryStore();
  const parts = typeof overrides === 'function' ? overrides(memory) : overrides;
  return {
    name: 'broken',
    transaction: parts.transaction ?? ((body) => memory.transaction(body)),
    begin: () => memory.begin(),
    commit: (tx) => memory.commit(tx),
    rollback: (tx) => memory.rollback(tx),
    plain: () => memory.plain(),
    outbox: port(memory.outbox, parts.outbox ?? {}),
    processed: port(memory.processed, parts.processed ?? {}),
  };
}

/** The check with `id`, which the kit exposes. */
function check(id) {
  const found = MESSAGE_STORE_CHECKS.find((one) => one.id === id);
  assert.ok(found, `the kit exposes ${id}`);
  return found;
}

/** One store per check that breaks exactly the property that check asserts. */
const FIXTURES = [
  {
    id: 'appended_entry_is_claimed_in_created_seq_order',
    why: 'claims the newest entries first',
    store: (memory) => ({
      outbox: {
        claim: async (owner, leaseMs, limit) => [...(await memory.outbox.claim(owner, leaseMs, limit))].reverse(),
      },
    }),
    fails: /the oldest two, by \(createdAtMs, seq\)/,
  },
  {
    id: 'outbox_rejects_a_payload_that_is_not_a_json_object',
    why: 'accepts every payload',
    store: (memory) => {
      const valid = new TextEncoder().encode('{}');
      return {
        outbox: {
          append: (entry, tx) => memory.outbox.append({ ...entry, payload: valid }, tx),
          appendNow: (entry) => memory.outbox.appendNow({ ...entry, payload: valid }),
        },
      };
    },
    fails: /the store accepted a payload the contract refuses/,
  },
  {
    id: 'pending_counts_entries_neither_sent_nor_failed',
    why: 'counts no pending entry',
    store: () => ({ outbox: { pending: async () => 0 } }),
    fails: /every appended entry is pending/,
  },
  {
    id: 'rolled_back_transaction_leaves_no_outbox_entry',
    why: 'commits a transaction that was rolled back',
    store: (memory) => ({
      transaction: (body) =>
        memory.transaction(async (tx) => {
          try {
            return await body(tx);
          } catch {
            return undefined;
          }
        }),
    }),
    fails: /only the committed entry/,
  },
  {
    id: 'rolled_back_handler_leaves_no_processed_marker',
    why: 'records a marker outside the handler transaction',
    store: (memory) => ({
      processed: { record: (marker) => memory.processed.record(marker, memory.plain()) },
    }),
    fails: /the marker rolled back with the handler/,
  },
  {
    id: 'processed_marker_records_once',
    why: 'calls every record a first one',
    store: (memory) => ({
      processed: {
        record: async (marker, tx) => {
          await memory.processed.record(marker, tx);
          return true;
        },
      },
    }),
    fails: /a recorded id is a duplicate/,
  },
  {
    id: 'concurrent_relays_publish_each_entry_once',
    why: 'hands every relay the same entries',
    store: (memory) => {
      const appended = [];
      const cursors = new Map();
      return {
        outbox: {
          appendNow: (entry) => {
            appended.push(entry);
            return memory.outbox.appendNow(entry);
          },
          claim: async (owner, _leaseMs, limit) => {
            const at = cursors.get(owner) ?? 0;
            cursors.set(owner, at + limit);
            return appended.slice(at, at + limit);
          },
        },
      };
    },
    fails: /published by both relays/,
  },
  {
    id: 'expired_lease_is_reclaimed',
    why: 'never expires a lease',
    store: (memory) => ({
      outbox: { claim: (owner, _leaseMs, limit) => memory.outbox.claim(owner, 1_000_000, limit) },
    }),
    fails: /reclaimed in order after the lease/,
  },
  {
    id: 'purge_removes_only_sent_before',
    why: 'purges whatever was sent, whenever',
    store: (memory) => ({
      outbox: { purge: () => memory.outbox.purge(Number.MAX_SAFE_INTEGER) },
    }),
    fails: /only the early sent entry/,
  },
];

test('the nine check ids are the specification list, in order, and store-checks.txt holds them', () => {
  const ids = MESSAGE_STORE_CHECKS.map((one) => one.id);
  assert.deepEqual(ids, REFERENCE_CHECKS);
  assert.equal(new Set(ids).size, ids.length, 'each id once');
  assert.equal(
    ids.includes('delete_markers_removes_only_the_range'),
    false,
    'the first level-3 check is not one of the nine',
  );
  assert.ok(ids.includes('purge_removes_only_sent_before'), 'the last level-2 check is one of the nine');
  const listed = readFileSync(new URL('../src/testing/store-checks.txt', import.meta.url), 'utf8')
    .trimEnd()
    .split('\n');
  assert.deepEqual(listed, REFERENCE_CHECKS, 'store-checks.txt is the same list');
  for (const one of MESSAGE_STORE_CHECKS) {
    assert.equal(typeof one.run, 'function', `${one.id} runs`);
  }
});

test('the kit runs every check against the in-memory message store', async () => {
  await runStoreConformance(() => new MemoryStore());
});

test('the eight level-3 check ids are the specification list, in order, and store-checks-l3.txt holds them', () => {
  const ids = MESSAGE_STORE_L3_CHECKS.map((one) => one.id);
  assert.deepEqual(ids, REFERENCE_CHECKS_L3);
  assert.equal(new Set(ids).size, ids.length, 'each id once');
  const listed = readFileSync(new URL('../src/testing/store-checks-l3.txt', import.meta.url), 'utf8')
    .trimEnd()
    .split('\n');
  assert.deepEqual(listed, REFERENCE_CHECKS_L3, 'store-checks-l3.txt is the same list');
  for (const one of MESSAGE_STORE_L3_CHECKS) {
    assert.equal(typeof one.run, 'function', `${one.id} runs`);
  }
});

test('the kit runs every level-3 check against the in-memory message store', async () => {
  await runStoreConformance(() => new MemoryStore(), { level: 3 });
});

test('the eleven level-4 check ids are the specification list, in order, and store-checks-l4.txt holds them', () => {
  assert.ok(storeKit.MESSAGE_STORE_L4_CHECKS, 'the kit exposes MESSAGE_STORE_L4_CHECKS');
  const ids = storeKit.MESSAGE_STORE_L4_CHECKS.map((one) => one.id);
  assert.deepEqual(ids, REFERENCE_CHECKS_L4);
  const listed = readFileSync(new URL('../src/testing/store-checks-l4.txt', import.meta.url), 'utf8')
    .trimEnd()
    .split('\n');
  assert.deepEqual(listed, REFERENCE_CHECKS_L4, 'store-checks-l4.txt is the same list');
  for (const one of storeKit.MESSAGE_STORE_L4_CHECKS) {
    assert.equal(typeof one.run, 'function', `${one.id} runs`);
  }
});

test('the opt-in level-4 run reaches the first external call check on the in-memory store', async () => {
  await assert.rejects(
    runStoreConformance(() => new MemoryStore(), { level: 4 }),
    {
      message:
        'message store conformance check `external_call_idempotency_returns_first_result` failed on message store `memory`: unsupported: external',
      cause: new MessageStoreUnsupportedError('external'),
    },
  );
});

function level4Check(id) {
  const found = storeKit.MESSAGE_STORE_L4_CHECKS.find((one) => one.id === id);
  assert.ok(found, `the kit exposes ${id}`);
  return found;
}

test('the saga-lease check catches a read-then-write race on the first shared id', async () => {
  const held = new Set();
  const dispatch = {
    async claimLease(id) {
      if (held.has(id)) return false;
      await Promise.resolve();
      held.add(id);
      return true;
    },
    async releaseLease(id) {
      held.delete(id);
    },
  };
  await assert.rejects(
    level4Check('two_relays_never_hold_one_saga_lease').run({ sagas: { dispatch } }),
    /no lease is held by both relays/,
  );
});

test('the saga-event check detects a valid batch prefix left outside a caller transaction', async () => {
  const committed = new Map();
  let writes = committed;
  const dispatch = {
    async record(entries) {
      for (const entry of entries) {
        if (entry.kind === 'EVENT') checkOutboxPayload(entry.type, new TextEncoder().encode(entry.payload));
        writes.set(entry.sagaId, entry);
      }
    },
    async nextPending(id) {
      return committed.get(id);
    },
    async markDispatched(id) {
      committed.delete(id.split(':')[0]);
    },
  };
  const store = {
    sagas: { dispatch },
    async transaction(body) {
      writes = new Map();
      try {
        await body();
        for (const [id, entry] of writes) committed.set(id, entry);
      } finally {
        writes = committed;
      }
    },
  };
  await assert.rejects(
    level4Check('saga_dispatch_store_refuses_an_event_the_outbox_would_refuse').run(store),
    /nothing recorded.*without a caller transaction/,
  );
});

for (const payload of ['\uFEFF{}', '{"\\udc00":1}', '{"n":9007199254740992}']) {
  test(`the saga-event check rejects a store accepting ${JSON.stringify(payload)}`, async () => {
    const dispatch = {
      async record(entries) {
        for (const entry of entries) {
          if (entry.kind === 'EVENT' && entry.payload !== payload) {
            checkOutboxPayload(entry.type, new TextEncoder().encode(entry.payload));
          }
        }
      },
      async nextPending() {},
      async markDispatched() {},
    };
    await assert.rejects(
      level4Check('saga_dispatch_store_refuses_an_event_the_outbox_would_refuse').run({
        sagas: { dispatch },
        transaction: (body) => body(),
      }),
      /Missing expected rejection/,
    );
  });
}

test('the deadline lease check stops on a repeated foreign id or an endless stream of distinct ids', async () => {
  for (const repeated of [true, false]) {
    let calls = 0;
    const deadlines = {
      async insert() {},
      async countOverdueByName() {
        return new Proxy({}, { get: () => 1 });
      },
      async claimDue() {
        calls += 1;
        assert.ok(calls <= 6, 'the fake had to stop the drain');
        return { id: repeated ? 'foreign' : `foreign-${calls}`, sagaId: 'foreign' };
      },
    };
    await assert.rejects(
      level4Check('due_deadline_is_claimed_once_until_its_lease_passes').run({
        sagas: { deadlines },
        transaction: (body) => body(),
      }),
      repeated ? /claimed foreign twice/ : /exceeded the .* claim limit/,
    );
  }
});

test('the deadline race releases a stranded first-claim barrier when its peer fails', async (t) => {
  const set = t.mock.method(globalThis, 'setTimeout');
  const clear = t.mock.method(globalThis, 'clearTimeout');
  const failure = new Error('first claim failed');
  let calls = 0;
  const deadlines = {
    async insert() {},
    async claimDue(owner) {
      calls += 1;
      if (owner === 'scheduler-a') return { id: 'foreign', sagaId: 'foreign' };
      // Let scheduler A finish its first call and reach the barrier.
      await new Promise((resolve) => setImmediate(resolve));
      throw failure;
    },
  };
  const run = level4Check('two_schedulers_claim_each_due_deadline_once').run({
    sagas: { deadlines },
    transaction: (body) => body(),
  });
  try {
    await assert.rejects(run, (error) => error === failure);
    assert.equal(calls, 2);
    const barrier = set.mock.calls.find((call) => call.arguments[1] === 30_000);
    assert.ok(barrier, 'scheduler A waited at the barrier');
    assert.ok(
      clear.mock.calls.some((call) => call.arguments[0] === barrier.result),
      'the barrier timer was cleared',
    );
  } finally {
    // Keep the regression run against the old kit from waiting for its stranded timer.
    for (const call of set.mock.calls) clearTimeout(call.result);
  }
});

test('the notice race stops its peer after two claims of the same foreign notice', async () => {
  const foreign = { id: 'foreign' };
  const { promise: held, resolve: finish } = Promise.withResolvers();
  let peerSettled = false;
  let calls = 0;
  const dispatch = {
    async record() {},
    async markFailed() {},
    async claimDueNotice() {
      calls += 1;
      if (calls === 2) {
        setImmediate(() => finish({ id: 'late' }));
        const late = await held;
        peerSettled = true;
        return late;
      }
      assert.ok(calls <= 3, 'the fake had to stop the drain');
      return foreign;
    },
  };
  await assert.rejects(
    level4Check('concurrent_notice_claims_return_each_notice_once').run({
      sagas: { dispatch },
      transaction: (body) => body(),
    }),
    /claimed foreign twice/,
  );
  assert.ok(peerSettled, 'the check waited for the other worker to settle');
  assert.equal(calls, 3, 'the peer did not claim again after its in-flight call completed');
});

test('a check can be run by itself on a store', async () => {
  await check('appended_entry_is_claimed_in_created_seq_order').run(new MemoryStore());
});

test('a store that never expires a lease fails expired_lease_is_reclaimed, naming the check and the store', async () => {
  await assert.rejects(
    runStoreConformance(() =>
      broken((memory) => ({
        outbox: { claim: (owner, _leaseMs, limit) => memory.outbox.claim(owner, 1_000_000, limit) },
      })),
    ),
    (error) =>
      /message store conformance check `expired_lease_is_reclaimed` failed on message store `broken`/.test(
        error.message,
      ) && /reclaimed in order after the lease/.test(error.message),
  );
});

test('a store whose record always returns true fails processed_marker_records_once', async () => {
  await assert.rejects(
    runStoreConformance(() =>
      broken((memory) => ({
        processed: {
          record: async (marker, tx) => {
            await memory.processed.record(marker, tx);
            return true;
          },
        },
      })),
    ),
    (error) =>
      /message store conformance check `processed_marker_records_once` failed on message store `broken`/.test(
        error.message,
      ) && /a recorded id is a duplicate/.test(error.message),
  );
});

test('a store that breaks what a check asserts fails that check, never another', async () => {
  for (const fixture of FIXTURES) {
    await assert.rejects(
      check(fixture.id).run(broken(fixture.store)),
      fixture.fails,
      `${fixture.id} on a store that ${fixture.why}`,
    );
  }
});

test('the kit refuses a level it does not run', async () => {
  await assert.rejects(
    runStoreConformance(() => new MemoryStore(), { level: 5 }),
    /the message-store kit runs level 2, 3 or 4, not 5/,
  );
});

test('the package subpath exports the kit, and the core entry point does not', async () => {
  const testing = await import('snodra-messaging/testing');
  assert.equal(typeof testing.runStoreConformance, 'function');
  assert.deepEqual(
    testing.MESSAGE_STORE_CHECKS.map((one) => one.id),
    REFERENCE_CHECKS,
  );
  assert.deepEqual(
    testing.MESSAGE_STORE_L3_CHECKS.map((one) => one.id),
    REFERENCE_CHECKS_L3,
  );
  assert.ok(testing.MESSAGE_STORE_L4_CHECKS, 'the testing subpath exposes the level-4 checks');
  assert.deepEqual(
    testing.MESSAGE_STORE_L4_CHECKS.map((one) => one.id),
    REFERENCE_CHECKS_L4,
  );
  // The kit stays off the core entry point: it imports `node:assert/strict`, which a service does not.
  const core = await import('snodra-messaging');
  assert.equal('MESSAGE_STORE_CHECKS' in core, false);
  assert.equal('MESSAGE_STORE_L3_CHECKS' in core, false);
  assert.equal('MESSAGE_STORE_L4_CHECKS' in core, false);
  assert.equal('runStoreConformance' in core, false);
});

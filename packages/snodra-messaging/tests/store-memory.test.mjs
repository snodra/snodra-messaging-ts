import assert from 'node:assert/strict';
import test from 'node:test';
import {
  currentTransaction,
  isStoreLifecycle,
  letterId,
  MemoryStore,
  MessageStoreConflictError,
  MessageStoreFailedError,
  MessageStoreInvalidMessageError,
} from '../dist/index.js';

// The in-memory message store: real transactions (a write is visible only at its commit, a rollback
// leaves nothing, a nested transaction joins the bound one), the outbox's atomic claims and leases,
// the relay's wake-up, the processed-event markers, and the application clock the store stamps its
// own times with.

const BASE = 1_800_000_000_000;
const encoder = new TextEncoder();
const decoder = new TextDecoder();

const tick = () => new Promise((resolve) => setImmediate(resolve));

/** An outbox entry with every field set, as the store receives one. */
function entry(
  id,
  {
    type = 'orders.Placed',
    key = 'order-1',
    payload = '{"amount":42}',
    createdAtMs = BASE,
    seq = 0,
    attempts = 0,
    headers = { 'snodra-correlation-id': `correlation-${id}` },
  } = {},
) {
  return { id, type, key, headers, payload: encoder.encode(payload), createdAtMs, seq, attempts };
}

/** A processed-event marker; a marker of a delivered event carries its processor, source, segment and position. */
function marker(id, { type = 'orders.Placed', processedAtMs = BASE, ...rest } = {}) {
  return { id, type, processedAtMs, ...rest };
}

/** A clock the test moves by hand: the store stamps its own times (a send, a lease) with it. */
function clock(start = BASE) {
  let now = start;
  return {
    now: () => now,
    set: (value) => {
      now = value;
    },
    advance: (ms) => {
      now += ms;
    },
  };
}

const ids = (entries) => entries.map((one) => one.id);

/** A dead letter with every field set, as the store receives one. */
function letter(
  processor,
  segment,
  position,
  key,
  { parkedAtMs = BASE, expireAtMs = parkedAtMs + 60_000, reason = 'HANDLER_FAILED' } = {},
) {
  return {
    id: letterId(processor, 'snodra.events', segment, position),
    processor,
    source: 'snodra.events',
    segment,
    position,
    key,
    eventId: `event-${segment}-${position}`,
    eventType: 'conformance.Happened',
    headers: { type: 'conformance.Happened' },
    payload: encoder.encode('{"x":1}'),
    reason,
    error: { type: 'RemoteHandler', message: 'boom' },
    blockedBy: undefined,
    attempts: 1,
    parkedAtMs,
    lastAttemptAtMs: parkedAtMs,
    expireAtMs,
    replay: false,
  };
}

test('the memory store needs no setup and starts empty', async () => {
  const store = new MemoryStore();
  assert.equal(store.name, 'memory');
  assert.equal(isStoreLifecycle(store), true);
  assert.equal(store.plain().isNone, true);
  await store.initSchema();
  await store.checkSchema();
  assert.deepEqual(await store.deadLetters.list(), [], 'no dead letter at the start');
  assert.equal((await store.control.get('orders.projector')).paused, false, 'no processor is paused at the start');
  // The handle carries no object a caller may read: the store keeps its state beside it.
  const tx = await store.begin();
  assert.equal(tx.isNone, false);
  assert.equal(tx.inner, undefined);
  await store.rollback(tx);
});

test('external-call changes survive rollback and a stale snapshot or owner cannot settle them', async () => {
  const store = new MemoryStore();
  const calls = store.external;
  const call = {
    key: 'order-1',
    status: 'IN_PROGRESS',
    reply: undefined,
    error: undefined,
    attempts: 1,
    updatedAtMs: BASE,
    leaseUntilMs: BASE + 10,
    owner: 'first',
  };
  const abort = new Error('rollback');
  await assert.rejects(
    store.transaction(async () => {
      assert.equal(await calls.insert(call), true);
      const stale = { ...call, leaseUntilMs: BASE + 9, attempts: 0 };
      assert.equal(await calls.expire(stale, BASE + 11), false);
      assert.equal(await calls.takeOver(stale, 'second', BASE + 20, BASE + 11), undefined);
      const taken = await calls.takeOver({ ...call }, 'second', BASE + 20, BASE + 11);
      assert.equal(taken.attempts, 2);
      assert.equal(await calls.expire(call, BASE + 11), false);
      assert.equal(await calls.reset(call.key, 'first'), false);
      assert.equal(await calls.succeed(call.key, 'first', '{}', BASE + 12), false);
      assert.equal(await calls.succeed(call.key, 'second', '{"ok":true}', BASE + 12), true);
      throw abort;
    }),
    abort,
  );
  assert.deepEqual(await calls.find(call.key), {
    ...call,
    status: 'SUCCEEDED',
    attempts: 2,
    updatedAtMs: BASE + 12,
    reply: '{"ok":true}',
    owner: undefined,
    leaseUntilMs: undefined,
  });
  assert.equal(await calls.insert(call), false);
});

test('an external call as read compares its owner and lease, never its attempts or update time', async () => {
  const store = new MemoryStore();
  const calls = store.external;
  const call = {
    key: 'legacy',
    status: 'IN_PROGRESS',
    attempts: 1,
    updatedAtMs: BASE,
    leaseUntilMs: BASE + 10,
    owner: 'first',
  };
  await calls.insert(call);
  assert.equal(await calls.expire({ ...call, attempts: 7, updatedAtMs: BASE + 123 }, BASE + 11), true);
  assert.equal((await calls.find('legacy')).status, 'UNKNOWN');
});

function saga(id, startKey) {
  return {
    id,
    type: 'orders.Fulfilment',
    state: '{}',
    associations: [{ key: 'order', value: 'o-1' }],
    startKey,
    ended: false,
    endedAtMs: undefined,
    version: 0,
    createdAtMs: BASE,
    updatedAtMs: BASE,
  };
}

test('a live start-key reservation blocks plain writers and is released on rollback or when its saga ends', async () => {
  const store = new MemoryStore();
  const sagas = store.sagas.sagas;
  const first = saga('first', 'orders.Fulfilment|order=o-1');
  const second = { ...first, id: 'second' };
  const tx = await store.begin();
  await sagas.insert(first, tx);
  assert.deepEqual(await sagas.findLive(first.type, 'order', 'o-1', tx), [first]);
  assert.deepEqual(await sagas.findLive(first.type, 'order', 'o-1'), []);
  await assert.rejects(sagas.insert(second), MessageStoreConflictError);
  await store.rollback(tx);
  await sagas.insert(first);
  await store.transaction(async () => {
    assert.equal(await sagas.update({ ...first, ended: true, endedAtMs: BASE, version: 1 }, 0), true);
    await sagas.insert(second);
  });
  assert.deepEqual(await sagas.findLive(first.type, 'order', 'o-1'), [second]);
});

test('a plain update retaining a live start key wins over a staged update of the same saga', async () => {
  const store = new MemoryStore();
  const sagas = store.sagas.sagas;
  const original = saga('first', 'orders.Fulfilment|order=o-1');
  const staged = { ...original, version: 1, state: '{"staged":true}' };
  const plain = { ...original, version: 1, state: '{"plain":true}' };
  await sagas.insert(original);
  const tx = await store.begin();
  assert.equal(await sagas.update(staged, 0, tx), true);
  const competitor = await store.begin();
  await assert.rejects(sagas.update(plain, 0, competitor), MessageStoreConflictError);
  await store.rollback(competitor);
  assert.equal(await sagas.update(plain, 0, store.plain()), true);
  await assert.rejects(store.commit(tx), MessageStoreConflictError);
  assert.deepEqual(await sagas.findById(original.id), plain);
});

test('a plain update retaining the committed start key invalidates a staged handoff', async () => {
  const store = new MemoryStore();
  const sagas = store.sagas.sagas;
  const original = saga('first', 'orders.Fulfilment|order=o-1');
  const successor = { ...original, id: 'successor' };
  const plain = { ...original, version: 1, state: '{"plain":true}' };
  await sagas.insert(original);
  const tx = await store.begin();
  assert.equal(await sagas.update({ ...original, version: 1, ended: true, endedAtMs: BASE }, 0, tx), true);
  await sagas.insert(successor, tx);
  await assert.rejects(sagas.insert(successor, store.plain()), MessageStoreConflictError);
  assert.equal(await sagas.update(plain, 0, store.plain()), true);
  await assert.rejects(store.commit(tx), MessageStoreConflictError);
  assert.deepEqual(await sagas.findLive(original.type, 'order', 'o-1'), [plain]);
  assert.equal(await sagas.findById(successor.id), undefined);
});

test('a plain insert and delete invalidates a staged insert of the same failure', async () => {
  const store = new MemoryStore();
  const { failures } = store.sagas;
  const failure = {
    id: 'orders.Fulfilment:event-1',
    sagaType: 'orders.Fulfilment',
    eventId: 'event-1',
    eventType: 'orders.Placed',
    payload: '{}',
    headers: {},
    error: 'staged error',
    attempts: 1,
    firstFailedAtMs: BASE,
    lastFailedAtMs: BASE,
  };
  const tx = await store.begin();
  await failures.save(failure, tx);
  await failures.save({ ...failure, error: 'plain error' }, store.plain());
  assert.equal(await failures.delete(failure.id, store.plain()), true);
  assert.equal(await failures.find(failure.id), undefined);
  assert.deepEqual(await failures.find(failure.id, tx), failure);
  await assert.rejects(store.commit(tx), MessageStoreConflictError);
  assert.equal(await failures.find(failure.id), undefined);

  // The earlier delete does not make a new transaction stale; a staged delete stays private until commit.
  await store.transaction(() => failures.save(failure));
  const deleting = await store.begin();
  assert.equal(await failures.delete(failure.id, deleting), true);
  assert.equal(await failures.find(failure.id, deleting), undefined);
  assert.deepEqual(await failures.find(failure.id), failure);
  await store.commit(deleting);
  assert.equal(await failures.find(failure.id), undefined);
});

test('saga and processed markers share a transaction and a duplicate key space', async () => {
  const store = new MemoryStore();
  const { markers } = store.sagas;
  const first = marker('saga:orders.Fulfilment:event-1');
  const second = marker('saga:orders.Fulfilment:event-2');
  const tx = await store.begin();
  await markers.insert(first.id, first.type, BASE, tx);
  assert.equal(await markers.exists(first.id, tx), true);
  assert.equal(await store.processed.record(first, tx), false);
  assert.equal(await store.processed.exists(first.id), false);
  assert.equal(await store.processed.record(second, tx), true);
  await assert.rejects(markers.insert(second.id, second.type, BASE, tx), MessageStoreConflictError);
  await store.commit(tx);
  assert.equal(await store.processed.exists(first.id), true);
  assert.equal(await markers.exists(second.id), true);
});

test('a deadline claim commits independently and makes a concurrent cancellation stale', async () => {
  const store = new MemoryStore();
  const { deadlines } = store.sagas;
  const deadline = {
    id: 'd-1',
    sagaType: 'orders.Fulfilment',
    sagaId: 's-1',
    name: 'timeout',
    payload: undefined,
    payloadType: undefined,
    dueAtMs: BASE,
    status: 'SCHEDULED',
    claimedBy: undefined,
    claimedUntilMs: undefined,
    finishedAtMs: undefined,
    correlationId: '',
  };
  await deadlines.insert(deadline);
  await assert.rejects(
    store.transaction(async () => {
      await deadlines.cancelByName(deadline.sagaId, deadline.name, BASE);
      assert.equal(await deadlines.findScheduled(deadline.id), undefined);
      const claimed = await deadlines.claimDue('scheduler', BASE, BASE + 100);
      assert.equal(claimed.id, deadline.id);
      assert.equal(claimed.correlationId, undefined);
      await store.outbox.append(entry('must-rollback'));
    }),
    MessageStoreConflictError,
  );
  assert.equal((await deadlines.findScheduled(deadline.id)).claimedBy, 'scheduler');
  assert.equal(await deadlines.claimDue('other', BASE + 1, BASE + 100), undefined);
  assert.equal(await store.outbox.pending(), 0);
});

test('dispatch relay reads committed rows and its retry and lease survive a rollback', async () => {
  const store = new MemoryStore();
  const { dispatch } = store.sagas;
  const command = {
    id: 's-1:0',
    sagaId: 's-1',
    seq: 0,
    kind: 'COMMAND',
    type: 'orders.Reserve',
    payload: '{}',
    headers: {},
    routingKey: undefined,
    createdAtMs: BASE,
    dispatchedAtMs: undefined,
    attempts: 0,
    nextAttemptAtMs: undefined,
    failedAtMs: undefined,
    failureReason: undefined,
    failureMessage: undefined,
    noticePending: undefined,
    noticeAttempts: undefined,
    noticeNextAtMs: undefined,
  };
  await dispatch.record([command]);
  const abort = new Error('rollback');
  await assert.rejects(
    store.transaction(async () => {
      await dispatch.markDispatched(command.id, BASE);
      assert.deepEqual(await dispatch.nextPending(command.sagaId), command);
      assert.deepEqual(await dispatch.dueSagas(BASE, [], 1), [command.sagaId]);
      await dispatch.scheduleRetry(command.id, 1, BASE + 10);
      assert.equal(await dispatch.claimLease(command.sagaId, 'relay-a', BASE, BASE + 20), true);
      throw abort;
    }),
    abort,
  );
  assert.deepEqual(await dispatch.nextPending(command.sagaId), { ...command, attempts: 1, nextAttemptAtMs: BASE + 10 });
  assert.deepEqual(await dispatch.dueSagas(BASE, [], 1), []);
  assert.equal(await dispatch.claimLease(command.sagaId, 'relay-b', BASE + 10, BASE + 30), false);
});

test('a transaction that rolls back leaves no entry, and a committed one does', async () => {
  const store = new MemoryStore();
  await assert.rejects(
    store.transaction(async () => {
      await store.outbox.append(entry('rolled-back'));
      throw new Error('the handler failed');
    }),
    /the handler failed/,
  );
  assert.equal(await store.outbox.pending(), 0);
  assert.deepEqual(await store.outbox.claim('relay', 60_000, 10), []);

  await store.transaction(async () => {
    await store.outbox.append(entry('committed'));
  });
  assert.equal(await store.outbox.pending(), 1);
  assert.deepEqual(ids(await store.outbox.claim('relay', 60_000, 10)), ['committed']);
});

test('a nested transaction joins the outer one, and the binding reaches across an await', async () => {
  const store = new MemoryStore();
  await store.transaction(async (outer) => {
    assert.equal(currentTransaction(), outer);
    await tick();
    const joined = await store.transaction(async (inner) => {
      assert.equal(inner, outer, 'the nested call joins rather than opening a second');
      await store.outbox.append(entry('joined'));
      await tick();
      assert.equal(currentTransaction(), outer);
      return inner;
    });
    assert.equal(joined, outer);
    assert.equal(await store.outbox.pending(), 0, 'the joined write is not committed yet');
  });
  assert.equal(currentTransaction(), undefined);
  assert.equal(await store.outbox.pending(), 1, 'committed once');
  assert.deepEqual(ids(await store.outbox.claim('relay', 60_000, 10)), ['joined']);
});

test('a nested transaction that throws rolls the outer one back, once', async () => {
  const store = new MemoryStore();
  await assert.rejects(
    store.transaction(async () => {
      await store.outbox.append(entry('outer'));
      await store.transaction(async () => {
        await store.outbox.append(entry('inner'));
        throw new Error('the inner body failed');
      });
    }),
    /the inner body failed/,
  );
  assert.equal(await store.outbox.pending(), 0, 'one transaction, rolled back as a whole');
  assert.deepEqual(await store.outbox.claim('relay', 60_000, 10), []);
});

test('two concurrent tasks each see their own transaction and commit their own writes', async () => {
  const store = new MemoryStore();
  const seen = new Map();
  const task = (name, id) =>
    store.transaction(async (tx) => {
      await store.outbox.append(entry(id));
      await tick();
      assert.equal(currentTransaction(), tx);
      const claimed = await store.outbox.claim('relay', 60_000, 10);
      assert.equal(
        claimed.some((one) => one.id === id),
        false,
        `${name} does not see its own uncommitted write`,
      );
      seen.set(name, [tx, currentTransaction()]);
    });
  await Promise.all([task('a', 'from-a'), task('b', 'from-b')]);
  const [a, b] = [seen.get('a'), seen.get('b')];
  assert.notEqual(a[0], b[0], 'each task began its own');
  assert.equal(a[1], a[0], 'one task sees one transaction');
  assert.equal(b[1], b[0], 'the other task sees its own');
  assert.deepEqual(ids(await store.outbox.claim('relay', 60_000, 10)).sort(), ['from-a', 'from-b']);
});

test('two live transactions writing one record conflict, and another record is unaffected', async () => {
  const store = new MemoryStore();
  const first = await store.begin();
  const second = await store.begin();
  await store.outbox.append(entry('shared'), first);
  await assert.rejects(
    store.outbox.append(entry('shared'), first),
    (error) => error instanceof MessageStoreConflictError && /duplicate key/.test(error.message),
    'the transaction sees its own entry',
  );
  await assert.rejects(
    store.outbox.append(entry('shared'), second),
    (error) => error instanceof MessageStoreConflictError && /written by another transaction/.test(error.message),
  );
  await store.outbox.append(entry('only-second'), second);
  await store.rollback(first);
  await store.rollback(second);
  assert.equal(await store.outbox.pending(), 0);

  // The rollback released the record, so a later transaction may write it again.
  await store.transaction(async () => {
    await store.outbox.append(entry('shared'));
  });
  assert.deepEqual(ids(await store.outbox.claim('relay', 60_000, 10)), ['shared']);
});

test('a doomed transaction cannot commit, and neither of its writes lands', async () => {
  const store = new MemoryStore();
  const first = await store.begin();
  const second = await store.begin();
  await store.outbox.append(entry('shared'), first);
  await assert.rejects(
    store.outbox.append(entry('shared'), second),
    MessageStoreConflictError,
    'the second transaction met the first one and is doomed',
  );
  await store.outbox.append(entry('doomed-only'), second);
  await assert.rejects(
    store.commit(second),
    (error) => error instanceof MessageStoreConflictError && /write conflict/.test(error.message),
    'all or nothing: the doomed transaction cannot commit what it wrote before the conflict',
  );
  assert.equal(await store.outbox.pending(), 0, 'the doomed transaction committed nothing');
  await store.rollback(first);
  assert.equal(await store.outbox.pending(), 0, 'and the first transaction was abandoned');

  // Neither record stayed reserved: a later transaction writes both.
  await store.transaction(async () => {
    await store.outbox.append(entry('shared'));
    await store.outbox.append(entry('doomed-only'));
  });
  assert.deepEqual(ids(await store.outbox.claim('relay', 60_000, 10)).sort(), ['doomed-only', 'shared']);
});

test('a commit fails when a record it wrote was appended by another writer meanwhile', async () => {
  const store = new MemoryStore();
  const tx = await store.begin();
  await store.outbox.append(entry('raced'), tx);
  await store.outbox.appendNow(entry('raced'));
  await assert.rejects(
    store.commit(tx),
    (error) =>
      error instanceof MessageStoreConflictError && /changed since the transaction read it/.test(error.message),
  );
  assert.deepEqual(ids(await store.outbox.claim('relay', 60_000, 10)), ['raced'], 'the first writer keeps its entry');
});

test('a transaction that ended commits a later write at once, and never fails to roll back', async () => {
  const store = new MemoryStore();
  const tx = await store.begin();
  await store.commit(tx);
  await store.outbox.append(entry('after'), tx);
  assert.deepEqual(ids(await store.outbox.claim('relay', 60_000, 10)), ['after']);
  await store.rollback(tx);
});

test("another store's transaction is refused", async () => {
  const first = new MemoryStore();
  const second = new MemoryStore();
  const tx = await first.begin();
  await assert.rejects(
    second.outbox.append(entry('foreign'), tx),
    (error) => error instanceof MessageStoreFailedError && /another store's transaction/.test(error.message),
  );
  await assert.rejects(second.commit(tx), MessageStoreFailedError, 'a commit still refuses it');
  await first.rollback(tx);
});

test("a rollback of another store's transaction never fails", async () => {
  const first = new MemoryStore();
  const second = new MemoryStore();
  const tx = await first.begin();
  await second.rollback(tx);
  // The foreign rollback abandoned nothing: the owner still commits its write.
  await first.outbox.append(entry('mine'), tx);
  await first.commit(tx);
  assert.deepEqual(ids(await first.outbox.claim('relay', 60_000, 10)), ['mine']);
});

test('a claim takes (createdAtMs, seq) order, skips another owner, renews its own and expires on the clock', async () => {
  const time = clock();
  const store = new MemoryStore({ clock: time.now });
  await store.outbox.appendNow(entry('e1', { createdAtMs: BASE, seq: 2 }));
  await store.outbox.appendNow(entry('e2', { createdAtMs: BASE, seq: 1 }));
  await store.outbox.appendNow(entry('e3', { createdAtMs: BASE - 1_000, seq: 9 }));
  await store.outbox.appendNow(entry('e4', { createdAtMs: BASE + 1, seq: 0 }));

  const first = await store.outbox.claim('relay-a', 3_000, 2);
  assert.deepEqual(ids(first), ['e3', 'e2'], 'the oldest two, by (createdAtMs, seq)');
  const second = await store.outbox.claim('relay-b', 3_000, 10);
  assert.deepEqual(ids(second), ['e1', 'e4'], 'another owner gets what relay-a does not hold');
  assert.equal(second.find((one) => one.id === 'e1').attempts, 0);

  await store.outbox.markAttemptFailed('e3', 'the broker was unavailable');
  const again = await store.outbox.claim('relay-a', 3_000, 10);
  assert.deepEqual(ids(again), ['e3', 'e2'], "relay-a's own entries, again");
  assert.equal(again[0].attempts, 1, 'a retried entry counts the failed attempt');

  time.advance(2_999);
  assert.deepEqual(await store.outbox.claim('relay-c', 3_000, 10), [], 'held while the lease runs');
  time.advance(1);
  const reclaimed = await store.outbox.claim('relay-c', 3_000, 10);
  assert.deepEqual(ids(reclaimed), ['e3', 'e2', 'e1', 'e4'], 'the whole outbox once every lease has passed');
});

test('a claim refuses an empty owner', async () => {
  const store = new MemoryStore();
  await store.outbox.appendNow(entry('e1'));
  await assert.rejects(
    store.outbox.claim('', 60_000, 10),
    (error) => error instanceof MessageStoreInvalidMessageError && /non-empty claim owner/.test(error.message),
  );
  assert.equal(await store.outbox.pending(), 1, 'nothing claimed');
});

test('every committed append wakes a listener once, and an unsubscribe stops it', async () => {
  const store = new MemoryStore();
  let woke = 0;
  let bound;
  const unsubscribe = store.outbox.onAppend(() => {
    woke += 1;
    bound = currentTransaction();
  });
  await store.outbox.appendNow(entry('one'));
  assert.equal(woke, 1, 'appendNow commits at once and wakes');
  assert.equal(bound?.isNone ?? true, true, 'the listener runs with no transaction bound');

  await store.transaction(async () => {
    await store.outbox.append(entry('two'));
    assert.equal(woke, 1, 'not before the commit');
  });
  assert.equal(woke, 2, 'a committed append wakes once');

  await assert.rejects(
    store.transaction(async () => {
      await store.outbox.append(entry('three'));
      throw new Error('rolled back');
    }),
    /rolled back/,
  );
  assert.equal(woke, 2, 'a rolled-back append does not wake');

  await store.transaction(async () => {
    await store.outbox.append(entry('four'));
  });
  unsubscribe();
  unsubscribe();
  await store.outbox.appendNow(entry('five'));
  assert.equal(woke, 3, 'the unsubscribe stops the listener');
});

test('a wake started inside a transaction sees no transaction bound', async () => {
  const store = new MemoryStore();
  const bound = [];
  const unsubscribe = store.outbox.onAppend(() => {
    bound.push(currentTransaction());
  });
  try {
    await store.transaction(async (tx) => {
      await store.outbox.appendNow(entry('inside'));
      assert.equal(currentTransaction(), tx, 'the transaction is bound again once the wake returned');
    });
  } finally {
    unsubscribe();
  }
  assert.equal(bound.length, 1, 'the append woke the listener once');
  assert.equal(bound[0]?.isNone, true, "the listener saw NO_TRANSACTION, not the append's transaction");
});

test('pending and oldestPending ignore sent and failed entries', async () => {
  const store = new MemoryStore();
  assert.equal(await store.outbox.pending(), 0);
  assert.equal(await store.outbox.oldestPending(), undefined);
  for (const one of [
    entry('e3', { createdAtMs: BASE - 1_000, seq: 3 }),
    entry('e1', { createdAtMs: BASE - 3_000, seq: 1 }),
    entry('e2', { createdAtMs: BASE - 2_000, seq: 2 }),
  ]) {
    await store.outbox.appendNow(one);
  }
  assert.equal(await store.outbox.pending(), 3);
  assert.equal(await store.outbox.oldestPending(), BASE - 3_000);
  await store.outbox.claim('relay', 60_000, 3);
  assert.equal(await store.outbox.pending(), 3, 'held is pending');
  assert.equal(await store.outbox.oldestPending(), BASE - 3_000, 'held is pending');

  await store.outbox.markSent(['e1']);
  assert.equal(await store.outbox.pending(), 2, 'sent is not');
  assert.equal(await store.outbox.oldestPending(), BASE - 2_000);
  await store.outbox.markFailed('e2', 'the broker rejected it');
  assert.equal(await store.outbox.pending(), 1, 'failed is not');
  assert.equal(await store.outbox.oldestPending(), BASE - 1_000);
  await store.outbox.markAttemptFailed('e3', 'retry');
  assert.equal(await store.outbox.pending(), 1, 'a retried entry is still pending');
  await store.outbox.markSent(['e3']);
  assert.equal(await store.outbox.pending(), 0);
  assert.equal(await store.outbox.oldestPending(), undefined);
});

test('purge removes only the entries sent before its bound', async () => {
  const time = clock();
  const store = new MemoryStore({ clock: time.now });
  const [early, late, failed, pending] = [0, 1, 2, 3].map((seq) => entry(`purge-${seq}`, { seq }));
  for (const one of [early, late, failed, pending]) {
    await store.outbox.appendNow(one);
  }
  await store.outbox.claim('relay', 60_000, 10);
  await store.outbox.markSent([early.id]);
  time.advance(1_000);
  const bound = time.now();
  time.advance(1_000);
  await store.outbox.markSent([late.id]);
  await store.outbox.markFailed(failed.id, 'given up');

  assert.equal(await store.outbox.purge(bound), 1, 'only the early sent entry');
  assert.equal(await store.outbox.purge(bound), 0, 'purged once');
  const left = await store.outbox.claim('relay', 60_000, 10);
  assert.deepEqual(ids(left), [pending.id], 'the pending entry stays, the failed one is not claimed');
  await store.outbox.markSent([pending.id]);
  assert.equal(
    await store.outbox.purge(time.now() + 60_000),
    2,
    'the late and the pending entry once sent; never the failed one',
  );
});

test('a marker records once, and purge keeps what was recorded after its bound', async () => {
  const store = new MemoryStore();
  const first = marker('processor:orders.projector:event-1', {
    processor: 'orders.projector',
    source: 'orders.events',
    segment: '0',
    position: '42',
  });
  assert.equal(await store.processed.exists(first.id), false);
  await store.transaction(async () => {
    assert.equal(await store.processed.record(first), true);
    assert.equal(await store.processed.record(first), false, 'the transaction sees its own marker');
    assert.equal(await store.processed.exists(first.id), false, 'not committed yet');
  });
  assert.equal(await store.processed.exists(first.id), true);

  const duplicate = { ...first, type: 'orders.Other', processedAtMs: BASE - 1 };
  await store.transaction(async () => {
    assert.equal(await store.processed.record(duplicate), false, 'the id alone decides');
    assert.equal(await store.processed.record(marker('processor:orders.projector:event-2')), true);
  });

  const old = marker('processor:orders.projector:old', { processedAtMs: BASE - 3_600_000 });
  assert.equal(await store.processed.record(old), true, 'a marker outside any transaction commits at once');
  assert.equal(await store.processed.purge(BASE - 1_800_000), 1, 'the old marker only');
  assert.equal(await store.processed.exists(old.id), false);
  assert.equal(await store.processed.exists(first.id), true, 'the recent marker is kept');
  assert.equal(await store.processed.record(old), true, 'a purged id records again');
});

test('the processed purge keeps a marker recorded exactly at its bound', async () => {
  const store = new MemoryStore();
  const atBound = marker('processor:orders.projector:at-bound', { processedAtMs: BASE });
  const beforeBound = marker('processor:orders.projector:before-bound', { processedAtMs: BASE - 1 });
  assert.equal(await store.processed.record(atBound), true);
  assert.equal(await store.processed.record(beforeBound), true);
  assert.equal(await store.processed.purge(BASE), 1, 'only what was recorded before the bound');
  assert.equal(await store.processed.exists(atBound.id), true, 'a marker at the bound is kept');
  assert.equal(await store.processed.exists(beforeBound.id), false);
});

test('deleteMarkers removes the markers of its processor in its ranges and nothing else', async () => {
  const store = new MemoryStore();
  const processor = 'orders.projector';
  const delivered = (position, { segment = '0', source = 'orders.events', owner = processor } = {}) =>
    marker(`stage-one:${owner}:${source}:${segment}:${position}`, {
      processor: owner,
      source,
      segment,
      position,
    });
  const inRange = [
    delivered('3'),
    delivered('4'),
    delivered('5'),
    delivered('7'),
    delivered('10', { segment: '2' }),
    // Text order would keep this one: '9' sorts after '10' as text, before it by value.
    delivered('9', { segment: '3' }),
  ];
  const kept = [
    delivered('2'),
    delivered('6'),
    delivered('4', { segment: '1' }),
    delivered('4', { source: 'billing.events' }),
    delivered('4', { owner: 'billing.projector' }),
    delivered('9', { segment: '2' }),
    marker('saga:orders.Order:1'),
  ];
  for (const one of [...inRange, ...kept]) {
    await store.processed.record(one);
  }
  const ranges = [
    { source: 'orders.events', segment: '0', start: '3', until: '6' },
    { source: 'orders.events', segment: '0', start: '7', until: '8' },
    { source: 'orders.events', segment: '2', start: '10', until: '20' },
    { source: 'orders.events', segment: '3', start: '2', until: '10' },
  ];
  assert.equal(await store.processed.deleteMarkers(processor, []), 0, 'no ranges');
  assert.equal(await store.processed.deleteMarkers(processor, ranges), 6);
  for (const one of inRange) {
    assert.equal(await store.processed.exists(one.id), false, `${one.id} is deleted`);
  }
  for (const one of kept) {
    assert.equal(await store.processed.exists(one.id), true, `${one.id} is kept`);
  }
  assert.equal(await store.processed.deleteMarkers(processor, ranges), 0, 'deleted once');
});

test('a dead letter is gone once its retention passed, on every read', async () => {
  const time = clock();
  const store = new MemoryStore({ clock: time.now });
  const processor = 'orders.projector';
  const parked = letter(processor, '0', '1', 'order-1');
  assert.equal(await store.deadLetters.park(parked), 'new');
  time.set(parked.expireAtMs - 1);
  assert.deepEqual(await store.deadLetters.get(parked.id), parked, 'a letter just before its expiry');
  time.set(parked.expireAtMs);
  assert.equal(await store.deadLetters.get(parked.id), undefined, 'a letter at its expiry');
  assert.equal(await store.deadLetters.head(processor, 'order-1'), undefined, 'the head of an expired letter');
  assert.equal(await store.deadLetters.earlier(processor, 'order-1', '2'), undefined, 'an earlier expired letter');
  assert.deepEqual(
    await store.deadLetters.parkedKeys(processor, 'snodra.events', ['0']),
    new Set(),
    'the keys of an expired letter',
  );
  assert.deepEqual(await store.deadLetters.list(), [], 'the listing of an expired letter');
  assert.deepEqual(await store.deadLetters.summaries(processor), [], 'the summaries of an expired letter');
  assert.equal(await store.deadLetters.count(), 0, 'the count of an expired letter');
  assert.equal(await store.deadLetters.delete(parked.id), false, 'a delete of an expired letter');
  assert.equal(await store.deadLetters.deleteIn(parked.id), false, 'a transactional delete of an expired letter');
  assert.equal(
    await store.deadLetters.recordFailure(parked.id, { type: 'Boom', message: 'boom' }, BASE),
    false,
    'a failure of an expired letter',
  );
  assert.equal(await store.deadLetters.park(parked), 'new', 'a new park of an expired id');
});

test('the store keeps its own copy of a dead letter, in and out', async () => {
  const store = new MemoryStore({ clock: () => BASE });
  const parked = letter('orders.projector', '0', '1', 'order-1');
  const original = {
    ...parked,
    headers: { ...parked.headers },
    payload: parked.payload.slice(),
    error: { ...parked.error },
  };
  assert.equal(await store.deadLetters.park(parked), 'new');
  parked.headers.type = 'changed';
  parked.payload[0] = 0xff;
  parked.error.message = 'changed';
  assert.deepEqual(await store.deadLetters.get(parked.id), original, 'a caller changed what it parked');
  const read = await store.deadLetters.get(parked.id);
  read.headers.type = 'changed';
  read.payload[0] = 0xff;
  assert.deepEqual(await store.deadLetters.get(parked.id), original, 'a caller changed what it read');
});

test('a payload the outbox refuses is not appended, in a transaction or not', async () => {
  const store = new MemoryStore();
  await assert.rejects(
    store.outbox.appendNow(entry('refused', { payload: 'not json' })),
    (error) => error instanceof MessageStoreInvalidMessageError && error.message.includes("'orders.Placed'"),
  );
  await assert.rejects(
    store.transaction(async () => {
      await store.outbox.append(entry('refused', { payload: '[1,2]' }));
    }),
    MessageStoreInvalidMessageError,
  );
  assert.equal(await store.outbox.pending(), 0, 'nothing appended');
  assert.deepEqual(await store.outbox.claim('relay', 60_000, 10), []);
});

test('appendNow commits outside any transaction, even one that rolls back', async () => {
  const store = new MemoryStore();
  await assert.rejects(
    store.transaction(async () => {
      await store.outbox.appendNow(entry('now'));
      assert.deepEqual(ids(await store.outbox.claim('relay', 60_000, 10)), ['now'], 'committed at once');
      throw new Error('the transaction failed');
    }),
    /the transaction failed/,
  );
  assert.deepEqual(ids(await store.outbox.claim('relay', 60_000, 10)), ['now'], 'the append committed on its own');
});

test('the store keeps its own copies of an entry and of what a claim hands out', async () => {
  const store = new MemoryStore();
  const appended = entry('copied');
  await store.outbox.appendNow(appended);
  appended.payload[0] = 0x5b;
  appended.headers['snodra-correlation-id'] = 'changed';

  const claimed = await store.outbox.claim('relay-a', 3_000, 1);
  assert.equal(decoder.decode(claimed[0].payload), '{"amount":42}', 'the appended payload as given');
  assert.equal(claimed[0].headers['snodra-correlation-id'], 'correlation-copied');

  claimed[0].payload[0] = 0x5b;
  claimed[0].headers['snodra-correlation-id'] = 'changed again';
  const again = await store.outbox.claim('relay-a', 3_000, 1);
  assert.equal(decoder.decode(again[0].payload), '{"amount":42}', 'the claimed payload as stored');
  assert.equal(again[0].headers['snodra-correlation-id'], 'correlation-copied');
});

test('the application clock stamps what the store sets itself, through the option and useClock', async () => {
  const time = clock();
  const store = new MemoryStore({ clock: time.now });
  await store.outbox.appendNow(entry('stamped'));
  await store.outbox.claim('relay', 60_000, 1);
  time.set(BASE + 5_000);
  await store.outbox.markSent(['stamped']);
  assert.equal(await store.outbox.purge(BASE + 5_000), 0, 'not sent before its own time');
  assert.equal(await store.outbox.purge(BASE + 5_001), 1);

  const other = clock(BASE + 10_000);
  store.useClock(other.now);
  await store.outbox.appendNow(entry('second'));
  await store.outbox.claim('relay', 60_000, 1);
  other.advance(60_000);
  await store.outbox.markSent(['second']);
  assert.equal(await store.outbox.purge(BASE + 10_000 + 60_000), 0, 'stamped by the replacement clock');
  assert.equal(await store.outbox.purge(BASE + 10_000 + 60_001), 1);
});

test('background waits for the application to end', async () => {
  const store = new MemoryStore();
  const controller = new AbortController();
  let done = false;
  const running = store.background(controller.signal).then(() => {
    done = true;
  });
  await tick();
  assert.equal(done, false, 'nothing runs in the background');
  controller.abort();
  await running;
  assert.equal(done, true);
  await store.background(AbortSignal.abort());
});

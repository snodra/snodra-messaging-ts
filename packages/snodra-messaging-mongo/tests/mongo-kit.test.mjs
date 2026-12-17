/**
 * The MongoDB message store against a real single-node replica set: the message-store conformance
 * kit's twenty-eight checks (levels 2 to 4), and the rules the published layout and the store's ports pin that the kit
 * cannot see — a claim is one conditional `findOneAndUpdate` per entry in `(createdAt, seq)` order,
 * a transaction rolls back its entry and its marker together, a duplicate marker records `false`
 * rather than throwing, a committed append wakes the relay and a rolled-back one does not, the
 * times the store stamps itself are the application's clock, the digits-exact read path (a `Long` above
 * 2^53 written by another library comes back exact and is refused on decode, never rounded), and a
 * transaction's body run once under an injected transient or unknown-outcome error (the
 * `failCommand` fail point), an unknown commit is an ordinary failure, never committed again;
 * and at level 4, a saga handler run once per stage attempt, a parked failure changed after a
 * transactional read conflicting at once, a racing start conflicting at once, and an external call
 * outliving a rollback.
 *
 * https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#the-conformance-kit
 */

import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { BSON } from 'mongodb';
import {
  App,
  checkOutboxPayload,
  MemoryEventStore,
  MessageStoreConflictError,
  MessageStoreFailedError,
  MessageStoreInvalidMessageError,
  message,
  NoTelemetry,
  saga,
  t as shape,
} from 'snodra-messaging';
import {
  MESSAGE_STORE_CHECKS,
  MESSAGE_STORE_L3_CHECKS,
  MESSAGE_STORE_L4_CHECKS,
  runStoreConformance,
} from 'snodra-messaging/testing';
import { skipOrFail } from '../../../tests/support/containers.mjs';
import { mongo } from '../dist/index.js';
import { startMongo } from './support.mjs';

const { Int32, Long } = BSON;

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: false });

test('the MongoDB message store passes the kit and the store’s rules on a replica set', {
  timeout: 900_000,
}, async (t) => {
  if (!skipOrFail(t)) return;
  const server = await startMongo();
  const stores = [];
  const open = async (database) => {
    const store = mongo({ uri: server.uri, database });
    stores.push(store);
    await store.initSchema();
    return store;
  };
  try {
    await t.test('all thirty kit checks pass', async () => {
      assert.equal(MESSAGE_STORE_CHECKS.length, 9, 'the kit’s nine level-2 checks');
      assert.equal(MESSAGE_STORE_L3_CHECKS.length, 9, 'the kit’s nine level-3 checks');
      assert.equal(MESSAGE_STORE_L4_CHECKS.length, 12, 'the kit’s twelve level-4 checks');
      const store = await open(server.database());
      await runStoreConformance(() => store, { level: 4 });
    });

    await t.test('a claim is one conditional findOneAndUpdate per entry, in (createdAt, seq) order', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const base = Date.now() - 60_000;
        const entries = [entry('kit.Claim', base, 2), entry('kit.Claim', base, 1), entry('kit.Claim', base - 1_000, 9)];
        for (const appended of entries) {
          await store.outbox.appendNow(appended);
        }
        const db = client.db(database);
        await db.command({ profile: 2 });
        const owner = `relay-${randomUUID()}`;
        let claimed;
        try {
          claimed = await store.outbox.claim(owner, 60_000, 10);
        } finally {
          await db.command({ profile: 0 });
        }
        assert.deepEqual(
          claimed.map((got) => got.id),
          [entries[2].id, entries[1].id, entries[0].id],
          'the claim returns its entries in (createdAt, seq) order',
        );
        const commands = async () =>
          (await db.collection('system.profile').find({}).toArray())
            .map((profile) => profile.command)
            .filter((command) => command?.findAndModify === 'outbox' || command?.find === 'outbox');
        await eventually(async () => {
          const takes = (await commands()).filter((command) => command?.update?.$set?.owner === owner);
          return takes.length === 3;
        }, 'the profile shows the claim’s three findAndModify commands');
        const all = await commands();
        const takes = all.filter((command) => command?.update?.$set?.owner === owner);
        assert.equal(takes.length, 3, 'one findOneAndUpdate per entry, never one updateMany for the lease');
        for (const take of takes) {
          assert.equal(take.query.sentAt, null, 'the filter matches an unsent entry');
          assert.equal(take.query.failedAt, null, 'the filter matches an unfailed entry');
          assert.equal(Array.isArray(take.query.$or), true, 'the filter matches only a claimable entry');
          assert.equal(take.query._id !== undefined, true, 'the filter names the one entry');
          assert.deepEqual(take.update.$set, { owner, leaseUntil: take.update.$set.leaseUntil }, 'the update takes it');
        }
        const finds = all.filter((command) => command?.find === 'outbox');
        assert.ok(finds.length >= 1, 'the candidates come from a find');
        assert.deepEqual(
          Object.entries(finds[0].sort),
          [
            ['createdAt', 1],
            ['seq', 1],
          ],
          'the candidates are sorted by (createdAt, seq)',
        );
        await store.outbox.markSent(claimed.map((got) => got.id));
      } finally {
        await client.close();
      }
    });

    await t.test('a transaction rolls back both the entry and the marker', async () => {
      const database = server.database();
      const store = await open(database);
      const rolledBack = entry('kit.RolledBack', Date.now(), 1);
      const marker = processedMarker();
      await assert.rejects(
        store.transaction(async (tx) => {
          await store.outbox.append(rolledBack, tx);
          assert.equal(await store.processed.record(marker, tx), true, 'the marker is written in the transaction');
          throw new Error('roll this transaction back');
        }),
        /roll this transaction back/,
      );
      assert.deepEqual(await store.outbox.claim('relay-a', 60_000, 10), [], 'the entry rolled back');
      assert.equal(await store.processed.exists(marker.id), false, 'the marker rolled back');

      const committed = entry('kit.Committed', Date.now(), 2);
      await store.transaction(async (tx) => {
        await store.outbox.append(committed, tx);
        assert.equal(await store.processed.record(marker, tx), true, 'a rolled-back marker records again');
      });
      const claimed = await store.outbox.claim('relay-a', 60_000, 10);
      assert.deepEqual(
        claimed.map((got) => got.id),
        [committed.id],
        'the committed entry is there',
      );
      assert.equal(await store.processed.exists(marker.id), true, 'the committed marker is there');
      await store.outbox.markSent([committed.id]);
    });

    await t.test('a second record of one marker returns false rather than throwing', async () => {
      const database = server.database();
      const store = await open(database);
      const marker = processedMarker();
      assert.equal(await store.processed.record(marker), true, 'the first record wins');
      assert.equal(await store.processed.record(marker), false, 'the second is false, not a duplicate-key error');
      assert.equal(await store.processed.exists(marker.id), true);
      // A duplicate inside a transaction spoils it, as the layout says: the caller aborts it.
      await assert.rejects(
        store.transaction(async (tx) => {
          assert.equal(await store.processed.record(marker, tx), false, 'the duplicate is reported as false');
          throw new Error('abort the spoiled transaction');
        }),
        /abort the spoiled transaction/,
      );
      assert.equal(await store.processed.exists(marker.id), true, 'the first marker stays');
    });

    await t.test('a committed append wakes the relay, a rolled-back one does not', async () => {
      const database = server.database();
      const store = await open(database);
      let wakes = 0;
      const unsubscribe = store.outbox.onAppend(() => {
        wakes += 1;
      });
      const alone = entry('kit.Wake', Date.now(), 1);
      await store.outbox.appendNow(alone);
      await eventually(() => wakes === 1, 'an append on its own wakes the relay');
      const inTransaction = entry('kit.Wake', Date.now(), 2);
      await store.transaction(async (tx) => {
        await store.outbox.append(inTransaction, tx);
      });
      await eventually(() => wakes === 2, 'a committed transaction’s append wakes the relay');
      await assert.rejects(
        store.transaction(async (tx) => {
          await store.outbox.append(entry('kit.Wake', Date.now(), 3), tx);
          throw new Error('roll back');
        }),
        /roll back/,
      );
      await sleep(500);
      assert.equal(wakes, 2, 'a rolled-back append wakes nobody');
      unsubscribe();
      const afterUnsubscribe = entry('kit.Wake', Date.now(), 4);
      await store.outbox.appendNow(afterUnsubscribe);
      await sleep(500);
      assert.equal(wakes, 2, 'the unsubscribed wake is not called');
      await store.outbox.markSent([alone.id, inTransaction.id, afterUnsubscribe.id]);
    });

    await t.test('the times the store stamps itself are the application’s clock', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const fixed = 1_800_000_000_000;
        store.useClock(() => fixed);
        const sent = entry('kit.Clock', fixed, 1);
        const failed = entry('kit.Clock', fixed, 2);
        await store.outbox.appendNow(sent);
        await store.outbox.appendNow(failed);
        const claimed = await store.outbox.claim('relay-a', 5_000, 10);
        assert.deepEqual(claimed.map((got) => got.id).sort(), [sent.id, failed.id].sort());
        const outbox = client.db(database).collection('outbox');
        const held = await outbox.findOne({ _id: sent.id });
        assert.equal(held.leaseUntil.getTime(), fixed + 5_000, 'the lease is now plus the lease');
        await store.outbox.markSent([sent.id]);
        assert.equal((await outbox.findOne({ _id: sent.id })).sentAt.getTime(), fixed, 'the send is the clock');
        await store.outbox.markFailed(failed.id, 'given up');
        assert.equal((await outbox.findOne({ _id: failed.id })).failedAt.getTime(), fixed, 'the failure is the clock');
        const marker = processedMarker();
        await store.processed.record(marker);
        const stored = await client.db(database).collection('processed_events').findOne({ _id: marker.id });
        assert.equal(stored.processedAt.getTime(), marker.processedAtMs, 'a marker keeps the time it was handed');
      } finally {
        await client.close();
      }
    });

    await t.test('a Long above 2^53 comes back exact and passes the outbox check', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const big = randomUUID();
        // Another library wrote this entry: its payload holds a BSON long above 2^53, which no
        // JavaScript number holds. The store must return its digits, never a rounded number.
        await client
          .db(database)
          .collection('outbox')
          .insertOne({
            _id: big,
            type: 'kit.Big',
            key: null,
            headers: {},
            payload: { n: Long.fromString('9007199254740993') },
            createdAt: new Date(),
            seq: Long.fromNumber(1),
            attempts: new Int32(0),
            sentAt: null,
            failedAt: null,
          });
        const claimed = (await store.outbox.claim('relay-a', 60_000, 100)).find((got) => got.id === big);
        assert.ok(claimed !== undefined, 'the directly written entry is claimed');
        const payload = decoder.decode(claimed.payload);
        assert.ok(payload.includes('9007199254740993'), `the integer is exact: ${payload}`);
        assert.ok(!payload.includes('9007199254740992'), `the store did not round it: ${payload}`);
        assert.doesNotThrow(
          () => checkOutboxPayload(claimed.type, claimed.payload),
          'signed 64-bit integers are accepted',
        );
        assert.throws(
          () => checkOutboxPayload(claimed.type, encoder.encode('{"n":9223372036854775808}')),
          MessageStoreInvalidMessageError,
          'the check refuses an integer outside the signed 64-bit range',
        );
        await store.outbox.markSent([big]);
      } finally {
        await client.close();
      }
    });

    await t.test('a transaction runs its body once: the driver never retries it', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const marker = (label) => ({
          id: `processor:kit:${label}:${randomUUID()}`,
          type: 'kit.Once',
          processedAtMs: 1,
        });
        // A transient conflict at commit: the driver's withTransaction would run the body again.
        const atCommit = marker('commit');
        let runs = 0;
        let fired = await withFailPoint(
          client,
          { failCommands: ['commitTransaction'], errorCode: 112, errorLabels: ['TransientTransactionError'] },
          () =>
            assert.rejects(
              store.transaction(async (tx) => {
                runs += 1;
                await store.processed.record(atCommit, tx);
              }),
              MessageStoreConflictError,
              'a transient commit failure is the conflict, once',
            ),
        );
        assert.equal(fired, 1, 'the commit failed once');
        assert.equal(runs, 1, 'the body ran once');
        assert.equal(await store.processed.exists(atCommit.id), false, 'and rolled back');

        // A transient error inside the body: again the conflict, the body never run again.
        const inBody = marker('body');
        runs = 0;
        fired = await withFailPoint(
          client,
          { failCommands: ['insert'], errorCode: 112, errorLabels: ['TransientTransactionError'] },
          () =>
            assert.rejects(
              store.transaction(async (tx) => {
                runs += 1;
                await store.processed.record(inBody, tx);
              }),
              MessageStoreConflictError,
            ),
        );
        assert.equal(fired, 1, 'the insert failed once');
        assert.equal(runs, 1, 'the body ran once');
        assert.equal(await store.processed.exists(inBody.id), false, 'and rolled back');

        // A commit whose outcome is unknown is an ordinary failure: the store does not commit again.
        const unknown = marker('unknown');
        runs = 0;
        fired = await withFailPoint(
          client,
          { failCommands: ['commitTransaction'], errorCode: 91, errorLabels: ['UnknownTransactionCommitResult'] },
          () =>
            assert.rejects(
              store.transaction(async (tx) => {
                runs += 1;
                await store.processed.record(unknown, tx);
              }),
              MessageStoreFailedError,
            ),
        );
        assert.equal(fired, 1, 'the commit failed once with an unknown outcome');
        assert.equal(runs, 1, 'the body ran once');
        assert.equal(await store.processed.exists(unknown.id), false, 'the commit was not retried');

        // The explicit begin/commit pair reports a transient commit as the conflict and does not commit again.
        const explicit = await store.begin();
        const explicitMarker = marker('explicit');
        await store.processed.record(explicitMarker, explicit);
        fired = await withFailPoint(
          client,
          { failCommands: ['commitTransaction'], errorCode: 112, errorLabels: ['TransientTransactionError'] },
          () => assert.rejects(store.commit(explicit), MessageStoreConflictError),
        );
        assert.equal(fired, 1, 'the explicit commit failed once');
        assert.equal(await store.processed.exists(explicitMarker.id), false, 'and nothing committed');

        const explicitUnknown = await store.begin();
        const explicitUnknownMarker = marker('explicit-unknown');
        await store.processed.record(explicitUnknownMarker, explicitUnknown);
        fired = await withFailPoint(
          client,
          { failCommands: ['commitTransaction'], errorCode: 91, errorLabels: ['UnknownTransactionCommitResult'] },
          () => assert.rejects(store.commit(explicitUnknown), MessageStoreFailedError),
        );
        assert.equal(fired, 1, 'an unknown explicit commit is an ordinary failure, not retried');
        assert.equal(await store.processed.exists(explicitUnknownMarker.id), false, 'nothing committed there either');
      } finally {
        await client.close();
      }
    });

    await t.test('a saga handler runs once per attempt of the saga stage, never again below it', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      const Placed = message('orders.OrderPlaced', { shape: shape.object({ id: shape.string() }) });
      const runs = [];
      let conflicts = 0;
      const telemetry = new NoTelemetry();
      telemetry.sagaEvent = (_type, outcome) => {
        if (outcome === 'conflict') conflicts += 1;
      };
      const app = new App(
        { serviceName: 'orders-service', hubEnabled: false, consumerEnabled: false, outboxEnabled: false },
        { store, eventStore: new MemoryEventStore(), telemetry },
      );
      app.saga(
        saga('orders.Payment', { state: shape.object({ n: shape.integer() }) })
          .initial(() => ({ n: 0 }))
          .start(Placed, { association: 'id' }, (state) => {
            runs.push(state.n);
            state.n += 1;
          }),
      );
      await app.start();
      try {
        // A transient commit failure: the stage counts a conflict and runs its next attempt.
        await withFailPoint(
          client,
          { failCommands: ['commitTransaction'], errorCode: 112, errorLabels: ['TransientTransactionError'] },
          () => app.acceptExternal('partner', 'order-1', Placed({ id: 'order-1' })),
        );
        assert.deepEqual(
          { runs: runs.length, conflicts },
          { runs: 2, conflicts: 1 },
          'the stage saw the conflict, and the handler ran once per stage attempt, never again inside one',
        );
        // An unknown commit outcome is an ordinary failure: the commit is not retried and no
        // conflict is counted.
        conflicts = 0;
        runs.length = 0;
        const fired = await withFailPoint(
          client,
          { failCommands: ['commitTransaction'], errorCode: 91, errorLabels: ['UnknownTransactionCommitResult'] },
          () =>
            assert.rejects(
              app.acceptExternal('partner', 'order-2', Placed({ id: 'order-2' })),
              MessageStoreFailedError,
            ),
        );
        assert.equal(fired, 1, 'the commit failed once');
        assert.deepEqual([runs.length, conflicts], [1, 0], 'one run, no conflict');
        const live = await store.sagas.sagas.findLive('orders.Payment', 'id', 'order-2');
        assert.equal(live.length, 0, 'nothing committed');
      } finally {
        await app.shutdown();
        await client.close();
      }
    });

    await t.test('a failure read in a transaction is the one its write changes, or the write conflicts', async () => {
      const store = await open(server.database());
      const { failures } = store.sagas;
      const now = Date.now();
      const parked = () => {
        const eventId = randomUUID();
        return {
          id: `orders.Payment:${eventId}`,
          sagaType: 'orders.Payment',
          eventId,
          eventType: 'orders.OrderPlaced',
          payload: '{"id":"o-1"}',
          headers: { correlationId: 'c-1' },
          error: 'boom',
          attempts: 2,
          firstFailedAtMs: now,
          lastFailedAtMs: now,
        };
      };
      // Each change another writer makes after the read: the transaction's write then fails at once.
      const changes = {
        'updated by a failed retry': (failure) => failures.failedAgain(failure.id, 'again', 1, now + 1),
        deleted: (failure) => failures.delete(failure.id),
        'replaced by an identical failure': async (failure) => {
          await failures.delete(failure.id);
          await failures.save(failure);
        },
      };
      for (const [change, apply] of Object.entries(changes)) {
        for (const write of ['delete', 'failedAgain']) {
          const failure = parked();
          await failures.save(failure);
          const tx = await store.begin();
          try {
            assert.deepEqual(await failures.find(failure.id, tx), failure);
            await apply(failure);
            const started = performance.now();
            await assert.rejects(
              write === 'delete'
                ? failures.delete(failure.id, tx)
                : failures.failedAgain(failure.id, 'x', 1, now + 2, tx),
              MessageStoreConflictError,
              `${write} after the failure was ${change}`,
            );
            assert.ok(performance.now() - started < 1_000, 'the conflict is at once');
          } finally {
            await store.rollback(tx);
          }
        }
      }
      // Unchanged, the read failure is deleted; a plain update meanwhile waits for the commit and
      // then finds it gone.
      const failure = parked();
      await failures.save(failure);
      const tx = await store.begin();
      let bookkeeping;
      try {
        assert.deepEqual(await failures.find(failure.id, tx), failure);
        assert.equal(await failures.delete(failure.id, tx), true);
        bookkeeping = settledOf(failures.failedAgain(failure.id, 'again', 1, now + 1));
        await sleep(300);
        assert.equal(await Promise.race([bookkeeping, 'pending']), 'pending', 'the plain update waits for the commit');
        await store.commit(tx);
      } finally {
        await store.rollback(tx);
      }
      assert.deepEqual(await bookkeeping, { status: 'fulfilled', value: false }, 'a deleted failure is never updated');
      assert.equal(await failures.find(failure.id), undefined);
    });

    await t.test('a start races at once, names no start key, and an external call outlives a rollback', async () => {
      const store = await open(server.database());
      const { sagas } = store.sagas;
      const now = Date.now();
      const startKey = `orders.Payment|orderId=${randomUUID()}`;
      const contender = () => ({
        id: randomUUID(),
        type: 'orders.Payment',
        state: '{}',
        associations: [],
        startKey,
        ended: false,
        endedAtMs: undefined,
        version: 0,
        createdAtMs: now,
        updatedAtMs: now,
      });
      const first = await store.begin();
      const second = await store.begin();
      try {
        await sagas.insert(contender(), first);
        const started = performance.now();
        await assert.rejects(sagas.insert(contender(), second), (error) => {
          assert.ok(error instanceof MessageStoreConflictError, `a conflict, got ${error?.constructor?.name}`);
          return true;
        });
        assert.ok(performance.now() - started < 1_000, 'the losing start does not wait for the winner');
        await store.commit(first);
      } finally {
        await store.rollback(second);
        await store.rollback(first);
      }
      await assert.rejects(
        store.transaction(() => sagas.insert(contender())),
        (error) => {
          assert.ok(error instanceof MessageStoreConflictError);
          assert.ok(!error.message.includes(startKey), `the message names no start key: ${error.message}`);
          return true;
        },
      );
      // Two live instances started with forceNew hold no start key, so they never collide.
      await store.transaction(async () => {
        await sagas.insert({ ...contender(), startKey: undefined });
        await sagas.insert({ ...contender(), startKey: undefined });
      });

      const key = `orders-${randomUUID()}`;
      await assert.rejects(
        store.transaction(async () => {
          await store.external.insert({
            key,
            status: 'IN_PROGRESS',
            reply: undefined,
            error: undefined,
            attempts: 1,
            updatedAtMs: now,
            leaseUntilMs: now + 60_000,
            owner: 'owner-1',
          });
          throw new Error('roll the handler back');
        }),
        /roll the handler back/,
      );
      assert.equal((await store.external.find(key))?.owner, 'owner-1', 'the call outlived the rollback');
    });

    await t.test('the store runs nothing in the background and closes on shutdown', async () => {
      const store = await open(server.database());
      const controller = new AbortController();
      const running = store.background(controller.signal);
      controller.abort();
      await running;
      await assert.rejects(store.outbox.pending(), /closed/, 'a closed store refuses its ports');
      await store.close();
    });
  } finally {
    for (const store of stores) {
      await store.close().catch(() => undefined);
    }
    await server.container.stop();
  }
});

let sequence = 0;

/** One outbox entry of the test. */
function entry(type, createdAtMs, seq) {
  const number = sequence;
  sequence += 1;
  return {
    id: randomUUID(),
    type,
    key: `key-${number}`,
    headers: { correlationId: randomUUID(), userId: '' },
    payload: encoder.encode(JSON.stringify({ seq: number, text: 'é', nested: { ok: true } })),
    createdAtMs,
    seq,
    attempts: 0,
  };
}

/** A marker that carries no position. */
function processedMarker() {
  return { id: `processor:kit:${randomUUID()}`, type: 'kit.Happened', processedAtMs: Date.now() };
}

/**
 * Runs `body` with the `failCommand` fail point on, once, for the store's client only (its
 * `appName`), and returns how many times the fail point fired: the `count` the server reports when
 * the fail point is turned off.
 */
async function withFailPoint(client, data, body) {
  const admin = client.db('admin');
  const before = await admin.command({
    configureFailPoint: 'failCommand',
    mode: { times: 1 },
    data: { ...data, appName: 'snodra-messaging' },
  });
  let after;
  try {
    await body();
  } finally {
    after = await admin.command({ configureFailPoint: 'failCommand', mode: 'off' });
  }
  return Number(after.count) - Number(before.count);
}

/** `promise`'s outcome as a value, so a test can hold it without an unhandled rejection. */
function settledOf(promise) {
  return promise.then(
    (value) => ({ status: 'fulfilled', value }),
    (reason) => ({ status: 'rejected', reason }),
  );
}

/** Waits until `accept()` holds, at most `timeoutMs`; fails naming `what` otherwise. */
async function eventually(accept, what, timeoutMs = 15_000) {
  const deadline = performance.now() + timeoutMs;
  while (performance.now() < deadline) {
    if (await accept()) {
      return;
    }
    await sleep(100);
  }
  assert.fail(`${what}: not within ${timeoutMs / 1000} s`);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

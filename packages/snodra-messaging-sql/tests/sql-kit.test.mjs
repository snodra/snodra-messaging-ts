import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import pg from 'pg';
import {
  App,
  checkOutboxPayload,
  currentTransaction,
  MemoryEventStore,
  MemoryStore,
  MessageStoreConflictError,
  MessageStoreInvalidMessageError,
  message,
  t as shape,
} from 'snodra-messaging';
import { runStoreConformance } from 'snodra-messaging/testing';
import { skipOrFail, startContainer } from '../../../tests/support/containers.mjs';
import { sql } from '../dist/index.js';

// The SQL message store against both real engines: the message-store conformance kit's nine
// level-2, eight level-3 and eleven level-4 checks, and the rules the published SQL layout pins that the kit cannot
// see — the service's own statement in the store's transaction, a claim that skips a row another
// transaction holds (`FOR UPDATE SKIP LOCKED`) in `(created_at, seq)` order, READ COMMITTED, the
// PostgreSQL NOTIFY wake-up and MySQL's poll, the bounds and U+0000, the digits-exact read path (JSON as
// text, so an integer above 2^53 is returned exactly and refused by the strict decoder, never
// rounded), and the dead letters' and the processor control's columns.
//
// https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#the-sql-layout

const POSTGRES_IMAGE = 'postgres@sha256:2006493727bd5277eece187319af1ef82b4cf82cf4fc1ed00da0775b646ac2a4';
const MYSQL_IMAGE = 'mysql@sha256:0426ec38c7a10aa45ba383887df7878f74ee70e2fd589c7b69207f3577901903';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

test('the SQL message store passes the kit and the layout’s rules on PostgreSQL and MySQL', {
  timeout: 900_000,
}, async (t) => {
  if (!skipOrFail(t)) return;
  const [postgres, mysqlServer] = await Promise.all([startPostgres(), startMySQL()]);
  const stores = [];
  const open = (url, driver, settings = {}) => {
    const store = sql({ url, dialect: driver === 'postgres' ? 'postgresql' : 'mysql', ...settings });
    stores.push(store);
    return store;
  };
  try {
    for (const [driver, server] of [
      ['postgres', postgres],
      ['mysql', mysqlServer],
    ]) {
      await t.test(
        `${driver}: aborted ingress rolls back an independently held handle`,
        { timeout: 5000 },
        async () => {
          const store = sql({
            dialect: driver === 'postgres' ? 'postgresql' : 'mysql',
            url: server.url(await server.createDatabase()),
            maxConnections: 2,
          });
          stores.push(store);
          await store.initSchema();
          const app = new App(
            { serviceName: 'orders-service', hubEnabled: false, consumerEnabled: false, outboxEnabled: false },
            {
              store,
              eventStore: new MemoryEventStore(),
            },
          );
          const Event = message('orders.Placed', { shape: shape.object({}) });
          const entered = Promise.withResolvers();
          const released = Promise.withResolvers();
          const controller = new AbortController();
          let held;
          app.eventHandler(Event, async () => {
            held = await store.begin();
            await store.outbox.append(outboxEntry('orders.Unwanted'), held);
            entered.resolve();
            await released.promise;
            await store.rollback(held);
          });
          await app.start();
          const delivery = assert.rejects(
            app.acceptExternal('partner', 'one', Event({}), { signal: controller.signal }),
            { name: 'AbortError' },
          );
          await entered.promise;
          controller.abort();
          let timer;
          let first;
          try {
            await delivery;
            first = await store.begin();
            const checkout = store.begin();
            try {
              await Promise.race([
                checkout,
                new Promise((_, reject) => {
                  timer = setTimeout(
                    () => reject(new Error('abandoned independent handle still holds a connection')),
                    2000,
                  );
                }),
              ]);
            } finally {
              await store.rollback(held);
              await store.rollback(await checkout);
            }
            const rows = await first.inner.query('SELECT COUNT(*) AS n FROM snodra_outbox');
            assert.equal(Number(rows[0].n), 0);
          } finally {
            clearTimeout(timer);
            if (first) await store.rollback(first);
            released.resolve();
            await app.shutdown();
          }
        },
      );
      await t.test(
        `${driver}: aborted ingress releases its session ahead of a queued independent checkout`,
        async () => {
          const store = sql({
            dialect: driver === 'postgres' ? 'postgresql' : 'mysql',
            url: server.url(await server.createDatabase()),
            maxConnections: 2,
          });
          stores.push(store);
          await store.initSchema();
          const held = await store.begin();
          const app = new App(
            { serviceName: 'orders-service', hubEnabled: false, consumerEnabled: false, outboxEnabled: false },
            {
              store,
              eventStore: new MemoryEventStore(),
            },
          );
          const Event = message('orders.Placed', { shape: shape.object({}) });
          const queued = Promise.withResolvers();
          const controller = new AbortController();
          const entry = outboxEntry('orders.Unwanted');
          app.eventHandler(Event, async () => {
            const writing = store.outbox.appendNow(entry);
            queued.resolve();
            await writing;
          });
          await app.start();
          const delivery = assert.rejects(
            app.acceptExternal('partner', 'one', Event({}), { signal: controller.signal }),
            { name: 'AbortError' },
          );
          await queued.promise;
          controller.abort();
          let timer;
          try {
            await Promise.race([
              delivery,
              new Promise((_, reject) => {
                timer = setTimeout(() => reject(new Error('outer rollback waited for queued checkout')), 2000);
              }),
            ]);
            // With the other session still held, this probe also detects a leaked late checkout.
            await store.transaction(async (tx) => {
              const rows = await tx.inner.query('SELECT COUNT(*) AS n FROM snodra_outbox');
              assert.equal(Number(rows[0].n), 0);
            });
          } finally {
            clearTimeout(timer);
            await store.rollback(held);
            await delivery;
            await app.shutdown();
          }
        },
      );
      for (const direction of ['independent waits for the handler', 'handler waits for the independent']) {
        await t.test(`${driver}: aborted ingress breaks a row-lock cycle where the ${direction}`, async () => {
          const url = server.url(await server.createDatabase());
          const store = sql({ dialect: driver === 'postgres' ? 'postgresql' : 'mysql', url, maxConnections: 4 });
          stores.push(store);
          await store.initSchema();
          await lockedRow(driver, url);
          const app = ingressApp(store);
          const Event = message('orders.Placed', { shape: shape.object({}) });
          const blocked = Promise.withResolvers();
          const outcome = { issued: undefined, settled: false };
          const controller = new AbortController();
          let held;
          app.eventHandler(Event, async () => {
            const outer = currentTransaction();
            held = await store.begin();
            const bump = (tx) => tx.inner.query('UPDATE orders_rows SET n = n + 1 WHERE id = 1');
            if (direction === 'independent waits for the handler') {
              await bump(outer);
              outcome.issued = settledOf(bump(held));
            } else {
              await bump(held);
              outcome.issued = settledOf(bump(outer));
            }
            void outcome.issued.then(() => {
              outcome.settled = true;
            });
            await waitForLockWait(driver, url);
            blocked.resolve();
            await outcome.issued;
            return new Promise(() => {});
          });
          await app.start();
          const delivery = assert.rejects(
            app.acceptExternal('partner', 'one', Event({}), { signal: controller.signal }),
            { name: 'AbortError' },
          );
          await blocked.promise;
          controller.abort();
          let timer;
          try {
            await Promise.race([
              Promise.all([
                // The delivery joins the independent statement before it settles, not only shutdown.
                delivery.then(() => assert.equal(outcome.settled, true)),
                app.shutdown(),
              ]),
              new Promise((_, reject) => {
                timer = setTimeout(() => reject(new Error('shutdown waited on a row-lock cycle')), 5000);
              }),
            ]);
          } finally {
            clearTimeout(timer);
          }
          // The statement issued before cleanup finished on its own session, then both rolled back.
          assert.equal((await outcome.issued).status, 'fulfilled');
          await assert.rejects(held.inner.query('SELECT 1'), /already ended/);
          assert.equal(await rowValue(driver, url), 0);
          assert.equal(
            Number((await rawQuery(driver, url, 'SELECT COUNT(*) AS n FROM snodra_processed_events'))[0].n),
            0,
          );
        });
      }
      await t.test(`${driver}: a session refuses statements once its transaction ended`, async () => {
        const url = server.url(await server.createDatabase());
        const store = sql({ dialect: driver === 'postgres' ? 'postgresql' : 'mysql', url, maxConnections: 2 });
        stores.push(store);
        await store.initSchema();
        await lockedRow(driver, url);
        // One connection stays held: the next transaction gets the very backend the retained session used.
        const other = await store.begin();
        for (const [round, end] of ['commit', 'rollback'].entries()) {
          const retained = await store.begin();
          await store[end](retained);
          const next = await store.begin();
          try {
            // Unfenced, this statement would run inside `next` and commit with it.
            await assert.rejects(
              retained.inner.query('UPDATE orders_rows SET n = n + 1 WHERE id = 1'),
              /already ended/,
            );
            await next.inner.query('UPDATE orders_rows SET n = n + 10 WHERE id = 1');
            await store.commit(next);
          } finally {
            await store.rollback(next);
          }
          assert.equal(await rowValue(driver, url), 10 * (round + 1));
        }
        await store.rollback(other);
      });
      await t.test(
        `${driver}: a retained handle cannot write through the recycled connection after ingress cleanup`,
        async () => {
          const url = server.url(await server.createDatabase());
          const store = sql({ dialect: driver === 'postgres' ? 'postgresql' : 'mysql', url, maxConnections: 2 });
          stores.push(store);
          await store.initSchema();
          await lockedRow(driver, url);
          const app = ingressApp(store);
          const Event = message('orders.Placed', { shape: shape.object({}) });
          const entered = Promise.withResolvers();
          const controller = new AbortController();
          let retained;
          app.eventHandler(Event, async () => {
            retained = await store.begin();
            entered.resolve();
            return new Promise(() => {});
          });
          await app.start();
          try {
            const delivery = assert.rejects(
              app.acceptExternal('partner', 'one', Event({}), { signal: controller.signal }),
              { name: 'AbortError' },
            );
            await entered.promise;
            controller.abort();
            await delivery;
            // Both connections are free again; hold them so one of them is the retained session's backend.
            const first = await store.begin();
            const second = await store.begin();
            try {
              await assert.rejects(
                retained.inner.query('UPDATE orders_rows SET n = n + 1 WHERE id = 1'),
                /already ended/,
              );
              await first.inner.query('UPDATE orders_rows SET n = n + 10 WHERE id = 1');
              await store.commit(first);
            } finally {
              await store.rollback(first);
              await store.rollback(second);
            }
            assert.equal(await rowValue(driver, url), 10);
          } finally {
            await app.shutdown();
          }
        },
      );
      await t.test(`${driver}: aborted ingress cancels a custom idempotency port's queued checkout`, async () => {
        const url = server.url(await server.createDatabase());
        const sqlStore = sql({ dialect: driver === 'postgres' ? 'postgresql' : 'mysql', url, maxConnections: 2 });
        stores.push(sqlStore);
        await sqlStore.initSchema();
        await lockedRow(driver, url);
        const records = new MemoryStore().external;
        const queued = Promise.withResolvers();
        const external = Object.freeze({
          async insert(record) {
            const writing = sqlStore.transaction((tx) =>
              tx.inner.query('UPDATE orders_rows SET n = n + 100 WHERE id = 1'),
            );
            queued.resolve();
            await writing;
            return records.insert(record);
          },
          find: (key) => records.find(key),
          takeOver: (...args) => records.takeOver(...args),
          expire: (...args) => records.expire(...args),
          succeed: (...args) => records.succeed(...args),
          fail: (...args) => records.fail(...args),
          markUnknown: (...args) => records.markUnknown(...args),
          reset: (...args) => records.reset(...args),
        });
        const store = {
          name: sqlStore.name,
          outbox: sqlStore.outbox,
          processed: sqlStore.processed,
          deadLetters: sqlStore.deadLetters,
          control: sqlStore.control,
          external,
          get sagas() {
            return sqlStore.sagas;
          },
          transaction: (body) => sqlStore.transaction(body),
          begin: () => sqlStore.begin(),
          commit: (tx) => sqlStore.commit(tx),
          rollback: (tx) => sqlStore.rollback(tx),
          plain: () => sqlStore.plain(),
        };
        const app = ingressApp(store);
        const Event = message('orders.Placed', { shape: shape.object({}) });
        let runs = 0;
        app.idempotentEventHandler(Event, () => {
          runs++;
        });
        await app.start();
        // One connection is held elsewhere, the stage-one transaction takes the other.
        const held = await sqlStore.begin();
        const controller = new AbortController();
        let timer;
        try {
          const delivery = assert.rejects(
            app.acceptExternal('partner', 'one', Event({}), {
              headers: { 'idempotency-key': 'custom-port' },
              signal: controller.signal,
            }),
            { name: 'AbortError' },
          );
          await queued.promise;
          controller.abort();
          await Promise.race([
            delivery,
            new Promise((_, reject) => {
              timer = setTimeout(() => reject(new Error('outer rollback waited for the custom port checkout')), 2000);
            }),
          ]);
        } finally {
          clearTimeout(timer);
          await sqlStore.rollback(held);
          await app.shutdown();
        }
        // The abandoned acquisition never wrote, even once a connection was free.
        await sleep(200);
        assert.equal(await rowValue(driver, url), 0);
        assert.equal(await records.find('custom-port'), undefined);
        assert.equal(runs, 0);
      });
    }
    await t.test('PostgreSQL passes all twenty-eight kit checks', async () => {
      const database = await postgres.createDatabase();
      const store = open(postgres.url(database), 'postgres');
      await store.initSchema();
      await runStoreConformance(() => store, { level: 4 });
    });

    await t.test('MySQL passes all twenty-eight kit checks', async () => {
      const database = await mysqlServer.createDatabase();
      const store = open(mysqlServer.url(database), 'mysql');
      await store.initSchema();
      await runStoreConformance(() => store, { level: 4 });
    });

    await t.test('PostgreSQL: the layout’s rules', async () => {
      const database = await postgres.createDatabase();
      const store = open(postgres.url(database), 'postgres');
      await store.initSchema();
      await exerciseRules({ driver: 'postgres', store, url: postgres.url(database), open });
    });

    await t.test('MySQL: the layout’s rules', async () => {
      const database = await mysqlServer.createDatabase();
      const store = open(mysqlServer.url(database), 'mysql');
      await store.initSchema();
      await exerciseRules({ driver: 'mysql', store, url: mysqlServer.url(database), open });
    });

    for (const [driver, server] of [
      ['postgres', postgres],
      ['mysql', mysqlServer],
    ]) {
      await t.test(`${driver}: the level-4 layout’s rules`, async () => {
        const database = await server.createDatabase();
        const store = open(server.url(database), driver);
        await store.initSchema();
        await exerciseLevel4Rules({ driver, store, url: server.url(database) });
      });
    }

    for (const [driver, server] of [
      ['postgres', postgres],
      ['mysql', mysqlServer],
    ]) {
      await t.test(`${driver}: the purge deletes what each retention let go and keeps what is in use`, async () => {
        const url = server.url(await server.createDatabase());
        await exercisePurge({ driver, url, open });
      });
      await t.test(`${driver}: the background purge runs on its interval, survives a failure, and stops`, async () => {
        const url = server.url(await server.createDatabase());
        await exercisePurgeLoop({ driver, url, open });
      });
      await t.test(`${driver}: the purge keeps a row a concurrent transaction made current again`, async () => {
        const url = server.url(await server.createDatabase());
        await exercisePurgeRace({ driver, url, open });
      });
      await t.test(
        `${driver}: a purge batch waits for a row lock at most 5 s, and the purge goes on`,
        {
          timeout: 60_000,
        },
        async () => {
          const url = server.url(await server.createDatabase());
          await exercisePurgeLockTimeout({ driver, url, open });
        },
      );
    }

    await t.test('MySQL: a cold connection’s first transaction is READ COMMITTED', async () => {
      const database = await mysqlServer.createDatabase();
      // The schema is applied by one store; the store under test then has an empty pool, and its
      // first operation is a transaction — so the connection it creates has never served a
      // statement, and the session settings must land before that connection's START TRANSACTION.
      const setup = open(mysqlServer.url(database), 'mysql');
      await setup.initSchema();
      const writer = open(mysqlServer.url(database), 'mysql');
      const cold = open(mysqlServer.url(database), 'mysql');
      const rows = async (tx) => Number((await tx.inner.query('SELECT COUNT(*) AS n FROM snodra_outbox'))[0].n);
      try {
        const tx = await cold.begin();
        try {
          const before = await rows(tx);
          // Another connection commits a row after the transaction's first read: a READ COMMITTED
          // transaction sees it, a REPEATABLE READ one keeps its snapshot and does not.
          await writer.outbox.appendNow(outboxEntry('conformance.Cold'));
          const after = await rows(tx);
          assert.equal(
            after,
            before + 1,
            'the first transaction of a cold connection reads a row another connection committed',
          );
        } finally {
          await cold.rollback(tx);
        }
      } finally {
        await cold.close();
        await writer.close();
        await setup.close();
      }
    });
  } finally {
    for (const store of stores) {
      await store.close().catch(() => undefined);
    }
    await postgres.container.stop();
    await mysqlServer.container.stop();
  }
});

/** The add-on's own rules, on one store whose schema is ready. */
async function exerciseRules({ driver, store, url, open }) {
  const json = driver === 'postgres' ? 'jsonb' : 'JSON';
  const text = (row, name) => String(row[name]);

  // The service's own statement runs in the store's transaction: it commits and rolls back with the
  // outbox entry, which is the whole point of the store. (MySQL's DDL commits implicitly, so the
  // table is created on its own first.)
  await store.transaction(async (tx) => {
    await tx.inner.query('CREATE TABLE kit_service (id VARCHAR(64) NOT NULL)');
  });
  const serviceRows = async (id) =>
    store.transaction((tx) => tx.inner.query('SELECT id FROM kit_service WHERE id = ?', [id]));
  const id = randomUUID();
  const entry = outboxEntry('conformance.Service');
  await assert.rejects(
    store.transaction(async (tx) => {
      await tx.inner.query('INSERT INTO kit_service (id) VALUES (?)', [id]);
      await store.outbox.append(entry);
      throw new Error('roll this transaction back');
    }),
    /roll this transaction back/,
  );
  assert.equal((await serviceRows(id)).length, 0, 'the service row rolled back');
  assert.deepEqual(await store.outbox.claim('relay', 60_000, 10), [], 'the outbox entry rolled back');

  await store.transaction(async (tx) => {
    await tx.inner.query('INSERT INTO kit_service (id) VALUES (?)', [id]);
    await store.outbox.append(entry);
  });
  assert.equal((await serviceRows(id)).length, 1, 'the service row committed');
  const committed = await store.outbox.claim('relay', 60_000, 10);
  assert.deepEqual(
    committed.map((claimed) => claimed.id),
    [entry.id],
    'the outbox entry committed with it',
  );
  await store.outbox.markSent([entry.id]);

  // A claim takes the rows in (created_at, seq) order, skips the one another transaction holds
  // (`FOR UPDATE SKIP LOCKED`) and does not wait for it. The isolation a claim runs at is asserted
  // below, on the store's own transaction (both use the same starter).
  const now = Date.now();
  const ordered = [0, 1, 2].map((seq) => outboxEntry('conformance.Locked', now, seq));
  for (const locked of ordered) {
    await store.outbox.appendNow(locked);
  }
  const holder = await store.begin();
  try {
    await holder.inner.query(
      'SELECT id FROM snodra_outbox WHERE sent_at IS NULL AND failed_at IS NULL ORDER BY created_at, seq, id LIMIT 1 FOR UPDATE',
    );
    const started = performance.now();
    const claimed = await store.outbox.claim('relay', 60_000, 10);
    assert.deepEqual(
      claimed.map((got) => got.id),
      [ordered[1].id, ordered[2].id],
      'the held row is skipped, the rest are claimed in order',
    );
    assert.ok(performance.now() - started < 5_000, 'the claim did not wait for the holder');
  } finally {
    await store.rollback(holder);
  }
  await store.outbox.markSent(ordered.map((locked) => locked.id));

  // The store's transactions are READ COMMITTED (the claims run in the same starter).
  const isolation = await store.transaction((tx) =>
    tx.inner.query(
      driver === 'postgres' ? 'SHOW transaction_isolation' : 'SELECT @@transaction_isolation AS isolation',
    ),
  );
  const level = driver === 'postgres' ? text(isolation[0], 'transaction_isolation') : text(isolation[0], 'isolation');
  assert.match(level.toLowerCase(), /read[- ]committed/, `the transaction isolation: ${level}`);

  // A committed append wakes the relay on PostgreSQL through NOTIFY snodra_outbox; a rolled-back
  // one notifies nobody. MySQL has no notification, so onAppend registers nothing and the relay
  // polls.
  let wakes = 0;
  const unsubscribe = store.outbox.onAppend(() => {
    wakes += 1;
  });
  const woken = outboxEntry('conformance.Wake');
  if (driver === 'postgres') {
    await store.notificationsReady();
    await store.outbox.appendNow(woken);
    await eventually(() => wakes === 1, 'the append woke the relay through NOTIFY');
    const rolledBack = await store.begin();
    await store.outbox.append(outboxEntry('conformance.Wake'), rolledBack);
    await store.rollback(rolledBack);
    await sleep(700);
    assert.equal(wakes, 1, 'a rolled-back append notifies nobody');
    unsubscribe();
    const unsubscribed = outboxEntry('conformance.Wake');
    await store.outbox.appendNow(unsubscribed);
    await sleep(700);
    assert.equal(wakes, 1, 'the unsubscribed wake is not called');
    await store.outbox.markSent([unsubscribed.id]);
  } else {
    await store.outbox.appendNow(woken);
    await sleep(700);
    assert.equal(wakes, 0, 'MySQL polls: no notification is registered');
    unsubscribe();
  }
  await store.outbox.markSent([woken.id]);

  // Bounds are refused before any write, naming the field and its length, never truncated.
  await assert.rejects(
    store.outbox.appendNow({ ...outboxEntry('conformance.Bounds'), type: 'x'.repeat(256) }),
    (error) => {
      assert.ok(error instanceof MessageStoreInvalidMessageError, `a refusal, got ${error?.constructor?.name}`);
      assert.match(error.message, /type/);
      assert.match(error.message, /256/);
      return true;
    },
  );
  await assert.rejects(
    store.outbox.appendNow({ ...outboxEntry('conformance.Bounds'), id: 'x'.repeat(256) }),
    (error) => {
      assert.match(error.message, /at most 255 characters; this one has 256/);
      return true;
    },
  );
  await assert.rejects(
    store.processed.record({
      id: `processor:conformance:${randomUUID()}`,
      type: 'conformance.Bounds',
      processedAtMs: Date.now(),
      processor: 'p'.repeat(65),
    }),
    (error) => {
      assert.match(error.message, /processor/);
      assert.match(error.message, /65/);
      return true;
    },
  );

  // U+0000 is refused in every text: PostgreSQL's jsonb cannot keep it, and both engines refuse
  // the same values.
  const nul = '\u0000';
  await assert.rejects(
    store.outbox.appendNow({ ...outboxEntry('conformance.Nul'), payload: encoder.encode('{"a":"\\u0000"}') }),
    /U\+0000/,
  );
  await assert.rejects(store.outbox.appendNow({ ...outboxEntry('conformance.Nul'), key: `a${nul}b` }), /U\+0000/);
  await assert.rejects(
    store.outbox.appendNow({ ...outboxEntry('conformance.Nul'), headers: { correlationId: `a${nul}b` } }),
    /U\+0000/,
  );
  await assert.rejects(
    store.processed.record({ id: `m${nul}`, type: 'conformance.Nul', processedAtMs: Date.now() }),
    /U\+0000/,
  );

  // A reset deletes the stage-1 markers of its processor in its ranges and nothing else: a
  // canonical decimal position compares by value through position_num.
  const processor = `conformance-reset-${randomUUID()}`;
  const inside = {
    id: `processor:${processor}:${randomUUID()}`,
    type: 'conformance.Reset',
    processedAtMs: Date.now(),
    processor,
    source: 'snodra.events',
    segment: '3',
    position: '42',
  };
  const outside = { ...inside, id: `processor:${processor}:${randomUUID()}`, position: '100' };
  await store.transaction(async (tx) => {
    await store.processed.record(inside, tx);
    await store.processed.record(outside, tx);
  });
  assert.equal(await store.processed.exists(inside.id), true, 'the marker is committed');
  assert.equal(
    await store.processed.deleteMarkers(processor, [
      { source: 'snodra.events', segment: '3', start: '40', until: '43' },
    ]),
    1,
    'one marker in the range',
  );
  assert.equal(await store.processed.exists(inside.id), false, 'the in-range marker is gone');
  assert.equal(await store.processed.exists(outside.id), true, 'the marker outside the range stays');

  // a payload carrying an integer above 2^53, written straight into the column (bypassing
  // append), is claimed and returned byte-exact, and the strict decoder refuses it: the driver
  // never rounded it.
  const big = randomUUID();
  await store.transaction((tx) =>
    tx.inner.query(
      `INSERT INTO snodra_outbox (id, type, event_key, headers, payload, created_at, seq, attempts) ` +
        `VALUES (?, ?, ?, CAST(? AS ${json}), CAST(? AS ${json}), ?, ?, 0)`,
      [big, 'conformance.Big', null, '{}', '{"n":9007199254740993}', new Date(), 1],
    ),
  );
  const claimed = (await store.outbox.claim('relay', 60_000, 10)).find((entry) => entry.id === big);
  assert.ok(claimed !== undefined, 'the directly written row is claimed');
  const payload = decoder.decode(claimed.payload);
  assert.ok(payload.includes('9007199254740993'), `the integer is exact: ${payload}`);
  assert.ok(!payload.includes('9007199254740992'), `the driver did not round it: ${payload}`);
  assert.doesNotThrow(() => checkOutboxPayload(claimed.type, claimed.payload), 'signed 64-bit integers are accepted');
  assert.throws(
    () => checkOutboxPayload(claimed.type, encoder.encode('{"n":9223372036854775808}')),
    MessageStoreInvalidMessageError,
    'the check refuses an integer outside the signed 64-bit range',
  );
  await store.outbox.markSent([big]);

  if (driver === 'mysql') {
    const collation = await store.transaction((tx) => tx.inner.query('SELECT @@collation_connection AS collation'));
    assert.equal(collation[0].collation, 'utf8mb4_0900_bin', 'the session collation');
  }

  // The purge deletes in batches of 1000 like the released add-ons: exactly one full batch makes the
  // loop ask for a second, empty one, and every sent row goes.
  await store.outbox.purge(Date.now() + 60_000);
  const sentAt = Date.now();
  const batch = 1000;
  const tuples = Array.from({ length: batch }, () => `(?, ?, ?, CAST(? AS ${json}), CAST(? AS ${json}), ?, ?, 0)`).join(
    ', ',
  );
  const values = [];
  for (let seq = 0; seq < batch; seq += 1) {
    values.push(randomUUID(), 'conformance.Purge', null, '{}', '{"n":1}', new Date(sentAt), seq);
  }
  await store.transaction((tx) =>
    tx.inner.query(
      `INSERT INTO snodra_outbox (id, type, event_key, headers, payload, created_at, seq, attempts) VALUES ${tuples}`,
      values,
    ),
  );
  await store.transaction((tx) =>
    tx.inner.query('UPDATE snodra_outbox SET sent_at = ? WHERE type = ?', [
      new Date(sentAt + 1_000),
      'conformance.Purge',
    ]),
  );
  assert.equal(
    await store.outbox.purge(sentAt + 2_000),
    batch,
    'the purge removed a full batch and saw the next one empty',
  );

  // The dead letters land in the published layout's columns: a canonical decimal position also in
  // `position_num` (BIGINT), any other position only in `position`; the key's lowercase hex SHA-256
  // in `event_key_hash`; the record's bytes in `payload` when they are UTF-8 without U+0000 and in
  // `payload_binary` otherwise; and the row is ordered by `position_num IS NULL, position_num,
  // position, id` over the key's letters that are not INVALID, a decimal position never blocking a
  // text one.
  const letterProcessor = `conformance-letters-${randomUUID()}`;
  const parkedAt = Date.now();
  const canonical = letterOf(letterProcessor, '0', '42', 'shared', parkedAt);
  const textPosition = letterOf(letterProcessor, '0', 'a1', 'shared', parkedAt + 1);
  const binary = {
    ...letterOf(letterProcessor, '1', 'a2', 'binary', parkedAt + 2),
    payload: new Uint8Array([0xff, 0x00, 0x01]),
  };
  for (const parked of [canonical, textPosition, binary]) {
    assert.equal(await store.deadLetters.park(parked), 'new', `park ${parked.id}`);
  }
  const letterRows = await store.transaction((tx) =>
    tx.inner.query(
      'SELECT id, position, position_num, event_key_hash, headers, payload, payload_binary ' +
        'FROM snodra_dead_letters WHERE processor = ?',
      [letterProcessor],
    ),
  );
  const letterRow = (id) => {
    const row = letterRows.find((one) => one.id === id);
    assert.ok(row !== undefined, `the row of ${id}`);
    return row;
  };
  assert.equal(String(letterRow(canonical.id).position_num), '42', 'a canonical position is also a number');
  assert.equal(letterRow(textPosition.id).position_num, null, 'a position that is not a canonical offset is no number');
  const hash = (value) => createHash('sha256').update(value, 'utf8').digest('hex');
  assert.equal(letterRow(canonical.id).event_key_hash, hash('shared'), 'the key’s SHA-256');
  assert.equal(JSON.parse(String(letterRow(canonical.id).headers)).type, 'conformance.Happened', 'the headers');
  assert.equal(String(letterRow(canonical.id).payload), '{"x":1}', 'a UTF-8 payload is text');
  assert.equal(letterRow(canonical.id).payload_binary, null, 'a UTF-8 payload takes no binary column');
  assert.equal(letterRow(binary.id).payload, null, 'a payload that is not UTF-8 takes no text column');
  assert.deepEqual(
    [...letterRow(binary.id).payload_binary],
    [0xff, 0x00, 0x01],
    'the payload that is not UTF-8 is returned byte for byte',
  );
  assert.equal(await store.deadLetters.head(letterProcessor, 'shared'), canonical.id, 'decimal positions first');
  assert.equal(
    await store.deadLetters.earlier(letterProcessor, 'shared', 'a1'),
    undefined,
    'a decimal position never blocks a text one',
  );
  assert.equal(
    await store.deadLetters.earlier(letterProcessor, 'shared', 'b'),
    textPosition.id,
    'a text position before b',
  );
  assert.equal(
    await store.deadLetters.earlier(letterProcessor, 'shared', '50'),
    canonical.id,
    'a decimal position before 50',
  );

  // The index that serves `head`/`earlier` is the layout's: (processor, event_key_hash, position_num),
  // and on PostgreSQL the published head query is planned on it (small tables may be scanned instead).
  if (driver === 'postgres') {
    const definition = await store.transaction((tx) =>
      tx.inner.query(
        "SELECT indexdef FROM pg_indexes WHERE tablename = 'snodra_dead_letters' AND indexname = 'snodra_dead_letters_key'",
      ),
    );
    assert.match(definition[0]?.indexdef ?? '', /\(processor, event_key_hash, position_num\)/, 'the key index');
    // A tiny table lets the planner scan the processor's other index and filter; with a thousand
    // other letters of the processor, only the key index serves `head`/`earlier` cheaply.
    await store.transaction((tx) =>
      tx.inner.query(
        'INSERT INTO snodra_dead_letters (id, processor, source, segment, position, position_num, event_key, ' +
          'event_key_hash, headers, payload, reason, error_type, error_message, attempts, parked_at, ' +
          "last_attempt_at, expire_at) SELECT 'seed:' || g, ?, 'snodra.events', '0', g::text, g, 'seed-' || g, " +
          "lpad(to_hex(g), 64, '0'), CAST('{}' AS jsonb), '{\"x\":1}', 'HANDLER_FAILED', 'Seed', 'seed', 1, ?, ?, ? " +
          'FROM generate_series(1, 1000) AS g',
        [letterProcessor, new Date(parkedAt), new Date(parkedAt), new Date(parkedAt + 86_400_000)],
      ),
    );
    await store.transaction((tx) => tx.inner.query('ANALYZE snodra_dead_letters'));
    const client = new pg.Client({ connectionString: url });
    await client.connect();
    try {
      await client.query('SET enable_seqscan = off');
      const plan = await client.query(
        'EXPLAIN SELECT id FROM snodra_dead_letters WHERE processor = $1 AND event_key_hash = $2 ' +
          "AND reason <> 'INVALID' AND expire_at > $3 ORDER BY position_num IS NULL, position_num, position, id LIMIT 1",
        [letterProcessor, hash('shared'), new Date(parkedAt)],
      );
      const lines = plan.rows.map((row) => row['QUERY PLAN']).join('\n');
      assert.match(lines, /snodra_dead_letters_key/, `the head query uses the key index:\n${lines}`);
    } finally {
      await client.end();
      await store.transaction((tx) =>
        tx.inner.query("DELETE FROM snodra_dead_letters WHERE processor = ? AND id LIKE 'seed:%'", [letterProcessor]),
      );
    }
  } else {
    const indexRows = await store.transaction((tx) =>
      tx.inner.query("SHOW INDEX FROM snodra_dead_letters WHERE Key_name = 'snodra_dead_letters_key'"),
    );
    const columns = [...indexRows].sort((a, b) => Number(a.Seq_in_index) - Number(b.Seq_in_index));
    assert.deepEqual(
      columns.map((row) => row.Column_name),
      ['processor', 'event_key_hash', 'position_num'],
      'the key index',
    );
  }

  // `deleteIn` joins the caller's transaction: the delete is invisible outside it until it commits,
  // and a rollback keeps the letter.
  const inTransaction = letterOf(letterProcessor, '2', '7', undefined, parkedAt + 3);
  assert.equal(await store.deadLetters.park(inTransaction), 'new', 'park the retried letter');
  const holderTx = await store.begin();
  try {
    assert.equal(await store.deadLetters.deleteIn(inTransaction.id, holderTx), true, 'deleteIn in the caller’s tx');
    const outside = await store.transaction((tx) =>
      tx.inner.query('SELECT id FROM snodra_dead_letters WHERE id = ?', [inTransaction.id]),
    );
    assert.equal(outside.length, 1, 'another connection still sees the letter before the commit');
  } finally {
    await store.rollback(holderTx);
  }
  assert.equal((await store.deadLetters.get(inTransaction.id))?.id, inTransaction.id, 'a rollback kept the letter');
  assert.equal(await store.deadLetters.delete(inTransaction.id), true, 'delete the letter for good');

  // A letter whose expiry passed is gone for every read, and the sweep deletes its row.
  const expired = letterOf(letterProcessor, '3', '9', undefined, Date.now(), Date.now() - 1_000);
  assert.equal(await store.deadLetters.park(expired), 'new', 'park an expired letter');
  assert.equal(await store.deadLetters.get(expired.id), undefined, 'an expired letter is not read');
  assert.equal(await store.deadLetters.count(letterProcessor), 3, 'an expired letter is not counted');
  assert.ok((await store.purgeExpired()) >= 1, 'the sweep deleted the expired letter');

  // The background loop sweeps at its start, so an expired letter of a running store is reclaimed
  // without waiting for the interval. Its own store closes on the abort, not the shared one.
  const sweeper = open(url, driver);
  const swept = letterOf(`conformance-sweep-${randomUUID()}`, '0', '1', undefined, Date.now(), Date.now() - 1_000);
  try {
    assert.equal(await sweeper.deadLetters.park(swept), 'new', 'park a letter for the sweep');
    const stop = new AbortController();
    const task = sweeper.background(stop.signal);
    try {
      await eventually(async () => {
        const rows = await store.transaction((tx) =>
          tx.inner.query('SELECT id FROM snodra_dead_letters WHERE id = ?', [swept.id]),
        );
        return rows.length === 0;
      }, 'the background sweep deleted the expired letter');
    } finally {
      stop.abort();
      await task;
    }
  } finally {
    await sweeper.close();
  }

  // The control row is created by the first write that needs it, once, and every later write keeps
  // it one row: the pause, the reset lock and the replay ranges are one document per processor. The
  // replay ranges are the layout's JSON: an array of {source, segment, from, until}, `from` the
  // range's start.
  const controlProcessor = `conformance-control-${randomUUID()}`;
  const controlRows = async () =>
    store.transaction((tx) =>
      tx.inner.query('SELECT COUNT(*) AS n FROM snodra_processor_control WHERE processor = ?', [controlProcessor]),
    );
  assert.equal(Number((await controlRows())[0].n), 0, 'no control row before the first write');
  assert.deepEqual(
    await store.control.get(controlProcessor),
    {
      processor: controlProcessor,
      paused: false,
      pausedAtMs: undefined,
      pausedBy: undefined,
      operation: undefined,
      replay: [],
      updatedAtMs: undefined,
    },
    'the zero state of a processor with no row',
  );
  const pausedAt = Date.now();
  await store.control.setPaused(controlProcessor, true, 'local', pausedAt);
  await store.control.setPaused(controlProcessor, true, 'local', pausedAt);
  assert.equal(Number((await controlRows())[0].n), 1, 'the first write creates the row, a second keeps one');
  assert.equal((await store.control.lock(controlProcessor, 'op-1', pausedAt + 30_000, pausedAt)).taken, true, 'lock');
  const range = { source: 'snodra.events', segment: '0', start: '10', until: '20' };
  await store.control.setReplay(controlProcessor, [range], pausedAt);
  assert.equal(Number((await controlRows())[0].n), 1, 'every control write keeps one row');
  const controlRow = (
    await store.transaction((tx) =>
      tx.inner.query(
        'SELECT paused, paused_at, paused_by, op_id, op_kind, replay, updated_at ' +
          'FROM snodra_processor_control WHERE processor = ?',
        [controlProcessor],
      ),
    )
  )[0];
  assert.ok(controlRow.paused === true || Number(controlRow.paused) === 1, 'paused in the column');
  assert.equal(Number(controlRow.paused_at), pausedAt, 'the pause time in the column');
  assert.equal(String(controlRow.paused_by), 'local', 'the pause author in the column');
  assert.equal(String(controlRow.op_id), 'op-1', 'the operation in the column');
  assert.equal(String(controlRow.op_kind), 'reset', 'the operation kind in the column');
  assert.deepEqual(
    JSON.parse(String(controlRow.replay)),
    [{ source: 'snodra.events', segment: '0', from: '10', until: '20' }],
    'the replay ranges as the layout’s JSON, `from` the range’s start',
  );
  assert.equal(Number(controlRow.updated_at), pausedAt, 'the update time in the column');
}

/** The level-4 rules the kit cannot see, on one store whose schema is ready. */
async function exerciseLevel4Rules({ driver, store, url }) {
  const sha256 = (text) => createHash('sha256').update(text, 'utf8').digest('hex');
  const now = Date.now();
  const type = `orders.Payment${randomUUID()}`;

  // The layout's hashes, which another library's add-on reads: the start key's SHA-256 (and the
  // generated live copy), each association's SHA-256 of key, a zero byte and value, in order.
  const startKey = `${type}|orderId=o-1`;
  const saga = {
    id: randomUUID(),
    type,
    state: '{"step":1}',
    associations: [
      { key: 'orderId', value: 'o-1' },
      { key: 'paymentRef', value: 'p-é' },
    ],
    startKey,
    ended: false,
    endedAtMs: undefined,
    version: 0,
    createdAtMs: now,
    updatedAtMs: now,
  };
  await store.transaction(() => store.sagas.sagas.insert(saga));
  const [row] = await rawQuery(
    driver,
    url,
    `SELECT start_key_hash, live_start_key_hash FROM snodra_sagas WHERE id = '${saga.id}'`,
  );
  assert.equal(row.start_key_hash, sha256(startKey));
  assert.equal(row.live_start_key_hash, sha256(startKey));
  const associations = await rawQuery(
    driver,
    url,
    `SELECT idx, assoc_key, assoc_hash FROM snodra_saga_associations WHERE saga_id = '${saga.id}' ORDER BY idx`,
  );
  assert.deepEqual(
    associations.map((association) => [Number(association.idx), association.assoc_key, association.assoc_hash]),
    [
      [0, 'orderId', sha256('orderId\u0000o-1')],
      [1, 'paymentRef', sha256('paymentRef\u0000p-é')],
    ],
  );

  // A start while another open transaction starts the same key fails at once on PostgreSQL (the
  // advisory lock) and after at most about a second on MySQL (the bounded lock wait), retryably;
  // MySQL's session lock-wait timeout is put back afterwards.
  const raceKey = `${type}|orderId=o-2`;
  const contender = () => ({ ...saga, id: randomUUID(), startKey: raceKey, associations: [] });
  const first = await store.begin();
  const second = await store.begin();
  try {
    await store.sagas.sagas.insert(contender(), first);
    const started = performance.now();
    await assert.rejects(store.sagas.sagas.insert(contender(), second), MessageStoreConflictError);
    const waited = performance.now() - started;
    assert.ok(waited < (driver === 'postgres' ? 500 : 3_000), `the losing start waited ${Math.round(waited)} ms`);
    if (driver === 'mysql') {
      const [timeout] = await second.inner.query('SELECT @@SESSION.innodb_lock_wait_timeout AS t');
      assert.equal(Number(timeout.t), 50, 'the session’s lock-wait timeout is put back');
    }
  } finally {
    await store.rollback(second);
    await store.rollback(first);
  }

  // An external call is a write of its own: the caller's rollback never forgets it.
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
  const [call] = await rawQuery(driver, url, `SELECT id_hash FROM snodra_external_calls WHERE id = '${key}'`);
  assert.equal(call.id_hash, sha256(key));

  // A parked failure read in a transaction stays the one read until that transaction ends: a plain
  // update waits for it, then finds the failure the transaction deleted gone, and a replacement
  // lands only after the transaction's own update.
  const { failures } = store.sagas;
  const eventId = randomUUID();
  const failure = {
    id: `${type}:${eventId}`,
    sagaType: type,
    eventId,
    eventType: 'orders.Placed',
    payload: '{"orderId":"o-1"}',
    headers: { correlationId: 'c-1' },
    error: 'boom',
    attempts: 3,
    firstFailedAtMs: now,
    lastFailedAtMs: now,
  };
  await failures.save(failure);
  const [parked] = await rawQuery(driver, url, `SELECT id_hash FROM snodra_saga_failures WHERE id = '${failure.id}'`);
  assert.equal(parked.id_hash, sha256(failure.id));
  const retry = await store.begin();
  let bookkeeping;
  try {
    assert.deepEqual(await failures.find(failure.id, retry), failure);
    bookkeeping = settledOf(failures.failedAgain(failure.id, 'again', 1, now + 1));
    await waitForLockWait(driver, url);
    assert.equal(await failures.delete(failure.id, retry), true);
    await store.commit(retry);
  } finally {
    await store.rollback(retry);
  }
  assert.deepEqual(await bookkeeping, { status: 'fulfilled', value: false }, 'a deleted failure is never updated');
  assert.equal(await failures.find(failure.id), undefined);

  await failures.save(failure);
  const replacement = { ...failure, error: 'replaced', attempts: 1, lastFailedAtMs: now + 5 };
  const again = await store.begin();
  let replacing;
  try {
    assert.deepEqual(await failures.find(failure.id, again), failure);
    replacing = settledOf(failures.save(replacement));
    await waitForLockWait(driver, url);
    assert.equal(await failures.failedAgain(failure.id, 'again', 2, now + 2, again), true);
    await store.commit(again);
  } finally {
    await store.rollback(again);
  }
  assert.equal((await replacing).status, 'fulfilled');
  assert.deepEqual(await failures.find(failure.id), replacement, 'the replacement waited for the read');
  assert.equal(await failures.delete(failure.id), true);
}

const HOUR = 3_600_000;

/** Distinct retentions, so each step is seen reading its own: a row at its bound is kept, one 1 ms older goes. */
const RETENTIONS = {
  outboxRetention: 1 * HOUR,
  idempotencyRetention: 2 * HOUR,
  externalCallsRetention: 3 * HOUR,
  sagasEndedRetention: 4 * HOUR,
  sagasDispatchRetention: 5 * HOUR,
  sagasFailedRetention: 6 * HOUR,
  deadlinesRetention: 7 * HOUR,
};

/** Inserts `rows` (arrays in `columns`' order) into `table` in one statement, in a transaction of `store`. */
async function insertRows(store, table, columns, rows) {
  if (rows.length === 0) return;
  const tuple = `(${columns.map(() => '?').join(', ')})`;
  await store.transaction((tx) =>
    tx.inner.query(
      `INSERT INTO ${table} (${columns.join(', ')}) VALUES ${rows.map(() => tuple).join(', ')}`,
      rows.flat(),
    ),
  );
}

/** The `key` column of every row of `table`, sorted. */
async function keysOf(store, table, key = 'id') {
  const rows = await store.transaction((tx) => tx.inner.query(`SELECT ${key} AS k FROM ${table}`));
  return rows.map((row) => String(row.k)).sort();
}

/**
 * Every purge step on one database: what its retention let go is deleted, a row at the bound and a
 * row still in use are kept, and a step with exactly one batch, and one with a batch and one row
 * more, delete them all.
 */
async function exercisePurge({ driver, url, open }) {
  const store = open(url, driver, { ...RETENTIONS, purgeInterval: -1 });
  await store.initSchema();
  const now = Date.UTC(2026, 11, 13, 12, 0, 0, 0);
  store.useClock(() => now);
  const at = (ms) => new Date(ms);
  const old = at(now - 400 * 86_400_000);
  const r = RETENTIONS;

  // The outbox: 1001 rows sent 1 ms past the retention (a batch and one more), one sent at the bound,
  // one never sent and one failed and never sent, both from long ago.
  const outboxColumns = ['id', 'type', 'headers', 'payload', 'created_at', 'seq', 'attempts', 'sent_at', 'failed_at'];
  const outbox = (id, sentAt, failedAt = null) => [id, 'orders.Placed', '{}', '{}', old, 1, 0, sentAt, failedAt];
  const expiredOutbox = Array.from({ length: 1001 }, (_, index) =>
    outbox(`sent-${index}`, at(now - r.outboxRetention - 1)),
  );
  await insertRows(store, 'snodra_outbox', outboxColumns, expiredOutbox);
  await insertRows(store, 'snodra_outbox', outboxColumns, [
    outbox('sent-at-bound', at(now - r.outboxRetention)),
    outbox('unsent', null),
    outbox('failed-unsent', null, old),
  ]);

  // The markers: exactly one batch past the retention, and one at the bound.
  const markerColumns = ['id_hash', 'id', 'type', 'processed_at'];
  const marker = (id, processedAt) => [createHash('sha256').update(id).digest('hex'), id, 'orders.Placed', processedAt];
  await insertRows(
    store,
    'snodra_processed_events',
    markerColumns,
    Array.from({ length: 1000 }, (_, index) => marker(`marker-${index}`, at(now - r.idempotencyRetention - 1))),
  );
  await insertRows(store, 'snodra_processed_events', markerColumns, [
    marker('marker-at-bound', at(now - r.idempotencyRetention)),
  ]);

  // External calls, by their last update whatever their status (an old call still in progress goes too).
  const callColumns = ['id_hash', 'id', 'status', 'attempts', 'updated_at'];
  const call = (id, status, updatedAt) => [createHash('sha256').update(id).digest('hex'), id, status, 1, updatedAt];
  await insertRows(store, 'snodra_external_calls', callColumns, [
    call('call-expired', 'SUCCEEDED', at(now - r.externalCallsRetention - 1)),
    call('call-in-progress-expired', 'IN_PROGRESS', at(now - r.externalCallsRetention - 1)),
    call('call-at-bound', 'SUCCEEDED', at(now - r.externalCallsRetention)),
  ]);

  // Sagas: only an ended one whose end passed the retention; a live saga stays whatever its times say.
  const sagaColumns = ['id', 'type', 'state', 'ended', 'ended_at', 'version', 'created_at', 'updated_at'];
  const saga = (id, ended, endedAt) => [id, 'orders.Payment', '{}', ended, endedAt, 1, old, old];
  await insertRows(store, 'snodra_sagas', sagaColumns, [
    saga('saga-ended-expired', true, at(now - r.sagasEndedRetention - 1)),
    saga('saga-ended-at-bound', true, at(now - r.sagasEndedRetention)),
    saga('saga-live', false, null),
    saga('saga-live-with-old-ended-at', false, old),
  ]);
  await insertRows(
    store,
    'snodra_saga_associations',
    ['saga_id', 'idx', 'assoc_key', 'assoc_value', 'assoc_hash'],
    [
      ['saga-ended-expired', 0, 'orderId', 'o-1', 'a'.repeat(64)],
      ['saga-live', 0, 'orderId', 'o-2', 'b'.repeat(64)],
    ],
  );

  // The saga dispatch: dispatched by the dispatch retention, failed by the failed one, pending kept.
  const dispatchColumns = [
    'id',
    'saga_id',
    'seq',
    'kind',
    'type',
    'payload',
    'headers',
    'created_at',
    'attempts',
    'dispatched_at',
    'failed_at',
  ];
  const dispatch = (id, dispatchedAt, failedAt) => [
    id,
    'saga-live',
    1,
    'COMMAND',
    'orders.Charge',
    '{}',
    '{}',
    old,
    0,
    dispatchedAt,
    failedAt,
  ];
  await insertRows(store, 'snodra_saga_dispatch', dispatchColumns, [
    dispatch('dispatched-expired', at(now - r.sagasDispatchRetention - 1), null),
    dispatch('dispatched-at-bound', at(now - r.sagasDispatchRetention), null),
    dispatch('failed-expired', null, at(now - r.sagasFailedRetention - 1)),
    dispatch('failed-at-bound', null, at(now - r.sagasFailedRetention)),
    dispatch('pending', null, null),
  ]);

  // The dispatch leases: an expired one goes, one ending now or later stays.
  await insertRows(
    store,
    'snodra_saga_dispatch_leases',
    ['saga_id', 'owner', 'lease_until'],
    [
      ['lease-expired', 'relay-a', at(now - 1)],
      ['lease-ending-now', 'relay-a', at(now)],
      ['lease-live', 'relay-a', at(now + 60_000)],
    ],
  );

  // Deadlines: a finished one past the retention goes; a scheduled one, long due, stays.
  const deadlineColumns = ['id', 'saga_type', 'saga_id', 'name', 'due_at', 'correlation_id', 'status', 'finished_at'];
  const deadline = (id, status, finishedAt) => [
    id,
    'orders.Payment',
    'saga-live',
    'timeout',
    old,
    'c-1',
    status,
    finishedAt,
  ];
  await insertRows(store, 'snodra_deadlines', deadlineColumns, [
    deadline('deadline-expired', 'FIRED', at(now - r.deadlinesRetention - 1)),
    deadline('deadline-at-bound', 'CANCELLED', at(now - r.deadlinesRetention)),
    deadline('deadline-scheduled', 'SCHEDULED', null),
  ]);

  // Parked saga events, by their last failure and the failed retention.
  const failureColumns = [
    'id_hash',
    'id',
    'saga_type',
    'event_id',
    'event_type',
    'payload',
    'headers',
    'error',
    'attempts',
    'first_failed_at',
    'last_failed_at',
  ];
  const failure = (id, lastFailedAt) => [
    createHash('sha256').update(id).digest('hex'),
    id,
    'orders.Payment',
    id,
    'orders.Placed',
    '{}',
    '{}',
    'boom',
    3,
    old,
    lastFailedAt,
  ];
  await insertRows(store, 'snodra_saga_failures', failureColumns, [
    failure('failure-expired', at(now - r.sagasFailedRetention - 1)),
    failure('failure-at-bound', at(now - r.sagasFailedRetention)),
  ]);

  // Dead letters by their own expiry, inclusive: one expiring now goes, one a millisecond later stays.
  const processor = `purge-${randomUUID()}`;
  const expiring = letterOf(processor, '0', '1', undefined, now - HOUR, now);
  const live = letterOf(processor, '0', '2', undefined, now - HOUR, now + 1);
  assert.equal(await store.deadLetters.park(expiring), 'new');
  assert.equal(await store.deadLetters.park(live), 'new');

  const deleted = await store.purgeExpired();
  assert.equal(deleted, 1001 + 1000 + 2 + 1 + 2 + 1 + 1 + 1 + 1, 'the rows the purge deleted');
  assert.deepEqual(await keysOf(store, 'snodra_outbox'), ['failed-unsent', 'sent-at-bound', 'unsent']);
  assert.deepEqual(await keysOf(store, 'snodra_processed_events'), ['marker-at-bound']);
  assert.deepEqual(await keysOf(store, 'snodra_external_calls'), ['call-at-bound']);
  assert.deepEqual(await keysOf(store, 'snodra_sagas'), [
    'saga-ended-at-bound',
    'saga-live',
    'saga-live-with-old-ended-at',
  ]);
  assert.deepEqual(
    await keysOf(store, 'snodra_saga_associations', 'saga_id'),
    ['saga-live'],
    'the associations go with their saga',
  );
  assert.deepEqual(await keysOf(store, 'snodra_saga_dispatch'), ['dispatched-at-bound', 'failed-at-bound', 'pending']);
  assert.deepEqual(await keysOf(store, 'snodra_saga_dispatch_leases', 'saga_id'), ['lease-ending-now', 'lease-live']);
  assert.deepEqual(await keysOf(store, 'snodra_deadlines'), ['deadline-at-bound', 'deadline-scheduled']);
  assert.deepEqual(await keysOf(store, 'snodra_saga_failures'), ['failure-at-bound']);
  assert.deepEqual(await keysOf(store, 'snodra_dead_letters'), [live.id]);
  assert.equal(await store.purgeExpired(), 0, 'a second purge finds nothing more');

  // The defaults are the layout's: with none set, a row a day past the outbox's 7 days goes and one
  // a day short of it stays.
  const defaults = open(url, driver, { purgeInterval: -1 });
  defaults.useClock(() => now);
  await insertRows(defaults, 'snodra_outbox', outboxColumns, [
    outbox('default-expired', at(now - 8 * 86_400_000)),
    outbox('default-kept', at(now - 6 * 86_400_000)),
  ]);
  assert.equal(await defaults.purgeExpired(), 1);
  assert.deepEqual(await keysOf(defaults, 'snodra_outbox'), [
    'default-kept',
    'failed-unsent',
    'sent-at-bound',
    'unsent',
  ]);
}

/** The background loop: it purges on its interval, a failed purge is reported and the next one runs, it stops with the store and leaves no timer, and an interval of 0 purges nothing. */
async function exercisePurgeLoop({ driver, url, open }) {
  const setup = open(url, driver, { purgeInterval: -1 });
  await setup.initSchema();
  const outboxColumns = ['id', 'type', 'headers', 'payload', 'created_at', 'seq', 'attempts', 'sent_at'];
  const longAgo = new Date(Date.now() - 400 * 86_400_000);
  const sentLongAgo = (id) => [id, 'orders.Placed', '{}', '{}', longAgo, 1, 0, longAgo];

  // Off: a negative interval set in code waits for the stop and deletes nothing.
  await insertRows(setup, 'snodra_outbox', outboxColumns, [sentLongAgo('kept-while-off')]);
  const off = open(url, driver, { purgeInterval: -1 });
  const offStop = new AbortController();
  const offTask = off.background(offStop.signal);
  await sleep(600);
  assert.deepEqual(await keysOf(setup, 'snodra_outbox'), ['kept-while-off'], 'a negative interval purges nothing');
  offStop.abort();
  await offTask;
  await assert.rejects(off.purgeExpired(), /closed/, 'the store closes with its background');

  // An interval of 0 set in code is the default (60 s), as in Go and Python: the loop purges at its start.
  const zero = open(url, driver, { purgeInterval: 0 });
  const zeroStop = new AbortController();
  const zeroTask = zero.background(zeroStop.signal);
  try {
    await eventually(
      async () => (await keysOf(setup, 'snodra_outbox')).length === 0,
      'an interval of 0 is the default',
    );
  } finally {
    zeroStop.abort();
    await zeroTask;
  }

  // On: every 100 ms; a purge that fails is reported, and the next one runs.
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, ...rest) => {
    const text = String(warning?.message ?? warning);
    if (text.includes('SQL message store')) {
      warnings.push(text);
      return;
    }
    original.call(process, warning, ...rest);
  };
  const looping = open(url, driver, { purgeInterval: 100 });
  const stop = new AbortController();
  const task = looping.background(stop.signal);
  try {
    await eventually(async () => (await keysOf(setup, 'snodra_outbox')).length === 0, 'the first purge');
    await insertRows(setup, 'snodra_outbox', outboxColumns, [sentLongAgo('second')]);
    await eventually(async () => (await keysOf(setup, 'snodra_outbox')).length === 0, 'a purge on the interval');

    const rename = (from, to) =>
      rawQuery(
        driver,
        url,
        driver === 'postgres' ? `ALTER TABLE ${from} RENAME TO ${to}` : `RENAME TABLE ${from} TO ${to}`,
      );
    await rename('snodra_processed_events', 'snodra_processed_events_away');
    try {
      await eventually(async () => warnings.length >= 2, 'two failed purges reported');
    } finally {
      await rename('snodra_processed_events_away', 'snodra_processed_events');
    }
    assert.match(warnings[0], /the SQL message store’s purge failed/);
    await insertRows(setup, 'snodra_outbox', outboxColumns, [sentLongAgo('after-the-failure')]);
    await eventually(
      async () => (await keysOf(setup, 'snodra_outbox')).length === 0,
      'the loop kept purging after a failure',
    );
  } finally {
    stop.abort();
    await task;
    process.emitWarning = original;
  }
  await assert.rejects(looping.purgeExpired(), /closed/, 'the store closes with its background');

  // Stopped: no timer of the loop is left, and the loop ends while it waits a long interval.
  const interval = 3_600_017;
  const created = new Set();
  const cleared = new Set();
  const { setTimeout: realSet, clearTimeout: realClear } = globalThis;
  globalThis.setTimeout = (callback, ms, ...args) => {
    const handle = realSet(callback, ms, ...args);
    if (ms === interval) created.add(handle);
    return handle;
  };
  globalThis.clearTimeout = (handle) => {
    cleared.add(handle);
    realClear(handle);
  };
  try {
    const waiting = open(url, driver, { purgeInterval: interval });
    const waitStop = new AbortController();
    const waitTask = waiting.background(waitStop.signal);
    await eventually(async () => created.size === 1, 'the loop waits its interval');
    waitStop.abort();
    await waitTask;
    assert.deepEqual(
      [...created].filter((handle) => !cleared.has(handle)),
      [],
      'no timer of the loop is left',
    );
  } finally {
    globalThis.setTimeout = realSet;
    globalThis.clearTimeout = realClear;
  }
}

/** A raw connection of the test's own, outside the store's pool, with `query(text, values)` and `close()`. */
async function rawSession(driver, url) {
  if (driver === 'postgres') {
    const client = new pg.Client({ connectionString: url });
    await client.connect();
    let number = 0;
    return {
      query: async (text, values = []) =>
        (
          await client.query(
            text.replace(/\?/g, () => `$${++number}`),
            values,
          )
        ).rows,
      reset: () => {
        number = 0;
      },
      close: () => client.end(),
    };
  }
  const connection = await mysql.createConnection({ uri: url, timezone: 'Z' });
  await connection.query('SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED');
  return {
    query: async (text, values = []) => (await connection.query(text, values))[0],
    reset: () => undefined,
    close: () => connection.end(),
  };
}

/** Runs `text` on `session` with fresh placeholder numbering. */
function rawRun(session, text, values) {
  session.reset();
  return session.query(text, values);
}

/**
 * Review I1: a row the purge selected as expired, which another transaction makes current again
 * while the purge waits on its lock, is kept once that transaction commits. A saga failure under a
 * retry (whose repeat failure moves `last_failed_at` to now) and a dispatch lease renewed in place.
 */
async function exercisePurgeRace({ driver, url, open }) {
  const store = open(url, driver, { ...RETENTIONS, purgeInterval: -1 });
  await store.initSchema();
  const now = Date.now();
  const old = new Date(now - 400 * 86_400_000);
  const failureId = `orders.Payment:${randomUUID()}`;
  const cases = [
    {
      table: 'snodra_saga_failures',
      key: 'id',
      id: failureId,
      seed: () =>
        insertRows(
          store,
          'snodra_saga_failures',
          [
            'id_hash',
            'id',
            'saga_type',
            'event_id',
            'event_type',
            'payload',
            'headers',
            'error',
            'attempts',
            'first_failed_at',
            'last_failed_at',
          ],
          [
            [
              createHash('sha256').update(failureId).digest('hex'),
              failureId,
              'orders.Payment',
              'e-1',
              'orders.Placed',
              '{}',
              '{}',
              'boom',
              3,
              old,
              old,
            ],
          ],
        ),
      // A retry's repeat failure moves the parked event's last failure to now.
      renew: 'UPDATE snodra_saga_failures SET last_failed_at = ?, attempts = attempts + 1 WHERE id = ?',
      to: new Date(now),
    },
    {
      table: 'snodra_saga_dispatch_leases',
      key: 'saga_id',
      id: 'saga-renewed',
      seed: () =>
        insertRows(
          store,
          'snodra_saga_dispatch_leases',
          ['saga_id', 'owner', 'lease_until'],
          [['saga-renewed', 'relay-a', new Date(now - 60_000)]],
        ),
      // A relay renews (or takes over) the expired lease in place.
      renew: 'UPDATE snodra_saga_dispatch_leases SET lease_until = ? WHERE saga_id = ?',
      to: new Date(now + 3_600_000),
    },
  ];
  // Each case seeds its row just before its own purge: an earlier case's purge would rightly delete it.
  for (const { table, key, id, seed, renew, to } of cases) {
    await seed();
    const other = await rawSession(driver, url);
    try {
      await rawRun(other, driver === 'postgres' ? 'BEGIN ISOLATION LEVEL READ COMMITTED' : 'START TRANSACTION');
      await rawRun(other, renew, [to, id]);
      const purge = settledOf(store.purgeExpired());
      await waitForLockWait(driver, url);
      await rawRun(other, 'COMMIT');
      const outcome = await purge;
      assert.equal(outcome.status, 'fulfilled', `the purge ran: ${outcome.reason?.message}`);
    } finally {
      await other.close();
    }
    assert.deepEqual(await keysOf(store, table, key), [id], `${table}: the row made current again is kept`);
  }
}

/**
 * Review minor 1: a purge batch that meets a row lock gives up after 5 s instead of waiting for the
 * holder; the step is skipped with a warning, the other steps still run, and the next purge deletes
 * the row once the lock is gone.
 */
async function exercisePurgeLockTimeout({ driver, url, open }) {
  const store = open(url, driver, { ...RETENTIONS, purgeInterval: -1 });
  await store.initSchema();
  const now = Date.now();
  await insertRows(
    store,
    'snodra_saga_dispatch_leases',
    ['saga_id', 'owner', 'lease_until'],
    [['saga-locked', 'relay-a', new Date(now - 60_000)]],
  );
  const processor = `lock-${randomUUID()}`;
  const expired = letterOf(processor, '0', '1', undefined, now - HOUR, now - 1_000);
  assert.equal(await store.deadLetters.park(expired), 'new');
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, ...rest) => {
    const text = String(warning?.message ?? warning);
    if (text.includes('SQL message store')) {
      warnings.push(text);
      return;
    }
    original.call(process, warning, ...rest);
  };
  const holder = await rawSession(driver, url);
  let released;
  try {
    await rawRun(holder, driver === 'postgres' ? 'BEGIN' : 'START TRANSACTION');
    await rawRun(holder, "SELECT saga_id FROM snodra_saga_dispatch_leases WHERE saga_id = 'saga-locked' FOR UPDATE");
    const started = performance.now();
    const purge = settledOf(store.purgeExpired()).then((outcome) => ({ ...outcome, at: performance.now() }));
    // The holder lets go after 15 s: a purge that waited for it, rather than for its own bound, ends after that.
    const release = sleep(15_000).then(async () => {
      released = performance.now();
      await rawRun(holder, 'ROLLBACK');
    });
    const outcome = await purge;
    await release;
    assert.equal(outcome.status, 'fulfilled', `the purge went on: ${outcome.reason?.message}`);
    assert.ok(outcome.at < released, 'the purge ended before the lock holder let go');
    assert.ok(outcome.at - started >= 4_500, `the batch waited its bound, ${Math.round(outcome.at - started)} ms`);
  } finally {
    process.emitWarning = original;
    await holder.close();
  }
  assert.ok(
    warnings.some((text) => /snodra_saga_dispatch_leases/.test(text) && /lock/i.test(text)),
    `a warning names the skipped step: ${warnings}`,
  );
  assert.deepEqual(
    await keysOf(store, 'snodra_saga_dispatch_leases', 'saga_id'),
    ['saga-locked'],
    'the locked row waits',
  );
  assert.deepEqual(await keysOf(store, 'snodra_dead_letters'), [], 'the steps after it still ran');
  assert.equal(await store.purgeExpired(), 1, 'the next purge deletes the row once the lock is gone');
}

/** A started-later app delivering ingress locally on `store`, with no hub, consumers or relay. */
function ingressApp(store) {
  return new App(
    { serviceName: 'orders-service', hubEnabled: false, consumerEnabled: false, outboxEnabled: false },
    { store, eventStore: new MemoryEventStore() },
  );
}

/** Runs `body` on a raw connection of the test's own, outside the store's pool. */
async function rawQuery(driver, url, text) {
  if (driver === 'postgres') {
    const client = new pg.Client({ connectionString: url });
    await client.connect();
    try {
      return (await client.query(text)).rows;
    } finally {
      await client.end();
    }
  }
  const connection = await mysql.createConnection(url);
  try {
    return (await connection.query(text))[0];
  } finally {
    await connection.end();
  }
}

/** One row the lock tests update: `orders_rows(id = 1, n = 0)`. */
async function lockedRow(driver, url) {
  await rawQuery(driver, url, 'CREATE TABLE orders_rows (id INT PRIMARY KEY, n INT NOT NULL)');
  await rawQuery(driver, url, 'INSERT INTO orders_rows (id, n) VALUES (1, 0)');
}

async function rowValue(driver, url) {
  return Number((await rawQuery(driver, url, 'SELECT n FROM orders_rows WHERE id = 1'))[0].n);
}

/** Waits until a backend of the database is blocked on a row lock. */
async function waitForLockWait(driver, url) {
  const probe =
    driver === 'postgres'
      ? "SELECT COUNT(*) AS n FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'"
      : "SELECT COUNT(*) AS n FROM information_schema.innodb_trx WHERE trx_state = 'LOCK WAIT'";
  await eventually(
    async () => Number((await rawQuery(driver, url, probe))[0].n) > 0,
    'a backend waits on the row lock',
  );
}

function settledOf(promise) {
  return promise.then(
    (value) => ({ status: 'fulfilled', value }),
    (reason) => ({ status: 'rejected', reason }),
  );
}

let sequence = 0;

/** One outbox entry of the test: a fresh id, a key, the correlation header and a JSON object payload. */
function outboxEntry(type, createdAtMs = Date.now(), seq = sequence++) {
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

/** One dead letter of the layout: a fresh id, the fixed event, headers, error and a day's retention. */
function letterOf(processor, segment, position, key, parkedAtMs, expireAtMs = parkedAtMs + 86_400_000) {
  return {
    id: `${processor}:snodra.events:${segment}:${position}`,
    processor,
    source: 'snodra.events',
    segment,
    position,
    key,
    eventId: randomUUID(),
    eventType: 'conformance.Happened',
    headers: { type: 'conformance.Happened' },
    payload: encoder.encode('{"x":1}'),
    reason: 'HANDLER_FAILED',
    error: { type: 'RemoteHandler', message: 'boom' },
    blockedBy: undefined,
    attempts: 1,
    parkedAtMs,
    lastAttemptAtMs: parkedAtMs,
    expireAtMs,
    replay: false,
  };
}

/** Waits until `accept()` holds, at most `timeoutMs`; fails naming `what` otherwise. */ async function eventually(
  accept,
  what,
  timeoutMs = 15_000,
) {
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

/** A `postgres@sha256:…` container with the test database's superuser. */
async function startPostgres() {
  const container = await startContainer({
    image: POSTGRES_IMAGE,
    ports: { postgres: 5432 },
    env: { POSTGRES_PASSWORD: 'snodra', POSTGRES_DB: 'snodra' },
    waitFor: { log: /database system is ready to accept connections/, times: 2 },
  });
  const url = (database) => `postgres://postgres:snodra@${container.host}:${container.port('postgres')}/${database}`;
  return {
    container,
    url,
    async createDatabase() {
      const database = `snodra_kit_${randomUUID().replaceAll('-', '')}`;
      const client = new pg.Client({ connectionString: url('postgres') });
      await client.connect();
      try {
        await client.query(`CREATE DATABASE "${database}"`);
      } finally {
        await client.end();
      }
      return database;
    },
  };
}

/** A `mysql@sha256:…` container with root and a database. */
async function startMySQL() {
  const container = await startContainer({
    image: MYSQL_IMAGE,
    ports: { mysql: 3306 },
    env: { MYSQL_ROOT_PASSWORD: 'snodra', MYSQL_DATABASE: 'snodra' },
    waitFor: { log: /mysqld: ready for connections.*port: 3306/, times: 1 },
  });
  // A MySQL 8.4 server authenticates with caching_sha2_password; over a plaintext connection the
  // client needs the server's public key, which this test accepts explicitly (as a deployment must).
  const url = (database) =>
    `mysql://root:snodra@${container.host}:${container.port('mysql')}/${database}?allowPublicKeyRetrieval=true`;
  return {
    container,
    url,
    async createDatabase() {
      const database = `snodra_kit_${randomUUID().replaceAll('-', '')}`;
      const connection = await mysql.createConnection({
        host: container.host,
        port: container.port('mysql'),
        user: 'root',
        password: 'snodra',
        allowPublicKeyRetrieval: true,
      });
      try {
        await connection.query(`CREATE DATABASE \`${database}\``);
      } finally {
        await connection.end();
      }
      return database;
    },
  };
}

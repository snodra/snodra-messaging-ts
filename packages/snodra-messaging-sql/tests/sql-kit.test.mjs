import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import mysql from 'mysql2/promise';
import pg from 'pg';
import { checkOutboxPayload, MessageStoreInvalidMessageError } from 'snodra-messaging';
import { runStoreConformance } from 'snodra-messaging/testing';
import { skipOrFail, startContainer } from '../../../tests/support/containers.mjs';
import { sql } from '../dist/index.js';

// The SQL message store against both real engines: the message-store conformance kit's nine
// checks, and the rules the published SQL layout pins that the kit cannot see — the service's own
// statement in the store's transaction, a claim that skips a row another transaction holds
// (`FOR UPDATE SKIP LOCKED`) in `(created_at, seq)` order, READ COMMITTED, the PostgreSQL NOTIFY
// wake-up and MySQL's poll, the bounds and U+0000, and the SG-1 read path (JSON as text, so an
// integer above 2^53 is returned exactly and refused by the strict decoder, never rounded).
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
  const open = (url, driver) => {
    const store = sql({ url, driver });
    stores.push(store);
    return store;
  };
  try {
    await t.test('PostgreSQL passes all nine kit checks', async () => {
      const database = await postgres.createDatabase();
      const store = open(postgres.url(database), 'postgres');
      await store.initSchema();
      await runStoreConformance(() => store);
    });

    await t.test('MySQL passes all nine kit checks', async () => {
      const database = await mysqlServer.createDatabase();
      const store = open(mysqlServer.url(database), 'mysql');
      await store.initSchema();
      await runStoreConformance(() => store);
    });

    await t.test('PostgreSQL: the layout’s rules', async () => {
      const database = await postgres.createDatabase();
      const store = open(postgres.url(database), 'postgres');
      await store.initSchema();
      await exerciseRules({ driver: 'postgres', store });
    });

    await t.test('MySQL: the layout’s rules', async () => {
      const database = await mysqlServer.createDatabase();
      const store = open(mysqlServer.url(database), 'mysql');
      await store.initSchema();
      await exerciseRules({ driver: 'mysql', store });
    });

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
async function exerciseRules({ driver, store }) {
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

  // SG-1: a payload carrying an integer above 2^53, written straight into the column (bypassing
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
  assert.throws(
    () => checkOutboxPayload(claimed.type, claimed.payload),
    MessageStoreInvalidMessageError,
    'the strict decoder refuses the integer (SG-1)',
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

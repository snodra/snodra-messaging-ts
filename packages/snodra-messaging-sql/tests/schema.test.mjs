import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import test from 'node:test';
import { inspect } from 'node:util';
import mysql from 'mysql2/promise';
import pg from 'pg';
import { ConfigurationError, MessageStoreFailedError } from 'snodra-messaging';
import { skipOrFail, startContainer } from '../../../tests/support/containers.mjs';
import {
  PUBLISHED_MYSQL_SHA256,
  PUBLISHED_POSTGRES_SHA256,
  SCHEMA_VERSION,
  sql,
  sqlConfigFromEnv,
} from '../dist/index.js';

// The schema is the frozen V1 of the published SQL layout: both files are byte-identical to the
// site's copies, their SHA-256 values are the published ones, and the add-on applies them under the
// shared database lock so instances of any Snodra library starting together apply them once.
//
// https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#the-sql-layout

const POSTGRES_IMAGE = 'postgres@sha256:2006493727bd5277eece187319af1ef82b4cf82cf4fc1ed00da0775b646ac2a4';
const MYSQL_IMAGE = 'mysql@sha256:0426ec38c7a10aa45ba383887df7878f74ee70e2fd589c7b69207f3577901903';

const SCHEMA = new URL('../src/schema/', import.meta.url);
const SITE = new URL('../../../../snodra-site/docs/public/library-authors/sql/v1/', import.meta.url);

const TABLES = [
  'snodra_dead_letters',
  'snodra_deadlines',
  'snodra_external_calls',
  'snodra_outbox',
  'snodra_processed_events',
  'snodra_processor_control',
  'snodra_saga_associations',
  'snodra_saga_dispatch',
  'snodra_saga_dispatch_leases',
  'snodra_saga_failures',
  'snodra_sagas',
  'snodra_schema',
];

test('the schema files are the published V1 files, byte for byte', () => {
  assert.equal(SCHEMA_VERSION, 1);
  for (const [file, published] of [
    ['postgresql/V1__snodra.sql', PUBLISHED_POSTGRES_SHA256],
    ['mysql/V1__snodra.sql', PUBLISHED_MYSQL_SHA256],
  ]) {
    const bytes = readFileSync(new URL(file, SCHEMA));
    assert.equal(createHash('sha256').update(bytes).digest('hex'), published, `${file}'s SHA-256`);
  }
});

test('the config reader and the factory refuse what they cannot read', () => {
  assert.deepEqual(
    sqlConfigFromEnv({
      SNODRA_STORE_SQL_URL: 'postgres://user:secret@db:5432/service',
      SNODRA_STORE_SQL_DIALECT: 'postgresql',
      SNODRA_STORE_SQL_NOTIFY: 'no',
    }),
    { url: 'postgres://user:secret@db:5432/service', dialect: 'postgresql', notify: false },
  );
  assert.deepEqual(sqlConfigFromEnv({ SNODRA_STORE_SQL_URL: 'mysql://db/service' }), { url: 'mysql://db/service' });
  assert.throws(
    () => sqlConfigFromEnv({ SNODRA_STORE_SQL_URL: 'postgres://db/service', SNODRA_STORE_SQL_DIALECT: 'sqlite' }),
    /SNODRA_STORE_SQL_DIALECT must be "postgresql" or "mysql"/,
  );
  assert.throws(
    () => sqlConfigFromEnv({ SNODRA_STORE_SQL_URL: 'postgres://db/service', SNODRA_STORE_SQL_DIALECT: 'postgres' }),
    /SNODRA_STORE_SQL_DIALECT must be "postgresql" or "mysql"/,
  );
  assert.throws(
    () => sqlConfigFromEnv({ SNODRA_STORE_SQL_URL: 'postgres://db/service', SNODRA_STORE_SQL_NOTIFY: 'maybe' }),
    /SNODRA_STORE_SQL_NOTIFY/,
  );
  for (const env of [
    { SNODRA_STORE_SQL_DRIVER: 'postgresql' },
    { SNODRA_STORE_SQL_DRIVER: 'postgresql', SNODRA_STORE_SQL_DIALECT: 'postgresql' },
  ]) {
    assert.throws(
      () => sqlConfigFromEnv({ SNODRA_STORE_SQL_URL: 'postgres://db/service', ...env }),
      (error) =>
        error instanceof ConfigurationError &&
        /SNODRA_STORE_SQL_DRIVER/.test(error.message) &&
        /SNODRA_STORE_SQL_DIALECT/.test(error.message),
    );
  }
  assert.equal(
    sqlConfigFromEnv({ SNODRA_STORE_SQL_URL: 'postgres://db/service', SNODRA_STORE_SQL_NOTIFY: 'on' }).notify,
    true,
  );
  assert.equal(
    sqlConfigFromEnv({ SNODRA_STORE_SQL_URL: 'postgres://db/service', SNODRA_STORE_SQL_NOTIFY: '   ' }).notify,
    undefined,
  );
  assert.equal(sql({ url: 'postgres://db/service', dialect: 'postgresql' }).name, 'postgres');
  assert.throws(() => sql({ url: 'postgres://db/service', dialect: 'postgres' }), /dialect/);
  // The refusals name the field and never a part of the URL: a password can be in one.
  for (const [config, expected] of [
    [{ url: '' }, /needs a database URL/],
    [{ url: 'sqlite://db/service' }, /cannot tell the database from the URL’s scheme/],
    [{ url: 'postgres://user:secret@db/service', maxConnections: 1 }, /connection pool of at least 2/],
  ]) {
    assert.throws(
      () => sql(config),
      (error) => {
        assert.ok(error instanceof ConfigurationError, `a configuration failure, got ${error?.constructor?.name}`);
        assert.match(error.message, expected);
        assert.ok(!error.message.includes('secret'), 'the refusal never quotes the URL');
        return true;
      },
    );
  }
  assert.equal(sql({ url: 'postgres://db/service', maxConnections: 2 }).name, 'postgres');
  assert.equal(sql({ url: 'mysql://db/service' }).name, 'mysql');
});

const RETENTION_VARIABLES = [
  ['SNODRA_OUTBOX_RETENTION_MS', 'outboxRetention'],
  ['SNODRA_IDEMPOTENCY_RETENTION_MS', 'idempotencyRetention'],
  ['SNODRA_EXTERNAL_CALLS_RETENTION_MS', 'externalCallsRetention'],
  ['SNODRA_SAGAS_ENDED_RETENTION_MS', 'sagasEndedRetention'],
  ['SNODRA_SAGAS_DISPATCH_RETENTION_MS', 'sagasDispatchRetention'],
  ['SNODRA_SAGAS_FAILED_RETENTION_MS', 'sagasFailedRetention'],
  ['SNODRA_DEADLINES_RETENTION_MS', 'deadlinesRetention'],
];

test('the config reader reads the purge interval and the seven retentions with the released rules', () => {
  const url = { SNODRA_STORE_SQL_URL: 'postgres://db/service' };
  for (const [variable, field] of RETENTION_VARIABLES) {
    assert.deepEqual(sqlConfigFromEnv({ ...url, [variable]: ' 90000 ' }), {
      url: url.SNODRA_STORE_SQL_URL,
      [field]: 90_000,
    });
    assert.deepEqual(
      sqlConfigFromEnv({ ...url, [variable]: '   ' }),
      { url: url.SNODRA_STORE_SQL_URL },
      'blank keeps the default',
    );
    for (const bad of ['0', '-5', '1.5', '1e3', 'ten', '90000ms', '99999999999999999999']) {
      assert.throws(
        () => sqlConfigFromEnv({ ...url, [variable]: bad }),
        (error) => {
          assert.ok(error instanceof ConfigurationError, `${variable}=${bad}: a configuration error`);
          assert.match(error.message, new RegExp(variable));
          assert.ok(error.message.includes(JSON.stringify(bad)), 'the raw value is named');
          return true;
        },
      );
    }
  }
  const unitForm = (variable) => variable.replace(/_MS$/, '');
  assert.equal(
    sqlConfigFromEnv({ ...url, SNODRA_OUTBOX_RETENTION: '1h' }).outboxRetention,
    3_600_000,
    'the unit form works',
  );
  assert.throws(
    () => sqlConfigFromEnv({ ...url, SNODRA_OUTBOX_RETENTION_MS: '3600000', SNODRA_OUTBOX_RETENTION: '1h' }),
    (error) => error instanceof ConfigurationError && /both set/.test(error.message),
  );
  assert.ok(unitForm('SNODRA_OUTBOX_RETENTION_MS') === 'SNODRA_OUTBOX_RETENTION');
  const interval = (value) => sqlConfigFromEnv({ ...url, SNODRA_STORE_SQL_PURGE_INTERVAL_MS: value }).purgeInterval;
  assert.equal(interval('250'), 250);
  assert.equal(interval('0'), -1, '0 turns the purge off (a negative interval in code)');
  assert.equal(interval(' '), undefined, 'blank keeps the default');
  assert.equal(
    sqlConfigFromEnv({ ...url, SNODRA_STORE_SQL_PURGE_INTERVAL: '1m' }).purgeInterval,
    60_000,
    'the unit form works',
  );
  for (const bad of ['1.5', 'soon', '2147483648', '-1', '+250']) {
    assert.throws(
      () => interval(bad),
      (error) => error instanceof ConfigurationError && /SNODRA_STORE_SQL_PURGE_INTERVAL_MS/.test(error.message),
    );
  }
  assert.throws(
    () =>
      sqlConfigFromEnv({ ...url, SNODRA_STORE_SQL_PURGE_INTERVAL_MS: '60000', SNODRA_STORE_SQL_PURGE_INTERVAL: '1m' }),
    /both set/,
  );
  // The factory takes the same fields in code and refuses one it cannot use, naming it.
  for (const [, field] of RETENTION_VARIABLES) {
    for (const bad of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      assert.throws(
        () => sql({ url: url.SNODRA_STORE_SQL_URL, [field]: bad }),
        (error) => {
          assert.ok(error instanceof ConfigurationError);
          assert.match(error.message, new RegExp(field));
          return true;
        },
      );
    }
  }
  for (const bad of [1.5, Number.NaN, 2 ** 31]) {
    assert.throws(() => sql({ url: url.SNODRA_STORE_SQL_URL, purgeInterval: bad }), /purgeInterval/);
  }
  assert.equal(sql({ url: url.SNODRA_STORE_SQL_URL, purgeInterval: -5 }).name, 'postgres', 'negative turns it off');
});

test('the SQL store refuses a transaction that is not its own', async () => {
  for (const [label, config] of [
    ['postgres', { url: 'postgres://db/service', dialect: 'postgresql' }],
    ['mysql', { url: 'mysql://db/service' }],
  ]) {
    const store = sql(config);
    try {
      const foreign = { inner: {}, isNone: false };
      await assert.rejects(
        store.outbox.append(
          {
            id: 'foreign-1',
            type: 'conformance.Owned',
            key: undefined,
            headers: {},
            payload: new TextEncoder().encode('{}'),
            createdAtMs: 1,
            seq: 1,
            attempts: 0,
          },
          foreign,
        ),
        (error) => error instanceof MessageStoreFailedError && /another store’s transaction/.test(error.message),
        `${label}: another store’s transaction is refused`,
      );
    } finally {
      await store.close();
    }
  }
});

test('the schema files are the site’s published copies', {
  skip: !existsSync(SITE) && 'no sibling snodra-site checkout',
}, () => {
  for (const file of ['postgresql/V1__snodra.sql', 'mysql/V1__snodra.sql']) {
    assert.deepEqual(readFileSync(new URL(file, SCHEMA)), readFileSync(new URL(file, SITE)), `${file}'s bytes`);
  }
});

test('the schema is applied once under the shared lock, and checked when it is absent', {
  timeout: 600_000,
}, async (t) => {
  if (!skipOrFail(t)) return;
  const [postgres, mysqlServer] = await Promise.all([startPostgres(), startMySQL()]);
  try {
    await t.test('PostgreSQL', async () => {
      const database = `snodra_schema_${randomUUID().replaceAll('-', '')}`;
      await postgres.createDatabase(database);
      await exercise({ driver: 'postgres', url: postgres.url(database), lock: postgres.lock });
    });
    await t.test('MySQL', async () => {
      const database = `snodra_schema_${randomUUID().replaceAll('-', '')}`;
      await mysqlServer.createDatabase(database);
      await exercise({ driver: 'mysql', url: mysqlServer.url(database), lock: mysqlServer.lock });
    });
  } finally {
    await postgres.container.stop();
    await mysqlServer.container.stop();
  }
});

/** One engine's schema run: the refusal, the lock, twelve tables, idempotence, and the driver's own settings. */
async function exercise({ driver, url, lock }) {
  const store = sql({ url, dialect: driver === 'postgres' ? 'postgresql' : 'mysql' });
  assert.equal(store.name, driver);
  const tablesOf = () =>
    store.transaction((tx) =>
      tx.inner.query(
        driver === 'postgres'
          ? "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() AND table_name LIKE 'snodra%'"
          : "SELECT table_name AS table_name FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name LIKE 'snodra%'",
      ),
    );
  try {
    // No `snodra_schema` table yet: the version is 0, and a service that migrates itself refuses it.
    await assert.rejects(store.checkSchema(), (error) => {
      assert.ok(error instanceof MessageStoreFailedError, `a store failure, got ${error?.constructor?.name}`);
      assert.match(error.message, /schema is at version 0, it needs 1 or later/);
      assert.match(error.message, /V1__snodra\.sql/);
      return true;
    });

    // The shared lock: another session holds it, so initSchema waits; releasing it lets it apply.
    const holder = await lock(url);
    let settled = false;
    let failure;
    const applying = store.initSchema().then(
      () => {
        settled = true;
      },
      (error) => {
        settled = true;
        failure = error;
      },
    );
    try {
      await new Promise((resolve) => setTimeout(resolve, 750));
      assert.equal(settled, false, 'initSchema waits for the shared schema lock');
    } finally {
      await holder.release();
    }
    await applying;
    assert.equal(failure, undefined, `initSchema applied the schema: ${failure?.message}`);
    assert.equal(settled, true);

    // Twelve tables, and the version row.
    const tables = await tablesOf();
    assert.deepEqual(
      tables.map((row) => row.table_name).sort(),
      [...TABLES].sort(),
      'the twelve tables of the frozen layout',
    );
    const version = await store.transaction((tx) => tx.inner.query('SELECT version FROM snodra_schema'));
    assert.equal(Number(version[0].version), SCHEMA_VERSION, 'the version row');

    // Idempotent: a second initSchema sees version 1 and applies nothing.
    await store.initSchema();
    const again = await tablesOf();
    assert.equal(again.length, TABLES.length, 'still twelve tables');
    await store.checkSchema();

    if (driver === 'mysql') {
      // mysql2 negotiates utf8mb4_unicode_ci; the add-on sets the layout's collation on the session.
      const collation = await store.transaction((tx) => tx.inner.query('SELECT @@collation_connection AS collation'));
      assert.equal(collation[0].collation, 'utf8mb4_0900_bin', 'the session collation');
    }

    // The JSON columns are read as text by the pool's own type override, never the module global.
    const id = randomUUID();
    await store.outbox.appendNow({
      id,
      type: 'conformance.Schema',
      key: undefined,
      headers: {},
      payload: new TextEncoder().encode('{"n":1}'),
      createdAtMs: Date.now(),
      seq: 0,
      attempts: 0,
    });
    const rows = await store.transaction((tx) =>
      tx.inner.query('SELECT headers, payload FROM snodra_outbox WHERE id = ?', [id]),
    );
    assert.equal(typeof rows[0].payload, 'string', 'the payload column as text');
    assert.equal(typeof rows[0].headers, 'string', 'the headers column as text');
    if (driver === 'postgres') {
      assert.equal(
        typeof pg.types.getTypeParser(3802)('{"n":1}'),
        'object',
        'the module-global jsonb parser is untouched',
      );
    }
  } finally {
    await store.close();
  }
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
    async createDatabase(database) {
      const client = new pg.Client({ connectionString: url('postgres') });
      await client.connect();
      try {
        await client.query(`CREATE DATABASE "${database}"`);
      } finally {
        await client.end();
      }
    },
    /** Takes the layout's PostgreSQL session advisory lock, from another session. */
    async lock(databaseUrl) {
      const client = new pg.Client({ connectionString: databaseUrl });
      await client.connect();
      const got = await client.query('SELECT pg_try_advisory_lock(6002810473706375245) AS got');
      assert.equal(got.rows[0].got, true, 'the schema lock was free');
      return {
        async release() {
          try {
            await client.query('SELECT pg_advisory_unlock(6002810473706375245)');
          } finally {
            await client.end();
          }
        },
      };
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
  const connection = () =>
    mysql.createConnection({
      host: container.host,
      port: container.port('mysql'),
      user: 'root',
      password: 'snodra',
      allowPublicKeyRetrieval: true,
    });
  return {
    container,
    url,
    async createDatabase(database) {
      const client = await connection();
      try {
        await client.query(`CREATE DATABASE \`${database}\``);
      } finally {
        await client.end();
      }
    },
    /** Takes the layout's MySQL named lock, from another session. */
    async lock() {
      const client = await connection();
      const got = await client.query("SELECT GET_LOCK('snodra_schema', 0) AS got");
      assert.equal(Number(got[0][0].got), 1, 'the schema lock was free');
      return {
        async release() {
          try {
            await client.query("SELECT RELEASE_LOCK('snodra_schema')");
          } finally {
            await client.end();
          }
        },
      };
    },
  };
}

test('an unreachable database is a store failure on both engines, naming no URL', { timeout: 30_000 }, async () => {
  for (const url of [
    'postgres://orders:S3CRET-pw@127.0.0.1:1/service',
    'mysql://orders:S3CRET-pw@127.0.0.1:1/service',
  ]) {
    const store = sql({ url });
    try {
      for (const call of [
        () => store.external.find('k'),
        () => store.sagas.sagas.findById('x'),
        () => store.transaction(async () => {}),
        () => store.outbox.pending(),
      ]) {
        await assert.rejects(call(), (error) => {
          assert.ok(
            error instanceof MessageStoreFailedError,
            `${url.split(':')[0]}: a store failure, got ${error?.constructor?.name}`,
          );
          assert.equal(error.code, 'STORE_FAILED');
          assert.ok(error.cause instanceof Error, 'the driver error is the cause');
          assert.ok(!inspect(error, { depth: 10 }).includes('S3CRET'), 'never the password');
          assert.ok(!error.message.includes('orders:'), 'never the connection string');
          return true;
        });
      }
    } finally {
      await store.close();
    }
  }
});

test('a malformed database URL is a configuration error that never holds the password', async () => {
  for (const url of [
    'mysql://orders:S3CRET-pw@ho st:3306/service',
    'mysql://orders:S3CRET-pw@[::1/service',
    'postgres://orders:S3CRET-pw@ho st:5432/service',
    'postgres://orders:S3CRET-pw@[::1/service',
  ]) {
    let store;
    try {
      store = sql({ url });
    } catch (error) {
      assert.ok(error instanceof ConfigurationError, `${url}: a configuration error, got ${error?.constructor?.name}`);
      assert.match(error.message, /SqlConfig\.url/);
      assert.ok(!inspect(error, { depth: 10 }).includes('S3CRET'), `${url}: the password is not in the error`);
      continue;
    }
    // A driver that reads the URL only at connect reports it then, as a store failure without it.
    try {
      await assert.rejects(store.outbox.pending(), (error) => {
        assert.ok(error instanceof MessageStoreFailedError, `${url}: got ${error?.constructor?.name}`);
        assert.ok(!inspect(error, { depth: 10 }).includes('S3CRET'), `${url}: the password is not in the error`);
        return true;
      });
    } finally {
      await store.close();
    }
  }
});

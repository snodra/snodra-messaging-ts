/**
 * The documents and the indexes of the MongoDB message store against a real single-node replica
 * set: every field of an outbox entry and of a processed-event marker in the published layout's
 * camelCase names and BSON types, the nulls the Rust and Go add-ons write, a reader that accepts a
 * missing optional field (the Kotlin add-on's shape), and the indexes created once and idempotently
 * — the collections existing before the first transaction writes to them.
 *
 * https://snodra.damoreira.com/docs/library-authors/mongodb-layout/
 */

import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { BSON } from 'mongodb';
import {
  ConfigurationError,
  checkOutboxPayload,
  MessageStoreFailedError,
  MessageStoreInvalidMessageError,
  runInTransaction,
} from 'snodra-messaging';
import { skipOrFail } from '../../../tests/support/containers.mjs';
import { COLLECTIONS, LEVEL2_COLLECTIONS, mongo, mongoConfigFromEnv } from '../dist/index.js';
import { startMongo } from './support.mjs';

const { Double, Int32, Long } = BSON;

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: false });

test('the ten collections are the published layout’s, in its order', () => {
  assert.deepEqual(
    [...COLLECTIONS],
    [
      'outbox',
      'processed_events',
      'dead_letters',
      'processor_control',
      'external_calls',
      'sagas',
      'saga_dispatch',
      'saga_dispatch_leases',
      'deadlines',
      'saga_failures',
    ],
  );
  assert.deepEqual([...LEVEL2_COLLECTIONS], ['outbox', 'processed_events'], 'level 2 creates two collections');
});

test('the config is read from the environment and refused when it cannot be used', () => {
  assert.deepEqual(mongoConfigFromEnv({}), { uri: '', database: '' }, 'nothing defaults');
  assert.deepEqual(
    mongoConfigFromEnv({
      SNODRA_STORE_MONGO_URI: ' mongodb://db:27017/?directConnection=true ',
      SNODRA_STORE_MONGO_DATABASE: ' orders ',
    }),
    { uri: 'mongodb://db:27017/?directConnection=true', database: 'orders' },
    'both are trimmed',
  );
  // The database is optional when the URI names one; set, the variable wins over the URI's.
  assert.deepEqual(mongoConfigFromEnv({ SNODRA_STORE_MONGO_URI: 'mongodb://db:27017/uri-db' }), {
    uri: 'mongodb://db:27017/uri-db',
    database: '',
  });
  assert.doesNotThrow(() => mongo({ uri: 'mongodb://db:27017/uri-db' }));
  assert.doesNotThrow(() => mongo({ uri: 'mongodb://user:pw@db:27017/uri-db?authSource=admin' }));
  assert.doesNotThrow(() => mongo({ uri: 'mongodb+srv://db.example/uri-db' }));
  assert.equal(mongo({ uri: 'mongodb://db:27017/uri-db', database: 'orders' }).name, 'mongo');
  assert.throws(() => mongo({ uri: 'mongodb://db:27017/?directConnection=true' }), /database/);
  assert.equal(mongo({ uri: 'mongodb://db:27017/uri-db', database: '  ' }).name, 'mongo');
  assert.throws(
    () => mongo({ uri: '', database: 'orders' }),
    (error) => {
      assert.ok(error instanceof ConfigurationError, `a configuration error, got ${error?.constructor?.name}`);
      assert.match(error.message, /uri/);
      return true;
    },
    'a blank uri is refused',
  );
  assert.throws(
    () => mongo({ uri: 'mongodb://db:27017', database: '  ' }),
    (error) => {
      assert.ok(error instanceof ConfigurationError);
      assert.match(error.message, /database/);
      return true;
    },
    'a blank database is refused',
  );
  for (const maxPoolSize of [0, -1, 1.5, Number.NaN]) {
    assert.throws(
      () => mongo({ uri: 'mongodb://db:27017', database: 'orders', maxPoolSize }),
      ConfigurationError,
      `maxPoolSize ${maxPoolSize} is refused`,
    );
  }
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

test('the seven retentions are read from the environment with the released rules', () => {
  const base = { SNODRA_STORE_MONGO_URI: 'mongodb://db:27017', SNODRA_STORE_MONGO_DATABASE: 'orders' };
  const config = { uri: 'mongodb://db:27017', database: 'orders' };
  for (const [variable, field] of RETENTION_VARIABLES) {
    assert.deepEqual(mongoConfigFromEnv({ ...base, [variable]: ' 3600000 ' }), { ...config, [field]: 3_600_000 });
    assert.deepEqual(mongoConfigFromEnv({ ...base, [variable]: '  ' }), config, 'blank keeps the default');
    for (const bad of ['0', '-5', '1.5', '1e3', 'ten', '99999999999999999999']) {
      assert.throws(
        () => mongoConfigFromEnv({ ...base, [variable]: bad }),
        (error) => {
          assert.ok(error instanceof ConfigurationError, `${variable}=${bad}: a configuration error`);
          assert.match(error.message, new RegExp(variable));
          assert.ok(error.message.includes(JSON.stringify(bad)), 'the raw value is named');
          return true;
        },
      );
    }
    const unit = variable.replace(/_MS$/, '');
    assert.equal(mongoConfigFromEnv({ ...base, [unit]: '1h' })[field], 3_600_000, 'the unit form works');
    assert.throws(
      () => mongoConfigFromEnv({ ...base, [variable]: '3600000', [unit]: '1h' }),
      (error) => error instanceof ConfigurationError && /both set/.test(error.message),
    );
    for (const bad of [0, -1, 1.5, Number.NaN, 2 ** 31 * 1000]) {
      assert.throws(
        () => mongo({ ...config, [field]: bad }),
        (error) => {
          assert.ok(error instanceof ConfigurationError);
          assert.match(error.message, new RegExp(field));
          return true;
        },
      );
    }
  }
});

test('every port of the four levels is there, and a closed store refuses them all', async () => {
  const store = mongo({ uri: 'mongodb://127.0.0.1:1/?directConnection=true', database: 'orders' });
  assert.equal(store.name, 'mongo');
  assert.equal(typeof store.external.insert, 'function', 'the external calls are level 4’s');
  for (const port of ['sagas', 'dispatch', 'deadlines', 'failures', 'markers']) {
    assert.equal(typeof store.sagas[port], 'object', `the saga port ${port} is level 4’s`);
  }
  // A closed store refuses the level-3 and level-4 ports too, as it refuses the level-2 ones.
  await store.close();
  await assert.rejects(store.deadLetters.count(), /closed/, 'a closed store refuses the dead letters');
  await assert.rejects(store.control.get('orders'), /closed/, 'a closed store refuses the control state');
  await assert.rejects(store.external.find('orders-1'), /closed/, 'a closed store refuses the external calls');
  await assert.rejects(store.sagas.sagas.findById('saga-1'), /closed/, 'a closed store refuses the sagas');
  await assert.rejects(store.sagas.dispatch.pending(), /closed/, 'a closed store refuses the saga dispatch');
  await assert.rejects(store.sagas.failures.list(), /closed/, 'a closed store refuses the parked saga events');
  const closed = mongo({ uri: 'mongodb://127.0.0.1:1/?directConnection=true', database: 'orders' });
  // A claim's lease is refused before any connection: a zero or negative one would let the next relay
  // take the entry at once, which is a double publish.
  for (const leaseMs of [0, -1, Number.NaN]) {
    await assert.rejects(
      closed.outbox.claim('relay-a', leaseMs, 10),
      (error) => {
        assert.ok(error instanceof MessageStoreInvalidMessageError, `a refusal, got ${error?.constructor?.name}`);
        assert.match(error.message, /positive lease/);
        return true;
      },
      `a lease of ${leaseMs} is refused`,
    );
  }
  await closed.close();
});

test('the MongoDB store refuses a transaction that is not its own', async () => {
  const store = mongo({ uri: 'mongodb://127.0.0.1:1/?directConnection=true', database: 'orders' });
  try {
    const foreign = { inner: {}, isNone: false };
    await assert.rejects(
      runInTransaction(foreign, () =>
        store.outbox.append({
          id: 'foreign-1',
          type: 'conformance.Owned',
          key: undefined,
          headers: {},
          payload: new TextEncoder().encode('{}'),
          createdAtMs: 1,
          seq: 1,
          attempts: 0,
        }),
      ),
      (error) => error instanceof MessageStoreFailedError && /another store’s transaction/.test(error.message),
    );
  } finally {
    await store.close();
  }
});

test('the layout’s documents and indexes on a real replica set', { timeout: 600_000 }, async (t) => {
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
    await t.test('an outbox entry is the layout’s document', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const outbox = client.db(database).collection('outbox');
        const withKey = entry('orders.Placed', { key: 'order-7', payload: { orderId: 'order-7', total: 1230 } });
        const withoutKey = entry('orders.Cancelled', { key: undefined });
        await store.outbox.appendNow(withKey);
        await store.outbox.appendNow(withoutKey);

        const stored = await outbox.findOne({ _id: withKey.id });
        assert.ok(stored !== null, 'the entry is stored');
        assert.deepEqual(
          Object.keys(stored).sort(),
          ['_id', 'attempts', 'createdAt', 'headers', 'key', 'payload', 'seq', 'type'],
          'exactly the layout’s fields, in camelCase, with no owner nor lease until a claim',
        );
        for (const sqlName of ['created_at', 'sent_at', 'failed_at', 'lease_until', '_class']) {
          assert.equal(sqlName in stored, false, `${sqlName} is never written`);
        }
        assert.equal(stored.key, 'order-7');
        assert.equal('sentAt' in stored, false, 'sentAt is absent until sent');
        assert.equal('failedAt' in stored, false, 'failedAt is absent until failed');
        assert.deepEqual(stored.headers, withKey.headers);
        assert.deepEqual(stored.payload, { orderId: 'order-7', total: 1230 });

        const types = await typesOf(outbox, withKey.id, {
          createdAt: '$createdAt',
          seq: '$seq',
          attempts: '$attempts',
          sentAt: '$sentAt',
          failedAt: '$failedAt',
          key: '$key',
          headers: '$headers',
          payload: '$payload',
          total: '$payload.total',
          owner: '$owner',
          leaseUntil: '$leaseUntil',
        });
        assert.deepEqual(types, {
          createdAt: 'date',
          seq: 'long',
          attempts: 'int',
          sentAt: 'missing',
          failedAt: 'missing',
          key: 'string',
          headers: 'object',
          payload: 'object',
          total: 'int',
          owner: 'missing',
          leaseUntil: 'missing',
        });
        assert.equal(
          Object.values(stored.headers).every((value) => typeof value === 'string'),
          true,
          'every header value is a string',
        );
        const withoutKeyDoc = await outbox.findOne({ _id: withoutKey.id });
        assert.equal('key' in withoutKeyDoc, false, 'an event without a key leaves key out');
        assert.equal(
          (await typesOf(outbox, withoutKey.id, { key: '$key' })).key,
          'missing',
          'an absent key is absent, never null',
        );

        const claimed = await store.outbox.claim('relay-a', 60_000, 10);
        assert.deepEqual(
          claimed.map((got) => got.id).sort(),
          [withKey.id, withoutKey.id].sort(),
          'both entries are claimed',
        );
        const held = await outbox.findOne({ _id: withKey.id });
        assert.equal(held.owner, 'relay-a', 'the claim writes its owner');
        const claimedTypes = await typesOf(outbox, withKey.id, { owner: '$owner', leaseUntil: '$leaseUntil' });
        assert.deepEqual(claimedTypes, { owner: 'string', leaseUntil: 'date' }, 'a lease is a date');

        await store.outbox.markSent([withKey.id]);
        assert.equal((await typesOf(outbox, withKey.id, { sentAt: '$sentAt' })).sentAt, 'date', 'a send is a date');
        await store.outbox.markAttemptFailed(withoutKey.id, 'broker unavailable');
        await store.outbox.markFailed(withoutKey.id, 'record too large');
        const failed = await outbox.findOne({ _id: withoutKey.id });
        assert.equal(failed.attempts, 2, 'a failed attempt and a failed send are counted');
        assert.equal((await typesOf(outbox, withoutKey.id, { failedAt: '$failedAt' })).failedAt, 'date');
      } finally {
        await client.close();
      }
    });

    await t.test('a payload number keeps the form it was written with', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const outbox = client.db(database).collection('outbox');
        // A number written with a fraction or an exponent is a double; an integer an int or a long.
        const written = {
          ...entry('orders.Priced'),
          payload: encoder.encode(
            '{"total":12.0,"rate":1e10,"count":12,"big":1e30,"exact":12.3,"zero":-0.0,"half":2.5}',
          ),
        };
        await store.outbox.appendNow(written);
        assert.deepEqual(
          await typesOf(outbox, written.id, {
            total: '$payload.total',
            rate: '$payload.rate',
            count: '$payload.count',
            big: '$payload.big',
            exact: '$payload.exact',
            zero: '$payload.zero',
            half: '$payload.half',
          }),
          {
            total: 'double',
            rate: 'double',
            count: 'int',
            big: 'double',
            exact: 'double',
            zero: 'double',
            half: 'double',
          },
          'the write keeps the float form: a fraction or an exponent is stored as a double',
        );

        // Another library wrote these two as doubles; the relay must not print them as integers.
        const foreign = {
          _id: randomUUID(),
          type: 'orders.Priced',
          key: null,
          headers: {},
          payload: { total: new Double(12), rate: new Double(1e10), count: new Int32(12), exact: new Double(12.3) },
          createdAt: new Date(),
          seq: Long.fromNumber(1),
          attempts: new Int32(0),
          sentAt: null,
          failedAt: null,
        };
        await outbox.insertOne(foreign);

        const claimed = await store.outbox.claim('relay-a', 60_000, 10);
        const relayed = (id) => {
          const found = claimed.find((got) => got.id === id);
          assert.ok(found !== undefined, `entry ${id} is claimed`);
          return decoder.decode(found.payload);
        };
        const writtenText = relayed(written.id);
        for (const literal of [
          '"total":12.0',
          '"rate":10000000000.0',
          '"count":12,',
          '"big":1e+30',
          '"exact":12.3',
          '"zero":-0.0',
          '"half":2.5',
        ]) {
          assert.ok(writtenText.includes(literal), `the relayed payload keeps ${literal}: ${writtenText}`);
        }
        assert.deepEqual(
          JSON.parse(writtenText),
          { total: 12, rate: 1e10, count: 12, big: 1e30, exact: 12.3, zero: -0, half: 2.5 },
          'the value is the same',
        );
        assert.doesNotThrow(
          () => checkOutboxPayload(written.type, encoder.encode(writtenText)),
          'the relayed text is a payload the contract keeps',
        );

        const foreignText = relayed(foreign._id);
        for (const literal of ['"total":12.0', '"rate":10000000000.0', '"count":12,', '"exact":12.3']) {
          assert.ok(
            foreignText.includes(literal),
            `a double another library wrote is relayed as ${literal}: ${foreignText}`,
          );
        }
        await store.outbox.markSent([written.id, foreign._id]);

        // Extended JSON keywords are still interpreted on write, and a `$`-named field that is not one
        // stays a document.
        const keyword = {
          ...entry('orders.Priced'),
          payload: encoder.encode('{"n":{"$numberInt":"5"},"at":{"$date":"2026-11-03T10:00:00Z"},"plain":{"$foo":1}}'),
        };
        await store.outbox.appendNow(keyword);
        assert.deepEqual(
          await typesOf(outbox, keyword.id, { n: '$payload.n', at: '$payload.at', plain: '$payload.plain' }),
          { n: 'int', at: 'date', plain: 'object' },
          'an Extended JSON keyword object becomes the BSON value it names',
        );
        const keywordClaimed = (await store.outbox.claim('relay-a', 60_000, 10)).find((got) => got.id === keyword.id);
        assert.ok(keywordClaimed !== undefined, 'the keyword entry is claimed');
        const keywordText = decoder.decode(keywordClaimed.payload);
        assert.ok(keywordText.includes('"n":5'), `a $numberInt is relayed as its number: ${keywordText}`);
        assert.ok(
          keywordText.includes('"at":{"$date":"2026-11-03T10:00:00.000Z"}'),
          `a $date is relayed as relaxed Extended JSON: ${keywordText}`,
        );
        assert.ok(
          keywordText.includes('"plain":{"$foo":1}'),
          `a $ field that is not a keyword stays a document: ${keywordText}`,
        );
        await store.outbox.markSent([keyword.id]);
      } finally {
        await client.close();
      }
    });

    await t.test('a processed marker is the layout’s document', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const markers = client.db(database).collection('processed_events');
        const local = { id: `processor:orders:${randomUUID()}`, type: 'orders.Placed', processedAtMs: Date.now() };
        assert.equal(await store.processed.record(local), true);
        const localStored = await markers.findOne({ _id: local.id });
        assert.deepEqual(
          Object.keys(localStored).sort(),
          ['_id', 'processedAt', 'type'],
          'a marker without a position has only the first three fields',
        );
        assert.equal(localStored._id, local.id, 'the id is a string');
        assert.deepEqual(await typesOf(markers, local.id, { processedAt: '$processedAt' }), { processedAt: 'date' });

        const stageOne = {
          id: `processor:orders:${randomUUID()}`,
          type: 'orders.Placed',
          processedAtMs: Date.now(),
          processor: 'orders',
          source: 'snodra.events',
          segment: '3',
          position: '42',
        };
        assert.equal(await store.processed.record(stageOne), true);
        assert.deepEqual(
          Object.keys(await markers.findOne({ _id: stageOne.id })).sort(),
          ['_id', 'offset', 'partition', 'processedAt', 'processor', 'topic', 'type'],
          'a stage-1 marker writes its processor, source, segment and position together',
        );
        assert.deepEqual(
          await typesOf(markers, stageOne.id, {
            processor: '$processor',
            topic: '$topic',
            partition: '$partition',
            offset: '$offset',
          }),
          { processor: 'string', topic: 'string', partition: 'int', offset: 'long' },
          'a canonical segment is an int and a canonical position a long',
        );

        const textual = { ...stageOne, id: `processor:orders:${randomUUID()}`, segment: 'p-0', position: 'x7' };
        assert.equal(await store.processed.record(textual), true);
        assert.deepEqual(
          await typesOf(markers, textual.id, { partition: '$partition', offset: '$offset' }),
          { partition: 'string', offset: 'string' },
          'anything but a canonical decimal stays the string itself',
        );

        // The four stage-1 fields are written together or not at all.
        await assert.rejects(
          store.processed.record({ ...stageOne, id: `processor:orders:${randomUUID()}`, source: undefined }),
          (error) => {
            assert.ok(error instanceof MessageStoreInvalidMessageError, `a refusal, got ${error?.constructor?.name}`);
            assert.match(error.message, /processor, source, segment and position together/);
            return true;
          },
          'a marker with only some of the four stage-1 fields is refused',
        );
      } finally {
        await client.close();
      }
    });

    await t.test('a reader accepts a missing optional field and a field it does not know', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const outbox = client.db(database).collection('outbox');
        const kotlin = entry('orders.Placed', { key: undefined });
        // The Kotlin add-on leaves key, sentAt and failedAt out, and writes no owner nor lease.
        await outbox.insertOne({
          _id: kotlin.id,
          type: kotlin.type,
          headers: kotlin.headers,
          payload: { orderId: 'order-7' },
          createdAt: new Date(kotlin.createdAtMs),
          seq: Long.fromNumber(kotlin.seq),
          attempts: new Int32(0),
        });
        const claimed = await store.outbox.claim('relay-a', 60_000, 10);
        const read = claimed.find((got) => got.id === kotlin.id);
        assert.ok(read !== undefined, 'a document without its optional fields is claimed');
        assert.equal(read.key, undefined, 'a missing key reads as none');
        assert.deepEqual(read.headers, kotlin.headers);
        assert.equal(read.attempts, 0, 'a missing attempts reads as zero');
        await store.outbox.markSent([kotlin.id]);
        await store.outbox.markFailed(kotlin.id, 'given up');

        const markers = client.db(database).collection('processed_events');
        const old = { _id: `processor:orders:${randomUUID()}`, type: 'orders.Placed', processedAt: new Date() };
        await markers.insertOne({ ...old, _class: 'a.Kotlin.Class', attempts: 1 });
        assert.equal(
          await store.processed.exists(old._id),
          true,
          'a marker with a field the reader does not know is read',
        );

        const textual = {
          _id: `processor:orders:${randomUUID()}`,
          type: 'orders.Placed',
          processedAt: new Date(),
          processor: 'orders',
          topic: 'snodra.events',
          partition: 'p-0',
          offset: 'x7',
        };
        await markers.insertOne(textual);
        assert.equal(
          await store.processed.deleteMarkers('orders', [
            { source: 'snodra.events', segment: 'p-0', start: 'x7', until: 'x8' },
          ]),
          1,
          'a range of textual segments and positions deletes its marker',
        );
        assert.equal(await store.processed.exists(textual._id), false);

        const numeric = {
          ...textual,
          _id: `processor:orders:${randomUUID()}`,
          partition: new Int32(3),
          offset: Long.fromNumber(42),
        };
        await markers.insertOne(numeric);
        const outside = { ...numeric, _id: `processor:orders:${randomUUID()}`, offset: Long.fromNumber(100) };
        await markers.insertOne(outside);
        assert.equal(
          await store.processed.deleteMarkers('orders', [
            { source: 'snodra.events', segment: '3', start: '40', until: '43' },
          ]),
          1,
          'a canonical range compares its numbers by value',
        );
        assert.equal(await store.processed.exists(numeric._id), false);
        assert.equal(await store.processed.exists(outside._id), true, 'a marker outside the range stays');
      } finally {
        await client.close();
      }
    });

    await t.test('a parked letter is the layout’s document', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const letters = client.db(database).collection('dead_letters');
        const parkedAt = 1_800_000_000_000;
        const canonical = letter('letters', '0', '42', 'order-7', parkedAt, 'letters:snodra.events:0:41');
        const textPosition = letter('letters', '0', 'a1', 'order-8', parkedAt + 1);
        const binary = {
          ...letter('letters', '1', '43', undefined, parkedAt + 2),
          payload: new Uint8Array([0xff, 0x00, 0x01]),
          replay: true,
        };
        const empty = { ...letter('letters', '2', '44', undefined, parkedAt + 3), payload: new Uint8Array(0) };
        assert.equal(await store.deadLetters.park(canonical), 'new', 'park the canonical letter');
        assert.equal(await store.deadLetters.park(textPosition), 'new', 'park the text-position letter');
        assert.equal(await store.deadLetters.park(binary), 'new', 'park the binary letter');
        assert.equal(await store.deadLetters.park(empty), 'new', 'park the empty-payload letter');
        assert.equal(await store.deadLetters.park(canonical), 'already', 'a redelivery finds its first letter');

        const stored = await letters.findOne({ _id: canonical.id });
        assert.ok(stored !== null, 'the letter is stored');
        assert.deepEqual(
          Object.keys(stored).sort(),
          [
            '_id',
            'attempts',
            'blockedBy',
            'error',
            'eventId',
            'eventType',
            'expireAt',
            'headers',
            'key',
            'lastAttemptAt',
            'offset',
            'parkedAt',
            'partition',
            'payload',
            'processor',
            'reason',
            'topic',
          ],
          'exactly the layout’s fields, in camelCase, with the optional ones this letter has',
        );
        for (const sqlName of ['source', 'segment', 'position', 'payloadBinary', 'replay', '_class']) {
          assert.equal(sqlName in stored, false, `${sqlName} is never written`);
        }
        assert.deepEqual(
          await typesOf(letters, canonical.id, {
            partition: '$partition',
            offset: '$offset',
            attempts: '$attempts',
            parkedAt: '$parkedAt',
            lastAttemptAt: '$lastAttemptAt',
            expireAt: '$expireAt',
            payload: '$payload',
            key: '$key',
            headers: '$headers',
            replay: '$replay',
            payloadBinary: '$payloadBinary',
          }),
          {
            partition: 'int',
            offset: 'long',
            attempts: 'int',
            parkedAt: 'date',
            lastAttemptAt: 'date',
            expireAt: 'date',
            payload: 'string',
            key: 'string',
            headers: 'object',
            replay: 'missing',
            payloadBinary: 'missing',
          },
          'the layout’s BSON types: Int32 for the segment and attempts, Long for the position, dates for the times',
        );
        assert.equal(stored.payload, '{"x":1}', 'a UTF-8 payload is text');
        assert.equal(stored.blockedBy, 'letters:snodra.events:0:41', 'a SEQUENCED letter names its head');
        assert.equal(stored.replay === undefined, true, 'replay is written only when true');

        const textual = await letters.findOne({ _id: textPosition.id });
        assert.deepEqual(
          await typesOf(letters, textPosition.id, { partition: '$partition', offset: '$offset' }),
          { partition: 'int', offset: 'string' },
          'a canonical segment is an int and a text position stays the string itself',
        );
        assert.equal(textual.key, 'order-8');

        const storedBinary = await letters.findOne({ _id: binary.id });
        assert.ok(storedBinary !== null);
        assert.deepEqual(
          await typesOf(letters, binary.id, {
            payload: '$payload',
            payloadBinary: '$payloadBinary',
            replay: '$replay',
          }),
          { payload: 'missing', payloadBinary: 'binData', replay: 'bool' },
          'a payload that is not UTF-8 is binData, and replay is true only when set',
        );
        assert.equal(storedBinary.payloadBinary.sub_type, 0, 'the binary payload is subtype 0');
        assert.deepEqual([...storedBinary.payloadBinary.value()], [0xff, 0x00, 0x01], 'the payload byte for byte');
        assert.equal(storedBinary.replay, true, 'a letter parked during a replay');

        const storedEmpty = await letters.findOne({ _id: empty.id });
        assert.ok(storedEmpty !== null);
        assert.equal('payload' in storedEmpty, false, 'an empty payload takes neither field');
        assert.equal('payloadBinary' in storedEmpty, false);
        assert.equal('key' in storedEmpty, false, 'a record without a key takes no key field');
        assert.equal('eventId' in storedEmpty, false, 'a letter without an id header takes no eventId');
        assert.equal(storedEmpty.eventType, 'conformance.Happened', 'a letter with a type header keeps its eventType');
        assert.equal('blockedBy' in storedEmpty, false, 'a letter nobody blocks takes no blockedBy');

        // The letters read back as they were parked, the binary and empty payloads included.
        const back = await store.deadLetters.get(canonical.id);
        assert.ok(back !== undefined, 'the letter reads back');
        const binaryBack = await store.deadLetters.get(binary.id);
        assert.ok(binaryBack !== undefined);
        assert.deepEqual([...binaryBack.payload], [0xff, 0x00, 0x01], 'the binary payload reads back byte for byte');
        assert.equal(binaryBack.replay, true, 'the replay flag reads back');
        const emptyBack = await store.deadLetters.get(empty.id);
        assert.ok(emptyBack !== undefined);
        assert.deepEqual([...emptyBack.payload], [], 'an empty payload reads back as empty');

        // The key's letters are ordered by the stored offset: numbers by value, before strings.
        assert.equal(await store.deadLetters.head('letters', 'order-7'), canonical.id, 'the head by offset');
        assert.equal(
          await store.deadLetters.earlier('letters', 'order-7', '50'),
          canonical.id,
          'an earlier position by value',
        );
        assert.equal(
          await store.deadLetters.earlier('letters', 'order-8', 'b'),
          textPosition.id,
          'a text position before b',
        );

        // A recordFailure updates the letter in place and clears the block.
        const failure = { type: 'RemoteHandler', message: 'failed again' };
        assert.equal(await store.deadLetters.recordFailure(textPosition.id, failure, parkedAt + 10_000), true);
        const failed = await letters.findOne({ _id: textPosition.id });
        assert.equal(failed.attempts, 2, 'a failed retry grows the attempts by one');
        assert.equal(failed.reason, 'HANDLER_FAILED', 'a failed retry is HANDLER_FAILED');
        assert.deepEqual(failed.error, failure, 'the failed retry’s error');
        assert.equal(failed.lastAttemptAt.getTime(), parkedAt + 10_000, 'the failed retry’s last attempt');

        // A letter whose expiry passed is invisible to every read, whatever the TTL monitor does.
        const storeClock = parkedAt + 60_000;
        store.useClock(() => storeClock);
        const expired = { ...letter('letters', '3', '9', undefined, parkedAt), expireAtMs: parkedAt - 1 };
        assert.equal(await store.deadLetters.park(expired), 'new', 'park an expired letter');
        assert.equal(await store.deadLetters.get(expired.id), undefined, 'an expired letter is not read');
        assert.equal(await store.deadLetters.count('letters'), 4, 'an expired letter is not counted');
        assert.equal(await store.deadLetters.delete(expired.id), false, 'an expired letter cannot be deleted');
        assert.equal(
          await store.deadLetters.head('letters', 'order-7'),
          canonical.id,
          'an expired letter blocks no key',
        );
        store.useClock(() => Date.now());
      } finally {
        await client.close();
      }
    });

    await t.test('the processor control is the layout’s document', async () => {
      const database = server.database();
      const store = await open(database);
      // The store's own client keeps `promoteValues: false`, so the harness reads the stored BSON
      // types the same way (a promoted client would turn the Long into a plain number).
      const client = await server.client({ promoteValues: false });
      try {
        const control = client.db(database).collection('processor_control');
        const processor = 'orders';
        const now = 1_800_000_000_000;

        // A pause creates the document with every field, `null` and `[]` for none.
        await store.control.setPaused(processor, true, 'control-1', now);
        await store.control.setPaused(processor, true, 'control-1', now);
        assert.equal(seamCountOf(await control.countDocuments({ _id: processor })), 1, 'one document per processor');
        const pausedDoc = await control.findOne({ _id: processor });
        assert.deepEqual(
          Object.keys(pausedDoc).sort(),
          ['_id', 'operation', 'paused', 'pausedAt', 'pausedBy', 'replay', 'updatedAt'],
          'every field is always written',
        );
        assert.deepEqual(
          await typesOf(control, processor, {
            paused: '$paused',
            pausedAt: '$pausedAt',
            pausedBy: '$pausedBy',
            operation: '$operation',
            replay: '$replay',
            updatedAt: '$updatedAt',
          }),
          {
            paused: 'bool',
            pausedAt: 'date',
            pausedBy: 'string',
            operation: 'null',
            replay: 'array',
            updatedAt: 'date',
          },
          'the paused document’s BSON types',
        );
        assert.deepEqual(pausedDoc.replay, [], 'no replay ranges is the empty array');
        assert.equal(pausedDoc.pausedAt.getTime(), now, 'the pause time');
        assert.equal(pausedDoc.pausedBy, 'control-1', 'the pause author');

        // A lock writes the embedded operation in the layout’s field order, and a refusal names the holder.
        const locked = await store.control.lock(processor, 'op-1', now + 30_000, now + 1_000);
        assert.equal(locked.taken, true, 'lock while paused');
        const lockedDoc = await control.findOne({ _id: processor });
        assert.deepEqual(
          Object.keys(lockedDoc.operation),
          ['id', 'kind', 'leaseUntil', 'preparedAt'],
          'the operation’s fields, in their order',
        );
        assert.equal(lockedDoc.operation.id, 'op-1');
        assert.equal(lockedDoc.operation.kind, 'reset');
        assert.equal(lockedDoc.operation.leaseUntil.getTime(), now + 30_000, 'the lease');
        assert.equal(lockedDoc.operation.preparedAt.getTime(), now + 1_000, 'the prepare time');
        assert.equal(lockedDoc.paused, true, 'a lock leaves the pause alone');
        const busy = await store.control.lock(processor, 'op-2', now + 40_000, now + 2_000);
        assert.equal(busy.taken, false, 'another operation while the lease runs');
        assert.equal(busy.holder.id, 'op-1', 'the refusal names the holder');
        assert.equal((await control.findOne({ _id: processor })).operation.id, 'op-1', 'a refusal writes nothing');

        // The replay ranges are the layout’s array, `from` the range’s start.
        const range = { source: 'orders.events', segment: '0', start: '10', until: '20' };
        await store.control.setReplay(processor, [range], now + 3_000);
        const replayDoc = await control.findOne({ _id: processor });
        assert.deepEqual(
          replayDoc.replay.map((one) => Object.keys(one)),
          [['topic', 'partition', 'from', 'until']],
          'the range’s fields, in their order',
        );
        const storedRange = replayDoc.replay[0];
        assert.ok(storedRange.partition instanceof Int32, 'the segment is an Int32');
        assert.ok(storedRange.from instanceof Long && storedRange.until instanceof Long, 'the two positions are Longs');
        assert.deepEqual(
          replayDoc.replay.map((one) => ({
            topic: one.topic,
            partition: one.partition,
            from: one.from,
            until: one.until,
          })),
          [
            {
              topic: 'orders.events',
              partition: new Int32(0),
              from: Long.fromString('10'),
              until: Long.fromString('20'),
            },
          ],
          'the replay range as the layout stores it, `from` the range’s start',
        );
        assert.equal(await store.control.removeRange(processor, range, now + 4_000), true, 'remove the range');
        assert.deepEqual((await control.findOne({ _id: processor })).replay, [], 'the range removed');
        assert.equal(await store.control.removeRange(processor, range, now + 5_000), false, 'removed once');

        // A release clears the lock and a resume clears the pause, the other fields kept.
        assert.equal(await store.control.release(processor, 'op-1', now + 6_000), true, 'release');
        assert.equal(await store.control.setPaused(processor, false, 'control-2', now + 7_000), undefined);
        const clearedDoc = await control.findOne({ _id: processor });
        assert.equal(clearedDoc.operation, null, 'an unlocked processor holds null');
        assert.equal(clearedDoc.paused, false, 'a resume clears the pause');
        assert.equal(clearedDoc.pausedAt, null, 'the pause time cleared');
        assert.equal(clearedDoc.pausedBy, null, 'the pause author cleared');
        assert.equal(clearedDoc.updatedAt.getTime(), now + 7_000, 'the last write’s time');

        // The state reads back through the port, and a processor with no document is the zero state.
        assert.deepEqual(
          await store.control.get(processor),
          {
            processor,
            paused: false,
            pausedAtMs: undefined,
            pausedBy: undefined,
            operation: undefined,
            replay: [],
            updatedAtMs: now + 7_000,
          },
          'the state through the port',
        );
        assert.deepEqual(
          await store.control.get('unknown-processor'),
          {
            processor: 'unknown-processor',
            paused: false,
            pausedAtMs: undefined,
            pausedBy: undefined,
            operation: undefined,
            replay: [],
            updatedAtMs: undefined,
          },
          'the zero state of a processor with no document',
        );
      } finally {
        await client.close();
      }
    });

    await t.test('the level-4 documents are the layout’s, their optional fields left out', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const db = client.db(database);
        const now = Date.UTC(2026, 10, 3, 10, 0, 0);
        const sagaId = randomUUID();
        const types = (collection, id, fields) =>
          typesOf(db.collection(collection), id, Object.fromEntries(fields.map((field) => [field, `$${field}`])));

        // An external call in progress, then settled: `reply`, `error`, `leaseUntil` and `owner` only with a value.
        await store.external.insert({
          key: 'orders-1',
          status: 'IN_PROGRESS',
          reply: undefined,
          error: undefined,
          attempts: 1,
          updatedAtMs: now,
          leaseUntilMs: now + 60_000,
          owner: 'owner-1',
        });
        assert.deepEqual(
          await types('external_calls', 'orders-1', [
            'status',
            'reply',
            'error',
            'attempts',
            'updatedAt',
            'leaseUntil',
            'owner',
          ]),
          {
            status: 'string',
            reply: 'missing',
            error: 'missing',
            attempts: 'int',
            updatedAt: 'date',
            leaseUntil: 'date',
            owner: 'string',
          },
        );
        assert.equal(await store.external.succeed('orders-1', 'owner-1', '{"ok":true}', now + 1), true);
        assert.deepEqual(await db.collection('external_calls').findOne({ _id: 'orders-1' }), {
          _id: 'orders-1',
          status: 'SUCCEEDED',
          attempts: 1,
          updatedAt: new Date(now + 1),
          reply: '{"ok":true}',
        });

        // A saga started with forceNew: no `startKey`, no `endedAt`; `version` a long.
        const saga = {
          id: sagaId,
          type: 'orders.Payment',
          state: '{"orderId":"order-1","amount":12.30}',
          associations: [{ key: 'orderId', value: 'order-1' }],
          startKey: undefined,
          ended: false,
          endedAtMs: undefined,
          version: 0,
          createdAtMs: now,
          updatedAtMs: now,
        };
        await store.transaction(() => store.sagas.sagas.insert(saga));
        assert.deepEqual(await db.collection('sagas').findOne({ _id: sagaId }), {
          _id: sagaId,
          type: 'orders.Payment',
          state: '{"orderId":"order-1","amount":12.30}',
          associations: [{ k: 'orderId', v: 'order-1' }],
          ended: false,
          version: 0,
          createdAt: new Date(now),
          updatedAt: new Date(now),
        });
        assert.deepEqual(await types('sagas', sagaId, ['version', 'startKey', 'endedAt', 'ended']), {
          version: 'long',
          startKey: 'missing',
          endedAt: 'missing',
          ended: 'bool',
        });

        // A dispatch entry: `seq` a long, `attempts` an int, the optional fields left out.
        const entry = {
          id: `${sagaId}:1000`,
          sagaId,
          seq: 1000,
          kind: 'COMMAND',
          type: 'orders.Charge',
          payload: '{"amount":42}',
          headers: { 'correlation-id': 'c-1' },
          routingKey: undefined,
          createdAtMs: now,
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
        await store.transaction(() => store.sagas.dispatch.record([entry]));
        assert.deepEqual(await db.collection('saga_dispatch').findOne({ _id: entry.id }), {
          _id: entry.id,
          sagaId,
          seq: 1000,
          kind: 'COMMAND',
          type: 'orders.Charge',
          payload: '{"amount":42}',
          headers: { 'correlation-id': 'c-1' },
          createdAt: new Date(now),
          attempts: 0,
        });
        assert.deepEqual(await types('saga_dispatch', entry.id, ['seq', 'attempts']), { seq: 'long', attempts: 'int' });
        // A failed command carries its notice; an event failed without one has no notice fields.
        await store.sagas.dispatch.markFailed(entry.id, {
          attempts: 3,
          reason: 'EXHAUSTED',
          message: 'gave up',
          failedAtMs: now + 5,
          noticeAtMs: now + 6,
        });
        assert.deepEqual(
          await types('saga_dispatch', entry.id, [
            'attempts',
            'failedAt',
            'failureReason',
            'noticePending',
            'noticeAttempts',
            'noticeNextAt',
          ]),
          {
            attempts: 'int',
            failedAt: 'date',
            failureReason: 'string',
            noticePending: 'bool',
            noticeAttempts: 'int',
            noticeNextAt: 'date',
          },
        );
        await store.sagas.dispatch.markFailed(entry.id, {
          attempts: undefined,
          reason: 'INVALID',
          message: 'not a JSON object',
          failedAtMs: now + 7,
          noticeAtMs: undefined,
        });
        assert.deepEqual(
          await types('saga_dispatch', entry.id, ['attempts', 'noticePending', 'noticeAttempts', 'noticeNextAt']),
          {
            attempts: 'int',
            noticePending: 'missing',
            noticeAttempts: 'missing',
            noticeNextAt: 'missing',
          },
        );

        // A deadline without a payload and with an empty correlation id: neither field is written.
        const deadlineId = randomUUID();
        await store.transaction(() =>
          store.sagas.deadlines.insert({
            id: deadlineId,
            sagaType: 'orders.Payment',
            sagaId,
            name: 'payment-timeout',
            payload: undefined,
            payloadType: undefined,
            dueAtMs: now + 60_000,
            status: 'SCHEDULED',
            claimedBy: undefined,
            claimedUntilMs: undefined,
            finishedAtMs: undefined,
            correlationId: '',
          }),
        );
        assert.deepEqual(await db.collection('deadlines').findOne({ _id: deadlineId }), {
          _id: deadlineId,
          sagaType: 'orders.Payment',
          sagaId,
          name: 'payment-timeout',
          dueAt: new Date(now + 60_000),
          status: 'SCHEDULED',
        });

        // A parked saga event and its marker.
        const failureId = `orders.Payment:${randomUUID()}`;
        await store.transaction(async () => {
          await store.sagas.markers.insert(`saga:${failureId}`, 'orders.OrderPlaced', now);
          await store.sagas.failures.save({
            id: failureId,
            sagaType: 'orders.Payment',
            eventId: failureId.slice('orders.Payment:'.length),
            eventType: 'orders.OrderPlaced',
            payload: '{"id":"o-1"}',
            headers: { correlationId: 'c-1', userId: '' },
            error: 'boom',
            attempts: 2,
            firstFailedAtMs: now,
            lastFailedAtMs: now,
          });
        });
        assert.deepEqual(
          await types('saga_failures', failureId, ['attempts', 'firstFailedAt', 'lastFailedAt', 'headers']),
          {
            attempts: 'int',
            firstFailedAt: 'date',
            lastFailedAt: 'date',
            headers: 'object',
          },
        );
        assert.deepEqual(await db.collection('processed_events').findOne({ _id: `saga:${failureId}` }), {
          _id: `saga:${failureId}`,
          type: 'orders.OrderPlaced',
          processedAt: new Date(now),
        });

        // A lease: `{_id, owner, until}`.
        assert.equal(await store.sagas.dispatch.claimLease(sagaId, 'relay-a', now, now + 30_000), true);
        assert.deepEqual(await db.collection('saga_dispatch_leases').findOne({ _id: sagaId }), {
          _id: sagaId,
          owner: 'relay-a',
          until: new Date(now + 30_000),
        });
      } finally {
        await client.close();
      }
    });

    await t.test('the indexes are created once and are idempotent', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const db = client.db(database);
        const names = (await db.listCollections().toArray()).map((collection) => collection.name).sort();
        assert.deepEqual(
          names,
          [
            'dead_letters',
            'deadlines',
            'external_calls',
            'outbox',
            'processed_events',
            'saga_dispatch',
            'saga_dispatch_leases',
            'saga_failures',
            'sagas',
          ],
          'initSchema creates every collection with an index: all but processor_control',
        );
        const before = await indexes(db);
        assert.deepEqual(before, {
          outbox: [
            { name: '_id_', key: [['_id', 1]] },
            {
              name: 'sentAt_1_createdAt_1_seq_1',
              key: [
                ['sentAt', 1],
                ['createdAt', 1],
                ['seq', 1],
              ],
            },
            { name: 'sentAt_ttl', key: [['sentAt', 1]], ttl: 7 * 86_400 },
          ],
          processed_events: [
            { name: '_id_', key: [['_id', 1]] },
            { name: 'processedAt_ttl', key: [['processedAt', 1]], ttl: 30 * 86_400 },
          ],
          dead_letters: [
            { name: '_id_', key: [['_id', 1]] },
            { name: 'dead_letters_expire', key: [['expireAt', 1]], ttl: 0 },
            {
              name: 'dead_letters_processor_key_offset',
              key: [
                ['processor', 1],
                ['key', 1],
                ['offset', 1],
              ],
            },
            {
              name: 'dead_letters_processor_parked',
              key: [
                ['processor', 1],
                ['parkedAt', 1],
              ],
            },
          ],
          // The layout's level-4 indexes, at the default retentions.
          external_calls: [
            { name: '_id_', key: [['_id', 1]] },
            { name: 'updatedAt_ttl', key: [['updatedAt', 1]], ttl: 30 * 86_400 },
          ],
          sagas: [
            { name: '_id_', key: [['_id', 1]] },
            { name: 'endedAt_ttl', key: [['endedAt', 1]], ttl: 30 * 86_400 },
            {
              name: 'startKey_live_unique',
              key: [['startKey', 1]],
              unique: true,
              partial: { ended: false, startKey: { $exists: true } },
            },
            {
              name: 'type_associations_live',
              key: [
                ['type', 1],
                ['associations.k', 1],
                ['associations.v', 1],
              ],
              partial: { ended: false },
            },
          ],
          saga_dispatch: [
            { name: '_id_', key: [['_id', 1]] },
            {
              name: 'dispatchedAt_1_failedAt_1_sagaId_1_seq_1',
              key: [
                ['dispatchedAt', 1],
                ['failedAt', 1],
                ['sagaId', 1],
                ['seq', 1],
              ],
            },
            { name: 'dispatchedAt_ttl', key: [['dispatchedAt', 1]], ttl: 7 * 86_400 },
            { name: 'failedAt_ttl', key: [['failedAt', 1]], ttl: 30 * 86_400 },
            { name: 'noticePending_noticeNextAt', key: [['noticeNextAt', 1]], partial: { noticePending: true } },
            {
              name: 'sagaId_1_seq_1',
              key: [
                ['sagaId', 1],
                ['seq', 1],
              ],
            },
          ],
          saga_dispatch_leases: [
            { name: '_id_', key: [['_id', 1]] },
            { name: 'until_ttl', key: [['until', 1]], ttl: 0 },
          ],
          deadlines: [
            { name: '_id_', key: [['_id', 1]] },
            { name: 'finishedAt_ttl', key: [['finishedAt', 1]], ttl: 7 * 86_400 },
            {
              name: 'sagaId_1_status_1',
              key: [
                ['sagaId', 1],
                ['status', 1],
              ],
            },
            {
              name: 'status_1_dueAt_1',
              key: [
                ['status', 1],
                ['dueAt', 1],
              ],
            },
          ],
          saga_failures: [
            { name: '_id_', key: [['_id', 1]] },
            { name: 'lastFailedAt_ttl', key: [['lastFailedAt', 1]], ttl: 30 * 86_400 },
            {
              name: 'sagaType_1_lastFailedAt_1',
              key: [
                ['sagaType', 1],
                ['lastFailedAt', 1],
              ],
            },
          ],
        });
        await store.initSchema();
        await store.initSchema();
        assert.deepEqual(await indexes(db), before, 'a second and a third initSchema change nothing');
        await store.checkSchema();
      } finally {
        await client.close();
      }
    });

    await t.test('checkSchema verifies the collections and the indexes, and creates nothing', async () => {
      const database = server.database();
      const empty = mongo({ uri: server.uri, database });
      stores.push(empty);
      await assert.rejects(empty.checkSchema(), /outbox/, 'an empty database has no schema');
      const client = await server.client();
      try {
        assert.deepEqual(
          (await client.db(database).listCollections().toArray()).map((collection) => collection.name),
          [],
          'checkSchema created nothing',
        );
        await empty.initSchema();
        await empty.checkSchema();
        await client.db(database).collection('outbox').dropIndex('sentAt_ttl');
        await assert.rejects(empty.checkSchema(), /sentAt_ttl/, 'a missing index is refused');
      } finally {
        await client.close();
      }
    });

    await t.test('each TTL is created from its retention, and another instance’s retention is refused', async () => {
      const database = server.database();
      const retentions = {
        outboxRetention: 90_999,
        idempotencyRetention: 999,
        externalCallsRetention: 3_000,
        sagasEndedRetention: 4_000,
        sagasDispatchRetention: 5_000,
        sagasFailedRetention: 6_000,
        deadlinesRetention: 7_000,
      };
      const first = mongo({ uri: server.uri, database, ...retentions });
      stores.push(first);
      await first.initSchema();
      await first.checkSchema();
      const client = await server.client();
      try {
        const ttls = Object.fromEntries(
          Object.entries(await indexes(client.db(database))).flatMap(([collection, listed]) =>
            listed
              .filter((index) => index.ttl !== undefined)
              .map((index) => [`${collection}.${index.name}`, index.ttl]),
          ),
        );
        assert.deepEqual(
          ttls,
          {
            'outbox.sentAt_ttl': 90,
            'processed_events.processedAt_ttl': 0,
            'dead_letters.dead_letters_expire': 0,
            'external_calls.updatedAt_ttl': 3,
            'sagas.endedAt_ttl': 4,
            'saga_dispatch.dispatchedAt_ttl': 5,
            'saga_dispatch.failedAt_ttl': 6,
            'saga_dispatch_leases.until_ttl': 0,
            'deadlines.finishedAt_ttl': 7,
            'saga_failures.lastFailedAt_ttl': 6,
          },
          'whole seconds, rounded down: 90 999 ms is 90 s, 999 ms is 0',
        );

        // An existing index is left as it is: a second store with other retentions changes no TTL.
        const second = mongo({ uri: server.uri, database, outboxRetention: 3_600_000 });
        stores.push(second);
        await assert.rejects(second.checkSchema(), (error) => {
          assert.match(
            error.message,
            /'sentAt_ttl' on 'outbox' has the TTL 90s \(expireAfterSeconds 90\), not 1h \(expireAfterSeconds 3600\)/,
          );
          assert.match(error.message, /SNODRA_OUTBOX_RETENTION_MS/);
          assert.match(error.message, /every instance sharing a database needs the same retentions/);
          return true;
        });
        await assert.rejects(second.initSchema(), 'MongoDB refuses another TTL under the same name');
        const outbox = await client.db(database).collection('outbox').indexes();
        assert.equal(outbox.find((index) => index.name === 'sentAt_ttl').expireAfterSeconds, 90, 'no collMod');
        const failed = mongo({ uri: server.uri, database, ...retentions, sagasFailedRetention: 60_000 });
        stores.push(failed);
        await assert.rejects(failed.checkSchema(), /SNODRA_SAGAS_FAILED_RETENTION_MS/);
      } finally {
        await client.close();
      }
    });
  } finally {
    for (const store of stores) {
      await store.close().catch(() => undefined);
    }
    await server.container.stop();
  }
});

/** One outbox entry of the test. */
let sequence = 0;

function entry(type, options = {}) {
  const seq = sequence;
  sequence += 1;
  return {
    id: randomUUID(),
    type,
    key: Object.hasOwn(options, 'key') ? options.key : `key-${seq}`,
    headers: { correlationId: randomUUID(), userId: '' },
    payload: encoder.encode(JSON.stringify(options.payload ?? { seq, text: 'é' })),
    createdAtMs: Date.now(),
    seq,
    attempts: 0,
  };
}

/** One dead letter of the test, in the layout's shape: a JSON payload unless it is replaced. */
function letter(processor, segment, position, key, parkedAtMs, blockedBy = undefined) {
  return {
    id: `${processor}:snodra.events:${segment}:${position}`,
    processor,
    source: 'snodra.events',
    segment,
    position,
    key,
    eventId: key === undefined ? undefined : `event-${position}`,
    eventType: 'conformance.Happened',
    headers: { type: 'conformance.Happened', id: `event-${position}` },
    payload: encoder.encode('{"x":1}'),
    reason: 'HANDLER_FAILED',
    error: { type: 'RemoteHandler', message: 'boom' },
    blockedBy,
    attempts: 1,
    parkedAtMs,
    lastAttemptAtMs: parkedAtMs,
    expireAtMs: parkedAtMs + 86_400_000,
    replay: false,
  };
}

/** The BSON `$type` of each named projection of the document `id`. */
async function typesOf(collection, id, projections) {
  const project = { _id: 0 };
  for (const [name, expression] of Object.entries(projections)) {
    project[name] = { $type: expression };
  }
  const [row] = await collection.aggregate([{ $match: { _id: id } }, { $project: project }]).toArray();
  return row ?? {};
}

/** A count as a number: a `promoteValues: false` client hands back an `Int32` or a `Long`. */
function seamCountOf(value) {
  if (value && typeof value === 'object' && typeof value.value === 'number') {
    return value.value;
  }
  return Number(value);
}

/** Every collection's indexes, by name, with their keys and TTL. */
async function indexes(db) {
  const of = async (name) => {
    const listed = await db.collection(name).indexes();
    return listed
      .map((index) => {
        const described = { name: index.name, key: Object.entries(index.key) };
        if (index.expireAfterSeconds !== undefined) {
          described.ttl = index.expireAfterSeconds;
        }
        if (index.unique !== undefined) {
          described.unique = index.unique;
        }
        if (index.partialFilterExpression !== undefined) {
          described.partial = index.partialFilterExpression;
        }
        return described;
      })
      .sort((left, right) => left.name.localeCompare(right.name));
  };
  const all = {};
  for (const name of [
    'outbox',
    'processed_events',
    'dead_letters',
    'external_calls',
    'sagas',
    'saga_dispatch',
    'saga_dispatch_leases',
    'deadlines',
    'saga_failures',
  ]) {
    all[name] = await of(name);
  }
  return all;
}

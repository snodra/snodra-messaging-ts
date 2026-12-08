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
  MessageStoreInvalidMessageError,
  MessageStoreUnsupportedError,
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
  assert.deepEqual(mongoConfigFromEnv({}), { uri: '', database: '' }, 'the variables are required, not defaulted');
  assert.deepEqual(
    mongoConfigFromEnv({
      SNODRA_STORE_MONGO_URI: ' mongodb://db:27017/?directConnection=true ',
      SNODRA_STORE_MONGO_DATABASE: ' orders ',
    }),
    { uri: 'mongodb://db:27017/?directConnection=true', database: 'orders' },
    'both are trimmed',
  );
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

test('the later ports are unsupported until their levels', async () => {
  const store = mongo({ uri: 'mongodb://127.0.0.1:1/?directConnection=true', database: 'orders' });
  assert.equal(store.name, 'mongo');
  for (const port of ['deadLetters', 'control', 'external', 'sagas']) {
    assert.throws(
      () => store[port],
      (error) => {
        assert.ok(error instanceof MessageStoreUnsupportedError, `${port}: a refusal, got ${error?.constructor?.name}`);
        assert.equal(error.feature, port);
        return true;
      },
      `${port} is unsupported at level 2`,
    );
  }
  // A claim's lease is refused before any connection: a zero or negative one would let the next relay
  // take the entry at once, which is a double publish.
  for (const leaseMs of [0, -1, Number.NaN]) {
    await assert.rejects(
      store.outbox.claim('relay-a', leaseMs, 10),
      (error) => {
        assert.ok(error instanceof MessageStoreInvalidMessageError, `a refusal, got ${error?.constructor?.name}`);
        assert.match(error.message, /positive lease/);
        return true;
      },
      `a lease of ${leaseMs} is refused`,
    );
  }
  await store.close();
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
          ['_id', 'attempts', 'createdAt', 'failedAt', 'headers', 'key', 'payload', 'sentAt', 'seq', 'type'],
          'exactly the layout’s fields, in camelCase, with no owner nor lease until a claim',
        );
        for (const sqlName of ['created_at', 'sent_at', 'failed_at', 'lease_until', '_class']) {
          assert.equal(sqlName in stored, false, `${sqlName} is never written`);
        }
        assert.equal(stored.key, 'order-7');
        assert.equal(stored.sentAt, null, 'sentAt is null, as the Rust and Go add-ons write it');
        assert.equal(stored.failedAt, null, 'failedAt is null, as the Rust and Go add-ons write it');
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
          sentAt: 'null',
          failedAt: 'null',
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
        assert.equal((await outbox.findOne({ _id: withoutKey.id })).key, null, 'an event without a key is null');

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

    await t.test('the indexes are created once and are idempotent', async () => {
      const database = server.database();
      const store = await open(database);
      const client = await server.client();
      try {
        const db = client.db(database);
        const names = (await db.listCollections().toArray()).map((collection) => collection.name).sort();
        assert.deepEqual(names, ['outbox', 'processed_events'], 'initSchema creates only the two level-2 collections');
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

/** The BSON `$type` of each named projection of the document `id`. */
async function typesOf(collection, id, projections) {
  const project = { _id: 0 };
  for (const [name, expression] of Object.entries(projections)) {
    project[name] = { $type: expression };
  }
  const [row] = await collection.aggregate([{ $match: { _id: id } }, { $project: project }]).toArray();
  return row ?? {};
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
        return described;
      })
      .sort((left, right) => left.name.localeCompare(right.name));
  };
  return { outbox: await of('outbox'), processed_events: await of('processed_events') };
}

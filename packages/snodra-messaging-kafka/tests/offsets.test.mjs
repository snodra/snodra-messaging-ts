import assert from 'node:assert/strict';
import test from 'node:test';
import { EventStoreInvalidError } from 'snodra-messaging';
import { kafka, kafkaConfigFromEnv } from '../dist/index.js';
import {
  committedOffset,
  comparePositions,
  murmur2,
  parsePosition,
  parseSegment,
  partitionFor,
  positionOf,
  segmentOf,
} from '../dist/offsets.js';

// The Kafka wire rules that need no broker: murmur2 and the partition rule, the decimal segments
// and positions, and the configuration. The pinned partitions are the ones the wire rules list
// (https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules).

const PINNED = { 'order-1': 4, 'order-2': 3, 'order-42': 0, 'customer-7': 1, '': 3 };

const bytes = (text) => new TextEncoder().encode(text);

test('murmur2 reproduces the Java client vectors, as the unsigned 32 bits', () => {
  // Kafka's UtilsTest.testMurmur2 returns these as signed ints; murmur2 hands back the same
  // 32 bits unsigned, and the partition rule masks them positive.
  const vectors = [
    ['21', -973932308],
    ['foobar', -790332482],
    ['a-little-bit-long-string', -985981536],
    ['a-little-bit-longer-string', -1486304829],
    ['lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8', -58897971],
  ];
  for (const [text, signed] of vectors) {
    assert.equal(murmur2(bytes(text)), signed >>> 0, text);
    assert.equal(murmur2(bytes(text)) | 0, signed, `${text} as the Java int`);
  }
});

test('a key lands on the partition the wire rules pin, and an empty key is a key', () => {
  for (const [key, partition] of Object.entries(PINNED)) {
    assert.equal(partitionFor(key, 6), partition, key);
  }
  assert.equal(partitionFor('', 1), 0);
  assert.equal(partitionFor(undefined, 6), undefined, 'an event without a key has no placement rule');
  assert.throws(() => partitionFor('x', 0), EventStoreInvalidError);
  assert.throws(() => partitionFor('x', 1.5), EventStoreInvalidError);
});

test('segments and positions are decimal, and positions compare as strings of any length', () => {
  assert.equal(parseSegment('0'), 0);
  assert.equal(parseSegment('007'), 7);
  assert.equal(parseSegment('+7'), 7);
  assert.equal(parsePosition('0'), 0n);
  assert.equal(parsePosition('9223372036854775807'), 9223372036854775807n);
  for (const refused of ['', '-1', '1.0', ' 1', '1 ', 'x', '１２']) {
    assert.throws(() => parseSegment(refused), EventStoreInvalidError, refused);
    assert.throws(() => parsePosition(refused), EventStoreInvalidError, refused);
  }
  assert.throws(() => parseSegment(String(2 ** 31)), EventStoreInvalidError);
  assert.throws(() => parsePosition('9223372036854775808'), EventStoreInvalidError);

  assert.equal(committedOffset('0'), 1n);
  assert.equal(committedOffset('41'), 42n);
  assert.throws(() => committedOffset('9223372036854775807'), EventStoreInvalidError);
  assert.equal(segmentOf(10), '10');
  assert.equal(positionOf(42n), '42');

  assert.ok(comparePositions('9', '10') < 0);
  assert.ok(comparePositions('10', '9') > 0);
  assert.equal(comparePositions('10', '10'), 0);
  assert.ok(comparePositions('9223372036854775807', '9223372036854775806') > 0);
  assert.ok(comparePositions('7', 'x') < 0, 'text after every offset');
  assert.ok(comparePositions('x', 'y') < 0, 'text by its bytes among themselves');
});

test('the configuration defaults, comes from the environment and refuses a bad value', () => {
  assert.deepEqual(kafkaConfigFromEnv({}), { bootstrapServers: 'kafka:19092' });
  assert.deepEqual(kafkaConfigFromEnv({ SNODRA_KAFKA_BOOTSTRAP: ' k1:9092,k2:9092 ' }), {
    bootstrapServers: 'k1:9092,k2:9092',
  });
  assert.deepEqual(kafkaConfigFromEnv({ SNODRA_KAFKA_BOOTSTRAP: '  ' }), { bootstrapServers: 'kafka:19092' });

  const store = kafka({});
  assert.equal(store.name, 'kafka');
  assert.deepEqual([...store.capabilities].sort(), ['lag', 'native-dead-letter', 'replay']);
  assert.equal(store.supports('lag'), true);
  assert.equal(store.supports('native-dead-letter'), true);
  assert.equal(store.supports('browse'), false);
  assert.equal(store.supports('replay'), true);
  assert.equal(store.compare('9', '10'), -1);

  for (const config of [
    { bootstrapServers: ' ' },
    { clientId: ' ' },
    { clientId: 'x'.repeat(256) },
    { requestTimeoutMs: 0 },
    { sessionTimeoutMs: 0 },
    { requestTimeoutMs: 5_000, sessionTimeoutMs: 10_000 },
    { maxPollRecords: 0 },
    { statusRefreshMs: 0 },
    { adminTimeoutMs: 0 },
  ]) {
    assert.throws(() => kafka(config), EventStoreInvalidError, JSON.stringify(config));
  }
});

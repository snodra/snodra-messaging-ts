/**
 * The RabbitMQ Streams routing rules without a broker: murmur3 x86_32 against the vectors the
 * stream clients' hash routing produces, the pinned partitions over six partitions, and the
 * segment and position helpers.
 *
 * <https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules>
 */

import assert from 'node:assert/strict';
import test from 'node:test';
import { EventStoreInvalidError } from 'snodra-messaging';
import {
  committedOffset,
  comparePositions,
  HASH_SEED,
  MAX_OFFSET,
  murmur3,
  parsePosition,
  partitionFor,
  positionOf,
  routingKey,
  SINGLE_SEGMENT,
  segmentOf,
} from '../dist/index.js';

const encoder = new TextEncoder();

/** The pinned vectors: the routing key, its hash and the partition among six. */
const PINNED = [
  ['order-1', 0x3163_ba7a, 0],
  ['order-2', 0x4aa7_bf62, 2],
  ['customer-123', 0x6fab_e837, 5],
  ['order-7', 0x813d_1adb, 3],
  ['', 0xc675_7d56, 4],
];

test('murmur3 is x86_32 with seed 104729, unsigned', () => {
  assert.equal(HASH_SEED, 104_729);
  for (const [key, hash] of PINNED) {
    assert.equal(murmur3(encoder.encode(key)), hash, `the hash of ${JSON.stringify(key)}`);
  }
  // The tail lengths (0 to 3 bytes) all hash, and a long key hashes its rounds.
  assert.equal(murmur3(new Uint8Array([])), 0xc675_7d56, 'the empty key');
  assert.equal(murmur3(encoder.encode('a')), 0x40c5_855a, 'a one-byte key');
  assert.equal(murmur3(encoder.encode('ab')), 0x17c2_38a8, 'a two-byte key');
  assert.equal(murmur3(encoder.encode('abc')), 0xcb3b_e711, 'a three-byte key');
  assert.equal(murmur3(encoder.encode('abcd')), 0xcbf3_4fec, 'a four-byte key');
});

test('a key lands on the partition the stream clients pick', () => {
  for (const [key, , partition] of PINNED) {
    assert.equal(partitionFor(key, 6), partition, `the partition of ${JSON.stringify(key)}`);
  }
  // A signed modulo would put `order-7` on partition 5: its hash has the top bit set.
  const signed = (((0x813d_1adb | 0) % 6) + 6) % 6;
  assert.equal(signed, 5, 'a signed modulo gives another partition');
  assert.notEqual(partitionFor('order-7', 6), signed);
  // The empty key is a key, hashed like any other, not the absence of one.
  assert.equal(partitionFor('', 6), 4);
});

test('partitionFor refuses a source with no partitions', () => {
  assert.throws(() => partitionFor('order-1', 0), EventStoreInvalidError);
  assert.throws(() => partitionFor('order-1', -1), EventStoreInvalidError);
});

test('an unkeyed event routes by its id', () => {
  assert.equal(routingKey('order-42', 'e-1'), 'order-42');
  assert.equal(routingKey(undefined, 'e-1'), 'e-1');
  assert.equal(routingKey('', 'e-1'), '', 'an empty key is a key');
});

test('a segment is the partition suffix, or 0 for a plain stream', () => {
  assert.equal(segmentOf('snodra.events', 'snodra.events-0'), '0');
  assert.equal(segmentOf('snodra.events', 'snodra.events-11'), '11');
  assert.equal(segmentOf('snodra.events', 'snodra.events-eu'), 'eu');
  assert.equal(segmentOf('snodra.events', 'other-3'), 'other-3');
  assert.equal(segmentOf('snodra.events', 'snodra.events-'), 'snodra.events-');
  assert.equal(SINGLE_SEGMENT, '0');
});

test('a position is a decimal offset and the stored one is the next to read', () => {
  assert.equal(parsePosition('0'), 0n);
  assert.equal(parsePosition('18446744073709551615'), MAX_OFFSET);
  for (const bad of ['', '-1', '1.0', ' 1', '0x10', '18446744073709551616', 'one']) {
    assert.throws(() => parsePosition(bad), EventStoreInvalidError, JSON.stringify(bad));
  }
  assert.equal(committedOffset('0'), 1n);
  assert.equal(committedOffset('41'), 42n);
  assert.throws(() => committedOffset(positionOf(MAX_OFFSET)), EventStoreInvalidError);
  assert.equal(positionOf(42n), '42');
});

test('compare orders decimal positions by value of any length, other text after them', () => {
  assert.ok(comparePositions('9', '10') < 0);
  assert.equal(comparePositions('10', '10'), 0);
  assert.ok(comparePositions('10', '9') > 0);
  assert.ok(comparePositions('18446744073709551615', '9') > 0);
  assert.ok(comparePositions('1', 'one') < 0);
  assert.ok(comparePositions('one', '1') > 0);
  assert.ok(comparePositions('a', 'b') < 0);
  assert.equal(comparePositions('', ''), 0);
  assert.ok(comparePositions('', '0') > 0, 'an empty position is not an offset');
});

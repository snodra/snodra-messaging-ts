/**
 * Kafka's segments, positions and key placement, read and written exactly as the wire rules say
 * (https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules).
 *
 * On Kafka a segment is a partition number and a position an offset, both in decimal; a
 * subscription's committed offset is the next one to read. A keyed record is placed as the Java
 * client's default partitioner places it: murmur2 of the key's UTF-8 bytes (seed `0x9747b28c`),
 * masked positive and taken modulo the partitions. One key therefore lands on one partition
 * whatever Snodra library published it, and its events keep their order there. An empty key is a
 * key, hashed like any other; a record without a key has no placement rule.
 */

import { EventStoreInvalidError } from 'snodra-messaging';

/** The largest Kafka partition number (the protocol's int32). */
const MAX_PARTITION = 2n ** 31n - 1n;

/** The largest Kafka offset (the protocol's int64 and every official add-on's position bound). */
const MAX_OFFSET = 2n ** 63n - 1n;

/** A decimal integer with an optional sign and leading zeros, as the Java client parses a partition. */
const DECIMAL = /^[+-]?[0-9]+$/;

/** The largest position any official add-on accepts (2^63-1). */
const MAX_POSITION = 2n ** 63n - 1n;

/** A canonical decimal position: ASCII digits, no sign, no leading zero except `0`, at most 2^63-1. */
function canonicalPosition(text: string): bigint | undefined {
  if (text === '' || !/^(?:0|[1-9][0-9]*)$/.test(text)) {
    return undefined;
  }
  const value = BigInt(text);
  return value <= MAX_POSITION ? value : undefined;
}

function positionError(position: string): EventStoreInvalidError {
  return new EventStoreInvalidError(
    `position ${JSON.stringify(position)} is not an offset (a decimal number from 0 to ${MAX_POSITION}, no leading zero)`,
  );
}

const encoder = new TextEncoder();

/** `text` as a non-negative decimal no larger than `max`, or undefined. */
function decimal(text: string, max: bigint): bigint | undefined {
  if (!DECIMAL.test(text)) {
    return undefined;
  }
  let value: bigint;
  try {
    value = BigInt(text);
  } catch {
    return undefined;
  }
  return value < 0n || value > max ? undefined : value;
}

/**
 * `segment` as a partition number: a decimal int32 that is not negative. The forms Kafka's clients
 * accept are accepted (an optional sign and leading zeros); anything else is
 * `EventStoreInvalidError`.
 */
export function parseSegment(segment: string): number {
  const partition = decimal(segment, MAX_PARTITION);
  if (partition === undefined) {
    throw new EventStoreInvalidError(`segment ${JSON.stringify(segment)} is not a partition`);
  }
  return Number(partition);
}

/**
 * `position` as an offset: a decimal int64 that is not negative; anything else is
 * `EventStoreInvalidError`. BigInt, so an offset beyond a JavaScript number's exact range keeps
 * its value.
 */
export function parsePosition(position: string): bigint {
  const offset = canonicalPosition(position);
  if (offset === undefined) {
    throw positionError(position);
  }
  return offset;
}

/**
 * The offset a group commits for an acknowledgement of `position`: the next one to read. Kafka
 * always stores the next offset, never the acknowledged one; a position with no next offset is
 * `EventStoreInvalidError`.
 */
export function committedOffset(position: string): bigint {
  const offset = parsePosition(position);
  if (offset === MAX_OFFSET) {
    throw new EventStoreInvalidError(`position ${JSON.stringify(position)} has no next offset`);
  }
  return offset + 1n;
}

/** `partition` as a segment name: its decimal number. */
export function segmentOf(partition: number): string {
  return String(partition);
}

/** `offset` as a position: its decimal number. */
export function positionOf(offset: bigint): string {
  return offset.toString();
}

/** The UTF-8 byte order of two strings. */
function compareBytes(left: string, right: string): number {
  const a = encoder.encode(left);
  const b = encoder.encode(right);
  const shared = Math.min(a.length, b.length);
  for (let index = 0; index < shared; index += 1) {
    const x = a[index] as number;
    const y = b[index] as number;
    if (x !== y) {
      return x < y ? -1 : 1;
    }
  }
  return a.length === b.length ? 0 : a.length < b.length ? -1 : 1;
}

/** The order of two canonical offsets by value; a position that is not one is invalid. */
export function comparePositions(a: string, b: string): number {
  const first = parsePosition(a);
  const second = parsePosition(b);
  return first < second ? -1 : first > second ? 1 : 0;
}

/**
 * MurmurHash2 of `data` with the Java client's seed, as the unsigned 32-bit value. Kafka's own
 * `UtilsTest.testMurmur2` lists the same bits as signed Java ints (`"21"` is `-973932308`); the
 * partition rule masks them positive.
 */
export function murmur2(data: Uint8Array): number {
  const seed = 0x9747b28c;
  const m = 0x5bd1e995;
  const r = 24;
  const length = data.length;
  let value = (seed ^ length) >>> 0;
  const rounds = length >>> 2;
  for (let index = 0; index < rounds; index += 1) {
    const at = index * 4;
    let word =
      ((data[at] as number) & 0xff) |
      (((data[at + 1] as number) & 0xff) << 8) |
      (((data[at + 2] as number) & 0xff) << 16) |
      (((data[at + 3] as number) & 0xff) << 24);
    word = Math.imul(word, m) >>> 0;
    word = (word ^ (word >>> r)) >>> 0;
    word = Math.imul(word, m) >>> 0;
    value = Math.imul(value, m) >>> 0;
    value = (value ^ word) >>> 0;
  }
  const extra = length & 3;
  if (extra >= 3) {
    value = (value ^ (((data[(length & ~3) + 2] as number) & 0xff) << 16)) >>> 0;
  }
  if (extra >= 2) {
    value = (value ^ (((data[(length & ~3) + 1] as number) & 0xff) << 8)) >>> 0;
  }
  if (extra >= 1) {
    value = (value ^ ((data[length & ~3] as number) & 0xff)) >>> 0;
    value = Math.imul(value, m) >>> 0;
  }
  value = (value ^ (value >>> 13)) >>> 0;
  value = Math.imul(value, m) >>> 0;
  value = (value ^ (value >>> 15)) >>> 0;
  return value >>> 0;
}

/**
 * The partition `key` lands on over `partitions` partitions, as the Java client's default
 * partitioner places it; undefined for an event without a key (no placement rule). An empty key
 * is a key. A partition count below 1 is `EventStoreInvalidError`.
 */
export function partitionFor(key: string | undefined, partitions: number): number | undefined {
  if (key === undefined) {
    return undefined;
  }
  if (!Number.isInteger(partitions) || partitions < 1) {
    throw new EventStoreInvalidError(`the partition count must be at least 1, was ${partitions}`);
  }
  return ((murmur2(encoder.encode(key)) & 0x7fffffff) % partitions) | 0;
}

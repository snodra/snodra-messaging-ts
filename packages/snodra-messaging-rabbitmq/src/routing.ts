/**
 * The RabbitMQ Streams routing rules: which partition an event goes to, and how a position
 * compares.
 *
 * The stream clients' hash routing is murmur3 x86_32 of the routing key's UTF-8 bytes, seed
 * `104729`, taken **unsigned** and modulo the partitions in the broker's order. A signed modulo
 * lands `order-7` on partition 5 instead of 3, so the unsigned value is the rule every Snodra
 * add-on follows. The routing key is the event's key, or its id when it has none.
 *
 * A segment is the partition stream's suffix after `<source>-` (`snodra.events-3` is `3`), and `0`
 * for a source that is one plain stream (the dead-letter stream). A position is the stream offset
 * in decimal; the stored offset is the next one to read.
 *
 * <https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules>
 */

import { EventStoreInvalidError } from 'snodra-messaging';

/** The murmur3 seed of the stream clients' hash routing. */
export const HASH_SEED = 104_729;

/** The segment of a source that is one plain stream (a dead-letter stream). */
export const SINGLE_SEGMENT = '0';

/** The largest stream offset (the protocol's uint64). */
export const MAX_OFFSET = 2n ** 64n - 1n;

/**
 * Murmur3 x86_32 of `key` with {@link HASH_SEED}, as an unsigned 32-bit integer: the hash the
 * stream clients' hash routing uses to choose a partition.
 */
export function murmur3(key: Uint8Array): number {
  const c1 = 0xcc9e2d51;
  const c2 = 0x1b873593;
  let hash = HASH_SEED >>> 0;
  const length = key.length;
  const rounds = length & ~3;
  for (let index = 0; index < rounds; index += 4) {
    let word =
      (key[index] as number) |
      ((key[index + 1] as number) << 8) |
      ((key[index + 2] as number) << 16) |
      ((key[index + 3] as number) << 24);
    word = Math.imul(word, c1);
    word = (word << 15) | (word >>> 17);
    word = Math.imul(word, c2);
    hash ^= word;
    hash = (hash << 13) | (hash >>> 19);
    hash = (Math.imul(hash, 5) + 0xe6546b64) | 0;
  }
  const tail = length & 3;
  if (tail !== 0) {
    let word = 0;
    if (tail >= 3) {
      word ^= (key[rounds + 2] as number) << 16;
    }
    if (tail >= 2) {
      word ^= (key[rounds + 1] as number) << 8;
    }
    word ^= key[rounds] as number;
    word = Math.imul(word, c1);
    word = (word << 15) | (word >>> 17);
    word = Math.imul(word, c2);
    hash ^= word;
  }
  hash ^= length;
  hash ^= hash >>> 16;
  hash = Math.imul(hash, 0x85ebca6b);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0xc2b2ae35);
  hash ^= hash >>> 16;
  return hash >>> 0;
}

/** The key an event routes by: its own, or its id when it has none. */
export function routingKey(key: string | undefined, id: string): string {
  return key ?? id;
}

/**
 * The index of `key`'s partition among `partitions` (in the broker's order), or
 * `EventStoreInvalidError` when the source has none.
 */
export function partitionFor(key: string, partitions: number): number {
  if (!Number.isInteger(partitions) || partitions < 1) {
    throw new EventStoreInvalidError('the source has no partitions');
  }
  return murmur3(new TextEncoder().encode(key)) % partitions;
}

/**
 * The segment of partition stream `stream` of `source`: its suffix after `<source>-`, else the
 * stream's whole name.
 */
export function segmentOf(source: string, stream: string): string {
  const prefix = `${source}-`;
  if (stream.startsWith(prefix)) {
    const suffix = stream.slice(prefix.length);
    if (suffix !== '') {
      return suffix;
    }
  }
  return stream;
}

/** `position` as a stream offset: a decimal uint64, anything else refused as invalid. */
export function parsePosition(position: string): bigint {
  const offset = offsetOrUndefined(position);
  if (offset === undefined) {
    throw new EventStoreInvalidError(`position ${JSON.stringify(position)} is not an offset`);
  }
  return offset;
}

/** The offset stored for an acknowledgement of `position`: the next one to read. */
export function committedOffset(position: string): bigint {
  const offset = parsePosition(position);
  if (offset >= MAX_OFFSET) {
    throw new EventStoreInvalidError(`position ${JSON.stringify(position)} has no next offset`);
  }
  return offset + 1n;
}

/** `offset` as a position: its decimal number. */
export function positionOf(offset: bigint): string {
  return offset.toString();
}

/**
 * The order of two positions: decimal offsets by value of any length, text that is not an offset
 * after every offset (and by its UTF-8 bytes among themselves). The order is total, as
 * `EventStore.compare` needs.
 */
export function comparePositions(a: string, b: string): number {
  const first = offsetOrUndefined(a);
  const second = offsetOrUndefined(b);
  if (first !== undefined && second !== undefined) {
    return first === second ? 0 : first < second ? -1 : 1;
  }
  if (first !== undefined) {
    return -1;
  }
  if (second !== undefined) {
    return 1;
  }
  return compareBytes(new TextEncoder().encode(a), new TextEncoder().encode(b));
}

/** `position` as an offset, or undefined when it is not one. */
function offsetOrUndefined(position: string): bigint | undefined {
  if (position === '' || !/^[0-9]+$/.test(position)) {
    return undefined;
  }
  const offset = BigInt(position);
  return offset <= MAX_OFFSET ? offset : undefined;
}

/** The UTF-8 byte order of two byte strings. */
function compareBytes(a: Uint8Array, b: Uint8Array): number {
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

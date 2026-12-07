/**
 * The hub a keyed request goes to: the rendezvous score of a hub id and a routing key, and the
 * ranking of hubs by it. Every official library uses exactly this function, so a key goes through
 * the same hub whatever language sends it (`protocol.md`, "Several hubs", L1-HUB-ROUTING).
 *
 * `score(hubId, key) = fmix64(fnv1a64(utf8(hubId) ++ [0x00] ++ utf8(key)))`, with the one zero byte
 * keeping `("ab", "c")` and `("a", "bc")` apart. The winner is the highest score as an unsigned
 * 64-bit number; equal scores go to the smaller hub id, compared as bytes (hub ids are ASCII). The
 * shared test vectors are `("", "") -> 0xb9034ad37056f5fb`, `("hub-1", "order-42") ->
 * 0x5c855509f5ad7c8d` and `("hub-2", "order-42") -> 0xd109ca177e04ae14`.
 */

const MASK64 = (1n << 64n) - 1n;
const FNV_BASIS = 0xcbf29ce484222325n;
const FNV_PRIME = 0x100000001b3n;
const FMIX_MUL_1 = 0xff51afd7ed558ccdn;
const FMIX_MUL_2 = 0xc4ceb9fe1a85ec53n;

const encoder = new TextEncoder();

function fnv1a64(hubId: string, key: string): bigint {
  let hash = FNV_BASIS;
  for (const byte of encoder.encode(hubId)) {
    hash = ((hash ^ BigInt(byte)) * FNV_PRIME) & MASK64;
  }
  hash = (hash * FNV_PRIME) & MASK64; // the zero separator: h ^ 0 is h
  for (const byte of encoder.encode(key)) {
    hash = ((hash ^ BigInt(byte)) * FNV_PRIME) & MASK64;
  }
  return hash;
}

/** MurmurHash3's 64-bit finalizer: every input bit affects every output bit. */
function fmix64(value: bigint): bigint {
  let hash = value;
  hash ^= hash >> 33n;
  hash = (hash * FMIX_MUL_1) & MASK64;
  hash ^= hash >> 33n;
  hash = (hash * FMIX_MUL_2) & MASK64;
  hash ^= hash >> 33n;
  return hash;
}

/** The rendezvous score of `(hubId, key)` as an unsigned 64-bit number. */
export function score(hubId: string, key: string): bigint {
  return fmix64(fnv1a64(hubId, key));
}

/** Lexicographic byte order of two UTF-8 strings (the protocol compares hub ids as bytes). */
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

/**
 * Hub ids from the preferred to the least preferred for `key`: descending score, equal scores by
 * the smaller id compared as bytes (the protocol's rule; hub ids are ASCII, but the comparison is
 * byte-wise so a non-ASCII id cannot disagree with the references).
 */
export function rank(hubIds: readonly string[], key: string): string[] {
  return [...hubIds].sort((left, right) => {
    const leftScore = score(left, key);
    const rightScore = score(right, key);
    if (leftScore !== rightScore) {
      return leftScore > rightScore ? -1 : 1;
    }
    return compareBytes(left, right);
  });
}

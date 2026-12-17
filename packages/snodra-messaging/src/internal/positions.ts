/**
 * Canonical decimal positions every official event-store add-on reads: ASCII digits with no sign
 * and no leading zero (`0` itself excepted), at most 2^63−1 (`library-authors/event-store-add-ons.md`,
 * Segments and positions).
 */

/** The largest position any official add-on accepts (2^63−1). */
export const MAX_POSITION = 9223372036854775807n;

/** `text` as a canonical decimal position from 0 to 2^63−1, else undefined. */
export function parseDecimalPosition(text: string): bigint | undefined {
  if (text === '' || !/^(?:0|[1-9][0-9]*)$/.test(text)) {
    return undefined;
  }
  const value = BigInt(text);
  return value <= MAX_POSITION ? value : undefined;
}

/** The shared refusal text for a position that is not a canonical offset. */
export function notAnOffset(position: string): string {
  return `position ${JSON.stringify(position)} is not an offset (a decimal number from 0 to ${MAX_POSITION}, no leading zero)`;
}

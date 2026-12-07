/**
 * The outbox payload contract every store shares: a payload is JSON, a JSON object at most
 * `MAX_PAYLOAD_DEPTH` deep as MySQL's `JSON_DEPTH` counts it, with no lone surrogate escape, no
 * number a double cannot hold and every integer within ±(2^53 - 1), the range a JavaScript number
 * holds exactly.
 *
 * The check reads the payload on its own, before a store is handed the bytes, so a store never
 * holds what another store would refuse. The integers are read from the text itself: a JSON parser
 * rounds one outside the range, and a store would then keep it changed.
 */

import { MessageStoreInvalidMessageError } from '../store.js';
// The safe-integer bound is the one `internal/payload.ts` states, imported rather than restated so the
// two cannot drift. The classification deliberately differs: an integer-valued exponent form such as
// `9007199254740993e0` is a double to an outbox payload and is accepted (an outbox keeps what the other
// libraries' publishers accept), while `payload.ts` reads it as an integer field and refuses it (SG-2).
import { MAX_SAFE_INTEGER_DECIMAL } from './payload.js';

/**
 * The deepest outbox payload, as MySQL's `JSON_DEPTH` counts it: a scalar or an empty object or
 * array is 1, a non-empty one 1 + its deepest member (`{}` 1, `{"a":1}` 2, `{"a":[1]}` 3). MySQL
 * keeps no document nesting more than 100 objects and arrays, so the shared bound is depth 100
 * (one under MySQL's own limit for a document ending in a scalar).
 */
export const MAX_PAYLOAD_DEPTH = 100;

/** The most characters of a refused number an error message quotes. */
const MAX_SHOWN_NUMBER = 64;

const decoder = new TextDecoder('utf-8', { fatal: true });

/**
 * Refuses the payload of an outbox entry no store may hold, with
 * `MessageStoreInvalidMessageError` naming the event type: bytes that are not UTF-8, a leading
 * byte order mark, text that is not JSON, a value that is not a JSON object, an integer outside
 * ±(2^53 - 1) (SG-1), a number no double holds, a lone surrogate escape in a value or a name, or a
 * document deeper than `MAX_PAYLOAD_DEPTH`.
 */
export function checkOutboxPayload(type: string, payload: Uint8Array): void {
  // The decoder drops a leading byte order mark, so the bytes are checked for it.
  if (payload.length >= 3 && payload[0] === 0xef && payload[1] === 0xbb && payload[2] === 0xbf) {
    throw refuse(type, 'starts with a byte order mark, so it cannot be an outbox entry');
  }
  const text = decode(type, payload);
  const value = parse(type, text);
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw refuse(type, `is ${kindName(value)}, not a JSON object, so it cannot be an outbox entry`);
  }
  checkNumbers(type, text);
  checkSurrogates(type, value);
  const depth = jsonDepth(value);
  if (depth > MAX_PAYLOAD_DEPTH) {
    throw refuse(
      type,
      `is ${depth} deep (JSON depth), deeper than the ${MAX_PAYLOAD_DEPTH} every store keeps, so it cannot be an outbox entry`,
    );
  }
}

/** The refusal, prefixed with the event type it is about. */
function refuse(type: string, why: string): MessageStoreInvalidMessageError {
  return new MessageStoreInvalidMessageError(`the payload of event '${type}' ${why}`);
}

/** `payload` as text, or a refusal when it is not UTF-8. */
function decode(type: string, payload: Uint8Array): string {
  try {
    return decoder.decode(payload);
  } catch (error) {
    throw refuse(type, `is not UTF-8, so it cannot be an outbox entry: ${messageOf(error)}`);
  }
}

/** `text` as a JSON value, or a refusal when it is not JSON. */
function parse(type: string, text: string): unknown {
  try {
    return JSON.parse(text) as unknown;
  } catch (error) {
    throw refuse(type, `is not JSON, so it cannot be an outbox entry: ${messageOf(error)}`);
  }
}

/** A value's JSON kind, for a refusal. */
function kindName(value: unknown): string {
  if (value === null) return 'null';
  if (Array.isArray(value)) return 'an array';
  switch (typeof value) {
    case 'string':
      return 'a string';
    case 'number':
      return 'a number';
    case 'boolean':
      return 'a boolean';
    default:
      return 'not a JSON object';
  }
}

/** `error`'s message, for a refusal. */
function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/**
 * Every number token of the JSON `text`, outside its strings: an integer (a number written without
 * `.`, `e` or `E`) must fit ±(2^53 - 1), and any other number must be one a double holds. `text`
 * is valid JSON, so a `-` or a digit outside a string always begins a number.
 */
function checkNumbers(type: string, text: string): void {
  let index = 0;
  let inString = false;
  while (index < text.length) {
    const character = text[index] as string;
    if (inString) {
      if (character === '\\') {
        index += 2;
        continue;
      }
      if (character === '"') {
        inString = false;
      }
      index += 1;
      continue;
    }
    if (character === '"') {
      inString = true;
      index += 1;
      continue;
    }
    if (character === '-' || (character >= '0' && character <= '9')) {
      const start = index;
      while (index < text.length && isNumberCharacter(text[index] as string)) {
        index += 1;
      }
      checkNumber(type, text.slice(start, index));
      continue;
    }
    index += 1;
  }
}

/** Whether `character` is one a JSON number token is written with. */
function isNumberCharacter(character: string): boolean {
  return (
    character === '-' ||
    character === '+' ||
    character === '.' ||
    character === 'e' ||
    character === 'E' ||
    (character >= '0' && character <= '9')
  );
}

/** Refuses an integer outside ±(2^53 - 1) and a number no double holds. */
function checkNumber(type: string, token: string): void {
  if (!/[.eE]/.test(token)) {
    if (!fitsSafeInteger(token)) {
      // TODO(spec-gap): SG-1: the released libraries refuse only outside a signed 64-bit range.
      throw refuse(
        type,
        `holds the integer ${shown(token)}, outside -(2^53 - 1) .. 2^53 - 1, so it cannot be an outbox entry`,
      );
    }
    return;
  }
  if (!Number.isFinite(Number(token))) {
    throw refuse(type, `holds the number ${shown(token)}, which no double holds, so it cannot be an outbox entry`);
  }
}

/** Whether the integer `token` (digits with an optional sign) is within ±(2^53 - 1). */
function fitsSafeInteger(token: string): boolean {
  const digits = token.startsWith('-') ? token.slice(1) : token;
  const significant = digits.replace(/^0+/, '') || '0';
  if (significant.length !== MAX_SAFE_INTEGER_DECIMAL.length) {
    return significant.length < MAX_SAFE_INTEGER_DECIMAL.length;
  }
  return significant <= MAX_SAFE_INTEGER_DECIMAL;
}

/** `token` for a message, cut so a bad payload cannot make the message long. */
function shown(token: string): string {
  return token.length > MAX_SHOWN_NUMBER ? `${token.slice(0, MAX_SHOWN_NUMBER)}…` : token;
}

/**
 * Refuses a lone surrogate escape in a value or a name: a JSON parser reads the escaped one, and a
 * database cannot keep it. A high surrogate followed by its low one is one character and is fine.
 */
function checkSurrogates(type: string, value: unknown): void {
  const pending: unknown[] = [value];
  while (pending.length > 0) {
    const item = pending.pop();
    if (typeof item === 'string') {
      if (hasLoneSurrogate(item)) {
        throw refuse(type, 'holds a lone surrogate escape, so it cannot be an outbox entry');
      }
    } else if (Array.isArray(item)) {
      for (const child of item) {
        pending.push(child);
      }
    } else if (item !== null && typeof item === 'object') {
      for (const [key, child] of Object.entries(item)) {
        if (hasLoneSurrogate(key)) {
          throw refuse(type, 'holds a lone surrogate escape, so it cannot be an outbox entry');
        }
        pending.push(child);
      }
    }
  }
}

/** Whether `text` holds a surrogate code unit that is not part of a pair. */
function hasLoneSurrogate(text: string): boolean {
  for (let index = 0; index < text.length; index += 1) {
    const unit = text.charCodeAt(index);
    if (unit >= 0xd800 && unit <= 0xdbff) {
      const next = text.charCodeAt(index + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        index += 1;
        continue;
      }
      return true;
    }
    if (unit >= 0xdc00 && unit <= 0xdfff) {
      return true;
    }
  }
  return false;
}

/** MySQL's `JSON_DEPTH` of `value`, iteratively: an empty object or array is 1, a non-empty one 1 + its deepest member. */
function jsonDepth(value: unknown): number {
  let deepest = 1;
  const pending: Array<readonly [unknown, number]> = [[value, 1]];
  while (pending.length > 0) {
    const [item, depth] = pending.pop() as readonly [unknown, number];
    if (depth > deepest) {
      deepest = depth;
    }
    if (Array.isArray(item)) {
      for (const child of item) {
        pending.push([child, depth + 1]);
      }
    } else if (item !== null && typeof item === 'object') {
      for (const child of Object.values(item)) {
        pending.push([child, depth + 1]);
      }
    }
  }
  return deepest;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });
// TODO(spec-gap): SG-1: a JSON integer a JavaScript number cannot hold is refused, never rounded.
/** The largest integer a JavaScript number holds exactly, as decimal text; the outbox check shares it. */
export const MAX_SAFE_INTEGER_DECIMAL = '9007199254740991';

/** The signed 64-bit integer bounds a `t.int64()` field holds exactly. */
export const MIN_INT64 = -9223372036854775808n;
export const MAX_INT64 = 9223372036854775807n;
// TODO(spec-gap): SG-2: integer-valued number forms are accepted; fractional and string forms are refused.
const JSON_NUMBER = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?)(\d+))?$/;
const MAX_PRINTED_TOKEN = 32;

type JsonReviverContext = { source?: string };
type JsonReviver = (this: object, key: string, value: unknown, context?: JsonReviverContext) => unknown;

type IntegerField = readonly string[];

function describe(value: unknown): string {
  const printed = typeof value === 'string' ? JSON.stringify(value) : String(value);
  return printed.length > MAX_PRINTED_TOKEN ? `${printed.slice(0, MAX_PRINTED_TOKEN)}…` : printed;
}

function decimalGreaterThan(digits: string, bound: number): boolean {
  const text = String(bound);
  return digits.length > text.length || (digits.length === text.length && digits > text);
}

// TODO(spec-gap): SG-1: every undefined result below is a safe-range refusal, never a rounded value.
// TODO(spec-gap): SG-2: a fractional, string or otherwise non-integer token is refused here.
export function integerFromToken(token: string): number | undefined {
  const match = JSON_NUMBER.exec(token);
  if (match === null) return undefined;
  const [, sign = '', whole = '', fraction = '', exponentSign = '', exponentDigits = ''] = match;

  const digits = whole + fraction;
  if (!/[1-9]/.test(digits)) return 0;

  const normalizedExponent = exponentDigits.replace(/^0+/, '');
  let exponent = 0;
  if (normalizedExponent !== '') {
    const bound = exponentSign === '-' ? digits.length : fraction.length + 15;
    if (decimalGreaterThan(normalizedExponent, bound)) return undefined;
    exponent = Number(`${exponentSign}${normalizedExponent}`);
  }

  let scale = exponent - fraction.length;
  let end = digits.length;
  while (scale < 0 && digits[end - 1] === '0') {
    end -= 1;
    scale += 1;
  }
  if (scale < 0) return undefined;

  const firstSignificant = digits.search(/[1-9]/);
  const significant = digits.slice(firstSignificant, end);
  const decimalLength = significant.length + scale;
  if (decimalLength > MAX_SAFE_INTEGER_DECIMAL.length) return undefined;
  if (decimalLength === MAX_SAFE_INTEGER_DECIMAL.length && significant + '0'.repeat(scale) > MAX_SAFE_INTEGER_DECIMAL)
    return undefined;

  const value = Number(`${sign}${significant}e${scale}`);
  return Object.is(value, -0) ? 0 : value;
}

/** A JSON number token as an exact signed 64-bit `bigint`, or undefined when it is not one. */
export function int64FromToken(token: string): bigint | undefined {
  const match = JSON_NUMBER.exec(token);
  if (match === null) return undefined;
  const [, sign = '', whole = '', fraction = '', exponentSign = '', exponentDigits = ''] = match;
  const digits = whole + fraction;
  if (!/[1-9]/.test(digits)) return 0n;

  const normalizedExponent = exponentDigits.replace(/^0+/, '');
  let exponent = 0;
  if (normalizedExponent !== '') {
    const bound = exponentSign === '-' ? digits.length : fraction.length + 20;
    if (decimalGreaterThan(normalizedExponent, bound)) return undefined;
    exponent = Number(`${exponentSign}${normalizedExponent}`);
  }

  let scale = exponent - fraction.length;
  let end = digits.length;
  while (scale < 0 && digits[end - 1] === '0') {
    end -= 1;
    scale += 1;
  }
  if (scale < 0) return undefined;

  const firstSignificant = digits.search(/[1-9]/);
  const significant = digits.slice(firstSignificant, end);
  if (significant.length + scale > 19) return undefined;
  const magnitude = BigInt(significant + '0'.repeat(scale));
  const value = sign === '-' ? -magnitude : magnitude;
  if (value < MIN_INT64 || value > MAX_INT64) return undefined;
  return value;
}

function assertObject(value: unknown, operation: 'encode' | 'decode'): asserts value is Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError(`cannot ${operation} a payload that is not a JSON object`);
  }
}

function assertPlainObject(value: unknown): asserts value is Record<string, unknown> {
  assertObject(value, 'encode');
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) {
    throw new TypeError('cannot encode a payload that is not a plain JSON object');
  }
}

export function encodeObjectPayload(
  payload: Record<string, unknown>,
  integerFields: IntegerField,
  int64Fields: IntegerField = [],
): Uint8Array {
  assertPlainObject(payload);
  for (const field of integerFields) {
    if (!Object.hasOwn(payload, field) || !Object.propertyIsEnumerable.call(payload, field)) {
      throw new TypeError(`integer field ${JSON.stringify(field)} is missing or not enumerable`);
    }
    const value = payload[field];
    if (typeof value !== 'number' || !Number.isSafeInteger(value)) {
      throw new TypeError(`integer field ${JSON.stringify(field)} is not a safe integer: ${describe(value)}`);
    }
  }
  for (const field of int64Fields) {
    if (!Object.hasOwn(payload, field) || !Object.propertyIsEnumerable.call(payload, field)) {
      throw new TypeError(`64-bit integer field ${JSON.stringify(field)} is missing or not enumerable`);
    }
    const value = payload[field];
    if (typeof value !== 'bigint' || value < MIN_INT64 || value > MAX_INT64) {
      throw new TypeError(
        `64-bit integer field ${JSON.stringify(field)} is not a signed 64-bit integer: ${describe(value)}`,
      );
    }
  }

  const text = JSON.stringify(payload, (_key, value: unknown) =>
    typeof value === 'bigint' ? rawJson(value.toString()) : value,
  );
  if (typeof text !== 'string') {
    throw new TypeError('cannot encode a payload whose JSON form is not an object');
  }
  const bytes = encoder.encode(text);
  // JSON.stringify can consult toJSON or re-read an accessor. Validate the bytes it actually produced.
  decodeObjectPayload(bytes, integerFields, int64Fields);
  return bytes;
}

/** `JSON.rawJSON`, for an exact integer token JSON.stringify writes verbatim. */
function rawJson(text: string): unknown {
  return (JSON as unknown as { rawJSON(value: string): unknown }).rawJSON(text);
}

// JSON.parse rounds a number before a reviver sees it. The reviver context exposes the source token,
// which is the only exact representation of a declared integer field.
const parseJson = JSON.parse as (text: string, reviver: JsonReviver) => unknown;

interface ParsedObject {
  readonly payload: Record<string, unknown>;
  readonly sources: Map<string, string> | undefined;
}

function parseObjectPayload(bytes: Uint8Array): ParsedObject {
  const sources = new WeakMap<object, Map<string, string>>();
  const payload = parseJson(decoder.decode(bytes), function (key, value, context) {
    if (context?.source !== undefined) {
      let fields = sources.get(this);
      if (fields === undefined) {
        fields = new Map();
        sources.set(this, fields);
      }
      fields.set(key, context.source);
    }
    return value;
  });
  assertObject(payload, 'decode');
  return { payload, sources: sources.get(payload) };
}

function readIntegers(
  payload: Record<string, unknown>,
  sources: Map<string, string> | undefined,
  integerFields: IntegerField,
  int64Fields: IntegerField,
  deferMissingAndNullToShape: boolean,
): void {
  for (const field of integerFields) {
    if (!Object.hasOwn(payload, field)) {
      if (deferMissingAndNullToShape) {
        continue;
      }
      throw new TypeError(`integer field ${JSON.stringify(field)} is missing`);
    }
    const token = sources?.get(field);
    if (deferMissingAndNullToShape && token === 'null') continue;
    const integer = token === undefined ? undefined : integerFromToken(token);
    if (integer === undefined) {
      throw new TypeError(
        `integer field ${JSON.stringify(field)} is not a safe integer: ${describe(token ?? payload[field])}`,
      );
    }
    payload[field] = integer;
  }
  for (const field of int64Fields) {
    if (!Object.hasOwn(payload, field)) {
      if (deferMissingAndNullToShape) {
        continue;
      }
      throw new TypeError(`64-bit integer field ${JSON.stringify(field)} is missing`);
    }
    const token = sources?.get(field);
    if (deferMissingAndNullToShape && token === 'null') continue;
    const integer = token === undefined ? undefined : int64FromToken(token);
    if (integer === undefined) {
      throw new TypeError(
        `64-bit integer field ${JSON.stringify(field)} is not a signed 64-bit integer: ${describe(token ?? payload[field])}`,
      );
    }
    payload[field] = integer;
  }
}

export function decodeObjectPayload(
  bytes: Uint8Array,
  integerFields: IntegerField,
  int64Fields: IntegerField = [],
): Record<string, unknown> {
  const { payload, sources } = parseObjectPayload(bytes);
  readIntegers(payload, sources, integerFields, int64Fields, false);
  return payload;
}

/**
 * Reads a payload object, checking the exact token of every named integer field except absent
 * fields and explicit nulls. The shape validator decides which are optional or nullable.
 */
export function decodeObjectPayloadOptional(
  bytes: Uint8Array,
  integerFields: IntegerField,
  int64Fields: IntegerField = [],
): Record<string, unknown> {
  const { payload, sources } = parseObjectPayload(bytes);
  readIntegers(payload, sources, integerFields, int64Fields, true);
  return payload;
}

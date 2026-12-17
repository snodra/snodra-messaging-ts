import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { InvalidRequestError } from './internal/errors.js';
import {
  decodeObjectPayloadOptional,
  encodeObjectPayload,
  int64FromToken,
  integerFromToken,
  MAX_INT64,
  MIN_INT64,
} from './internal/payload.js';
import { setOwn } from './internal/record.js';
import { canonicalJson, checkSchemaDocument, generateSchema, type Json } from './schema.js';
import type { t } from './shape.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const BASE64 = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

type WireValue = null | boolean | number | string | bigint | WireValue[] | { readonly [key: string]: WireValue };

/** A JSON number kept as its exact source token, so an int64 field does not round through a double. */
class NumberToken {
  constructor(readonly source: string) {}
}

/** What `message()` takes: the wire name, an optional version, the shape and an optional override. */
export interface MessageOptions<Shape extends t.Shape> {
  /** A positive integer, 1 by default. A changed schema needs a new version. */
  readonly version?: number;
  /** The field table the payload must match and the schema is generated from. */
  readonly shape: Shape;
  /** A checked-in schema, sent byte for byte instead of the generated one. */
  readonly schema?: string | Uint8Array | URL;
  /**
   * A checked-in document for the response of a handler of this type, when the response is not a
   * message type of its own: a reply without content, or the initial and update pair of a
   * subscription query. It is titled `<type>.Response` and sent byte for byte, like `schema`; a
   * reply type that carries its own override, or a subscription whose initial or update type
   * does, cannot also give this one (`library-authors/contracts.md`).
   */
  readonly responseSchema?: string | Uint8Array | URL;
}

/**
 * What a message definition carries, without its call signature. A generic parameter constrained
 * to this interface is inferred without walking the callable's shape, which keeps a handler's
 * payload type from exploding the compiler's instantiation depth.
 */
export interface MessageDefinitionLike {
  /** The wire name, as `Register.contracts` carries it. */
  readonly type: string;
  /** The positive integer version, 1 by default. */
  readonly version: number;
  /** The field table. */
  readonly shape: t.Shape;
  /** The schema document: generated canonical text, or the override exactly as written. */
  readonly schema: string;
  /** The schema document as the UTF-8 bytes that are sent: generated, or the override unchanged. */
  readonly schemaBytes: Uint8Array;
  /** True when `schema` is a checked-in override. */
  readonly schemaOverride: boolean;
  /** The response document of a handler of this type, when it gave one; absent otherwise. */
  readonly responseSchema: string | undefined;
  /** The response document's bytes as they are sent, when it gave one; absent otherwise. */
  readonly responseSchemaBytes: Uint8Array | undefined;
  /** True when `responseSchema` is a checked-in override. */
  readonly responseSchemaOverride: boolean;
}

/**
 * A message type: callable to build and validate a value, and carrying the wire name, the
 * version, the shape and the JSON Schema.
 */
export interface MessageDefinition<Shape extends t.Shape = t.Shape> extends MessageDefinitionLike {
  /** Builds the value, refusing one that does not match the shape with `INVALID_REQUEST`. */
  (value: t.InferShape<Shape>): t.InferShape<Shape>;
  /** The field table. */
  readonly shape: Shape;
}

// The values built by a definition, so a send can find the request's wire type and shape. A
// WeakMap keeps the value itself unchanged; a value the caller built by hand has no entry.
const definitionsByValue = new WeakMap<object, object>();

/**
 * Declares one message type: its wire name, its version, its shape and, optionally, a checked-in
 * schema. Calling the definition builds a value and refuses one that does not match the shape.
 *
 * The JSON Schema is generated from the shape by the published rules unless `schema` is given;
 * an override is kept byte for byte and is the way to describe a type the generator refuses.
 */
export function message<Shape extends t.Shape>(name: string, options: MessageOptions<Shape>): MessageDefinition<Shape> {
  if (typeof name !== 'string' || name === '') {
    throw new TypeError('message needs a non-empty type name');
  }
  const version = options.version ?? 1;
  if (!Number.isInteger(version) || version < 1 || version > 0xffffffff) {
    throw new RangeError(
      `message ${JSON.stringify(name)} has version ${String(version)}: a version is a positive 32-bit integer`,
    );
  }
  const shape = options.shape;
  if (shape === null || typeof shape !== 'object' || typeof (shape as { kind?: unknown }).kind !== 'string') {
    throw new TypeError(`message ${JSON.stringify(name)} needs a shape`);
  }

  const schemaOverride = options.schema !== undefined;
  let schema: string;
  let schemaBytes: Uint8Array;
  if (options.schema !== undefined) {
    schemaBytes = readOverride(name, options.schema);
    schema = checkedDocument(name, schemaBytes, 'The JSON Schema');
  } else {
    schema = generateSchema(shape, name);
    schemaBytes = encoder.encode(schema);
  }
  const responseSchemaOverride = options.responseSchema !== undefined;
  let responseSchema: string | undefined;
  let responseSchemaBytes: Uint8Array | undefined;
  if (options.responseSchema !== undefined) {
    responseSchemaBytes = readOverride(name, options.responseSchema);
    responseSchema = checkedDocument(name, responseSchemaBytes, 'The response JSON Schema');
  }

  let definition: MessageDefinition<Shape>;
  definition = ((value: unknown) => {
    const built = build(shape, value).value;
    if (built !== null && (typeof built === 'object' || typeof built === 'function')) {
      definitionsByValue.set(built, definition);
    }
    return built as t.InferShape<Shape>;
  }) as MessageDefinition<Shape>;
  Object.defineProperties(definition, {
    type: { value: name, enumerable: true },
    version: { value: version, enumerable: true },
    shape: { value: shape, enumerable: true },
    schema: { value: schema, enumerable: true },
    schemaBytes: { value: schemaBytes, enumerable: true },
    schemaOverride: { value: schemaOverride, enumerable: true },
    responseSchema: { value: responseSchema, enumerable: true },
    responseSchemaBytes: { value: responseSchemaBytes, enumerable: true },
    responseSchemaOverride: { value: responseSchemaOverride, enumerable: true },
  });
  return definition;
}

/** The text of a checked-in document, refusing a byte order mark, bad UTF-8 or a bad document. */
function checkedDocument(name: string, bytes: Uint8Array, role: string): string {
  if (bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf) {
    throw new TypeError(
      `${role} of ${JSON.stringify(name)} starts with a byte order mark; save it as UTF-8 without one`,
    );
  }
  let text: string;
  try {
    text = decoder.decode(bytes);
  } catch {
    throw new TypeError(`${role} of ${JSON.stringify(name)} is not valid UTF-8`);
  }
  checkSchemaDocument(name, bytes, text);
  return text;
}

/**
 * The UTF-8 bytes a send writes for `value`: the shape is validated first, so an unsafe integer,
 * a fractional integer, a bigint or a value outside the shape is refused before any bytes exist.
 * The internal payload codec writes the object form, so the integer rule is the codec's own.
 */
export function encodeMessageValue(definition: MessageDefinition, value: unknown): Uint8Array {
  return encodeShapeValue(definition.shape, value);
}

/** The message codec also writes stored saga state, which has a shape but no wire contract. */
export function encodeShapeValue(shape: t.Shape, value: unknown): Uint8Array {
  return build(shape, value).bytes;
}

/** The definition that built `value`, when it is an object a definition returned. */
export function definitionOfValue(value: unknown): MessageDefinition | undefined {
  if (value === null || (typeof value !== 'object' && typeof value !== 'function')) {
    return undefined;
  }
  return definitionsByValue.get(value as object) as MessageDefinition | undefined;
}

/**
 * Reads the UTF-8 payload bytes a request or a reply carries and returns the value in its native
 * form, validating it against the definition's shape. A payload that is not valid UTF-8, is not
 * JSON, or does not match the shape is refused with `INVALID_REQUEST`.
 */
export function decodeMessageValue(definition: MessageDefinitionLike, bytes: Uint8Array): unknown {
  return decodeShapeValue(definition.shape, bytes);
}

export function decodeShapeValue(shape: t.Shape, bytes: Uint8Array): unknown {
  const base = unwrap(shape);
  let wire: unknown;
  try {
    const hasInt64 = containsInt64(shape);
    wire = hasInt64
      ? decodeJsonWithNumberTokens(bytes)
      : base.kind === 'object'
        ? decodeObjectPayloadOptional(bytes, topLevelIntegerNames(shape))
        : decodeJsonValue(bytes);
  } catch (error) {
    if (error instanceof InvalidRequestError) {
      throw error;
    }
    throw new InvalidRequestError(error instanceof Error ? error.message : String(error));
  }
  const native = fromWire(shape, wire, '');
  const normalized = validateShape(shape, native, '');
  if (normalized === undefined) {
    throw new InvalidRequestError('the payload is undefined');
  }
  return normalized;
}

function topLevelIntegerNames(shape: t.Shape): string[] {
  const base = unwrap(shape);
  if (base.kind !== 'object') {
    return [];
  }
  const names: string[] = [];
  for (const [name, field] of Object.entries(base.fields)) {
    if (unwrap(field).kind === 'integer') {
      names.push(name);
    }
  }
  return names;
}

function decodeJsonValue(bytes: Uint8Array): unknown {
  let text: string;
  try {
    text = decoder.decode(bytes);
  } catch {
    throw new InvalidRequestError('the payload is not valid UTF-8');
  }
  try {
    return JSON.parse(text);
  } catch (error) {
    throw new InvalidRequestError(`the payload is not valid JSON: ${(error as Error).message}`);
  }
}

/** True when any field of `shape` is a `t.int64()`. */
function containsInt64(shape: t.Shape, seen: Set<t.Shape> = new Set()): boolean {
  if (seen.has(shape)) return false;
  seen.add(shape);
  switch (shape.kind) {
    case 'int64':
      return true;
    case 'optional':
    case 'nullable':
      return containsInt64(shape.inner, seen);
    case 'array':
    case 'set':
      return containsInt64(shape.item, seen);
    case 'map':
      return containsInt64(shape.value, seen);
    case 'object':
      return Object.values(shape.fields).some((field) => containsInt64(field, seen));
    default:
      return false;
  }
}

/** Parses JSON keeping every number as its exact token under a `NumberToken`. */
function decodeJsonWithNumberTokens(bytes: Uint8Array): unknown {
  let text: string;
  try {
    text = decoder.decode(bytes);
  } catch {
    throw new InvalidRequestError('the payload is not valid UTF-8');
  }
  type Reviver = (this: object, key: string, value: unknown, context?: { source?: string }) => unknown;
  try {
    return (JSON.parse as (text: string, reviver: Reviver) => unknown)(text, (_key, value, context) => {
      if (typeof value === 'number' && context?.source !== undefined) {
        return new NumberToken(context.source);
      }
      return value;
    });
  } catch (error) {
    throw new InvalidRequestError(`the payload is not valid JSON: ${(error as Error).message}`);
  }
}

/** Replaces every `NumberToken` in an any-JSON value with the number it names. */
function unwrapNumberTokens(value: unknown): unknown {
  if (value instanceof NumberToken) return Number(value.source);
  if (Array.isArray(value)) return value.map(unwrapNumberTokens);
  if (isPlainObject(value)) {
    const entries: Record<string, unknown> = {};
    for (const [key, item] of Object.entries(value)) {
      setOwn(entries, key, unwrapNumberTokens(item));
    }
    return entries;
  }
  return value;
}

function fromWire(shape: t.Shape, value: unknown, path: string): unknown {
  switch (shape.kind) {
    case 'optional':
      if (value === undefined) return undefined;
      if (value === null && !acceptsNull(shape.inner)) return undefined;
      return fromWire(shape.inner, value, path);
    case 'nullable':
      return value === null ? null : fromWire(shape.inner, value, path);
    case 'string':
    case 'uuid':
    case 'enum':
    case 'boolean':
      return value;
    case 'integer': {
      if (value instanceof NumberToken) {
        const integer = integerFromToken(value.source);
        if (integer === undefined) refuse(path, 'must be a safe integer', value);
        return integer;
      }
      return value;
    }
    case 'int64': {
      if (value instanceof NumberToken) {
        const integer = int64FromToken(value.source);
        if (integer === undefined) refuse(path, 'must be a 64-bit integer (a bigint)', value);
        return integer;
      }
      return refuse(path, 'must be a 64-bit integer (a bigint)', value);
    }
    case 'number':
      if (value instanceof NumberToken) return Number(value.source);
      return value;
    case 'anyJson':
      return unwrapNumberTokens(value);
    case 'timestamp': {
      if (typeof value !== 'string') refuse(path, 'must be an ISO 8601 timestamp string', value);
      const date = parseTimestamp(value);
      if (date === undefined) refuse(path, 'must be a valid RFC 3339 timestamp with a zone or offset', value);
      return date;
    }
    case 'bytes': {
      if (typeof value !== 'string' || !BASE64.test(value)) refuse(path, 'must be base64 text', value);
      return new Uint8Array(Buffer.from(value, 'base64'));
    }
    case 'array':
      return fromWireArray(shape.item, value, path);
    case 'set': {
      if (!Array.isArray(value)) refuse(path, 'must be an array', value);
      const set = new Set<unknown>();
      const keys = new Set<string>();
      for (let index = 0; index < value.length; index += 1) {
        const at = `${path}[${index}]`;
        const item = fromWire(shape.item, value[index], at);
        const key = elementKey(shape.item, item);
        if (keys.has(key)) refuse(at, 'must be unique', value[index]);
        keys.add(key);
        set.add(item);
      }
      return set;
    }
    case 'map': {
      if (!isPlainObject(value)) refuse(path, 'must be a plain object', value);
      const entries: Record<string, unknown> = {};
      for (const [key, element] of Object.entries(value)) {
        setOwn(entries, key, fromWire(shape.value, element, child(path, key)));
      }
      return entries;
    }
    case 'object': {
      if (!isPlainObject(value)) refuse(path, 'must be a plain object', value);
      const fields: Record<string, unknown> = {};
      for (const [name, field] of Object.entries(shape.fields)) {
        if (!Object.hasOwn(value, name) || value[name] === undefined) {
          continue;
        }
        setOwn(fields, name, fromWire(field, value[name], child(path, name)));
      }
      // Unknown fields are ignored on read, as the payload specification says.
      return fields;
    }
    default:
      throw new TypeError(`unknown shape kind ${JSON.stringify((shape as { kind: string }).kind)}`);
  }
}

function fromWireArray(item: t.Shape, value: unknown, path: string): unknown[] {
  if (!Array.isArray(value)) refuse(path, 'must be an array', value);
  const items: unknown[] = [];
  for (let index = 0; index < value.length; index += 1) {
    items.push(fromWire(item, value[index], `${path}[${index}]`));
  }
  return items;
}

function build<Shape extends t.Shape>(
  shape: Shape,
  value: unknown,
): { readonly value: unknown; readonly bytes: Uint8Array } {
  const normalized = validateShape(shape, value, '');
  if (normalized === undefined) {
    throw new InvalidRequestError('the payload is undefined');
  }
  const wire = toWire(shape, normalized);
  if (wire === undefined) {
    throw new InvalidRequestError('the payload is undefined');
  }
  return { value: normalized, bytes: encodeWire(shape, wire) };
}

function readOverride(name: string, source: string | Uint8Array | URL): Uint8Array {
  if (typeof source === 'string') return encoder.encode(source);
  if (source instanceof Uint8Array) return new Uint8Array(source);
  if (source instanceof URL) {
    if (source.protocol !== 'file:') {
      throw new TypeError(`the schema of ${JSON.stringify(name)} must be a file URL`);
    }
    return new Uint8Array(readFileSync(fileURLToPath(source)));
  }
  throw new TypeError(`the schema of ${JSON.stringify(name)} must be a string, a Uint8Array or a file URL`);
}

function validateShape(shape: t.Shape, value: unknown, path: string, seen: Set<t.Shape> = new Set<t.Shape>()): unknown {
  switch (shape.kind) {
    case 'optional': {
      const wrapper = shape;
      if (value === undefined) return undefined;
      if (value === null && !acceptsNull(wrapper.inner)) return undefined;
      return withShape(wrapper, seen, () => validateShape(wrapper.inner, value, path, seen));
    }
    case 'nullable': {
      const wrapper = shape;
      return value === null ? null : withShape(wrapper, seen, () => validateShape(wrapper.inner, value, path, seen));
    }
    case 'string':
      if (typeof value !== 'string') refuse(path, 'must be a string', value);
      return value;
    case 'integer':
      if (typeof value !== 'number' || !Number.isSafeInteger(value)) {
        refuse(path, 'must be a safe integer', value);
      }
      return Object.is(value, -0) ? 0 : value;
    case 'int64':
      if (typeof value !== 'bigint') refuse(path, 'must be a 64-bit integer (a bigint)', value);
      if (value < MIN_INT64 || value > MAX_INT64) {
        refuse(path, 'must be within the signed 64-bit range', value);
      }
      return value;
    case 'number':
      if (typeof value !== 'number' || !Number.isFinite(value)) {
        refuse(path, 'must be a finite number', value);
      }
      return Object.is(value, -0) ? 0 : value;
    case 'boolean':
      if (typeof value !== 'boolean') refuse(path, 'must be a boolean', value);
      return value;
    case 'timestamp':
      if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
        refuse(path, 'must be a valid Date', value);
      }
      return new Date(value.getTime());
    case 'uuid':
      if (typeof value !== 'string' || !UUID.test(value)) refuse(path, 'must be a UUID string', value);
      return value;
    case 'bytes':
      if (!(value instanceof Uint8Array)) refuse(path, 'must be a Uint8Array', value);
      return new Uint8Array(value);
    case 'enum':
      if (typeof value !== 'string' || !shape.values.includes(value)) {
        refuse(path, `must be one of ${shape.values.map((item) => JSON.stringify(item)).join(', ')}`, value);
      }
      return value;
    case 'array': {
      const array = shape;
      return withShape(array, seen, () => {
        if (!Array.isArray(value)) refuse(path, 'must be an array', value);
        const items: unknown[] = [];
        for (let index = 0; index < value.length; index += 1) {
          const at = `${path}[${index}]`;
          if (!(index in value)) refuse(at, 'must not be a hole', undefined);
          const item = validateShape(array.item, value[index], at, seen);
          if (item === undefined) refuse(at, 'must not be undefined', undefined);
          items.push(item);
        }
        return items;
      });
    }
    case 'set': {
      const set = shape;
      return withShape(set, seen, () => {
        if (!(value instanceof Set)) refuse(path, 'must be a Set', value);
        const items = new Set<unknown>();
        const keys = new Set<string>();
        let index = 0;
        for (const element of value) {
          const at = `${path}[${index}]`;
          const item = validateShape(set.item, element, at, seen);
          if (item === undefined) refuse(at, 'must not be undefined', element);
          const key = elementKey(set.item, item);
          if (keys.has(key)) refuse(at, 'must be unique', element);
          keys.add(key);
          items.add(item);
          index += 1;
        }
        return items;
      });
    }
    case 'map': {
      const map = shape;
      return withShape(map, seen, () => {
        if (!isPlainObject(value)) refuse(path, 'must be a plain object', value);
        const entries: Record<string, unknown> = {};
        for (const [key, element] of Object.entries(value)) {
          const at = child(path, key);
          const item = validateShape(map.value, element, at, seen);
          if (item === undefined) refuse(at, 'must not be undefined', element);
          setOwn(entries, key, item);
        }
        return entries;
      });
    }
    case 'object': {
      const object = shape;
      return withShape(object, seen, () => {
        if (!isPlainObject(value)) refuse(path, 'must be a plain object', value);
        const fields: Record<string, unknown> = {};
        for (const [name, field] of Object.entries(object.fields)) {
          const at = child(path, name);
          const present = Object.hasOwn(value, name) && value[name] !== undefined;
          if (!present) {
            if (isOptionalField(field)) continue;
            refuse(at, 'is required', undefined);
          }
          const fieldValue = validateShape(field, value[name], at, seen);
          if (fieldValue === undefined) {
            if (isOptionalField(field)) continue;
            refuse(at, 'is required', undefined);
          }
          setOwn(fields, name, fieldValue);
        }
        for (const key of Object.keys(value)) {
          if (!Object.hasOwn(object.fields, key)) {
            refuse(child(path, key), 'is not a field of this message', value[key]);
          }
        }
        return fields;
      });
    }
    case 'anyJson':
      return validateJson(value, path, new Set<object>());
    default:
      throw new TypeError(`unknown shape kind ${JSON.stringify((shape as { kind: string }).kind)}`);
  }
}

function withShape<Result>(shape: t.Shape, seen: Set<t.Shape>, build: () => Result): Result {
  if (seen.has(shape)) throw new TypeError('the message shape is recursive');
  seen.add(shape);
  try {
    return build();
  } finally {
    seen.delete(shape);
  }
}

function validateJson(value: unknown, path: string, seen: Set<object>): WireValue {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') return value;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) refuse(path, 'must be a finite JSON number', value);
    return Object.is(value, -0) ? 0 : value;
  }
  if (Array.isArray(value)) {
    if (seen.has(value)) refuse(path, 'must not be cyclic', value);
    seen.add(value);
    try {
      const items: WireValue[] = [];
      for (let index = 0; index < value.length; index += 1) {
        const at = `${path}[${index}]`;
        if (!(index in value)) refuse(at, 'must not be a hole', undefined);
        items.push(validateJson(value[index], at, seen));
      }
      return items;
    } finally {
      seen.delete(value);
    }
  }
  if (isPlainObject(value)) {
    if (seen.has(value)) refuse(path, 'must not be cyclic', value);
    seen.add(value);
    try {
      const entries: Record<string, WireValue> = {};
      for (const [key, item] of Object.entries(value)) {
        setOwn(entries, key, validateJson(item, child(path, key), seen));
      }
      return entries;
    } finally {
      seen.delete(value);
    }
  }
  refuse(path, 'must be a JSON value', value);
}

function toWire(shape: t.Shape, value: unknown): WireValue | undefined {
  switch (shape.kind) {
    case 'optional':
    case 'nullable':
      return value === null || value === undefined ? (value as null | undefined) : toWire(shape.inner, value);
    case 'string':
    case 'uuid':
    case 'enum':
      return value as string;
    case 'integer':
    case 'number':
    case 'boolean':
      return value as number | boolean;
    case 'int64':
      return value as bigint;
    case 'timestamp':
      return formatTimestamp(value as Date);
    case 'bytes':
      return Buffer.from(value as Uint8Array).toString('base64');
    case 'array':
      return (value as unknown[]).map((item) => toWire(shape.item, item) as WireValue);
    case 'set':
      return [...(value as Set<unknown>)].map((item) => toWire(shape.item, item) as WireValue);
    case 'map': {
      const entries: Record<string, WireValue> = {};
      for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
        setOwn(entries, key, toWire(shape.value, item) as WireValue);
      }
      return entries;
    }
    case 'object': {
      const fields: Record<string, WireValue> = {};
      for (const [name, field] of Object.entries(shape.fields)) {
        if (!Object.hasOwn(value as object, name)) continue;
        const item = (value as Record<string, unknown>)[name];
        if (item === undefined) continue;
        setOwn(fields, name, toWire(field, item) as WireValue);
      }
      return fields;
    }
    case 'anyJson':
      return value as WireValue;
    default:
      throw new TypeError(`unknown shape kind ${JSON.stringify((shape as { kind: string }).kind)}`);
  }
}

function encodeWire(shape: t.Shape, wire: WireValue): Uint8Array {
  if (isPlainObject(wire)) {
    try {
      return encodeObjectPayload(wire, topLevelIntegers(shape, wire), topLevelInt64s(shape, wire));
    } catch (error) {
      if (error instanceof InvalidRequestError) throw error;
      throw new InvalidRequestError((error as Error).message);
    }
  }
  const text = JSON.stringify(wire, (_key, value: unknown) =>
    typeof value === 'bigint'
      ? (JSON as unknown as { rawJSON(text: string): unknown }).rawJSON(value.toString())
      : value,
  );
  if (typeof text !== 'string') throw new InvalidRequestError('the payload is not a JSON value');
  return encoder.encode(text);
}

function topLevelIntegers(shape: t.Shape, wire: Record<string, WireValue>): string[] {
  const base = unwrap(shape);
  if (base.kind !== 'object') return [];
  const integers: string[] = [];
  for (const [name, field] of Object.entries(base.fields)) {
    if (unwrap(field).kind !== 'integer' || !Object.hasOwn(wire, name)) continue;
    const value = wire[name];
    if (value !== undefined && value !== null) integers.push(name);
  }
  return integers;
}

function topLevelInt64s(shape: t.Shape, wire: Record<string, WireValue>): string[] {
  const base = unwrap(shape);
  if (base.kind !== 'object') return [];
  const int64s: string[] = [];
  for (const [name, field] of Object.entries(base.fields)) {
    if (unwrap(field).kind !== 'int64' || !Object.hasOwn(wire, name)) continue;
    const value = wire[name];
    if (value !== undefined && value !== null) int64s.push(name);
  }
  return int64s;
}

/** True when `shape` (through any optional wrapper) accepts JSON `null` as a value of its own. */
function acceptsNull(shape: t.Shape): boolean {
  let current = shape;
  for (;;) {
    if (current.kind === 'nullable') return true;
    if (current.kind === 'optional') {
      current = current.inner;
      continue;
    }
    return false;
  }
}

const TIMESTAMP = /^(\d{4})-(\d{2})-(\d{2})[Tt](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?([Zz]|[+-]\d{2}:\d{2})$/;

/** A timestamp string with a zone or an offset, 0 to 9 fraction digits after a dot, as a Date. */
function parseTimestamp(text: string): Date | undefined {
  const match = TIMESTAMP.exec(text);
  if (match === null) return undefined;
  const [, y = '', mo = '', d = '', h = '', mi = '', s = '', fraction = '', zone = ''] = match;
  const year = Number(y);
  const month = Number(mo);
  const day = Number(d);
  const hour = Number(h);
  const minute = Number(mi);
  const second = Number(s);
  if (year < 1 || month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 60) {
    return undefined;
  }
  let offsetMinutes = 0;
  if (zone !== 'Z' && zone !== 'z') {
    const sign = zone[0] === '-' ? -1 : 1;
    const offsetHours = Number(zone.slice(1, 3));
    const offsetMins = Number(zone.slice(4, 6));
    if (offsetHours > 23 || offsetMins > 59) return undefined;
    offsetMinutes = sign * (offsetHours * 60 + offsetMins);
  }
  // Date holds whole milliseconds: a finer fraction is truncated, never rounded.
  const millis = fraction === '' ? 0 : Number(fraction.slice(0, 3).padEnd(3, '0'));
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  date.setUTCHours(hour, minute, second, millis);
  if (
    date.getUTCFullYear() !== year ||
    date.getUTCMonth() !== month - 1 ||
    date.getUTCDate() !== day ||
    date.getUTCHours() !== hour ||
    date.getUTCMinutes() !== minute ||
    date.getUTCSeconds() !== second
  ) {
    return undefined;
  }
  const result = new Date(date.getTime() - offsetMinutes * 60_000);
  return Number.isNaN(result.getTime()) ? undefined : result;
}

/** A Date as RFC 3339 UTC with Z: no fraction for a whole second, else three digits. */
function formatTimestamp(value: Date): string {
  const text = value.toISOString();
  return text.endsWith('.000Z') ? `${text.slice(0, -5)}Z` : text;
}

/** A stable key for one set element after it was converted to its native form. */
function elementKey(shape: t.Shape, value: unknown): string {
  switch (shape.kind) {
    case 'optional':
    case 'nullable':
      return value === null || value === undefined ? 'null' : elementKey(shape.inner, value);
    case 'string':
    case 'uuid':
    case 'enum':
      return `s${JSON.stringify(value)}`;
    case 'integer':
    case 'number':
      return `n${String(value)}`;
    case 'int64':
      return `i${String(value)}`;
    case 'boolean':
      return `b${String(value)}`;
    case 'timestamp':
      return `t${String((value as Date).getTime())}`;
    case 'bytes':
      return `y${Buffer.from(value as Uint8Array).toString('base64')}`;
    case 'array':
      return `[${(value as unknown[]).map((item) => elementKey(shape.item, item)).join(',')}]`;
    case 'set':
      return `{${[...(value as Set<unknown>)]
        .map((item) => elementKey(shape.item, item))
        .sort()
        .join(',')}}`;
    case 'map': {
      const entries = Object.entries(value as Record<string, unknown>)
        .map(([key, item]) => `${JSON.stringify(key)}:${elementKey(shape.value, item)}`)
        .sort();
      return `m{${entries.join(',')}}`;
    }
    case 'object': {
      const fields: string[] = [];
      for (const [name, field] of Object.entries(shape.fields)) {
        const item = (value as Record<string, unknown>)[name];
        if (item === undefined) continue;
        fields.push(`${JSON.stringify(name)}:${elementKey(field, item)}`);
      }
      return `o{${fields.join(',')}}`;
    }
    case 'anyJson':
      return `a${canonicalJson(value as Json)}`;
    default:
      return `?${String(value)}`;
  }
}

function unwrap(shape: t.Shape): t.Shape {
  let base = shape;
  const seen = new Set<t.Shape>();
  while (base.kind === 'nullable' || base.kind === 'optional') {
    if (seen.has(base)) throw new TypeError('the message shape is recursive');
    seen.add(base);
    base = base.inner;
  }
  return base;
}

function isOptionalField(shape: t.Shape): boolean {
  return shape.kind === 'nullable' || shape.kind === 'optional';
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function child(path: string, name: string): string {
  return path === '' ? name : `${path}.${name}`;
}

function refuse(path: string, reason: string, value: unknown): never {
  const where = path === '' ? 'the payload' : path;
  throw new InvalidRequestError(`${where} ${reason}: ${describe(value)}`, path);
}

function describe(value: unknown): string {
  if (value instanceof NumberToken) return value.source;
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'bigint') return `${value}n`;
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? 'Invalid Date' : `Date(${value.toISOString()})`;
  if (value instanceof Uint8Array) return `Uint8Array(${value.length})`;
  if (value instanceof Set) return `Set(${value.size})`;
  let text: string;
  try {
    text = String(value);
  } catch {
    return '<value>';
  }
  return text.length > 32 ? `${text.slice(0, 32)}…` : text;
}

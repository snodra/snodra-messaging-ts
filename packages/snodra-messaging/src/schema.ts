import { setOwn } from './internal/record.js';
import type { t } from './shape.js';

/** The JSON Schema dialect every generated document declares. */
export const SCHEMA_DIALECT = 'https://json-schema.org/draft/2020-12/schema';

/** The hub's limit on a schema document, measured on its raw UTF-8 bytes. */
export const MAX_SCHEMA_BYTES = 64 * 1024;

/** The hub's nesting limit: each `{` and `[` outside strings counts, the root object being 1. */
export const MAX_SCHEMA_DEPTH = 100;

const encoder = new TextEncoder();

export type Json = null | boolean | number | string | Json[] | { readonly [key: string]: Json };

interface Unwrapped {
  readonly base: t.Shape;
  readonly nullable: boolean;
  readonly optional: boolean;
}

/**
 * The canonical JSON Schema of `shape`, titled `title` (the message type name).
 *
 * The document is `{"$schema":…,"title":…}` merged with the body of the shape. A top-level
 * nullable or optional wrapper drops, a top-level non-object keeps its own body, and a
 * top-level any-JSON value is only the envelope. `required` is sorted by code point and omitted
 * when empty; a nullable or optional field is not required.
 */
export function generateSchema(shape: t.Shape, title: string): string {
  const body = bodyOf(unwrap(shape).base, title, '', new Set());
  const document: Record<string, Json> = { $schema: SCHEMA_DIALECT, title };
  Object.assign(document, body);
  const text = canonicalJson(document);
  checkSchemaDocument(title, encoder.encode(text), text);
  return text;
}

/**
 * The canonical JSON Schema of a subscription's response: both the initial and the update type,
 * nested under `$defs` as their non-nullable value forms, titled `<request type>.Response`
 * (`library-authors/contracts.md`, "Subscription responses"). Its version is the initial type's,
 * which the contract carries; the title is always the pair's.
 */
export function generateSubscriptionSchema(initial: t.Shape, update: t.Shape, title: string): string {
  const document: Record<string, Json> = {
    $schema: SCHEMA_DIALECT,
    title,
    type: 'object',
    $defs: {
      initial: bodyOf(unwrap(initial).base, title, 'initial', new Set()),
      update: bodyOf(unwrap(update).base, title, 'update', new Set()),
    },
  };
  const text = canonicalJson(document);
  checkSchemaDocument(title, encoder.encode(text), text);
  return text;
}

/** The comparison form of a JSON value: object keys sorted by code point, no whitespace. */
export function canonicalJson(value: Json): string {
  if (value === null) return 'null';
  switch (typeof value) {
    case 'string':
      return JSON.stringify(value);
    case 'boolean':
      return value ? 'true' : 'false';
    case 'number':
      return JSON.stringify(value);
    case 'bigint':
      return (value as unknown as bigint).toString();
    case 'object': {
      if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
      const keys = Object.keys(value).sort(compareCodePoints);
      return `{${keys.map((key) => `${JSON.stringify(key)}:${canonicalJson(value[key] as Json)}`).join(',')}}`;
    }
    default:
      throw new TypeError(`cannot canonicalise a ${typeof value} as JSON`);
  }
}

/**
 * The hub's local limit checks for one document, in the specification's order: no byte order
 * mark, valid UTF-8 (the caller decodes strictly first), at most 64 KiB, a JSON object, at most
 * 100 levels, and exactly one JSON value. The document is not reformatted.
 */
export function checkSchemaDocument(title: string, bytes: Uint8Array, text: string): void {
  const subject = `The JSON Schema of ${JSON.stringify(title)}`;
  if (bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf) {
    throw new TypeError(`${subject} starts with a byte order mark; save it as UTF-8 without one`);
  }
  if (bytes.length > MAX_SCHEMA_BYTES) {
    throw new TypeError(`${subject} is ${bytes.length} bytes, over the limit of ${MAX_SCHEMA_BYTES} bytes (64 KiB)`);
  }
  if (!text.trimStart().startsWith('{')) {
    throw new TypeError(`${subject} must be a JSON object`);
  }
  const depth = nestingDepth(text);
  if (depth > MAX_SCHEMA_DEPTH) {
    throw new TypeError(`${subject} is nested ${depth} levels deep, over the limit of ${MAX_SCHEMA_DEPTH} levels`);
  }
  try {
    JSON.parse(text);
  } catch (error) {
    throw new TypeError(`${subject} is not valid JSON: ${(error as Error).message}`);
  }
  checkNoRepeatedKeys(text, subject);
}

/**
 * Refuses an object that names one key twice. `JSON.parse` keeps the last value and reports
 * nothing, so the specification's "no repeated key" is checked on the text itself: a string is a
 * key exactly when it opens a member of the object at the top of the stack. The text is already
 * known to be valid JSON, so only the quotes and the brackets matter here.
 */
function checkNoRepeatedKeys(text: string, subject: string): void {
  const frames: ({ readonly keys: Set<string>; expectKey: boolean } | null)[] = [];
  let index = 0;
  while (index < text.length) {
    const character = text[index] as string;
    if (character === '"') {
      const end = stringEnd(text, index);
      const frame = frames[frames.length - 1];
      if (frame?.expectKey) {
        const key = JSON.parse(text.slice(index, end)) as string;
        if (frame.keys.has(key)) {
          throw new TypeError(`${subject} repeats the key ${JSON.stringify(key)} in an object`);
        }
        frame.keys.add(key);
        frame.expectKey = false;
      }
      index = end;
      continue;
    }
    switch (character) {
      case '{':
        frames.push({ keys: new Set<string>(), expectKey: true });
        break;
      case '[':
        frames.push(null);
        break;
      case '}':
      case ']':
        frames.pop();
        break;
      case ',': {
        const frame = frames[frames.length - 1];
        if (frame) frame.expectKey = true;
        break;
      }
      default:
        break;
    }
    index += 1;
  }
}

/** The index just past the string that starts at `start`, escapes included. */
function stringEnd(text: string, start: number): number {
  let index = start + 1;
  while (index < text.length) {
    const character = text[index] as string;
    if (character === '\\') {
      index += 2;
      continue;
    }
    if (character === '"') {
      return index + 1;
    }
    index += 1;
  }
  throw new TypeError('unterminated string');
}

function unwrap(shape: t.Shape): Unwrapped {
  let base = shape;
  let nullable = false;
  let optional = false;
  const seen = new Set<t.Shape>();
  while (base.kind === 'nullable' || base.kind === 'optional') {
    if (seen.has(base)) throw new TypeError('the message shape is recursive');
    seen.add(base);
    if (base.kind === 'nullable') nullable = true;
    else optional = true;
    base = base.inner;
  }
  return { base, nullable, optional };
}

function bodyOf(shape: t.Shape, title: string, path: string, seen: Set<t.Shape>): Record<string, Json> {
  switch (shape.kind) {
    case 'string':
      return { type: 'string' };
    case 'integer':
    case 'int64':
      return { type: 'integer' };
    case 'number':
      return { type: 'number' };
    case 'boolean':
      return { type: 'boolean' };
    case 'timestamp':
      return { type: 'string', format: 'date-time' };
    case 'uuid':
      return { type: 'string', format: 'uuid' };
    case 'bytes':
      return { type: 'string', contentEncoding: 'base64' };
    case 'anyJson':
      return {};
    case 'enum':
      return { type: 'string', enum: [...shape.values] };
    case 'array':
      return container(shape, title, path, seen, () => ({
        type: 'array',
        items: fieldOf(shape.item, title, path, seen),
      }));
    case 'set':
      return container(shape, title, path, seen, () => ({
        type: 'array',
        items: fieldOf(shape.item, title, path, seen),
        uniqueItems: true,
      }));
    case 'map':
      return container(shape, title, path, seen, () => ({
        type: 'object',
        additionalProperties: fieldOf(shape.value, title, path, seen),
      }));
    case 'object':
      return container(shape, title, path, seen, () => objectOf(shape, title, path, seen));
    case 'nullable':
    case 'optional':
      // `fieldOf` and the top-level call unwrap these before they reach here.
      throw new TypeError(`the message shape has a nested ${shape.kind} wrapper that was not unwrapped`);
    default:
      throw new TypeError(`unknown shape kind ${JSON.stringify((shape as { kind: string }).kind)}`);
  }
}

function fieldOf(shape: t.Shape, title: string, path: string, seen: Set<t.Shape>): Json {
  const { base, nullable, optional } = unwrap(shape);
  const body = bodyOf(base, title, path, seen);
  // An optional field without a value is written null, so its schema allows null; one null
  // alternative covers both wrappers (optional(nullable X) does not repeat it).
  return nullable || optional ? { anyOf: [body, { type: 'null' }] } : body;
}

function objectOf(shape: t.ObjectShape, title: string, path: string, seen: Set<t.Shape>): Record<string, Json> {
  const properties: Record<string, Json> = {};
  const required: string[] = [];
  for (const [name, field] of Object.entries(shape.fields)) {
    const at = path === '' ? name : `${path}.${name}`;
    setOwn(properties, name, fieldOf(field, title, at, seen));
    const { nullable, optional } = unwrap(field);
    if (!nullable && !optional) required.push(name);
  }
  const body: Record<string, Json> = { type: 'object' };
  if (Object.keys(properties).length > 0) body.properties = properties;
  if (required.length > 0) body.required = required.sort(compareCodePoints);
  return body;
}

function container<Shape extends t.Shape, Result>(
  shape: Shape,
  title: string,
  path: string,
  seen: Set<t.Shape>,
  build: () => Result,
): Result {
  if (seen.has(shape)) {
    const where = path === '' ? 'the message type' : `field ${JSON.stringify(path)}`;
    throw new TypeError(
      `Cannot generate a JSON Schema for message type ${JSON.stringify(title)}: ${where} is recursive, and a recursive type has no finite schema`,
    );
  }
  seen.add(shape);
  try {
    return build();
  } finally {
    seen.delete(shape);
  }
}

function compareCodePoints(left: string, right: string): number {
  const a = Array.from(left);
  const b = Array.from(right);
  for (let index = 0; index < Math.min(a.length, b.length); index += 1) {
    const difference = ((a[index] as string).codePointAt(0) ?? 0) - ((b[index] as string).codePointAt(0) ?? 0);
    if (difference !== 0) return difference;
  }
  return a.length - b.length;
}

function nestingDepth(text: string): number {
  let depth = 0;
  let deepest = 0;
  let inString = false;
  let escaped = false;
  for (const character of text) {
    if (inString) {
      if (escaped) escaped = false;
      else if (character === '\\') escaped = true;
      else if (character === '"') inString = false;
      continue;
    }
    if (character === '"') inString = true;
    else if (character === '{' || character === '[') {
      depth += 1;
      if (depth > deepest) deepest = depth;
    } else if (character === '}' || character === ']') {
      if (depth > 0) depth -= 1;
    }
  }
  return deepest;
}

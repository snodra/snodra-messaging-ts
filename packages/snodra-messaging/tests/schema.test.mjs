import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { message } from '../dist/message.js';
import { canonicalJson } from '../dist/schema.js';
import { t } from '../dist/shape.js';

const DIALECT = 'https://json-schema.org/draft/2020-12/schema';

// The specification's golden fixture: `fixtures.PlaceOrder`, version 2.
const PlaceOrder = message('fixtures.PlaceOrder', {
  version: 2,
  shape: t.object({
    orderId: t.string(),
    quantity: t.integer(),
    price: t.number(),
    express: t.optional(t.boolean()),
    note: t.nullable(t.string()),
    tags: t.array(t.string()),
    attributes: t.map(t.string()),
    placedAt: t.timestamp(),
    address: t.object({ street: t.string(), city: t.string(), zip: t.nullable(t.string()) }),
    extra: t.anyJson(),
  }),
});
const OrderPlaced = message('fixtures.OrderPlaced', { shape: t.object({ orderId: t.string() }) });

const goldenPayload = {
  $schema: DIALECT,
  title: 'fixtures.PlaceOrder',
  type: 'object',
  properties: {
    orderId: { type: 'string' },
    quantity: { type: 'integer' },
    price: { type: 'number' },
    express: { type: 'boolean' },
    note: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    tags: { type: 'array', items: { type: 'string' } },
    attributes: { type: 'object', additionalProperties: { type: 'string' } },
    placedAt: { type: 'string', format: 'date-time' },
    address: {
      type: 'object',
      properties: {
        street: { type: 'string' },
        city: { type: 'string' },
        zip: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      },
      required: ['city', 'street'],
    },
    extra: {},
  },
  required: ['address', 'attributes', 'extra', 'orderId', 'placedAt', 'price', 'quantity', 'tags'],
};

const goldenReply = {
  $schema: DIALECT,
  title: 'fixtures.OrderPlaced',
  type: 'object',
  properties: { orderId: { type: 'string' } },
  required: ['orderId'],
};

// ---- the golden documents -------------------------------------------------------------------

test('generates the specification golden payload canonically', () => {
  assert.equal(PlaceOrder.type, 'fixtures.PlaceOrder');
  assert.equal(PlaceOrder.version, 2);
  assert.equal(PlaceOrder.schemaOverride, false);
  assert.equal(PlaceOrder.schema, canonicalJson(goldenPayload));
  assert.deepEqual(JSON.parse(PlaceOrder.schema), goldenPayload);
});

test('generates the specification golden reply canonically', () => {
  assert.equal(OrderPlaced.type, 'fixtures.OrderPlaced');
  assert.equal(OrderPlaced.version, 1);
  assert.equal(OrderPlaced.schema, canonicalJson(goldenReply));
  assert.deepEqual(JSON.parse(OrderPlaced.schema), goldenReply);
});

test('a nullable field is also optional and an optional field is not required', () => {
  const document = JSON.parse(PlaceOrder.schema);
  assert.ok(!document.required.includes('express'));
  assert.ok(!document.required.includes('note'));
  assert.ok(!document.properties.address.required.includes('zip'));
});

// ---- the field table ------------------------------------------------------------------------

test('generates every field rule of the specification', () => {
  const Fields = message('fixtures.Fields', {
    shape: t.object({
      string: t.string(),
      integer: t.integer(),
      number: t.number(),
      boolean: t.boolean(),
      timestamp: t.timestamp(),
      uuid: t.uuid(),
      bytes: t.bytes(),
      array: t.array(t.integer()),
      set: t.set(t.string()),
      map: t.map(t.boolean()),
      enum: t.enum(['low', 'normal', 'high']),
      nested: t.object({ street: t.string() }),
      any: t.anyJson(),
      nullable: t.nullable(t.string()),
      optional: t.optional(t.string()),
      nullableAny: t.nullable(t.anyJson()),
      optionalNullable: t.optional(t.nullable(t.string())),
      optionalAny: t.optional(t.anyJson()),
    }),
  });
  const document = JSON.parse(Fields.schema);
  assert.deepEqual(document.properties, {
    string: { type: 'string' },
    integer: { type: 'integer' },
    number: { type: 'number' },
    boolean: { type: 'boolean' },
    timestamp: { type: 'string', format: 'date-time' },
    uuid: { type: 'string', format: 'uuid' },
    bytes: { type: 'string', contentEncoding: 'base64' },
    array: { type: 'array', items: { type: 'integer' } },
    set: { type: 'array', items: { type: 'string' }, uniqueItems: true },
    map: { type: 'object', additionalProperties: { type: 'boolean' } },
    enum: { type: 'string', enum: ['low', 'normal', 'high'] },
    nested: { type: 'object', properties: { street: { type: 'string' } }, required: ['street'] },
    any: {},
    nullable: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    optional: { type: 'string' },
    nullableAny: { anyOf: [{}, { type: 'null' }] },
    optionalNullable: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    optionalAny: {},
  });
  assert.deepEqual(document.required, [
    'any',
    'array',
    'boolean',
    'bytes',
    'enum',
    'integer',
    'map',
    'nested',
    'number',
    'set',
    'string',
    'timestamp',
    'uuid',
  ]);
});

test('the generated schema allows null for nullable fields, not for plain optional fields', () => {
  const Plain = message('fixtures.OptionalPlain', {
    shape: t.object({
      opt: t.optional(t.string()),
      note: t.nullable(t.string()),
      both: t.optional(t.nullable(t.string())),
      any: t.optional(t.anyJson()),
      nested: t.optional(t.object({ id: t.string() })),
    }),
  });
  const document = JSON.parse(Plain.schema);
  assert.deepEqual(document.properties.opt, { type: 'string' }, 'optional keeps the inner schema');
  assert.deepEqual(document.properties.note, { anyOf: [{ type: 'string' }, { type: 'null' }] });
  assert.deepEqual(document.properties.both, { anyOf: [{ type: 'string' }, { type: 'null' }] });
  assert.deepEqual(document.properties.any, {});
  assert.deepEqual(document.properties.nested, {
    type: 'object',
    properties: { id: { type: 'string' } },
    required: ['id'],
  });
  for (const field of ['opt', 'note', 'both', 'any', 'nested']) {
    assert.ok(!(document.required ?? []).includes(field), `${field} stays out of required`);
  }
  assert.equal(matchesSchema(document, {}), true, 'absent optional fields validate');
  assert.equal(matchesSchema(document, { opt: 'x', note: null, both: null }), true, 'nullable null validates');
  assert.equal(matchesSchema(document, { opt: null }), false, 'null is not valid for a plain optional field');
  assert.equal(matchesSchema(document, { opt: 3 }), false, 'a wrong type is still refused');
  assert.equal(matchesSchema(document, { note: 'x', both: 'y' }), true);
  assert.equal(matchesSchema(document, { note: 3 }), false, 'a wrong type is refused for nullable too');
});

test('sorts required by code point and omits an empty required', () => {
  const Sorted = message('fixtures.Sorted', {
    shape: t.object({ zebra: t.string(), apple: t.string(), Mango: t.string(), _under: t.string() }),
  });
  assert.deepEqual(JSON.parse(Sorted.schema).required, ['Mango', '_under', 'apple', 'zebra']);
  const Empty = message('fixtures.Empty', { shape: t.object({}) });
  assert.deepEqual(JSON.parse(Empty.schema), { $schema: DIALECT, title: 'fixtures.Empty', type: 'object' });
});

test('a top-level non-object keeps its body, a top-level nullable drops and any-JSON is bare', () => {
  const List = message('fixtures.List', { shape: t.array(t.string()) });
  assert.deepEqual(JSON.parse(List.schema), {
    $schema: DIALECT,
    title: 'fixtures.List',
    type: 'array',
    items: { type: 'string' },
  });
  const Maybe = message('fixtures.Maybe', { shape: t.nullable(t.string()) });
  assert.deepEqual(JSON.parse(Maybe.schema), { $schema: DIALECT, title: 'fixtures.Maybe', type: 'string' });
  const WithDefault = message('fixtures.WithDefault', { shape: t.optional(t.string()) });
  assert.deepEqual(JSON.parse(WithDefault.schema), { $schema: DIALECT, title: 'fixtures.WithDefault', type: 'string' });
  const Any = message('fixtures.Any', { shape: t.anyJson() });
  assert.deepEqual(JSON.parse(Any.schema), { $schema: DIALECT, title: 'fixtures.Any' });
});

test('an integer has no minimum or maximum in the generated document', () => {
  const Count = message('fixtures.Count', { shape: t.object({ count: t.integer() }) });
  assert.deepEqual(JSON.parse(Count.schema).properties.count, { type: 'integer' });
});

test('a nested object has no $schema and no title', () => {
  const document = JSON.parse(PlaceOrder.schema);
  assert.ok(!Object.hasOwn(document.properties.address, '$schema'));
  assert.ok(!Object.hasOwn(document.properties.address, 'title'));
});

test('a shape field named __proto__ is an ordinary wire field', () => {
  const fields = JSON.parse('{"__proto__":{"kind":"integer"},"name":{"kind":"string"}}');
  const Weird = message('fixtures.Weird', { shape: t.object(fields) });
  const schema = JSON.parse(Weird.schema);
  assert.deepEqual(Object.getOwnPropertyDescriptor(schema.properties, '__proto__')?.value, { type: 'integer' });
  assert.deepEqual(schema.required, ['__proto__', 'name']);
});

/** A minimal JSON Schema validator for the generated subset, to check wire values against the published schema. */
function matchesSchema(schema, value) {
  if (schema === true || (schema !== null && typeof schema === 'object' && Object.keys(schema).length === 0))
    return true;
  if (schema === false) return false;
  if (schema.anyOf !== undefined) return schema.anyOf.some((option) => matchesSchema(option, value));
  if (schema.type === 'null') return value === null;
  if (schema.type === 'boolean') return typeof value === 'boolean';
  if (schema.type === 'string') {
    if (typeof value !== 'string') return false;
    if (schema.enum !== undefined) return schema.enum.includes(value);
    return true;
  }
  if (schema.type === 'integer') return typeof value === 'number' && Number.isSafeInteger(value);
  if (schema.type === 'number') return typeof value === 'number' && Number.isFinite(value);
  if (schema.type === 'array') {
    if (!Array.isArray(value)) return false;
    if (schema.uniqueItems === true && new Set(value.map((item) => JSON.stringify(item))).size !== value.length)
      return false;
    return schema.items === undefined || value.every((item) => matchesSchema(schema.items, item));
  }
  if (schema.type === 'object') {
    if (value === null || typeof value !== 'object' || Array.isArray(value)) return false;
    for (const key of schema.required ?? []) if (!Object.hasOwn(value, key)) return false;
    for (const [key, item] of Object.entries(value)) {
      if (schema.properties !== undefined && Object.hasOwn(schema.properties, key)) {
        if (!matchesSchema(schema.properties[key], item)) return false;
      } else if (schema.additionalProperties !== undefined && schema.additionalProperties !== true) {
        if (!matchesSchema(schema.additionalProperties, item)) return false;
      } else if (schema.properties !== undefined) return false;
    }
    return true;
  }
  return true;
}

// ---- checked-in schemas ---------------------------------------------------------------------

test('a checked-in schema is kept byte for byte, from a string, bytes or a file URL', () => {
  const text = '{ "title" : "fixtures.Checked",\n  "$schema" : "https://json-schema.org/draft/2020-12/schema" }';
  const bytes = new TextEncoder().encode(text);
  for (const source of [text, bytes]) {
    const Checked = message('fixtures.Checked', { shape: t.object({}), schema: source });
    assert.equal(Checked.schemaOverride, true);
    assert.equal(Checked.schema, text);
    assert.deepEqual(Checked.schemaBytes, bytes);
  }

  const directory = mkdtempSync(join(tmpdir(), 'snodra-ts-schema-'));
  try {
    const path = join(directory, 'fixtures.Checked.schema.json');
    writeFileSync(path, text);
    const Checked = message('fixtures.Checked', { shape: t.object({}), schema: pathToFileURL(path) });
    assert.equal(Checked.schema, text);
    assert.deepEqual(Checked.schemaBytes, bytes);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test('a checked-in schema is checked for the hub limits but never reformatted', () => {
  const WithBom = new Uint8Array([0xef, 0xbb, 0xbf, ...new TextEncoder().encode('{"$schema":"x"}')]);
  assert.throws(() => message('t.Bom', { shape: t.object({}), schema: WithBom }), /byte order mark/);
  assert.throws(
    () => message('t.BadUtf8', { shape: t.object({}), schema: new Uint8Array([0xef, 0xbf]) }),
    /not valid UTF-8/,
  );
  assert.throws(() => message('t.NotJson', { shape: t.object({}), schema: '[]' }), /must be a JSON object/);
  assert.throws(() => message('t.BadJson', { shape: t.object({}), schema: '{' }), /not valid JSON/);
  const tooBig = `{"$schema":"x","padding":"${'a'.repeat(64 * 1024)}"}`;
  assert.throws(() => message('t.Big', { shape: t.object({}), schema: tooBig }), /over the limit/);
  const tooDeep = `${'['.repeat(101)}0${']'.repeat(101)}`;
  assert.throws(
    () => message('t.Deep', { shape: t.object({}), schema: `{"$schema":"x","x":${tooDeep}}` }),
    /over the limit/,
  );
});

test('a checked-in schema that repeats a key is refused, escaped spelling included', () => {
  assert.throws(
    () => message('t.Repeat', { shape: t.object({}), schema: '{"title":"a","title":"b"}' }),
    /repeats the key "title"/,
  );
  // "\u0074" is a "t": the decoded key is the same one, so the object repeats it.
  assert.throws(
    () => message('t.Escaped', { shape: t.object({}), schema: '{"title":"a","\\u0074itle":"b"}' }),
    /repeats the key "title"/,
  );
  // The check is per object: two different nested objects may use the same key.
  const nested = message('t.Nested', {
    shape: t.object({}),
    schema: '{"a":{"x":1},"b":{"x":2}}',
  });
  assert.deepEqual(JSON.parse(nested.schema), { a: { x: 1 }, b: { x: 2 } });
  assert.throws(
    () => message('t.NestedRepeat', { shape: t.object({}), schema: '{"a":{"x":1,"x":2}}' }),
    /repeats the key "x"/,
  );
});

test('a recursive shape without an override is refused, and an override is not generated', () => {
  const node = { kind: 'object', fields: {} };
  node.fields.self = node;
  assert.throws(() => message('t.Node', { shape: node }), /is recursive/);
  const overridden = message('t.Node', {
    shape: node,
    schema: '{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"t.Node"}',
  });
  assert.equal(overridden.schemaOverride, true);
});

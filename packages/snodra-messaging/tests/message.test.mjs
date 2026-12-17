import assert from 'node:assert/strict';
import test from 'node:test';
import { InvalidRequestError } from '../dist/internal/errors.js';
import { decodeMessageValue, encodeMessageValue, message } from '../dist/message.js';
import { t } from '../dist/shape.js';

const placeOrderShape = t.object({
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
});
const PlaceOrder = message('fixtures.PlaceOrder', { version: 2, shape: placeOrderShape });

test('top-level integer decoding accepts explicit null only on nullable shapes and still checks exact tokens', () => {
  const nullable = message('fixtures.NullableCount', {
    shape: t.object({ count: t.optional(t.nullable(t.integer())) }),
  });
  const optional = message('fixtures.OptionalCount', { shape: t.object({ count: t.optional(t.integer()) }) });
  const required = message('fixtures.RequiredCount', { shape: t.object({ count: t.integer() }) });
  const decode = (definition, token) => decodeMessageValue(definition, Buffer.from(`{"count":${token}}`));
  assert.deepEqual(decodeMessageValue(nullable, encodeMessageValue(nullable, nullable({ count: null }))), {
    count: null,
  });
  assert.throws(() => decode(required, 'null'), InvalidRequestError);
  assert.deepEqual(decode(optional, 'null'), {}, 'an optional field given null is absent');
  for (const token of ['"null"', '"1"', '1.00000000000000001', '9007199254740993e0']) {
    assert.throws(() => decode(nullable, token), InvalidRequestError, token);
  }
  assert.deepEqual(decode(nullable, '9.007199254740991e15'), { count: Number.MAX_SAFE_INTEGER });
});

const validOrder = () => ({
  orderId: 'o-1',
  quantity: 3,
  price: 1.5,
  note: null,
  tags: ['a', 'b'],
  attributes: { colour: 'red' },
  placedAt: new Date('2026-01-02T03:04:05.000Z'),
  address: { street: 'Main', city: 'Springfield' },
  extra: { nested: [1, true, null] },
});

function refusal(callback, pattern, path) {
  assert.throws(callback, (error) => {
    assert.ok(error instanceof InvalidRequestError, `expected InvalidRequestError, got ${error?.name}`);
    assert.equal(error.code, 'INVALID_REQUEST');
    assert.match(error.message, pattern);
    if (path !== undefined) assert.equal(error.path, path);
    return true;
  });
}

// ---- the callable definition ----------------------------------------------------------------

test('the definition is callable, carries the wire name and version, and returns a native value', () => {
  const input = validOrder();
  const value = PlaceOrder(input);
  assert.deepEqual(value, input);
  assert.ok(value.placedAt instanceof Date);
  assert.equal(PlaceOrder.type, 'fixtures.PlaceOrder');
  assert.equal(PlaceOrder.version, 2);
  assert.equal(PlaceOrder.shape, placeOrderShape);
  assert.equal(PlaceOrder.schemaOverride, false);
});

test('the properties of the document are the keys the codec writes', () => {
  const value = PlaceOrder({
    ...validOrder(),
    express: true,
    address: { street: 'Main', city: 'Springfield', zip: null },
  });
  const written = JSON.parse(new TextDecoder().decode(encodeMessageValue(PlaceOrder, value)));
  const document = JSON.parse(PlaceOrder.schema);
  assert.deepEqual(Object.keys(written).sort(), Object.keys(document.properties).sort());
  assert.deepEqual(Object.keys(written.address).sort(), Object.keys(document.properties.address.properties).sort());
});

test('a valid payload is encoded with the codec, with dates, bytes, sets and maps in wire form', () => {
  const Doc = message('fixtures.Doc', {
    shape: t.object({
      at: t.timestamp(),
      data: t.bytes(),
      tags: t.set(t.string()),
      counts: t.map(t.integer()),
    }),
  });
  const value = Doc({
    at: new Date('2026-02-03T04:05:06.000Z'),
    data: Uint8Array.of(0, 1, 2, 253, 254, 255),
    tags: new Set(['a', 'b']),
    counts: { one: 1, two: 2 },
  });
  assert.ok(value.at instanceof Date);
  assert.ok(value.data instanceof Uint8Array);
  assert.ok(value.tags instanceof Set);
  assert.equal(
    new TextDecoder().decode(encodeMessageValue(Doc, value)),
    '{"at":"2026-02-03T04:05:06Z","data":"AAEC/f7/","tags":["a","b"],"counts":{"one":1,"two":2}}',
  );
});

// ---- payload refusals -----------------------------------------------------------------------

test('a payload that does not match the shape is INVALID_REQUEST', () => {
  refusal(() => PlaceOrder({ ...validOrder(), orderId: 3 }), /orderId must be a string/, 'orderId');
  refusal(() => PlaceOrder({ ...validOrder(), quantity: 1.5 }), /quantity must be a safe integer/, 'quantity');
  refusal(() => PlaceOrder({ ...validOrder(), quantity: 2 ** 53 }), /quantity must be a safe integer/, 'quantity');
  refusal(() => PlaceOrder({ ...validOrder(), quantity: 3n }), /quantity must be a safe integer/, 'quantity');
  refusal(() => PlaceOrder({ ...validOrder(), placedAt: '2026-01-01' }), /placedAt must be a valid Date/, 'placedAt');
  refusal(() => PlaceOrder({ ...validOrder(), placedAt: new Date(Number.NaN) }), /placedAt must be a valid Date/);
  refusal(() => PlaceOrder({ ...validOrder(), note: 3 }), /note must be a string/, 'note');
  refusal(() => PlaceOrder({ ...validOrder(), tags: 'a' }), /tags must be an array/, 'tags');
  refusal(() => PlaceOrder({ ...validOrder(), tags: ['a', 2] }), /tags\[1\] must be a string/, 'tags[1]');
  refusal(() => PlaceOrder({ ...validOrder(), attributes: new Map() }), /attributes must be a plain object/);
  refusal(() => PlaceOrder({ ...validOrder(), extra: new Date() }), /extra must be a JSON value/, 'extra');
  refusal(() => PlaceOrder({ ...validOrder(), extra: 3n }), /extra must be a JSON value/, 'extra');
  refusal(() => PlaceOrder({ ...validOrder(), extra: { bad: undefined } }), /extra.bad must be a JSON value/);
  const cyclic = {};
  cyclic.self = cyclic;
  refusal(() => PlaceOrder({ ...validOrder(), extra: cyclic }), /extra.self must not be cyclic/);
});

test('a nested integer is safe and is refused when it is not', () => {
  const Nested = message('fixtures.Nested', {
    shape: t.object({ lines: t.array(t.object({ quantity: t.integer() })) }),
  });
  Nested({ lines: [{ quantity: 1 }, { quantity: Number.MAX_SAFE_INTEGER }] });
  refusal(
    () => Nested({ lines: [{ quantity: 1 }, { quantity: 2 ** 53 }] }),
    /lines\[1\].quantity must be a safe integer/,
    'lines[1].quantity',
  );
  refusal(() => Nested({ lines: [{ quantity: 3n }] }), /lines\[0\].quantity must be a safe integer/);
});

test('a missing required field and an unknown field are refused', () => {
  const { orderId, ...withoutId } = validOrder();
  refusal(() => PlaceOrder(withoutId), /orderId is required/, 'orderId');
  refusal(() => PlaceOrder({ ...validOrder(), unknown: 1 }), /unknown is not a field of this message/, 'unknown');
});

test('nullable and optional fields may be absent, null is kept, and a required field is not undefined', () => {
  const { note, express, ...withoutNullable } = validOrder();
  const value = PlaceOrder(withoutNullable);
  assert.ok(!Object.hasOwn(value, 'note'));
  assert.ok(!Object.hasOwn(value, 'express'));
  const withNull = PlaceOrder({ ...withoutNullable, note: null });
  assert.equal(withNull.note, null);
  refusal(() => PlaceOrder({ ...withoutNullable, note: undefined, quantity: undefined }), /quantity is required/);
  refusal(() => PlaceOrder({ ...validOrder(), note: undefined, orderId: undefined }), /orderId is required/);
});

test('the codec normalises -0 to 0 for integer and number fields', () => {
  const value = PlaceOrder({ ...validOrder(), quantity: -0, price: -0 });
  assert.ok(Object.is(value.quantity, 0));
  assert.ok(Object.is(value.price, 0));
  const wire = new TextDecoder().decode(encodeMessageValue(PlaceOrder, value));
  assert.match(wire, /"quantity":0/);
  assert.match(wire, /"price":0/);
});

test('a set refuses duplicate wire values and a bytes field needs a Uint8Array', () => {
  const Doc = message('fixtures.Doc', {
    shape: t.object({ tags: t.set(t.object({ id: t.string() })), data: t.bytes() }),
  });
  Doc({ tags: new Set([{ id: 'a' }]), data: Uint8Array.of(1) });
  refusal(
    () => Doc({ tags: new Set([{ id: 'a' }, { id: 'a' }]), data: Uint8Array.of(1) }),
    /tags\[1\] must be unique/,
    'tags[1]',
  );
  refusal(() => Doc({ tags: new Set(), data: [1, 2] }), /data must be a Uint8Array/, 'data');
});

test('a UUID field is a canonical UUID string and an enum is one of its values', () => {
  const Doc = message('fixtures.Doc', {
    shape: t.object({ id: t.uuid(), priority: t.enum(['low', 'high']) }),
  });
  Doc({ id: '12345678-1234-5678-1234-567812345678', priority: 'low' });
  Doc({ id: 'ABCDEF01-2345-6789-ABCD-EF0123456789', priority: 'high' });
  refusal(() => Doc({ id: 'not-a-uuid', priority: 'low' }), /id must be a UUID string/, 'id');
  refusal(() => Doc({ id: '12345678-1234-5678-1234-567812345678', priority: 'normal' }), /priority must be one of/);
});

test('a top-level array and a top-level any-JSON value build and encode', () => {
  const List = message('fixtures.List', { shape: t.array(t.integer()) });
  assert.deepEqual(List([1, 2, 3]), [1, 2, 3]);
  assert.equal(new TextDecoder().decode(encodeMessageValue(List, [1, 2, 3])), '[1,2,3]');
  refusal(() => List('nope'), /the payload must be an array/);
  const Any = message('fixtures.Any', { shape: t.anyJson() });
  assert.deepEqual(Any({ a: [1, null] }), { a: [1, null] });
  assert.equal(new TextDecoder().decode(encodeMessageValue(Any, { a: [1, null] })), '{"a":[1,null]}');
  refusal(() => Any(undefined), /must be a JSON value/);
});

test('a map or any-JSON key named __proto__ stays an own property', () => {
  const Doc = message('fixtures.Doc', { shape: t.object({ values: t.map(t.string()), any: t.anyJson() }) });
  const source = JSON.parse('{"__proto__":"x","constructor":"y"}');
  const value = Doc({ values: source, any: source });
  assert.equal(Object.getPrototypeOf(value.values), Object.prototype);
  assert.ok(Object.hasOwn(value.values, '__proto__'));
  assert.equal(Object.getOwnPropertyDescriptor(value.values, '__proto__')?.value, 'x');
  assert.equal(Object.getPrototypeOf(value.any), Object.prototype);
  assert.ok(Object.hasOwn(value.any, '__proto__'));
  const wire = JSON.parse(new TextDecoder().decode(encodeMessageValue(Doc, value)));
  assert.equal(Object.getOwnPropertyDescriptor(wire.values, '__proto__')?.value, 'x');
  assert.equal(Object.getOwnPropertyDescriptor(wire.any, '__proto__')?.value, 'x');
});

test('a response override is kept byte for byte, checked like the payload one', () => {
  const text = '{ "title" : "t.Answer",\n  "type" : "object" }';
  const Answer = message('t.Question', { shape: t.object({}), responseSchema: text });
  assert.equal(Answer.responseSchema, text);
  assert.equal(new TextDecoder().decode(Answer.responseSchemaBytes), text);
  assert.equal(Answer.responseSchemaOverride, true);
  assert.equal(Answer.schemaOverride, false);
  assert.match(Answer.schema, /"title":"t.Question"/);

  assert.throws(
    () => message('t.Bad', { shape: t.object({}), responseSchema: '{"title":"t.Bad"} {}' }),
    /not valid JSON/,
  );
  assert.throws(
    () => message('t.Bad', { shape: t.object({}), responseSchema: new Uint8Array([0x7b, 0xff, 0x7d]) }),
    /not valid UTF-8/,
  );
});

test('a recursive shape with an override is refused before a value is walked forever', () => {
  const node = { kind: 'object', fields: {} };
  node.fields.self = node;
  const Node = message('t.Node', {
    shape: node,
    schema: '{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"t.Node"}',
  });
  const value = {};
  value.self = value;
  assert.throws(() => Node(value), /recursive/);
});

// ---- versions, names and shapes -------------------------------------------------------------

test('a version is a positive 32-bit integer, 1 by default', () => {
  assert.equal(message('t.Default', { shape: t.object({}) }).version, 1);
  assert.equal(message('t.Max', { version: 0xffffffff, shape: t.object({}) }).version, 0xffffffff);
  for (const version of [0, -1, 1.5, Number.NaN, 0x100000000]) {
    assert.throws(() => message('t.Bad', { version, shape: t.object({}) }), /version is a positive 32-bit integer/);
  }
});

test('a message needs a name and a shape', () => {
  assert.throws(() => message('', { shape: t.object({}) }), /non-empty type name/);
  assert.throws(() => message('t.Bad', { shape: {} }), /needs a shape/);
});

test('the shape builder refuses an enum that is empty, repeated or not strings', () => {
  assert.throws(() => t.enum([]), /at least one value/);
  assert.throws(() => t.enum(['a', 'a']), /repeated/);
  assert.throws(() => t.enum(['a', 1]), /must be strings/);
});

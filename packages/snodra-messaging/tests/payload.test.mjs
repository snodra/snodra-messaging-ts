import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeObjectPayload, encodeObjectPayload } from '../src/internal/payload.ts';

const bytes = (text) => new TextEncoder().encode(text);

test('reads and writes UTF-8 JSON object bytes with wire property names', () => {
  const payload = { orderId: 'café-📦', quantity: 3, unitPrice: 1.25 };
  const wire = bytes('{"orderId":"café-📦","quantity":3,"unitPrice":1.25}');
  assert.deepEqual(encodeObjectPayload(payload, ['quantity']), wire);
  assert.deepEqual(decodeObjectPayload(wire, ['quantity']), payload);
  assert.deepEqual(encodeObjectPayload({}, []), bytes('{}'));
});

const quantity = (token) => decodeObjectPayload(bytes(`{"quantity":${token}}`), ['quantity']).quantity;

for (const [token, expected] of [
  ['9007199254740991', Number.MAX_SAFE_INTEGER],
  ['-9007199254740991', Number.MIN_SAFE_INTEGER],
  ['90071992547409910e-1', Number.MAX_SAFE_INTEGER],
  ['-12.00', -12],
  ['1.20e1', 12],
  ['0e-9999', 0],
  ['-0', 0],
  ['0.000', 0],
  ['1e000000000', 1],
  ['1e+000000001', 10],
  ['-1e-000000000', -1],
  ['9.007199254740991e15', Number.MAX_SAFE_INTEGER],
]) {
  test(`reads exact integer ${token} and writes its value`, () => {
    assert.equal(quantity(token), expected);
    assert.deepEqual(encodeObjectPayload({ quantity: expected }, ['quantity']), bytes(`{"quantity":${expected}}`));
  });
}

for (const token of [
  '9007199254740992',
  '-9007199254740992',
  '9007199254740993',
  '1e1000',
  '1.5',
  '9007199254740991.1',
  '-9007199254740991.1',
  '1.00000000000000001',
  '1e-999',
  '"3"',
  'null',
  'true',
  '[]',
  '{}',
]) {
  test(`refuses ${token} in an integer field before rounding or coercion`, () => {
    assert.throws(() => quantity(token), /integer/i);
  });
}

for (const value of [2 ** 53, -(2 ** 53), 1.5, NaN, Infinity, '3', null, 3n, undefined]) {
  test(`refuses to write ${typeof value} ${value} as an integer`, () => {
    assert.throws(() => encodeObjectPayload({ quantity: value }, ['quantity']), /integer/i);
  });
}

test('requires a declared integer as an own top-level property', () => {
  assert.throws(() => decodeObjectPayload(bytes('{}'), ['constructor']), /integer/i);
  assert.throws(() => encodeObjectPayload({}, ['constructor']), /integer/i);
});

test('requires a declared integer field to be enumerable so it reaches the bytes', () => {
  const value = {};
  Object.defineProperty(value, 'quantity', { value: 3, enumerable: false });
  assert.throws(() => encodeObjectPayload(value, ['quantity']), /integer/i);
});

test('does not impose the integer rule on other properties or a nested namesake', () => {
  const value = { quantity: 3, total: 1.5, metadata: { quantity: 'untyped' } };
  assert.deepEqual(decodeObjectPayload(encodeObjectPayload(value, ['quantity']), ['quantity']), value);
});

test('refuses a toJSON result that is not the validated payload', () => {
  for (const [label, result] of [
    ['another object', { quantity: 1.5 }],
    ['an object without the field', {}],
    ['a number', 5],
    ['null', null],
    ['a string', 'not an object'],
    ['undefined', undefined],
  ]) {
    const payload = { quantity: 3, toJSON: () => result };
    assert.throws(() => encodeObjectPayload(payload, ['quantity']), /JSON|integer/i, label);
  }
});

test('refuses a getter that changes after the validation read', () => {
  let reads = 0;
  const payload = {
    get quantity() {
      reads += 1;
      return reads === 1 ? 3 : 1.5;
    },
  };
  assert.throws(() => encodeObjectPayload(payload, ['quantity']), /integer/i);
});

test('refuses to write a value that is not a plain JSON object', () => {
  assert.throws(() => encodeObjectPayload(new Date(0), []), /object/);
  assert.throws(() => encodeObjectPayload(new Map(), []), /object/);
  const bare = Object.create(null);
  bare.quantity = 3;
  assert.deepEqual(encodeObjectPayload(bare, ['quantity']), bytes('{"quantity":3}'));
});

test('omits an undeclared undefined field, like an absent field', () => {
  const value = { name: 'order', quantity: 3, note: undefined };
  assert.deepEqual(encodeObjectPayload(value, ['quantity']), bytes('{"name":"order","quantity":3}'));
});

test('strips a leading UTF-8 BOM', () => {
  const withBom = Uint8Array.of(0xef, 0xbb, 0xbf, ...bytes('{"quantity":3}'));
  assert.deepEqual(decodeObjectPayload(withBom, ['quantity']), { quantity: 3 });
});

test('keeps the last value of a duplicate key', () => {
  assert.deepEqual(decodeObjectPayload(bytes('{"quantity":1,"quantity":2}'), ['quantity']), { quantity: 2 });
  assert.deepEqual(decodeObjectPayload(bytes('{"quantity":9007199254740993,"quantity":2}'), ['quantity']), {
    quantity: 2,
  });
});

test('refuses malformed UTF-8 rather than delivering a replacement character', () => {
  const invalid = Uint8Array.of(...bytes('{"name":"'), 0xff, ...bytes('"}'));
  assert.throws(() => decodeObjectPayload(invalid, []));
});

test('refuses malformed JSON and non-object roots in object payloads', () => {
  for (const text of ['{"x":', '', 'null', '1', '[]', '"text"']) {
    assert.throws(() => decodeObjectPayload(bytes(text), []));
  }
  for (const value of [undefined, null, [], 1]) assert.throws(() => encodeObjectPayload(value, []));
});

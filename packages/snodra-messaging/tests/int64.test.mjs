import assert from 'node:assert/strict';
import test from 'node:test';
import { message, t } from '../dist/index.js';
import { decodeMessageValue, encodeMessageValue } from '../dist/message.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

test('anInt64FieldKeepsEveryDigit', () => {
  const Counter = message('fixtures.Counter', {
    shape: t.object({ count: t.int64(), note: t.optional(t.string()) }),
  });
  const value = Counter({ count: 9007199254740993n });
  assert.equal(value.count, 9007199254740993n);
  assert.equal(typeof value.count, 'bigint');
  const bytes = encodeMessageValue(Counter, value);
  assert.equal(decoder.decode(bytes), '{"count":9007199254740993,"note":null}');
  const decoded = decodeMessageValue(Counter, bytes);
  assert.equal(decoded.count, 9007199254740993n);
  assert.deepEqual(decoded, { count: 9007199254740993n });

  // Positive and negative bounds, ordinary integers and integer-valued forms decode exactly.
  for (const [text, expected] of [
    ['0', 0n],
    ['42', 42n],
    ['-42', -42n],
    ['9223372036854775807', 9223372036854775807n],
    ['-9223372036854775808', -9223372036854775808n],
    ['9007199254740993.0', 9007199254740993n],
    ['9.007199254740993e15', 9007199254740993n],
  ]) {
    const token = `{"count":${text}}`;
    assert.equal(decodeMessageValue(Counter, encoder.encode(token)).count, expected, text);
  }

  // A plain number is never accepted as an int64 field, and an int64 field needs a bigint.
  assert.throws(() => Counter({ count: Number.MAX_SAFE_INTEGER + 1 }), /count must be a 64-bit integer/);
  assert.throws(() => Counter({ count: 42 }), /count must be a 64-bit integer/);
  assert.throws(() => Counter({ count: 2n ** 63n }), /count must be within the signed 64-bit range/);
  assert.throws(() => Counter({ count: -(2n ** 63n) - 1n }), /count must be within the signed 64-bit range/);
  assert.throws(() => decodeMessageValue(Counter, encoder.encode('{"count":"42"}')), /count must be a 64-bit/);
  assert.throws(() => decodeMessageValue(Counter, encoder.encode('{"count":42.5}')), /count must be a 64-bit/);
  assert.throws(
    () => decodeMessageValue(Counter, encoder.encode('{"count":9223372036854775808}')),
    /count must be a 64-bit/,
  );

  // A plain integer field keeps its number behaviour and the generated schema is unchanged.
  const Plain = message('fixtures.Plain', {
    shape: t.object({ count: t.integer(), big: t.int64() }),
  });
  assert.equal(JSON.parse(Plain.schema).properties.count.type, 'integer');
  assert.equal(JSON.parse(Plain.schema).properties.big.type, 'integer');
  const mixed = Plain({ count: 3, big: 9007199254740993n });
  assert.equal(mixed.count, 3);
  assert.equal(mixed.big, 9007199254740993n);
  assert.equal(decoder.decode(encodeMessageValue(Plain, mixed)), '{"count":3,"big":9007199254740993}');
  assert.throws(() => Plain({ count: Number.MAX_SAFE_INTEGER + 1, big: 1n }), /count must be a safe integer/);

  // Nested fields of an array or object keep every digit too.
  const Nested = message('fixtures.Nested', {
    shape: t.object({ lines: t.array(t.object({ amount: t.int64() })) }),
  });
  const nested = Nested({ lines: [{ amount: 2n ** 53n + 1n }] });
  assert.equal(decoder.decode(encodeMessageValue(Nested, nested)), '{"lines":[{"amount":9007199254740993}]}');
  assert.equal(decodeMessageValue(Nested, encodeMessageValue(Nested, nested)).lines[0].amount, 9007199254740993n);
});

import assert from 'node:assert/strict';
import test from 'node:test';
import { InvalidRequestError } from '../dist/index.js';
import { decodeMessageValue, definitionOfValue, encodeMessageValue, message } from '../dist/message.js';
import { t } from '../dist/shape.js';

const encoder = new TextEncoder();

const Doc = message('fixtures.Doc', {
  shape: t.object({
    name: t.string(),
    count: t.integer(),
    at: t.timestamp(),
    data: t.bytes(),
    tags: t.set(t.string()),
    counts: t.map(t.integer()),
    note: t.nullable(t.string()),
    extra: t.optional(t.boolean()),
    nested: t.object({ id: t.integer() }),
  }),
});

const doc = () =>
  Doc({
    name: 'one',
    count: 2,
    at: new Date('2026-02-03T04:05:06.000Z'),
    data: Uint8Array.of(0, 1, 2, 253, 254, 255),
    tags: new Set(['a', 'b']),
    counts: { a: 1, b: 2 },
    note: null,
    nested: { id: 7 },
  });

test('a decoded payload is the same native value the definition built', () => {
  const value = doc();
  const decoded = decodeMessageValue(Doc, encodeMessageValue(Doc, value));
  assert.deepEqual(decoded, value);
  assert.ok(decoded.at instanceof Date);
  assert.ok(decoded.data instanceof Uint8Array);
  assert.ok(decoded.tags instanceof Set);
});

test('a top-level integer keeps its exact value from the JSON token', () => {
  const Count = message('fixtures.Count', { shape: t.object({ count: t.integer() }) });
  assert.deepEqual(decodeMessageValue(Count, encoder.encode('{"count":1.20e1}')), { count: 12 });
  assert.throws(
    () => decodeMessageValue(Count, encoder.encode('{"count":9007199254740993}')),
    (error) => error instanceof InvalidRequestError && error.code === 'INVALID_REQUEST',
  );
});

test('unknown fields are ignored on read, as the payload specification says', () => {
  const wire = JSON.parse(new TextDecoder().decode(encodeMessageValue(Doc, doc())));
  wire.unknown = 'ignored';
  wire.nested.unknown = 'ignored too';
  const decoded = decodeMessageValue(Doc, encoder.encode(JSON.stringify(wire)));
  assert.equal(Object.hasOwn(decoded, 'unknown'), false);
  assert.equal(Object.hasOwn(decoded.nested, 'unknown'), false);
});

test('a missing required field or a wrong type is INVALID_REQUEST with its path', () => {
  const wire = JSON.parse(new TextDecoder().decode(encodeMessageValue(Doc, doc())));
  delete wire.name;
  assert.throws(
    () => decodeMessageValue(Doc, encoder.encode(JSON.stringify(wire))),
    (error) => error instanceof InvalidRequestError && error.path === 'name',
  );

  const wrong = JSON.parse(new TextDecoder().decode(encodeMessageValue(Doc, doc())));
  wrong.name = 5;
  assert.throws(
    () => decodeMessageValue(Doc, encoder.encode(JSON.stringify(wrong))),
    (error) => error instanceof InvalidRequestError && error.path === 'name',
  );

  const badInteger = JSON.parse(new TextDecoder().decode(encodeMessageValue(Doc, doc())));
  badInteger.count = 'two';
  assert.throws(
    () => decodeMessageValue(Doc, encoder.encode(JSON.stringify(badInteger))),
    (error) => error instanceof InvalidRequestError && error.code === 'INVALID_REQUEST',
  );
});

test('malformed UTF-8, malformed JSON and bad base64 are refused', () => {
  assert.throws(
    () => decodeMessageValue(Doc, Uint8Array.of(0xff)),
    (error) => error instanceof InvalidRequestError && error.code === 'INVALID_REQUEST',
  );
  assert.throws(
    () => decodeMessageValue(Doc, encoder.encode('{')),
    (error) => error instanceof InvalidRequestError && error.code === 'INVALID_REQUEST',
  );
  const wire = JSON.parse(new TextDecoder().decode(encodeMessageValue(Doc, doc())));
  wire.data = 'not base64!';
  assert.throws(
    () => decodeMessageValue(Doc, encoder.encode(JSON.stringify(wire))),
    (error) => error instanceof InvalidRequestError && error.path === 'data',
  );
});

test('a built value carries its definition, and a plain value does not', () => {
  const value = doc();
  assert.equal(definitionOfValue(value), Doc);
  assert.equal(definitionOfValue({ ...value }), undefined);
  assert.equal(definitionOfValue('one'), undefined);
  assert.equal(definitionOfValue(null), undefined);
});

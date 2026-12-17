import assert from 'node:assert/strict';
import test from 'node:test';
import { InvalidRequestError, message, t } from '../dist/index.js';
import { decodeMessageValue, encodeMessageValue } from '../dist/message.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const decode = (definition, text) => decodeMessageValue(definition, encoder.encode(text));
const encode = (definition, value) => decoder.decode(encodeMessageValue(definition, value));

test('an optional field given null reads as absent, for every field type including int64', () => {
  const Optional = message('fixtures.Optional', {
    shape: t.object({
      count: t.optional(t.integer()),
      big: t.optional(t.int64()),
      text: t.optional(t.string()),
      flag: t.optional(t.boolean()),
      ratio: t.optional(t.number()),
      at: t.optional(t.timestamp()),
      bytes: t.optional(t.bytes()),
      color: t.optional(t.enum(['RED', 'BLUE'])),
      tags: t.optional(t.set(t.string())),
      nested: t.optional(t.object({ id: t.integer() })),
      note: t.optional(t.nullable(t.string())),
    }),
  });
  for (const payload of [
    '{"count":null,"big":null,"text":null,"flag":null,"ratio":null,"at":null,"bytes":null,"color":null,"tags":null,"nested":null}',
  ]) {
    const decoded = decode(Optional, payload);
    assert.deepEqual(decoded, {});
  }
  assert.deepEqual(decode(Optional, '{"note":null}'), { note: null });
  const Required = message('fixtures.Required', { shape: t.object({ count: t.integer() }) });
  assert.throws(() => decode(Required, '{"count":null}'), InvalidRequestError);
  assert.throws(() => decode(Required, '{}'), InvalidRequestError);
  assert.throws(() => decode(Optional, 'null'), InvalidRequestError);
  // An optional field given null by the caller is absent too.
  assert.deepEqual(Optional({ count: null, big: null, text: null }), {});
});

test('an optional field without a value is left out while a nullable one is written null', () => {
  const Optional = message('fixtures.OptionalWritten', {
    shape: t.object({
      count: t.optional(t.integer()),
      big: t.optional(t.int64()),
      text: t.optional(t.string()),
      nested: t.optional(t.object({ id: t.string() })),
      tags: t.optional(t.set(t.string())),
      labels: t.optional(t.map(t.integer())),
      note: t.optional(t.nullable(t.string())),
    }),
  });
  assert.equal(encode(Optional, {}), '{}');
  assert.equal(encode(Optional, Optional({})), '{}', 'a value the definition built leaves absent optionals out too');
  assert.equal(
    encode(Optional, {
      count: 1,
      big: 9007199254740993n,
      nested: { id: 'i' },
      tags: new Set(['a']),
      labels: { x: 2 },
      note: null,
    }),
    '{"count":1,"big":9007199254740993,"nested":{"id":"i"},"tags":["a"],"labels":{"x":2},"note":null}',
  );
  const Outer = message('fixtures.OptionalOuter', {
    shape: t.object({
      inner: t.object({
        count: t.optional(t.integer()),
        big: t.optional(t.int64()),
        items: t.array(t.object({ n: t.optional(t.integer()) })),
      }),
    }),
  });
  assert.equal(encode(Outer, { inner: { items: [{}] } }), '{"inner":{"items":[{}]}}');
  const InMap = message('fixtures.OptionalMap', {
    shape: t.object({ entries: t.map(t.object({ n: t.optional(t.integer()) })) }),
  });
  assert.equal(encode(InMap, { entries: { a: {} } }), '{"entries":{"a":{}}}');

  const Nullable = message('fixtures.NullableWritten', {
    shape: t.object({
      note: t.nullable(t.string()),
      other: t.nullable(t.int64()),
      inner: t.object({ zip: t.nullable(t.string()), show: t.optional(t.boolean()) }),
    }),
  });
  assert.equal(
    encode(Nullable, { inner: {} }),
    '{"note":null,"other":null,"inner":{"zip":null}}',
    'an absent nullable field is written as null; optional fields stay out',
  );
  assert.equal(
    encode(Nullable, { note: 'x', other: 9007199254740993n, inner: { zip: 'z', show: true } }),
    '{"note":"x","other":9007199254740993,"inner":{"zip":"z","show":true}}',
  );
  const Required = message('fixtures.RequiredNullWritten', { shape: t.object({ count: t.integer() }) });
  assert.throws(() => Required({ count: null }), InvalidRequestError, 'a required non-nullable field refuses null');
});

test('nested object and array integers validate their exact source token, never a rounded number', () => {
  const Nested = message('fixtures.NestedInteger', {
    shape: t.object({ n: t.object({ j: t.integer() }), values: t.array(t.integer()) }),
  });
  assert.deepEqual(decode(Nested, '{"n":{"j":3},"values":[1,2]}'), { n: { j: 3 }, values: [1, 2] });
  assert.deepEqual(decode(Nested, '{"n":{"j":1.5e1},"values":[2.0,1e1]}'), {
    n: { j: 15 },
    values: [2, 10],
  });
  for (const bad of [
    '{"n":{"j":4503599627370496.5},"values":[]}',
    '{"n":{"j":1},"values":[4503599627370496.5]}',
    '{"n":{"j":-4503599627370496.5},"values":[]}',
    '{"n":{"j":4503599627370497.5},"values":[]}',
  ]) {
    assert.throws(() => decode(Nested, bad), InvalidRequestError, bad);
  }
});

test('a timestamp follows the table: zones, at most nine fraction digits, no comma, no bare dates', () => {
  const Event = message('fixtures.Event', { shape: t.object({ at: t.timestamp() }) });
  for (const bad of [
    '"2026-10-28T14:03:22"',
    '"2026-10-28T14:03:22.1234567891Z"',
    '"2026-10-28T14:03:22,123Z"',
    '1761660202',
    '"not a date"',
    '"2026-02-30T00:00:00Z"',
  ]) {
    assert.throws(() => decode(Event, `{"at":${bad}}`), InvalidRequestError, bad);
  }
  assert.equal(decode(Event, '{"at":"2026-10-28T14:03:22Z"}').at.getTime(), Date.UTC(2026, 9, 28, 14, 3, 22));
  assert.equal(
    decode(Event, '{"at":"2026-10-28T14:03:22.123456789Z"}').at.getTime(),
    Date.UTC(2026, 9, 28, 14, 3, 22, 123),
  );
  assert.equal(decode(Event, '{"at":"2026-10-28T16:03:22+02:00"}').at.getTime(), Date.UTC(2026, 9, 28, 14, 3, 22));
  assert.equal(decode(Event, '{"at":"2026-10-28T09:03:22-05:00"}').at.getTime(), Date.UTC(2026, 9, 28, 14, 3, 22));
  assert.equal(
    encode(Event, { at: new Date(Date.UTC(2026, 9, 28, 14, 3, 22)) }),
    '{"at":"2026-10-28T14:03:22Z"}',
    'a whole second is written without a fraction',
  );
  assert.equal(
    encode(Event, { at: new Date(Date.UTC(2026, 9, 28, 14, 3, 22, 120)) }),
    '{"at":"2026-10-28T14:03:22.120Z"}',
    'a fraction is written in three digits',
  );
});

test('a set refuses a repeated item on read, after converting each item to its native value', () => {
  const Tags = message('fixtures.Tags', { shape: t.object({ tags: t.set(t.integer()) }) });
  assert.deepEqual(decode(Tags, '{"tags":[2,1]}').tags, new Set([2, 1]));
  for (const bad of ['{"tags":[1,2,1]}', '{"tags":[1,1.0]}']) {
    assert.throws(() => decode(Tags, bad), InvalidRequestError, bad);
  }
  const Objects = message('fixtures.TagObjects', { shape: t.object({ items: t.set(t.object({ id: t.string() })) }) });
  assert.throws(() => decode(Objects, '{"items":[{"id":"a"},{"id":"a"}]}'), InvalidRequestError);
  const Bigs = message('fixtures.TagBigs', { shape: t.object({ bigs: t.set(t.int64()) }) });
  assert.throws(() => decode(Bigs, '{"bigs":[9007199254740993,9007199254740993]}'), InvalidRequestError);
});

test('an enum, bytes and floats refuse what the table refuses', () => {
  const Doc = message('fixtures.Doc', {
    shape: t.object({ color: t.enum(['RED', 'BLUE']), data: t.bytes(), ratio: t.number() }),
  });
  assert.equal(decode(Doc, '{"color":"RED","data":"AQIDBA==","ratio":1.5}').color, 'RED');
  for (const bad of [
    '{"color":0,"data":"AQIDBA==","ratio":1}',
    '{"color":"red","data":"AQIDBA==","ratio":1}',
    '{"color":"RED","data":"AQIDBA","ratio":1}',
    '{"color":"RED","data":"AQID BA==","ratio":1}',
    '{"color":"RED","data":"-_-_","ratio":1}',
    '{"color":"RED","data":[1,2,3,4],"ratio":1}',
    '{"color":"RED","data":"AQIDBA==","ratio":"NaN"}',
    '{"color":"RED","data":"AQIDBA==","ratio":NaN}',
  ]) {
    assert.throws(() => decode(Doc, bad), InvalidRequestError, bad);
  }
  for (const value of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
    assert.throws(() => Doc({ color: 'RED', data: Uint8Array.of(1, 2, 3, 4), ratio: value }), InvalidRequestError);
  }
  assert.equal(
    encode(Doc, { color: 'RED', data: Uint8Array.of(1, 2, 3, 4), ratio: 1 }),
    '{"color":"RED","data":"AQIDBA==","ratio":1}',
  );
});

test('integers keep the table rules, plain numbers beyond 2^53 refused and int64 exact', () => {
  const Counts = message('fixtures.Counts', { shape: t.object({ small: t.integer(), big: t.int64() }) });
  assert.deepEqual(decode(Counts, '{"small":1.20e1,"big":9007199254740993}'), {
    small: 12,
    big: 9007199254740993n,
  });
  for (const bad of [
    '{"small":1.5,"big":1}',
    '{"small":1.5e0,"big":1}',
    '{"small":"3","big":1}',
    '{"small":true,"big":1}',
    '{"small":9007199254740992,"big":1}',
    '{"small":1,"big":9223372036854775808}',
    '{"small":1,"big":1e20}',
  ]) {
    assert.throws(() => decode(Counts, bad), InvalidRequestError, bad);
  }
  assert.equal(encode(Counts, { small: 100, big: 9007199254740993n }), '{"small":100,"big":9007199254740993}');
});

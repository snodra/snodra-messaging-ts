import assert from 'node:assert/strict';
import test from 'node:test';
import {
  checkOutboxPayload,
  MAX_PAYLOAD_DEPTH,
  MessageStoreError,
  MessageStoreInvalidMessageError,
} from '../dist/index.js';

// The outbox payload contract every store shares: JSON, an object at most MAX_PAYLOAD_DEPTH deep
// as MySQL's JSON_DEPTH counts, no lone surrogate escape, no number a double cannot hold, and
// every integer inside the range a JavaScript number holds (SG-1). The check refuses on its own,
// before a store is handed the bytes, so a store never holds what another store would refuse.

const TYPE = 'conformance.Invalid';
const encoder = new TextEncoder();

/** The payload's bytes: `text` as UTF-8, or the bytes themselves. */
function bytes(payload) {
  return typeof payload === 'string' ? encoder.encode(payload) : payload;
}

/** `payload` for a message, cut so a failing assertion stays readable. */
function shown(payload) {
  if (typeof payload !== 'string') {
    return `<${[...payload].map((byte) => byte.toString(16).padStart(2, '0')).join(' ')}>`;
  }
  return payload.length > 80 ? `${payload.slice(0, 80)}…` : payload;
}

/** A JSON object `depth` deep as MySQL's JSON_DEPTH counts it: `{"a":1}` is 2. */
function nested(depth) {
  const objects = depth - 1;
  return `${'{"a":'.repeat(objects)}1${'}'.repeat(objects)}`;
}

/** The error `checkOutboxPayload` raises for `payload`, or a failure when it accepts it. */
function refusal(payload, type = TYPE) {
  try {
    checkOutboxPayload(type, bytes(payload));
  } catch (error) {
    return error;
  }
  assert.fail(`the payload ${shown(payload)} was accepted`);
}

/** Asserts that `payload` is refused with `MessageStoreInvalidMessageError` naming `type`. */
function assertRefused(payload, pattern, type = TYPE) {
  const error = refusal(payload, type);
  assert.ok(error instanceof MessageStoreInvalidMessageError, `${shown(payload)}: ${error?.name}`);
  assert.ok(error instanceof MessageStoreError);
  assert.equal(error.name, 'MessageStoreInvalidMessageError');
  assert.equal(error.code, 'STORE_INVALID_MESSAGE');
  assert.match(error.message, /^invalid message: /);
  assert.ok(error.message.includes(`'${type}'`), `the refusal names the event type '${type}': ${error.message}`);
  assert.match(error.message, pattern);
}

/** Asserts that `payload` is accepted, and that the check returns nothing. */
function assertAccepted(payload, type = TYPE) {
  const given = bytes(payload);
  const before = [...given];
  assert.equal(checkOutboxPayload(type, given), undefined, `${shown(payload)} is accepted`);
  assert.deepEqual([...given], before, 'the check never changes the bytes');
}

test('the deepest payload every store keeps is accepted and one deeper is refused', () => {
  assert.equal(MAX_PAYLOAD_DEPTH, 100);
  // MySQL's JSON_DEPTH: a scalar or an empty object or array is 1, a non-empty one 1 + its
  // deepest member.
  for (const payload of ['{}', '{"a":1}', '{"a":[]}', '{"a":[1]}', '{"a":{"b":1}}', '{"a":[{"b":1}]}']) {
    assertAccepted(payload);
  }
  assertAccepted(nested(MAX_PAYLOAD_DEPTH));
  assertRefused(
    nested(MAX_PAYLOAD_DEPTH + 1),
    /is 101 deep \(JSON depth\), deeper than the 100 every store keeps, so it cannot be an outbox entry/,
  );
});

test('a payload thousands deep is still refused as too deep, never as text that is not JSON', () => {
  // A parser can give up on a document thousands deep before the depth check runs; the refusal must
  // still name the depth a caller can act on, not the parser's own limit.
  assertRefused(nested(20_000), /is 20000 deep \(JSON depth\), deeper than the 100 every store keeps/);
});

test('a number no double holds is refused, wherever it sits', () => {
  for (const payload of ['{"n":1e400}', '{"n":-1e400}', '{"a":[1,{"b":2e308}]}', '{"n":1E400}']) {
    assertRefused(payload, /which no double holds, so it cannot be an outbox entry/);
  }
  // A decimal, an exponent within the range and an underflow that merely rounds to zero are fine.
  for (const payload of ['{"d":1.5}', '{"e":1e30}', '{"e":-2.5e-3}', '{"e":1e-400}', '{"z":-0}']) {
    assertAccepted(payload);
  }
});

test('a lone surrogate escape is refused in a value and in a name, and a pair is accepted', () => {
  for (const payload of ['{"s":"\\ud800"}', '{"s":"\\udc00"}', '{"s":"a\\ud800b"}', '{"\\ud800":1}']) {
    assertRefused(payload, /holds a lone surrogate escape, so it cannot be an outbox entry/);
  }
  // A high surrogate followed by its low one is one character, and so is an emoji written raw.
  for (const payload of ['{"s":"\\ud83d\\ude00"}', '{"s":"😀"}', '{"😀":1}']) {
    assertAccepted(payload);
  }
});

test('a leading byte order mark, bytes that are not UTF-8 and text that is not JSON are refused', () => {
  const marked = new Uint8Array([0xef, 0xbb, 0xbf, ...encoder.encode('{}')]);
  assertRefused(marked, /starts with a byte order mark, so it cannot be an outbox entry/);
  const notUtf8 = new Uint8Array([0x7b, 0x22, 0x73, 0x22, 0x3a, 0x22, 0xff, 0x22, 0x7d]);
  assertRefused(notUtf8, /is not UTF-8, so it cannot be an outbox entry/);
  for (const payload of ['not json', '{"a":1,}', '{} {}', '{"a" 1}', '']) {
    assertRefused(payload, /is not JSON, so it cannot be an outbox entry/);
  }
  // Only a leading one is refused: the character inside a string is the payload's own.
  assertAccepted('{"s":"\ufeff"}');
});

test('a payload that is not a JSON object is refused, naming what it is', () => {
  assertRefused('[1,2]', /is an array, not a JSON object, so it cannot be an outbox entry/);
  assertRefused('"text"', /is a string, not a JSON object/);
  assertRefused('null', /is null, not a JSON object/);
  assertRefused('42', /is a number, not a JSON object/);
  assertRefused('true', /is a boolean, not a JSON object/);
});

test('an integer outside the range a JavaScript number holds is refused (SG-1)', () => {
  for (const payload of [
    '{"n":9007199254740991}',
    '{"n":-9007199254740991}',
    '{"a":[1,{"b":[2,-9007199254740991]}]}',
  ]) {
    assertAccepted(payload);
  }
  for (const payload of [
    '{"n":9007199254740992}',
    '{"n":-9007199254740992}',
    '{"n":18446744073709551615}',
    '{"n":123456789012345678901234567890}',
    '{"a":[1,{"b":[2,-99999999999999999999]}]}',
    // Within a signed 64-bit integer and still refused: the published divergence from the
    // released libraries (Q8), which refuse only outside the 64-bit range.
    '{"n":9223372036854775807}',
  ]) {
    assertRefused(
      payload,
      /holds the integer -?\d+, outside -\(2\^53 - 1\) \.\. 2\^53 - 1, so it cannot be an outbox entry/,
    );
  }
  // The same digits in a string, a decimal and an exponent are fine.
  assertAccepted('{"s":"123456789012345678901234567890","d":1.5,"e":1e30}');
});

test('the check refuses before any store sees the bytes, and names the type it was given', () => {
  // Synchronous, on the bytes alone: no store, no promise, no change to the payload.
  assert.throws(() => checkOutboxPayload('orders.Placed', encoder.encode('[1]')), {
    name: 'MessageStoreInvalidMessageError',
    code: 'STORE_INVALID_MESSAGE',
    message:
      "invalid message: the payload of event 'orders.Placed' is an array, not a JSON object, so it cannot be an outbox entry",
  });
  assertAccepted('{"amount":42}', 'orders.Placed');
  // A refusal is not one type's: the message always names the type it was handed.
  assertRefused('null', /'orders.Shipped'/, 'orders.Shipped');
});

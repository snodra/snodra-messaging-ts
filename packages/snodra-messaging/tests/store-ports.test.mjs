import assert from 'node:assert/strict';
import test from 'node:test';
import {
  isStoreLifecycle,
  letterId,
  MAX_ERROR_MESSAGE_CHARS,
  MessageStoreConflictError,
  MessageStoreError,
  MessageStoreFailedError,
  MessageStoreInvalidMessageError,
  MessageStoreUnsupportedError,
  RESET_KIND,
} from '../dist/index.js';

// The message-store port's values and errors: what a store and the core share beside the
// interfaces themselves.

test('a letter id is <processor>:<source>:<segment>:<position>', () => {
  assert.equal(letterId('orders.projector', 'orders.events', '0', '7'), 'orders.projector:orders.events:0:7');
  // The released stores spell a Kafka letter the same way, with its topic and partition.
  assert.equal(
    letterId('orders.projector', 'orders.events', 'orders.events-2', '1043'),
    'orders.projector:orders.events:orders.events-2:1043',
  );
});

test('a reset is the one control operation kind, and a letter keeps 2000 characters of error', () => {
  assert.equal(RESET_KIND, 'reset');
  assert.equal(MAX_ERROR_MESSAGE_CHARS, 2000);
});

test('every message-store error carries its own stable code, name and message', () => {
  const conflict = new MessageStoreConflictError('two writers');
  assert.equal(conflict.name, 'MessageStoreConflictError');
  assert.equal(conflict.code, 'STORE_CONFLICT');
  assert.equal(conflict.message, 'conflict: two writers');

  const invalid = new MessageStoreInvalidMessageError('not a JSON object');
  assert.equal(invalid.name, 'MessageStoreInvalidMessageError');
  assert.equal(invalid.code, 'STORE_INVALID_MESSAGE');
  assert.equal(invalid.message, 'invalid message: not a JSON object');

  const cause = new Error('connection refused');
  const failed = new MessageStoreFailedError('unreachable', { cause });
  assert.equal(failed.name, 'MessageStoreFailedError');
  assert.equal(failed.code, 'STORE_FAILED');
  assert.equal(failed.message, 'store: unreachable');
  assert.equal(failed.cause, cause);

  const unsupported = new MessageStoreUnsupportedError('deadLetters');
  assert.equal(unsupported.name, 'MessageStoreUnsupportedError');
  assert.equal(unsupported.code, 'STORE_UNSUPPORTED');
  assert.equal(unsupported.message, 'unsupported: deadLetters');
  assert.equal(unsupported.feature, 'deadLetters');

  for (const error of [conflict, invalid, failed, unsupported]) {
    assert.ok(error instanceof MessageStoreError, `${error.name} is a MessageStoreError`);
    assert.ok(error instanceof Error);
  }
  // A failure without a cause carries none, so a caller can tell "no cause" from "a cause".
  assert.equal(new MessageStoreFailedError('unreachable').cause, undefined);
});

test('a store is a lifecycle store only when it has all four lifecycle calls', () => {
  const methods = {
    useClock: () => {},
    initSchema: async () => {},
    checkSchema: async () => {},
    background: async () => {},
  };
  const store = { name: 'stub' };
  const lifecycle = { ...store, ...methods };
  assert.equal(isStoreLifecycle(lifecycle), true);
  assert.equal(isStoreLifecycle(store), false);
  for (const missing of Object.keys(methods)) {
    const partial = { ...lifecycle };
    delete partial[missing];
    assert.equal(isStoreLifecycle(partial), false, `without ${missing}`);
  }
  // A value that is not a function is not a call the application can make.
  assert.equal(isStoreLifecycle({ ...lifecycle, initSchema: true }), false);
});

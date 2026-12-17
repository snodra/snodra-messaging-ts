import assert from 'node:assert/strict';
import test from 'node:test';
import {
  InvalidRequestError,
  NeverSentError,
  NoHandlerError,
  OutcomeUnknownError,
  RemoteHandlerError,
  ReservedHeaderError,
} from 'snodra-messaging';
import { classify } from '../dist/send.js';

test('the contract kinds come from the library typed errors', () => {
  assert.equal(classify(new ReservedHeaderError('authorization is set by the library')).kind, 'refused');
  assert.equal(classify(new NeverSentError()).kind, 'never-sent');
  assert.equal(classify(new OutcomeUnknownError()).kind, 'outcome-unknown');
  assert.equal(classify(new InvalidRequestError('a gap')).code, 'INVALID_REQUEST');
  assert.equal(classify(new Error('cannot decode')).kind, 'local');
});

test('a protocol code keeps its name, message and details', () => {
  const noHandler = classify(new NoHandlerError('orders.PlaceOrder'));
  assert.equal(noHandler.kind, 'code');
  assert.equal(noHandler.code, 'NO_HANDLER');
  assert.equal(noHandler.details, null);

  const failed = classify(new RemoteHandlerError('insufficient stock', { sku: 'a-1' }));
  assert.equal(failed.kind, 'code');
  assert.equal(failed.code, 'HANDLER_ERROR');
  assert.equal(failed.message, 'insufficient stock');
  assert.equal(failed.details, '{"sku":"a-1"}');
});

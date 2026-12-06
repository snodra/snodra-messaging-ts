import assert from 'node:assert/strict';
import test from 'node:test';
import { Error as WireError, ErrorCode as WireErrorCode } from '../dist/hubpb/hub.js';
import {
  CancelledError,
  HandlerBusyError,
  HandlerDisconnectedError,
  HandlerError,
  InvalidRequestError,
  MessageTimeoutError,
  NoHandlerError,
  PermissionDeniedError,
  RemoteHandlerError,
  UnauthenticatedError,
} from '../dist/index.js';
import { errorFromWire, errorToWire } from '../dist/internal/error-wire.js';

const decoder = new TextDecoder();

test('every stable error carries its code, not only its message', () => {
  assert.equal(new NoHandlerError('orders.PlaceOrder').code, 'NO_HANDLER');
  assert.equal(new MessageTimeoutError('orders.PlaceOrder').code, 'TIMEOUT');
  assert.equal(new HandlerDisconnectedError('orders.PlaceOrder').code, 'HANDLER_DISCONNECTED');
  assert.equal(new RemoteHandlerError('failed').code, 'HANDLER_ERROR');
  assert.equal(new UnauthenticatedError().code, 'UNAUTHENTICATED');
  assert.equal(new InvalidRequestError('bad').code, 'INVALID_REQUEST');
  assert.equal(new PermissionDeniedError().code, 'PERMISSION_DENIED');
  assert.equal(new HandlerBusyError('orders.PlaceOrder').code, 'RESOURCE_EXHAUSTED');
  assert.equal(new CancelledError().code, 'CANCELLED');
  assert.equal(new HandlerError('failed').code, 'HANDLER_ERROR');
  assert.equal(new HandlerError('failed', { code: 'PERMISSION_DENIED' }).code, 'PERMISSION_DENIED');
});

test('a handler error keeps its details only with HANDLER_ERROR', () => {
  const details = { orderId: 'o-1', reason: 'out of stock' };
  const wire = errorToWire('r-1', new HandlerError('out of stock', { details }));
  assert.equal(wire.requestId, 'r-1');
  assert.equal(wire.code, WireErrorCode.HANDLER_ERROR);
  assert.equal(wire.message, 'out of stock');
  assert.deepEqual(JSON.parse(decoder.decode(wire.details)), details);

  const denied = errorToWire('r-1', new HandlerError('no', { code: 'PERMISSION_DENIED', details }));
  assert.equal(denied.code, WireErrorCode.PERMISSION_DENIED);
  assert.equal(denied.details.length, 0);
});

test('only a HandlerError chooses the answered code', () => {
  assert.equal(
    errorToWire('r-1', new HandlerError('who are you', { code: 'UNAUTHENTICATED' })).code,
    WireErrorCode.UNAUTHENTICATED,
  );
  assert.equal(
    errorToWire('r-1', new HandlerError('not yours', { code: 'PERMISSION_DENIED' })).code,
    WireErrorCode.PERMISSION_DENIED,
  );
  assert.equal(
    errorToWire('r-1', new HandlerError('bad payload', { code: 'INVALID_REQUEST' })).code,
    WireErrorCode.INVALID_REQUEST,
  );
  assert.equal(errorToWire('r-1', new Error('boom')).code, WireErrorCode.HANDLER_ERROR);
});

test('a received error that escapes a handler answers HANDLER_ERROR, not its own code', () => {
  // A nested call's INVALID_REQUEST is about the request the handler made, not the one it serves;
  // the protocol wants the handler's own failure. Only HandlerError declares a code (Go errors.go).
  const received = errorToWire('r-1', new InvalidRequestError('the payload I sent was refused'));
  assert.equal(received.code, WireErrorCode.HANDLER_ERROR);
  assert.equal(received.message, 'the payload I sent was refused');
  assert.equal(errorToWire('r-1', new UnauthenticatedError('the hub said so')).code, WireErrorCode.HANDLER_ERROR);
  assert.equal(errorToWire('r-1', new PermissionDeniedError('the hub said so')).code, WireErrorCode.HANDLER_ERROR);
});

test('a handler message is put on one line and never carries a stack trace', () => {
  const wire = errorToWire('r-1', new HandlerError('first line\r\nsecond\nthird'));
  assert.equal(wire.message, 'first line second third');
});

test('a wire error maps back to the matching class and the library text', () => {
  const noHandler = errorFromWire(
    'orders.PlaceOrder',
    WireError.create({
      code: WireErrorCode.NO_HANDLER,
      message: 'no handler for orders.PlaceOrder (payload 1, response 1); live: (payload 2, response 2)',
    }),
  );
  assert.ok(noHandler instanceof NoHandlerError);
  assert.equal(noHandler.code, 'NO_HANDLER');
  assert.match(noHandler.message, /No handler registered for 'orders.PlaceOrder'/);
  assert.match(noHandler.detail ?? '', /; live: /);

  const timeout = errorFromWire('orders.PlaceOrder', WireError.create({ code: WireErrorCode.TIMEOUT }));
  assert.ok(timeout instanceof MessageTimeoutError);
  assert.equal(timeout.message, "Timed out waiting for reply to 'orders.PlaceOrder'");

  const disconnected = errorFromWire(
    'orders.PlaceOrder',
    WireError.create({ code: WireErrorCode.HANDLER_DISCONNECTED }),
  );
  assert.ok(disconnected instanceof HandlerDisconnectedError);

  const failed = errorFromWire(
    'orders.PlaceOrder',
    WireError.create({
      code: WireErrorCode.HANDLER_ERROR,
      message: 'out of stock',
      details: new TextEncoder().encode('{"orderId":"o-1"}'),
    }),
  );
  assert.ok(failed instanceof RemoteHandlerError);
  assert.deepEqual(failed.details, { orderId: 'o-1' });

  assert.ok(
    errorFromWire('t', WireError.create({ code: WireErrorCode.UNAUTHENTICATED })) instanceof UnauthenticatedError,
  );
  assert.ok(
    errorFromWire('t', WireError.create({ code: WireErrorCode.INVALID_REQUEST })) instanceof InvalidRequestError,
  );
  assert.ok(
    errorFromWire('t', WireError.create({ code: WireErrorCode.PERMISSION_DENIED })) instanceof PermissionDeniedError,
  );
  assert.ok(
    errorFromWire('t', WireError.create({ code: WireErrorCode.RESOURCE_EXHAUSTED })) instanceof HandlerBusyError,
  );
  assert.ok(errorFromWire('t', WireError.create({ code: WireErrorCode.CANCELLED })) instanceof CancelledError);
});

test('an unknown wire code reads as HANDLER_ERROR', () => {
  const error = errorFromWire('t', WireError.create({ code: 99, message: 'odd' }));
  assert.ok(error instanceof RemoteHandlerError);
  assert.equal(error.message, 'odd');
});

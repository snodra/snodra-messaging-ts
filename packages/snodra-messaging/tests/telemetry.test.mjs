import assert from 'node:assert/strict';
import test from 'node:test';
import { NoTelemetry } from '../dist/index.js';

test('NoTelemetry reports nothing and runs the handling body as it is', async () => {
  const telemetry = new NoTelemetry();
  telemetry.requestDone('command', 'orders.PlaceOrder', 'ok', 0.03);
  telemetry.tokenFetched('ok');
  telemetry.certificateRotated();
  telemetry.credentialsRefreshSent();
  telemetry.observeGauges(() => ({ handlersInFlight: 1, connectedHubs: 1 }));
  const headers = { traceparent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01' };
  telemetry.inject(headers);

  const handling = { type: 'orders.PlaceOrder', kind: 'command', traceparent: undefined, tracestate: undefined };
  assert.equal(await telemetry.handle(handling, () => 7), 7);
  assert.deepEqual(await telemetry.handle(handling, async () => 'later'), 'later');
  assert.deepEqual(headers, { traceparent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01' });
});

test('a subclass of NoTelemetry implements only the methods it overrides', async () => {
  const calls = [];
  class Recording extends NoTelemetry {
    requestDone(kind, type, outcome, seconds) {
      calls.push([kind, type, outcome, seconds]);
    }
  }
  const telemetry = new Recording();
  telemetry.requestDone('query', 'orders.GetOrder', 'timeout', 2);
  telemetry.tokenFetched('io_error');
  assert.deepEqual(calls, [['query', 'orders.GetOrder', 'timeout', 2]]);
  assert.equal(await telemetry.handle({ type: 'x', kind: 'query' }, () => 1), 1);
});

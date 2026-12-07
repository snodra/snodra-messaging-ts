import assert from 'node:assert/strict';
import test from 'node:test';
import { status } from '@grpc/grpc-js';
import { ErrorCode, Reply, Request, RequestKind, ServerMessage, Error as WireError } from '../dist/hubpb/hub.js';
import {
  App,
  CancelledError,
  InvalidRequestError,
  MessageTimeoutError,
  message,
  NoHandlerError,
  NoTelemetry,
  OutcomeUnknownError,
  PermissionDeniedError,
  t,
} from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';
import { RecordingTelemetry } from './recorder-telemetry.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const telemetryTest = (name, fn) => test(name, { timeout: 5000 }, fn);

const resources = [];
function track(app, hub, clock) {
  resources.push({ app, hub, clock });
  return app;
}
test.afterEach(async () => {
  for (const { app, hub, clock } of resources) {
    const stopping = app.stop();
    void hub.halfClosed.then(() => hub.end());
    clock?.advance(10_000);
    try {
      await stopping;
    } catch {
      // A test that already failed must not fail again in its cleanup.
    }
  }
  resources.length = 0;
});

const encoder = new TextEncoder();

const PlaceOrder = message('orders.PlaceOrder', {
  shape: t.object({ orderId: t.string(), quantity: t.integer(), placedAt: t.timestamp() }),
});
const OrderReceipt = message('orders.OrderReceipt', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});
const GetOrder = message('orders.GetOrder', { shape: t.object({ orderId: t.string() }) });
const Order = message('orders.Order', { shape: t.object({ orderId: t.string(), total: t.integer() }) });

function placeOrder() {
  return PlaceOrder({ orderId: 'o-1', quantity: 2, placedAt: new Date('2026-01-02T03:04:05Z') });
}

function newApp(hub, telemetry, overrides = {}, options = {}) {
  return track(
    new App(
      { service: 'orders-service', instance: 'instance-1', address: 'static://hub:7000', ...overrides },
      { dial: () => hub.client, telemetry, ...options },
    ),
    hub,
    options.clock,
  );
}

async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

async function startApp(app, hub) {
  await app.start();
  await flush();
  assert.equal(hub.registers.length, 1);
}

async function stopApp(app, hub) {
  const stopping = app.stop();
  void hub.halfClosed.then(() => hub.end());
  await stopping;
}

function requests(hub) {
  return hub.received
    .filter((message) => message.message?.$case === 'request')
    .map((message) => message.message.request);
}

function incoming(type, payload, id = 'r-1') {
  return ServerMessage.create({
    message: {
      $case: 'request',
      request: Request.create({
        id,
        kind: RequestKind.COMMAND,
        type,
        payload: encoder.encode(JSON.stringify(payload)),
        headers: {},
      }),
    },
  });
}

function replyTo(hub, requestId, payload) {
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'reply',
        reply: Reply.create({
          requestId,
          result: { $case: 'payload', payload: encoder.encode(JSON.stringify(payload)) },
        }),
      },
    }),
  );
}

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

telemetryTest('a call through the hub records one outcome with its kind, type and duration', async () => {
  const clock = fakeClock(1_000);
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true }, { clock });
  await startApp(app, hub);

  const sent = app.send(placeOrder(), OrderReceipt);
  await flush();
  const [request] = requests(hub);
  clock.advance(25);
  replyTo(hub, request.id, { orderId: 'o-1', total: 42 });
  assert.deepEqual(await sent, { orderId: 'o-1', total: 42 });
  assert.deepEqual(telemetry.calls, [{ kind: 'command', type: 'orders.PlaceOrder', outcome: 'ok', seconds: 0.025 }]);

  await stopApp(app, hub);
});

telemetryTest('a query records the query kind', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
  await startApp(app, hub);

  const sent = app.query(GetOrder({ orderId: 'o-1' }), Order);
  await flush();
  const [request] = requests(hub);
  replyTo(hub, request.id, { orderId: 'o-1', total: 42 });
  await sent;
  assert.deepEqual(
    telemetry.calls.map((call) => [call.kind, call.type, call.outcome]),
    [['query', 'orders.GetOrder', 'ok']],
  );

  await stopApp(app, hub);
});

telemetryTest('a call answered in-process records nothing', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry);
  let handled = 0;
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    handled += 1;
    return { orderId: 'o-1', total: 42 };
  });
  await startApp(app, hub);

  assert.deepEqual(await app.send(placeOrder(), OrderReceipt), { orderId: 'o-1', total: 42 });
  assert.equal(handled, 1);
  assert.deepEqual(telemetry.calls, []);

  await stopApp(app, hub);
});

telemetryTest('a call whose options refuse records nothing', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
  await startApp(app, hub);

  await assert.rejects(app.send(placeOrder(), OrderReceipt, { headers: { traceparent: 'x' } }), InvalidRequestError);
  await assert.rejects(app.send(placeOrder(), OrderReceipt, { timeoutMs: 1.5 }), /timeoutMs must be an integer/);
  assert.deepEqual(requests(hub), []);
  assert.deepEqual(telemetry.calls, []);

  await stopApp(app, hub);
});

telemetryTest('a call the caller cancels records nothing', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
  await startApp(app, hub);

  const controller = new AbortController();
  const sent = app.send(placeOrder(), OrderReceipt, { signal: controller.signal });
  await flush();
  assert.equal(requests(hub).length, 1);
  controller.abort();
  await assert.rejects(sent, CancelledError);
  assert.deepEqual(telemetry.calls, []);

  await stopApp(app, hub);
});

telemetryTest('the hub outcomes are the reference names', async () => {
  const cases = [
    {
      name: 'no_handler',
      code: ErrorCode.NO_HANDLER,
      error: NoHandlerError,
    },
    {
      name: 'timeout',
      code: ErrorCode.TIMEOUT,
      error: MessageTimeoutError,
    },
    {
      name: 'cancelled',
      code: ErrorCode.CANCELLED,
      error: CancelledError,
    },
    {
      name: 'denied',
      code: ErrorCode.PERMISSION_DENIED,
      error: PermissionDeniedError,
    },
    {
      name: 'invalid_request',
      code: ErrorCode.INVALID_REQUEST,
      error: InvalidRequestError,
    },
    {
      name: 'handler_error',
      code: ErrorCode.HANDLER_ERROR,
      error: /handler failed/,
    },
  ];
  for (const testCase of cases) {
    const hub = scriptedHub();
    const telemetry = new RecordingTelemetry();
    const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
    await startApp(app, hub);
    const sent = app.send(placeOrder(), OrderReceipt);
    await flush();
    const [request] = requests(hub);
    hub.send(
      ServerMessage.create({
        message: {
          $case: 'error',
          error: WireError.create({ requestId: request.id, code: testCase.code, message: 'handler failed' }),
        },
      }),
    );
    await assert.rejects(sent, testCase.error);
    assert.deepEqual(
      telemetry.calls.map((call) => call.outcome),
      [testCase.name],
      testCase.name,
    );
    await stopApp(app, hub);
  }
});

telemetryTest('a stream lost before the answer is unavailable', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
  await startApp(app, hub);

  const sent = app.send(placeOrder(), OrderReceipt);
  await flush();
  assert.equal(requests(hub).length, 1);
  hub.drop(status.UNAVAILABLE, 'the hub went away');
  await assert.rejects(sent, OutcomeUnknownError);
  assert.deepEqual(
    telemetry.calls.map((call) => call.outcome),
    ['unavailable'],
  );

  await stopApp(app, hub);
});

telemetryTest('the call deadline is the timeout outcome', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true }, { clock });
  await startApp(app, hub);

  const sent = app.send(placeOrder(), OrderReceipt, { timeoutMs: 100 });
  await flush();
  clock.advance(2000);
  await assert.rejects(sent, MessageTimeoutError);
  assert.deepEqual(
    telemetry.calls.map((call) => call.outcome),
    ['timeout'],
  );

  await stopApp(app, hub);
});

telemetryTest('the gauges are registered at start and read from memory', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry);
  let inFlight;
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    inFlight = telemetry.gauges();
    return { orderId: 'o-1', total: 42 };
  });
  await startApp(app, hub);

  assert.equal(typeof telemetry.readGauges, 'function');
  assert.deepEqual(telemetry.gauges(), { handlersInFlight: 0, connectedHubs: 1 });

  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05.000Z' }));
  await flush();
  assert.deepEqual(inFlight, { handlersInFlight: 1, connectedHubs: 1 });
  assert.deepEqual(telemetry.gauges(), { handlersInFlight: 0, connectedHubs: 1 });

  await stopApp(app, hub);
});

telemetryTest(
  'the inject of a request a handler sends reaches the wire, and only a valid traceparent is taken',
  async () => {
    const hub = scriptedHub();
    const telemetry = new RecordingTelemetry();
    const traceId = '4bf92f3577b34da6a3ce929d0e0e4736';
    const spanId = '00f067aa0ba902b7';
    telemetry.injectWith = (headers) => {
      headers.traceparent = `00-${traceId}-${spanId}-01`;
      headers.tracestate = 'v=1';
      headers['x-not-a-trace-header'] = 'ignored';
    };
    const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
    app.commandHandler(PlaceOrder, OrderReceipt, () => {
      void app.query(GetOrder({ orderId: 'nested' }), Order).catch(() => {});
      return { orderId: 'o-1', total: 42 };
    });
    await startApp(app, hub);

    hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05.000Z' }));
    await flush();
    await flush();

    const nested = requests(hub).filter((request) => request.type === 'orders.GetOrder');
    assert.equal(nested.length, 1);
    assert.equal(nested[0].headers.traceparent, `00-${traceId}-${spanId}-01`);
    assert.equal(nested[0].headers.tracestate, 'v=1');
    assert.equal(nested[0].headers['x-not-a-trace-header'], undefined);
    assert.equal(telemetry.injections.length, 1);

    await stopApp(app, hub);
  },
);

telemetryTest('an invalid traceparent from inject is ignored', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  telemetry.injectWith = (headers) => {
    headers.traceparent = 'not-a-traceparent';
    headers.tracestate = 'v=1';
  };
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
  await startApp(app, hub);

  const sent = app.send(placeOrder(), OrderReceipt);
  await flush();
  const [request] = requests(hub);
  assert.equal(request.headers.traceparent, undefined);
  assert.equal(request.headers.tracestate, undefined);
  replyTo(hub, request.id, { orderId: 'o-1', total: 42 });
  await sent;

  await stopApp(app, hub);
});

import assert from 'node:assert/strict';
import test from 'node:test';
import { status } from '@grpc/grpc-js';
import { Cancel, ErrorCode, Reply, Request, RequestKind, RequestMode, ServerMessage } from '../dist/hubpb/hub.js';
import {
  App,
  CancelledError,
  HandlerError,
  MessageTimeoutError,
  message,
  NeverSentError,
  NoHandlerError,
  OutcomeUnknownError,
  PermissionDeniedError,
  RegistrationClosedError,
  Rejected,
  settingsFromEnv,
  t,
} from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const appTest = (name, fn) => test(name, { timeout: 5000 }, fn);

// Every app is stopped after its test, so a failed assertion cannot leave the heartbeat timer
// running and hang node --test. The hub's side is ended as soon as our side half-closes.
const resources = [];
function track(app, hub, clock) {
  resources.push({ app, hub, clock });
  return app;
}
test.afterEach(async () => {
  for (const { app, hub, clock } of resources) {
    const stopping = app.stop();
    void hub.halfClosed.then(() => hub.end());
    // A fake clock must be advanced past the shutdown's bounds, or a failed test would wait
    // forever on a timer no test will run.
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
const decoder = new TextDecoder();

const PlaceOrder = message('orders.PlaceOrder', {
  shape: t.object({ orderId: t.string(), quantity: t.integer(), placedAt: t.timestamp() }),
});
const OrderReceipt = message('orders.OrderReceipt', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});
const GetOrder = message('orders.GetOrder', { shape: t.object({ orderId: t.string() }) });
const Order = message('orders.Order', { shape: t.object({ orderId: t.string(), total: t.integer() }) });
const CheckStock = message('stock.CheckStock', { shape: t.object({ quantity: t.integer() }) });
const Stock = message('stock.Stock', { shape: t.object({ available: t.boolean() }) });

function placeOrder(overrides = {}) {
  return PlaceOrder({
    orderId: 'o-1',
    quantity: 2,
    placedAt: new Date('2026-01-02T03:04:05Z'),
    ...overrides,
  });
}

function newApp(hub, overrides = {}, options = {}) {
  return track(
    new App(
      { service: 'orders-service', instance: 'instance-1', address: 'static://hub:7000', ...overrides },
      { dial: () => hub.client, ...options },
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
  await hub.halfClosed;
  hub.end();
  await stopping;
}

function incoming(type, payload, kind = RequestKind.COMMAND, id = 'r-1', headers = {}, mode = RequestMode.UNARY) {
  return ServerMessage.create({
    message: {
      $case: 'request',
      request: Request.create({
        id,
        kind,
        type,
        payload: encoder.encode(JSON.stringify(payload)),
        headers,
        mode,
      }),
    },
  });
}

function replies(hub) {
  return hub.received.filter((message) => message.message?.$case === 'reply').map((message) => message.message.reply);
}

function requests(hub) {
  return hub.received
    .filter((message) => message.message?.$case === 'request')
    .map((message) => message.message.request);
}

appTest('start registers the handled command and query types', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));
  app.queryHandler(GetOrder, Order, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  assert.deepEqual(hub.registers[0].commandTypes, ['orders.PlaceOrder']);
  assert.deepEqual(hub.registers[0].queryTypes, ['orders.GetOrder']);
  assert.equal(hub.registers[0].serviceName, 'orders-service');
  assert.equal(hub.registers[0].instanceId, 'instance-1');
  assert.equal(hub.registers[0].initialPermits, 256);

  await stopApp(app, hub);
});

appTest('a command reaches its handler and the reply is written back', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let seen;
  app.commandHandler(PlaceOrder, OrderReceipt, (payload, ctx) => {
    seen = { payload, signal: ctx.signal, correlationId: ctx.correlationId, caller: ctx.caller };
    return { orderId: payload.orderId, total: payload.quantity * 21 };
  });

  await startApp(app, hub);
  hub.send(
    incoming(
      'orders.PlaceOrder',
      { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05.000Z' },
      RequestKind.COMMAND,
      'r-1',
      { correlationId: 'c-1' },
    ),
  );
  await flush();

  assert.ok(seen.payload.placedAt instanceof Date);
  assert.equal(seen.correlationId, 'c-1');
  assert.equal(seen.caller, undefined);
  assert.equal(seen.signal.aborted, false);
  const reply = replies(hub)[0];
  assert.equal(reply.requestId, 'r-1');
  assert.equal(reply.result.$case, 'payload');
  assert.deepEqual(JSON.parse(decoder.decode(reply.result.payload)), { orderId: 'o-1', total: 42 });

  await stopApp(app, hub);
});

appTest('a query reaches its handler and the reply is written back', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.queryHandler(GetOrder, Order, (query) => ({ orderId: query.orderId, total: 7 }));

  await startApp(app, hub);
  hub.send(incoming('orders.GetOrder', { orderId: 'o-2' }, RequestKind.QUERY, 'q-1'));
  await flush();

  const reply = replies(hub)[0];
  assert.equal(reply.requestId, 'q-1');
  assert.deepEqual(JSON.parse(decoder.decode(reply.result.payload)), { orderId: 'o-2', total: 7 });

  await stopApp(app, hub);
});

appTest('an unknown type is answered NO_HANDLER', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  hub.send(incoming('orders.Unknown', { value: 1 }));
  await flush();

  const reply = replies(hub)[0];
  assert.equal(reply.result.$case, 'error');
  assert.equal(reply.result.error.code, ErrorCode.NO_HANDLER);
  assert.equal(reply.result.error.message, 'no handler for type orders.Unknown');

  await stopApp(app, hub);
});

appTest('a query to a command handler is NO_HANDLER', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let called = 0;
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    called += 1;
    return { orderId: 'o-1', total: 1 };
  });

  await startApp(app, hub);
  hub.send(
    incoming(
      'orders.PlaceOrder',
      { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' },
      RequestKind.QUERY,
      'q-1',
    ),
  );
  await flush();

  const error = replies(hub)[0].result.error;
  assert.equal(error.code, ErrorCode.NO_HANDLER);
  assert.equal(error.message, 'no handler for type orders.PlaceOrder');
  assert.equal(called, 0);

  await stopApp(app, hub);
});

appTest('a command to a query handler is NO_HANDLER', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let called = 0;
  app.queryHandler(GetOrder, Order, () => {
    called += 1;
    return { orderId: 'o-1', total: 1 };
  });

  await startApp(app, hub);
  hub.send(incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.COMMAND, 'c-1'));
  await flush();

  const error = replies(hub)[0].result.error;
  assert.equal(error.code, ErrorCode.NO_HANDLER);
  assert.equal(error.message, 'no handler for type orders.GetOrder');
  assert.equal(called, 0);

  await stopApp(app, hub);
});

appTest('a streaming request to a unary handler is INVALID_REQUEST', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let called = 0;
  app.queryHandler(GetOrder, Order, () => {
    called += 1;
    return { orderId: 'o-1', total: 1 };
  });

  await startApp(app, hub);
  hub.send(incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.QUERY, 's-1', {}, RequestMode.STREAMING));
  await flush();

  const error = replies(hub)[0].result.error;
  assert.equal(error.code, ErrorCode.INVALID_REQUEST);
  assert.equal(error.message, 'orders.GetOrder is not a streaming query handler (it answers mode UNARY)');
  assert.equal(called, 0);

  await stopApp(app, hub);
});

appTest('a handler throw becomes its stable code and details', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    throw new HandlerError('out of stock', { details: { orderId: 'o-1' } });
  });

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05Z' }));
  await flush();

  const error = replies(hub)[0].result.error;
  assert.equal(error.code, ErrorCode.HANDLER_ERROR);
  assert.equal(error.message, 'out of stock');
  assert.deepEqual(JSON.parse(decoder.decode(error.details)), { orderId: 'o-1' });

  await stopApp(app, hub);
});

appTest('a narrower handler error keeps its code', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.queryHandler(GetOrder, Order, () => {
    throw new PermissionDeniedError('not yours');
  });

  await startApp(app, hub);
  hub.send(incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.QUERY));
  await flush();

  const error = replies(hub)[0].result.error;
  assert.equal(error.code, ErrorCode.PERMISSION_DENIED);
  assert.equal(error.message, 'not yours');

  await stopApp(app, hub);
});

appTest('a payload that does not match the shape is INVALID_REQUEST', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1' }));
  await flush();

  const error = replies(hub)[0].result.error;
  assert.equal(error.code, ErrorCode.INVALID_REQUEST);
  assert.match(error.message, /quantity/);

  await stopApp(app, hub);
});

appTest('the handler signal aborts when the app stops', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let signal;
  let aborted = false;
  app.commandHandler(PlaceOrder, OrderReceipt, async (_payload, ctx) => {
    signal = ctx.signal;
    await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve, { once: true }));
    aborted = true;
    return { orderId: 'o-1', total: 0 };
  });

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' }));
  await flush();
  assert.equal(signal.aborted, false);

  const stopping = app.stop();
  await flush();
  assert.equal(signal.aborted, true);
  assert.equal(aborted, true);
  assert.equal(replies(hub).length, 0); // an aborted handler writes nothing

  await hub.halfClosed;
  hub.end();
  await stopping;
});

appTest('a send inside a handler carries the handled request correlation id', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderReceipt, async (payload) => {
    const stock = await app.query(CheckStock({ quantity: payload.quantity }), Stock);
    return { orderId: payload.orderId, total: stock.available ? 42 : 0 };
  });

  await startApp(app, hub);
  hub.send(
    incoming(
      'orders.PlaceOrder',
      { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05Z' },
      RequestKind.COMMAND,
      'r-1',
      { correlationId: 'corr-1' },
    ),
  );
  await flush();

  const nested = requests(hub);
  assert.equal(nested.length, 1);
  assert.equal(nested[0].type, 'stock.CheckStock');
  assert.equal(nested[0].kind, RequestKind.QUERY);
  assert.equal(nested[0].headers.correlationId, 'corr-1');

  hub.send(
    ServerMessage.create({
      message: {
        $case: 'reply',
        reply: Reply.create({
          requestId: nested[0].id,
          result: { $case: 'payload', payload: encoder.encode('{"available":true}') },
        }),
      },
    }),
  );
  await flush();

  const reply = replies(hub)[0];
  assert.deepEqual(JSON.parse(decoder.decode(reply.result.payload)), { orderId: 'o-1', total: 42 });

  await stopApp(app, hub);
});

appTest('app.send writes a command and returns the decoded reply', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 42 }));

  await startApp(app, hub);
  const sent = app.send(
    PlaceOrder({ orderId: 'o-1', quantity: 2, placedAt: new Date('2026-01-02T03:04:05Z') }),
    OrderReceipt,
  );
  await flush();

  const [request] = requests(hub);
  assert.equal(request.type, 'orders.PlaceOrder');
  assert.equal(request.kind, RequestKind.COMMAND);
  assert.deepEqual(request.headers, {});

  hub.send(
    ServerMessage.create({
      message: {
        $case: 'reply',
        reply: Reply.create({
          requestId: request.id,
          result: { $case: 'payload', payload: encoder.encode('{"orderId":"o-1","total":42}') },
        }),
      },
    }),
  );
  assert.deepEqual(await sent, { orderId: 'o-1', total: 42 });

  await stopApp(app, hub);
});

appTest('a shared query handler registers its type as shared', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.queryHandler(GetOrder, Order, () => ({ orderId: 'o-1', total: 1 }), { shared: true });

  await startApp(app, hub);
  assert.deepEqual(hub.registers[0].sharedQueryTypes, ['orders.GetOrder']);
  assert.deepEqual(hub.registers[0].queryTypes, []);

  await stopApp(app, hub);
});

appTest('app.send forwards the routing key', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const sent = app.send(placeOrder(), OrderReceipt, { routingKey: 'o-1' });
  await flush();
  const [request] = requests(hub);
  assert.equal(request.routingKey, 'o-1');

  hub.send(
    ServerMessage.create({
      message: {
        $case: 'reply',
        reply: Reply.create({
          requestId: request.id,
          result: { $case: 'payload', payload: encoder.encode('{"orderId":"o-1","total":42}') },
        }),
      },
    }),
  );
  assert.deepEqual(await sent, { orderId: 'o-1', total: 42 });

  await stopApp(app, hub);
});

appTest('a timed call sends Cancel and answers TIMEOUT', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  const sent = app.send(placeOrder(), OrderReceipt, { timeoutMs: 1000 });
  await flush();
  const [request] = requests(hub);
  assert.equal(request.timeoutMs, 1000);

  clock.advance(6000);
  await assert.rejects(sent, (error) => error instanceof MessageTimeoutError && error.code === 'TIMEOUT');
  const cancel = hub.received.find((message) => message.message?.$case === 'cancel')?.message.cancel;
  assert.equal(cancel.requestId, request.id);

  await stopApp(app, hub);
});

appTest('an abort after the write sends Cancel and answers CANCELLED', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const controller = new AbortController();
  const sent = app.send(placeOrder(), OrderReceipt, { signal: controller.signal });
  await flush();
  const [request] = requests(hub);

  controller.abort();
  await assert.rejects(sent, (error) => error instanceof CancelledError && error.code === 'CANCELLED');
  const cancel = hub.received.find((message) => message.message?.$case === 'cancel')?.message.cancel;
  assert.equal(cancel.requestId, request.id);

  await stopApp(app, hub);
});

appTest('a stream that ends with a call pending answers OUTCOME_UNKNOWN', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const sent = app.send(placeOrder(), OrderReceipt);
  await flush();
  hub.end();

  await assert.rejects(sent, (error) => error instanceof OutcomeUnknownError && error.code === 'OUTCOME_UNKNOWN');
  await app.stop();
});

appTest('a hub Cancel aborts the handler and writes no reply', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let signal;
  app.commandHandler(PlaceOrder, OrderReceipt, async (_payload, ctx) => {
    signal = ctx.signal;
    await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve, { once: true }));
    return { orderId: 'o-1', total: 0 };
  });

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' }));
  await flush();
  assert.equal(signal.aborted, false);

  hub.send(
    ServerMessage.create({
      message: { $case: 'cancel', cancel: Cancel.create({ requestId: 'r-1', reason: 'test' }) },
    }),
  );
  await flush();
  assert.equal(signal.aborted, true);
  assert.equal(replies(hub).length, 0);

  await stopApp(app, hub);
});

appTest('a handler return the reply definition refuses answers HANDLER_ERROR', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1' })); // total is required

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' }));
  await flush();

  const error = replies(hub)[0].result.error;
  assert.equal(error.code, ErrorCode.HANDLER_ERROR);
  assert.match(error.message, /total/);

  await stopApp(app, hub);
});

appTest('a hand-built value is refused before it is sent', () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  assert.throws(
    () => app.send({ orderId: 'o-1', quantity: 1, placedAt: new Date() }, OrderReceipt),
    /built by its message definition/,
  );
});

appTest('a readiness wait answers NEVER_SENT, not TIMEOUT', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  hub.holdRegisters();
  const app = newApp(hub, {}, { clock });
  await app.start();
  await flush();

  const sent = app.send(placeOrder(), OrderReceipt);
  await flush();
  clock.advance(5000);

  await assert.rejects(
    sent,
    (error) =>
      error instanceof NeverSentError &&
      error.code === 'NEVER_SENT' &&
      error.message === "no hub took 'orders.PlaceOrder' within 5000 ms",
  );
  assert.equal(requests(hub).length, 0);
  await app.stop();
});

appTest('an abort before the write answers NEVER_SENT', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    app.send(placeOrder(), OrderReceipt, { signal: controller.signal }),
    (error) => error instanceof NeverSentError && error.code === 'NEVER_SENT',
  );
  assert.equal(requests(hub).length, 0);

  await stopApp(app, hub);
});

appTest('an abort while waiting for the hub answers NEVER_SENT', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  hub.holdRegisters();
  const app = newApp(hub, {}, { clock });
  await app.start();
  await flush();

  const controller = new AbortController();
  const sent = app.send(placeOrder(), OrderReceipt, { signal: controller.signal });
  await flush();
  controller.abort();

  await assert.rejects(sent, (error) => error instanceof NeverSentError && error.code === 'NEVER_SENT');
  assert.equal(requests(hub).length, 0);
  await app.stop();
});

appTest('stop before start closes without opening a stream', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await app.stop();
  assert.equal(hub.received.length, 0);
  await assert.rejects(app.start(), RegistrationClosedError);
});

appTest('start and stop are idempotent', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);

  const first = app.start();
  const second = app.start();
  assert.equal(first, second);
  await first;
  await flush();
  assert.equal(hub.registers.length, 1);

  const stopping = app.stop();
  const again = app.stop();
  assert.equal(stopping, again);
  await hub.halfClosed;
  hub.end();
  await stopping;
  assert.equal(hub.received.filter((message) => message.message?.$case === 'register').length, 2);
  await app.stop(); // a third call returns at once
});

appTest('an explicit setting wins over the environment', async () => {
  const hub = scriptedHub();
  const env = settingsFromEnv({ SNODRA_SERVICE_NAME: 'orders-service', SNODRA_MAX_CONCURRENT_HANDLERS: '9' });
  const app = track(
    new App({ ...env, instance: 'instance-1', maxConcurrentHandlers: 3 }, { dial: () => hub.client }),
    hub,
  );

  await startApp(app, hub);
  assert.equal(hub.registers[0].initialPermits, 3);
  await stopApp(app, hub);
});

appTest('a service without a hub opens no stream and answers no call', async () => {
  const hub = scriptedHub();
  const app = newApp(hub, { hubEnabled: false });
  await app.start();
  await flush();
  assert.equal(hub.received.length, 0);

  await assert.rejects(
    app.query(CheckStock({ quantity: 1 }), Stock),
    (error) => error instanceof NoHandlerError && error.code === 'NO_HANDLER',
  );
  await app.stop();
});

appTest('a refused registration surfaces as Rejected on the next call', async () => {
  const hub = scriptedHub().refuseNextRegister(
    status.ALREADY_EXISTS,
    'type orders.PlaceOrder is owned by billing-service',
  );
  const app = newApp(hub);
  await app.start();
  await flush();

  await assert.rejects(
    app.query(CheckStock({ quantity: 1 }), Stock),
    (error) => error instanceof Rejected && error.rejectionCode === 'ALREADY_EXISTS',
  );
  await app.stop();
});

appTest('a call before start is refused, and registration closes at start', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await assert.rejects(
    app.query(CheckStock({ quantity: 1 }), Stock),
    (error) => error instanceof RegistrationClosedError,
  );
  await app.start();
  await flush();
  assert.throws(
    () => app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o', total: 1 })),
    RegistrationClosedError,
  );
  await stopApp(app, hub);
});

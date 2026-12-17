import assert from 'node:assert/strict';
import test from 'node:test';
import { status } from '@grpc/grpc-js';
import {
  Cancel,
  ContractKind,
  ErrorCode,
  Flow,
  ProcessorState,
  Reply,
  ReplyEnd,
  ReplyPart,
  Request,
  RequestKind,
  RequestMode,
  ServerMessage,
  Error as WireError,
} from '../dist/hubpb/hub.js';
import {
  App,
  CancelledError,
  ConfigurationError,
  ContractRejected,
  HandlerBusyError,
  HandlerError,
  InvalidRequestError,
  MemoryEventStore,
  MemoryStore,
  MessageTimeoutError,
  message,
  NeverSentError,
  NoHandlerError,
  OutcomeUnknownError,
  RegistrationClosedError,
  Rejected,
  settingsFromEnv,
  t,
} from '../dist/index.js';
import pkg from '../package.json' with { type: 'json' };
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
    const stopping = app.shutdown();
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
const Inventory = message('stock.Inventory', { shape: t.object({ item: t.string() }) });
const InventoryLevel = message('stock.InventoryLevel', {
  shape: t.object({ item: t.string(), level: t.integer() }),
});
const WatchInventory = message('stock.WatchInventory', { shape: t.object({ item: t.string() }) });
const InventoryStatus = message('stock.InventoryStatus', {
  shape: t.object({ item: t.string(), level: t.integer() }),
});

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
      { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000', ...overrides },
      { dial: () => hub.client, ...options },
    ),
    hub,
    options.clock,
  );
}

async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

async function startApp(app, hub) {
  await app.start();
  await flush();
  assert.equal(hub.registers.length, 1);
}

async function stopApp(app, hub) {
  const stopping = app.shutdown();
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

function permits(hub) {
  return hub.received
    .filter((message) => message.message?.$case === 'permits')
    .map((message) => message.message.permits);
}

function parts(hub) {
  return hub.received.filter((message) => message.message?.$case === 'part').map((message) => message.message.part);
}

function ends(hub) {
  return hub.received.filter((message) => message.message?.$case === 'end').map((message) => message.message.end);
}

function cancels(hub) {
  return hub.received.filter((message) => message.message?.$case === 'cancel').map((message) => message.message.cancel);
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

  const error = ends(hub)[0].error;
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

appTest('a HandlerError code is the one answered', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.queryHandler(GetOrder, Order, () => {
    throw new HandlerError('not yours', { code: 'PERMISSION_DENIED' });
  });

  await startApp(app, hub);
  hub.send(incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.QUERY));
  await flush();

  const error = replies(hub)[0].result.error;
  assert.equal(error.code, ErrorCode.PERMISSION_DENIED);
  assert.equal(error.message, 'not yours');

  await stopApp(app, hub);
});

appTest('a received error that escapes a handler answers HANDLER_ERROR', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.queryHandler(GetOrder, Order, () => {
    // What a nested call's refusal looks like; it is about the handler's own request, not its caller's.
    throw new InvalidRequestError('the payload I sent was refused');
  });

  await startApp(app, hub);
  hub.send(incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.QUERY));
  await flush();

  const error = replies(hub)[0].result.error;
  assert.equal(error.code, ErrorCode.HANDLER_ERROR);
  assert.equal(error.message, 'the payload I sent was refused');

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

appTest('a handler that finishes during stop() gets its reply', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  const gate = deferred();
  let signal;
  app.commandHandler(PlaceOrder, OrderReceipt, async (_payload, ctx) => {
    signal = ctx.signal;
    await gate.promise;
    return { orderId: 'o-1', total: 42 };
  });

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05Z' }));
  await flush();

  const stopping = app.shutdown();
  await flush();
  // The drain does not abort a running handler: the reference order lets it finish and reply.
  assert.equal(signal.aborted, false);
  gate.resolve();
  await flush();

  assert.equal(replies(hub).length, 1);
  assert.deepEqual(JSON.parse(decoder.decode(replies(hub)[0].result.payload)), { orderId: 'o-1', total: 42 });

  await hub.halfClosed;
  hub.end();
  await stopping;
});

appTest('stop deregisters before it drains, so the reply goes out on the open stream', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  const gate = deferred();
  app.commandHandler(PlaceOrder, OrderReceipt, async () => {
    await gate.promise;
    return { orderId: 'o-1', total: 7 };
  });

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' }));
  await flush();

  let writtenAtHalfClose = -1;
  void hub.halfClosed.then(() => {
    writtenAtHalfClose = hub.received.length;
  });
  const stopping = app.shutdown();
  await flush();

  // The empty Register and its Heartbeat went out first, while the handler is still running. (The
  // periodic `InstanceStatus` is not part of this order; its own tests pin it.)
  assert.deepEqual(
    hub.received.filter((message) => message.message?.$case !== 'status').map((message) => message.message?.$case),
    ['register', 'heartbeat', 'register', 'heartbeat'],
  );
  assert.deepEqual(hub.registers[1].commandTypes, []);
  assert.deepEqual(hub.registers[1].queryTypes, []);
  // A Register with no types carries no contracts either (L1-EMPTY-CONTRACTS).
  assert.deepEqual(hub.registers[1].contracts, []);
  assert.deepEqual(hub.registers[1].eventContracts, []);
  assert.equal(replies(hub).length, 0);

  gate.resolve();
  await flush();
  const replyIndex = hub.received.findIndex((message) => message.message?.$case === 'reply');
  assert.ok(replyIndex >= 0);
  assert.equal(hub.received[replyIndex].message.reply.requestId, 'r-1');

  await hub.halfClosed;
  hub.end();
  await stopping;
  // The reply was written before the half-close, not after it.
  assert.ok(replyIndex < writtenAtHalfClose);
});

appTest('stop aborts what is still running at the 5 s drain bound', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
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

  const stopping = app.shutdown();
  await flush();
  assert.equal(signal.aborted, false); // the drain waits for the bound; it does not abort at once
  clock.advance(5000);
  await flush();
  assert.equal(signal.aborted, true);
  assert.equal(replies(hub).length, 0); // an aborted handler writes nothing

  await hub.halfClosed;
  hub.end();
  await stopping;
});

appTest('stop stops the heartbeat before it half-closes', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000 });
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  clock.advance(3000);
  await flush();
  const before = hub.heartbeats.length;
  assert.equal(before, 4); // the Register's own and one per interval

  const stopping = app.shutdown();
  await flush();
  await hub.halfClosed;
  assert.equal(hub.heartbeats.length, before + 1); // the empty Register's Heartbeat, and no more
  clock.advance(10_000);
  await flush();
  assert.equal(hub.heartbeats.length, before + 1);

  hub.end();
  await stopping;
});

appTest('stop fails a call still pending with OUTCOME_UNKNOWN', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const sent = app.commands.send(placeOrder(), OrderReceipt);
  const settled = sent.then(
    () => assert.fail('the call resolved after the app stopped'),
    (error) => error,
  );
  await flush();

  const stopping = app.shutdown();
  await hub.halfClosed;
  hub.end();
  await stopping;
  assert.ok((await settled) instanceof OutcomeUnknownError);
});

appTest('a failed deregistration still closes the stream and settles stop', async () => {
  const base = fakeClock(0);
  const clock = {
    ...base,
    setTimeout(callback, delayMs) {
      // The 1 s wait for the empty Register's ack is the only timer of this size in the test.
      if (delayMs === 1000) {
        throw new Error('the clock failed');
      }
      return base.setTimeout(callback, delayMs);
    },
  };
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
  let handlerSignal;
  app.commandHandler(PlaceOrder, OrderReceipt, async (_payload, context) => {
    handlerSignal = context.signal;
    await new Promise(() => {});
    return { orderId: 'o-1', total: 1 };
  });
  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05.000Z' }));
  await flush();
  assert.equal(handlerSignal.aborted, false);

  const stopping = app.shutdown();
  // The drain still runs after the rejected deregistration: the 5 s bound aborts the handler.
  await flush();
  base.advance(5000);
  await flush();
  assert.equal(handlerSignal.aborted, true);
  // The close ran too: the hub sees the half-close.
  await hub.halfClosed;
  hub.end();
  await assert.rejects(stopping, /the clock failed/);
  assert.equal(base.pendingTimers(), 0);
});

appTest('a send inside a handler carries the handled request correlation id', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderReceipt, async (payload) => {
    const stock = await app.queries.send(CheckStock({ quantity: payload.quantity }), Stock);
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
  // A nested request carries the version headers of its own definitions too.
  assert.equal(nested[0].headers['snodra-schema-version'], '1');
  assert.equal(nested[0].headers['snodra-response-schema-version'], '1');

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

appTest('app.commands.send writes a command and returns the decoded reply', async () => {
  const hub = scriptedHub();
  // The type is handled here too, so the flag is what sends it through the hub (D-29 rule 3).
  const app = newApp(hub, { alwaysRouteThroughHub: true });
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 42 }));

  await startApp(app, hub);
  const sent = app.commands.send(
    PlaceOrder({ orderId: 'o-1', quantity: 2, placedAt: new Date('2026-01-02T03:04:05Z') }),
    OrderReceipt,
  );
  await flush();

  const [request] = requests(hub);
  assert.equal(request.type, 'orders.PlaceOrder');
  assert.equal(request.kind, RequestKind.COMMAND);
  // Both versions are explicit, also for version 1, and no correlation id is added outside a handler.
  assert.deepEqual(request.headers, {
    'snodra-schema-version': '1',
    'snodra-response-schema-version': '1',
  });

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

appTest('a request carries the versions of its request and reply definitions', async () => {
  const VersionedRequest = message('orders.VersionedRequest', {
    version: 2,
    shape: t.object({ orderId: t.string() }),
  });
  const VersionedReply = message('orders.VersionedReply', {
    version: 3,
    shape: t.object({ total: t.integer() }),
  });
  const hub = scriptedHub();
  const app = newApp(hub, { alwaysRouteThroughHub: true });
  app.commandHandler(VersionedRequest, VersionedReply, () => ({ total: 7 }));

  await startApp(app, hub);
  const sent = app.commands.send(VersionedRequest({ orderId: 'o-1' }), VersionedReply);
  await flush();

  const [request] = requests(hub);
  assert.equal(request.headers['snodra-schema-version'], '2');
  assert.equal(request.headers['snodra-response-schema-version'], '3');

  hub.send(
    ServerMessage.create({
      message: {
        $case: 'reply',
        reply: Reply.create({
          requestId: request.id,
          result: { $case: 'payload', payload: encoder.encode('{"total":7}') },
        }),
      },
    }),
  );
  assert.deepEqual(await sent, { total: 7 });
  await stopApp(app, hub);
});

appTest('a served request hands its version headers to the handler and answers its reply version', async () => {
  const HandledRequest = message('orders.HandledRequest', {
    version: 2,
    shape: t.object({ value: t.integer() }),
  });
  const HandledReply = message('orders.HandledReply', {
    version: 3,
    shape: t.object({ doubled: t.integer() }),
  });
  const hub = scriptedHub();
  const app = newApp(hub);
  let seen;
  app.commandHandler(HandledRequest, HandledReply, (payload, ctx) => {
    seen = ctx.headers;
    return { doubled: payload.value * 2 };
  });

  await startApp(app, hub);
  hub.send(
    incoming('orders.HandledRequest', { value: 21 }, RequestKind.COMMAND, 'r-1', {
      'snodra-schema-version': '2',
      'snodra-response-schema-version': '3',
    }),
  );
  await flush();

  // The serving side reads the versions the hub routed by and hands them to the handler.
  assert.equal(seen['snodra-schema-version'], '2');
  assert.equal(seen['snodra-response-schema-version'], '3');
  // The reply is encoded with the reply definition the response header names (version 3).
  assert.deepEqual(JSON.parse(decoder.decode(replies(hub)[0].result.payload)), { doubled: 42 });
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

appTest('app.commands.send forwards the routing key', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const sent = app.commands.send(placeOrder(), OrderReceipt, { routingKey: 'o-1' });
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

  const sent = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 1000 });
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
  const sent = app.commands.send(placeOrder(), OrderReceipt, { signal: controller.signal });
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

  const sent = app.commands.send(placeOrder(), OrderReceipt);
  await flush();
  hub.end();

  await assert.rejects(sent, (error) => error instanceof OutcomeUnknownError && error.code === 'OUTCOME_UNKNOWN');
  await app.shutdown();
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
    () => app.commands.send({ orderId: 'o-1', quantity: 1, placedAt: new Date() }, OrderReceipt),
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

  const sent = app.commands.send(placeOrder(), OrderReceipt);
  await flush();
  clock.advance(5000);

  await assert.rejects(
    sent,
    (error) =>
      error instanceof NeverSentError &&
      error.code === 'NEVER_SENT' &&
      error.message === "no hub took 'orders.PlaceOrder' within 5s",
  );
  assert.equal(requests(hub).length, 0);
  await app.shutdown();
});

appTest('a chosen timeout bounds the wait for an acknowledged hub', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  hub.holdRegisters();
  const app = newApp(hub, {}, { clock });
  await app.start();
  await flush();

  const sent = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 1200 });
  await flush();
  clock.advance(1199);
  clock.advance(1);

  await assert.rejects(
    sent,
    (error) =>
      error instanceof NeverSentError &&
      error.code === 'NEVER_SENT' &&
      error.message === "no hub took 'orders.PlaceOrder' within 1200ms",
  );
  assert.equal(requests(hub).length, 0);
  await app.shutdown();
});

appTest('an abort before the write answers NEVER_SENT', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    app.commands.send(placeOrder(), OrderReceipt, { signal: controller.signal }),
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
  const sent = app.commands.send(placeOrder(), OrderReceipt, { signal: controller.signal });
  await flush();
  controller.abort();

  await assert.rejects(sent, (error) => error instanceof NeverSentError && error.code === 'NEVER_SENT');
  assert.equal(requests(hub).length, 0);
  await app.shutdown();
});

appTest('stop before start closes without opening a stream', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await app.shutdown();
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

  const stopping = app.shutdown();
  const again = app.shutdown();
  assert.equal(stopping, again);
  await hub.halfClosed;
  hub.end();
  await stopping;
  assert.equal(hub.received.filter((message) => message.message?.$case === 'register').length, 2);
  await app.shutdown(); // a third call returns at once
});

appTest('an explicit setting wins over the environment', async () => {
  const hub = scriptedHub();
  const env = settingsFromEnv({ SNODRA_SERVICE_NAME: 'orders-service', SNODRA_SERVER_MAX_CONCURRENT_HANDLERS: '9' });
  const app = track(
    new App({ ...env, instanceId: 'instance-1', maxConcurrentHandlers: 3 }, { dial: () => hub.client }),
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
    app.queries.send(CheckStock({ quantity: 1 }), Stock),
    (error) => error instanceof NoHandlerError && error.code === 'NO_HANDLER',
  );
  await app.shutdown();
});

appTest('a refused registration is retried at the cap and stays readable', async () => {
  const clock = fakeClock(0);
  const hubs = [];
  const details = 'type orders.PlaceOrder is owned by billing-service';
  const dial = () => {
    const hub = scriptedHub();
    if (hubs.length === 0) {
      hub.refuseNextRegister(status.ALREADY_EXISTS, details);
    }
    hubs.push(hub);
    return hub.client;
  };
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000' },
    { dial, clock, random: () => 0.5 },
  );
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));
  await app.start();
  await flush();
  assert.equal(hubs.length, 1);

  // L1-REJECTION: the refusal is exposed and the attempt is kept alive, retried at 90 % of the cap.
  assert.deepEqual(app.rejection(), { hub: 'static://hub:7000', code: 'ALREADY_EXISTS', message: details });
  await assert.rejects(
    app.ready(1000),
    (error) =>
      error instanceof Rejected &&
      !(error instanceof ContractRejected) &&
      error.code === 'REJECTED' &&
      error.rejectionCode === 'ALREADY_EXISTS',
  );
  assert.equal(hubs[0].received.filter((message) => message.message?.$case === 'register').length, 1);

  clock.advance(4499);
  await flush();
  assert.equal(hubs.length, 1);
  clock.advance(1);
  await flush();
  assert.equal(hubs.length, 2);
  assert.equal(hubs[1].registers.length, 1); // the second attempt registered
  assert.equal(app.rejection()?.code, 'ALREADY_EXISTS'); // the public refusal is never cleared
  await app.ready(1000); // the ack cleared the current refusal
  await stopApp(app, hubs[1]);
});

appTest('a refusal after an acknowledged attempt names the hub by its id', async () => {
  const clock = fakeClock(0);
  const hubs = [];
  const dial = () => {
    const hub = scriptedHub({ hubId: 'hub-1' });
    if (hubs.length === 1) {
      hub.refuseNextRegister(status.ALREADY_EXISTS, 'type orders.PlaceOrder is owned by other-service');
    }
    hubs.push(hub);
    return hub.client;
  };
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000' },
    { dial, clock, random: () => 0.5 },
  );
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));
  await app.start();
  await flush();
  assert.equal(hubs.length, 1);

  // The first stream is acknowledged (its hub id is known), then an ordinary closure reconnects
  // and the second attempt is refused.
  hubs[0].drop(status.UNAVAILABLE, 'the hub went away');
  await flush();
  clock.advance(500);
  await flush();
  assert.equal(hubs.length, 2);

  const rejection = app.rejection();
  assert.ok(rejection !== undefined);
  assert.equal(rejection.hub, 'hub-1');
  assert.equal(rejection.code, 'ALREADY_EXISTS');
  await app.shutdown();
});

appTest('a contract conflict is retried at the cap and ready() reports ContractRejected', async () => {
  const clock = fakeClock(0);
  const details =
    'fixtures.PlaceOrder (payload 1, response 1) already has a live definition with a different schema; ' +
    'a changed schema needs a new version';
  const hubs = [];
  const dial = () => {
    const hub = scriptedHub();
    if (hubs.length === 0) {
      hub.refuseNextRegister(status.FAILED_PRECONDITION, details);
    }
    hubs.push(hub);
    return hub.client;
  };
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000' },
    { dial, clock, random: () => 0.5 },
  );
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await app.start();
  await flush();
  assert.deepEqual(app.rejection(), { hub: 'static://hub:7000', code: 'FAILED_PRECONDITION', message: details });

  // L1-CONTRACT-REFUSED: the process keeps running, the reason is readable as its own error, and
  // no second Register comes within a second.
  await assert.rejects(
    app.ready(1000),
    (error) =>
      error instanceof ContractRejected &&
      error instanceof Rejected &&
      error.code === 'CONTRACT_REJECTED' &&
      error.rejectionCode === 'FAILED_PRECONDITION' &&
      error.message.includes(details) &&
      error.message.includes('a changed schema needs a new version'),
  );
  clock.advance(4499);
  await flush();
  assert.equal(hubs.length, 1);
  clock.advance(1);
  await flush();
  assert.equal(hubs.length, 2);
  assert.equal(hubs[1].registers.length, 1);
  assert.equal(app.rejection()?.code, 'FAILED_PRECONDITION');
  await app.ready(1000);
  await stopApp(app, hubs[1]);
});

appTest('a call before start is refused, and registration closes at start', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await assert.rejects(
    app.queries.send(CheckStock({ quantity: 1 }), Stock),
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

appTest('the Register announces the package version as client_version', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);
  assert.equal(hub.registers[0].clientVersion, `snodra-messaging/${pkg.version}`);
  await stopApp(app, hub);
});

appTest('client_version is derived from the package version, not a literal', async () => {
  // The manifest is 0.0.0 until CI cuts the first version, so the assertion above cannot tell a
  // derived value from the old hardcoded one. This seam supplies another version and pins the
  // derivation itself.
  const hub = scriptedHub();
  const app = newApp(hub, {}, { packageVersion: '9.8.7' });
  await startApp(app, hub);
  assert.equal(hub.registers[0].clientVersion, 'snodra-messaging/9.8.7');
  await stopApp(app, hub);
});

appTest('an unknown request mode is served as unary', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let called = 0;
  app.queryHandler(GetOrder, Order, () => {
    called += 1;
    return { orderId: 'o-1', total: 9 };
  });

  await startApp(app, hub);
  // hub.proto defines no mode 9: the protocol serves any other mode value as unary.
  hub.send(incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.QUERY, 'm-1', {}, 9));
  await flush();

  assert.equal(called, 1);
  assert.deepEqual(JSON.parse(decoder.decode(replies(hub)[0].result.payload)), { orderId: 'o-1', total: 9 });
  await stopApp(app, hub);
});

appTest('a subscription for a type the instance does not serve is INVALID_REQUEST', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.queryHandler(GetOrder, Order, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  hub.send(incoming('orders.Unknown', { value: 1 }, RequestKind.QUERY, 's-1', {}, RequestMode.SUBSCRIPTION));
  await flush();

  const error = ends(hub)[0].error;
  assert.equal(error.code, ErrorCode.INVALID_REQUEST);
  assert.equal(error.message, 'no subscription handler for orders.Unknown on this instance');
  await stopApp(app, hub);
});

appTest('a subscription request to a unary query handler is INVALID_REQUEST', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let called = 0;
  app.queryHandler(GetOrder, Order, () => {
    called += 1;
    return { orderId: 'o-1', total: 1 };
  });

  await startApp(app, hub);
  hub.send(incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.QUERY, 's-1', {}, RequestMode.SUBSCRIPTION));
  await flush();

  const error = ends(hub)[0].error;
  assert.equal(error.code, ErrorCode.INVALID_REQUEST);
  assert.equal(error.message, 'orders.GetOrder is not a subscription query handler (it answers mode UNARY)');
  assert.equal(called, 0);
  await stopApp(app, hub);
});

appTest('a finished request returns its permit at once when the hub runs low', async () => {
  const hub = scriptedHub();
  const app = newApp(hub, { maxConcurrentHandlers: 1 });
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  assert.equal(hub.registers[0].initialPermits, 1);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' }));
  await flush();

  // With one permit the hub holds none once the request arrived, so the grant goes back at once.
  assert.deepEqual(
    permits(hub).map((permit) => permit.count),
    [1],
  );
  const written = hub.received.map((message) => message.message?.$case);
  assert.ok(written.indexOf('reply') < written.indexOf('permits')); // answered, then granted
  await stopApp(app, hub);
});

appTest('a refused request returns its permit too', async () => {
  const hub = scriptedHub();
  const app = newApp(hub, { maxConcurrentHandlers: 1 });
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  hub.send(incoming('orders.Unknown', { value: 1 }));
  await flush();

  assert.equal(replies(hub)[0].result.error.code, ErrorCode.NO_HANDLER);
  assert.deepEqual(
    permits(hub).map((permit) => permit.count),
    [1],
  );
  await stopApp(app, hub);
});

appTest('a subscription request takes no permit', async () => {
  const hub = scriptedHub();
  const app = newApp(hub, { maxConcurrentHandlers: 1 });
  app.queryHandler(GetOrder, Order, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  hub.send(incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.QUERY, 's-1', {}, RequestMode.SUBSCRIPTION));
  await flush();

  assert.equal(ends(hub)[0].error.code, ErrorCode.INVALID_REQUEST);
  // A subscription target is passive at the hub: it spent no permit, so none is given back.
  assert.deepEqual(permits(hub), []);
  await stopApp(app, hub);
});

appTest('a subscription is not counted by the route before its handler runs', async () => {
  // Four permits (low water two), one subscription for a served query type and one command: the
  // command leaves three held, above the low water, so the grant waits for the 50 ms timer. A route
  // that counted the subscription would leave two and flush at once.
  const hub = scriptedHub();
  const app = newApp(hub, { maxConcurrentHandlers: 4 });
  app.queryHandler(GetOrder, Order, () => ({ orderId: 'o-1', total: 1 }));
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  hub.send(incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.QUERY, 's-1', {}, RequestMode.SUBSCRIPTION));
  hub.send(
    incoming(
      'orders.PlaceOrder',
      { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' },
      RequestKind.COMMAND,
      'c-1',
    ),
  );
  await flush();

  assert.deepEqual(permits(hub), []);
  await stopApp(app, hub);
});

appTest('a refused subscription gives no permit back when its handling ends', async () => {
  // One permit (low water zero): a serve that counted the subscription would write one permit
  // back, now or when the 50 ms timer fires. The correct code writes none, ever.
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, { maxConcurrentHandlers: 1 }, { clock });
  app.queryHandler(GetOrder, Order, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  hub.send(incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.QUERY, 's-1', {}, RequestMode.SUBSCRIPTION));
  await flush();
  clock.advance(60);
  await flush();

  assert.deepEqual(permits(hub), []);
  await stopApp(app, hub);
});

appTest('a stream that ends during the drain is not re-dialled', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  let dials = 0;
  const app = newApp(
    hub,
    {},
    {
      clock,
      dial: () => {
        dials += 1;
        return hub.client;
      },
    },
  );
  const gate = deferred();
  app.commandHandler(PlaceOrder, OrderReceipt, async () => {
    await gate.promise;
    return { orderId: 'o-1', total: 1 };
  });

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' }));
  await flush();
  assert.equal(dials, 1);

  const stopping = app.shutdown();
  await flush(); // the empty Register and its ack
  hub.end(); // the hub closes the stream while the handler still drains
  await flush();
  // Past the 500 ms backoff floor, well inside the 5 s drain: a loop that still reconnects dials.
  clock.advance(1000);
  await flush();
  assert.equal(dials, 1);

  gate.resolve();
  await flush();
  await stopping;
});

appTest('a stream that ends stops the permits flush timer', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock }); // 256 permits: the completion only arms the 50 ms timer
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' }));
  await flush();

  const stopping = app.shutdown();
  await hub.halfClosed;
  hub.end();
  await stopping;
  // No stray flush timer outlives the stream. Advancing the clock would run it and hide the leak.
  assert.equal(clock.pendingTimers(), 0);
});

appTest('permits are batched: the 16th completion flushes one Permits', async () => {
  const hub = scriptedHub();
  const app = newApp(hub); // 256 permits, so the hub still holds plenty
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  for (let index = 0; index < 16; index += 1) {
    hub.send(
      incoming(
        'orders.PlaceOrder',
        { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' },
        RequestKind.COMMAND,
        `r-${index}`,
      ),
    );
  }
  await flush();

  assert.equal(replies(hub).length, 16);
  assert.deepEqual(
    permits(hub).map((permit) => permit.count),
    [16],
  );
  await stopApp(app, hub);
});

appTest('the first grant waits 50 ms before its batch goes out', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' }));
  await flush();
  assert.deepEqual(permits(hub), []); // the hub still holds 255 of its 256

  clock.advance(49);
  await flush();
  assert.deepEqual(permits(hub), []);

  clock.advance(1);
  await flush();
  assert.deepEqual(
    permits(hub).map((permit) => permit.count),
    [1],
  );
  await stopApp(app, hub);
});

appTest('the low-water mark comes from the stream initial permits', async () => {
  const hub = scriptedHub();
  const app = newApp(hub, { maxConcurrentHandlers: 3 });
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  // One request at a time, so the ledger sees the completions against a known arrival count.
  hub.send(
    incoming(
      'orders.PlaceOrder',
      { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' },
      RequestKind.COMMAND,
      'r-1',
    ),
  );
  await flush();
  assert.deepEqual(permits(hub), []); // the hub still holds 2, above the mark of 1: the timer waits

  hub.send(
    incoming(
      'orders.PlaceOrder',
      { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' },
      RequestKind.COMMAND,
      'r-2',
    ),
  );
  await flush();

  // min(16, 3 / 2) = 1: the second completion leaves the hub one permit, so both go back at once.
  assert.deepEqual(
    permits(hub).map((permit) => permit.count),
    [2],
  );
  await stopApp(app, hub);
});

appTest('the local budget is the announced permits: no more handlers run at once', async () => {
  const hub = scriptedHub();
  const app = newApp(hub, { maxConcurrentHandlers: 1 });
  const started = [];
  const gates = new Map();
  app.commandHandler(PlaceOrder, OrderReceipt, async (payload) => {
    started.push(payload.orderId);
    const gate = deferred();
    gates.set(payload.orderId, gate);
    await gate.promise;
    return { orderId: payload.orderId, total: 1 };
  });

  await startApp(app, hub);
  hub.send(
    incoming(
      'orders.PlaceOrder',
      { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' },
      RequestKind.COMMAND,
      'r-1',
    ),
  );
  hub.send(
    incoming(
      'orders.PlaceOrder',
      { orderId: 'o-2', quantity: 1, placedAt: '2026-01-02T03:04:05Z' },
      RequestKind.COMMAND,
      'r-2',
    ),
  );
  await flush();
  assert.deepEqual(started, ['o-1']); // the budget is exhausted; the second request waits

  gates.get('o-1').resolve();
  await flush();
  assert.deepEqual(started, ['o-1', 'o-2']); // the grant resumes the queue
  assert.deepEqual(
    permits(hub).map((permit) => permit.count),
    [1],
  );

  gates.get('o-2').resolve();
  await flush();
  assert.equal(replies(hub).length, 2);
  await stopApp(app, hub);
});

appTest('a call that chose no timeout is guarded by the hub maximum plus 1 s', async () => {
  const clock = fakeClock(0);
  // A 5 s maximum keeps the advance below the heartbeat's 3-interval silence watch.
  const hub = scriptedHub({ maxTimeoutMs: 5000 });
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  let settled = false;
  const sent = app.commands.send(placeOrder(), OrderReceipt);
  void sent.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  await flush();
  const [request] = requests(hub);
  assert.equal(request.timeoutMs, 0); // the hub applies its own default

  clock.advance(5999);
  await flush();
  assert.equal(settled, false); // the guard is the hub's bound plus 1 s

  clock.advance(1);
  await flush();
  assert.equal(settled, true);
  const error = await sent.then(
    () => assert.fail('the call resolved'),
    (reason) => reason,
  );
  assert.ok(error instanceof MessageTimeoutError);
  assert.equal(hub.received.filter((message) => message.message?.$case === 'cancel').length, 1);
  await stopApp(app, hub);
});

appTest('a per-type timeout override bounds the local guard', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ typeTimeoutsMs: { 'orders.PlaceOrder': 2000 } });
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  let settled = false;
  const sent = app.commands.send(placeOrder(), OrderReceipt);
  void sent.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  await flush();

  clock.advance(2999);
  await flush();
  assert.equal(settled, false);

  clock.advance(1);
  await flush();
  assert.equal(settled, true);
  const error = await sent.then(
    () => assert.fail('the call resolved'),
    (reason) => reason,
  );
  assert.ok(error instanceof MessageTimeoutError);
  await stopApp(app, hub);
});

appTest('a timed call is guarded 1 s past its own timeout', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  let settled = false;
  const sent = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 1000 });
  void sent.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  await flush();

  clock.advance(1999);
  await flush();
  assert.equal(settled, false);

  clock.advance(1);
  await flush();
  assert.equal(settled, true);
  const error = await sent.then(
    () => assert.fail('the call resolved'),
    (reason) => reason,
  );
  assert.ok(error instanceof MessageTimeoutError);
  await stopApp(app, hub);
});

function gatherPart(id, seq, payload, service, instance, failure) {
  return ServerMessage.create({
    message: {
      $case: 'part',
      part: ReplyPart.create({
        requestId: id,
        seq: BigInt(seq),
        responderService: service,
        responderInstance: instance,
        ...(failure === undefined
          ? { payload: encoder.encode(JSON.stringify(payload)) }
          : { error: WireError.create({ requestId: id, code: failure.code, message: failure.message }) }),
      }),
    },
  });
}

function gatherEnd(id, parts, failed = 0, timedOut = 0) {
  return ServerMessage.create({
    message: { $case: 'end', end: ReplyEnd.create({ requestId: id, parts, failed, timedOut }) },
  });
}

appTest('a gather collects every target until the ReplyEnd', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const gathering = app.queries.scatterGather(Inventory({ item: 'sku-1' }), InventoryLevel, { timeoutMs: 2000 });
  await flush();
  const request = requests(hub)[0];
  assert.equal(request.mode, RequestMode.SCATTER_GATHER);
  assert.equal(request.kind, RequestKind.QUERY);
  assert.equal(request.timeoutMs, 2000);
  assert.equal(request.headers['snodra-schema-version'], '1');
  assert.equal(request.headers['snodra-response-schema-version'], '1');

  hub.send(gatherPart(request.id, 0, { item: 'sku-1', level: 4 }, 'stock-a', 'a1'));
  hub.send(
    gatherPart(request.id, 1, undefined, 'stock-b', 'b1', {
      code: ErrorCode.RESOURCE_EXHAUSTED,
      message: 'queue full',
    }),
  );
  hub.send(gatherEnd(request.id, 2, 1, 1));

  const gathered = await gathering;
  assert.equal(gathered.parts.length, 2);
  assert.equal(gathered.targets, 3);
  assert.equal(gathered.failed, 1);
  assert.equal(gathered.timedOut, 1);
  assert.deepEqual(
    { ...gathered.parts[0], error: undefined },
    { service: 'stock-a', instance: 'a1', value: { item: 'sku-1', level: 4 }, error: undefined },
  );
  assert.equal(gathered.parts[1].service, 'stock-b');
  assert.equal(gathered.parts[1].value, undefined);
  assert.equal(gathered.parts[1].error.code, 'RESOURCE_EXHAUSTED');
  assert.equal(gathered.parts[1].error.detail, 'queue full');
  await stopApp(app, hub);
});

appTest('a gather answer that does not decode is a failed part, not a failed gather', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const gathering = app.queries.scatterGather(Inventory({ item: 'sku-1' }), InventoryLevel);
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 0, { level: 4 }, 'stock-a', 'a1'));
  hub.send(gatherEnd(request.id, 1));

  const gathered = await gathering;
  assert.equal(gathered.parts.length, 1);
  assert.equal(gathered.failed, 1);
  assert.match(gathered.parts[0].error.message, /^cannot decode the answer of stock-a\/a1:/);
  await stopApp(app, hub);
});

appTest('a gather answers the hub error that ends the whole request', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const gathering = app.queries.scatterGather(Inventory({ item: 'sku-1' }), InventoryLevel);
  await flush();
  const request = requests(hub)[0];
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'error',
        error: WireError.create({ requestId: request.id, code: ErrorCode.NO_HANDLER, message: 'no handler' }),
      },
    }),
  );

  await assert.rejects(gathering, (error) => error instanceof NoHandlerError && error.code === 'NO_HANDLER');
  await stopApp(app, hub);
});

appTest('a gather that gets no ReplyEnd is TIMEOUT and cancels the gather', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  let settled = false;
  const gathering = app.queries.scatterGather(Inventory({ item: 'sku-1' }), InventoryLevel, { timeoutMs: 1000 });
  void gathering.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  await flush();
  const request = requests(hub)[0];

  clock.advance(1999);
  await flush();
  assert.equal(settled, false);

  clock.advance(1);
  await flush();
  assert.equal(settled, true);
  const error = await gathering.then(
    () => assert.fail('the gather resolved'),
    (reason) => reason,
  );
  assert.ok(error instanceof MessageTimeoutError);
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [request.id],
  );
  await stopApp(app, hub);
});

appTest('an abort after the gather was written sends Cancel and answers CANCELLED', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const controller = new AbortController();
  const gathering = app.queries.scatterGather(Inventory({ item: 'sku-1' }), InventoryLevel, {
    signal: controller.signal,
  });
  await flush();
  const request = requests(hub)[0];
  controller.abort();

  await assert.rejects(gathering, (error) => error instanceof CancelledError && error.code === 'CANCELLED');
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [request.id],
  );
  await stopApp(app, hub);
});

appTest('a hub stream that ends with a gather pending answers OUTCOME_UNKNOWN', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const gathering = app.queries.scatterGather(Inventory({ item: 'sku-1' }), InventoryLevel);
  await flush();
  hub.end();

  await assert.rejects(gathering, (error) => error instanceof OutcomeUnknownError);
  await app.shutdown();
});

function flows(hub) {
  return hub.received.filter((message) => message.message?.$case === 'flow').map((message) => message.message.flow);
}

function streamEnd(id, parts, failure) {
  return ServerMessage.create({
    message: {
      $case: 'end',
      end: ReplyEnd.create({
        requestId: id,
        parts,
        ...(failure === undefined
          ? {}
          : { error: WireError.create({ requestId: id, code: failure.code, message: failure.message }) }),
      }),
    },
  });
}

appTest('a stream sends nothing until its first next, then yields the parts under credit', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel, { initialCredit: 4 });
  await flush();
  assert.deepEqual(requests(hub), []);

  const first = items.next();
  await flush();
  const request = requests(hub)[0];
  assert.equal(request.mode, RequestMode.STREAMING);
  assert.equal(request.kind, RequestKind.QUERY);
  assert.equal(request.initialCredit, 4);

  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  assert.deepEqual((await first).value, { item: 'sku-1', level: 1 });

  const second = items.next();
  await flush();
  hub.send(gatherPart(request.id, 2, { item: 'sku-1', level: 2 }, 'stock-a', 'a1'));
  assert.deepEqual((await second).value, { item: 'sku-1', level: 2 });
  // Half of a window of four was read: the hub gets that many credits back.
  assert.deepEqual(
    flows(hub).map((flow) => ({ id: flow.requestId, credits: flow.credits })),
    [{ id: request.id, credits: 2 }],
  );

  const third = items.next();
  await flush();
  hub.send(gatherPart(request.id, 3, { item: 'sku-1', level: 3 }, 'stock-a', 'a1'));
  assert.deepEqual((await third).value, { item: 'sku-1', level: 3 });
  const fourth = items.next();
  await flush();
  hub.send(gatherPart(request.id, 4, { item: 'sku-1', level: 4 }, 'stock-a', 'a1'));
  assert.deepEqual((await fourth).value, { item: 'sku-1', level: 4 });
  assert.equal(flows(hub).length, 2);

  const fifth = items.next();
  await flush();
  hub.send(streamEnd(request.id, 4));
  assert.deepEqual(await fifth, { done: true, value: undefined });
  await stopApp(app, hub);
});

appTest('a stream with no chosen credit sends the protocol window of 64', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel);
  const first = items.next();
  await flush();
  assert.equal(requests(hub)[0].initialCredit, 64);
  hub.send(streamEnd(requests(hub)[0].id, 0));
  assert.deepEqual(await first, { done: true, value: undefined });
  await stopApp(app, hub);
});

appTest('breaking out of a stream cancels it at the hub', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel, { initialCredit: 2 });
  const seen = [];
  const reading = (async () => {
    for await (const item of items) {
      seen.push(item);
      break;
    }
  })();
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  await reading;

  assert.deepEqual(seen, [{ item: 'sku-1', level: 1 }]);
  assert.deepEqual(
    cancels(hub).map((cancel) => ({ id: cancel.requestId, reason: cancel.reason })),
    [{ id: request.id, reason: 'collector cancelled' }],
  );
  await stopApp(app, hub);
});

appTest('an abort after the stream was written sends Cancel and answers CANCELLED', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const controller = new AbortController();
  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel, { signal: controller.signal });
  const first = items.next();
  await flush();
  const request = requests(hub)[0];
  controller.abort();

  await assert.rejects(first, (error) => error instanceof CancelledError);
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [request.id],
  );
  await stopApp(app, hub);
});

appTest('an abort before the first next answers NEVER_SENT and sends nothing', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const controller = new AbortController();
  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel, { signal: controller.signal });
  controller.abort();

  await assert.rejects(items.next(), (error) => error instanceof NeverSentError);
  assert.deepEqual(requests(hub), []);
  await stopApp(app, hub);
});

appTest('a gap in a stream is INVALID_REQUEST and cancels it', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel);
  const first = items.next();
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 2, { item: 'sku-1', level: 2 }, 'stock-a', 'a1'));

  await assert.rejects(first, (error) => error instanceof InvalidRequestError && /lost 1 part/.test(error.message));
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [request.id],
  );
  await stopApp(app, hub);
});

appTest('a clean end that counts more parts than arrived is INVALID_REQUEST', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel);
  const first = items.next();
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  assert.deepEqual((await first).value, { item: 'sku-1', level: 1 });

  const second = items.next();
  await flush();
  hub.send(streamEnd(request.id, 3));
  await assert.rejects(second, (error) => error instanceof InvalidRequestError && /lost 2 part/.test(error.message));
  await stopApp(app, hub);
});

appTest('a stream with no first part is TIMEOUT and cancels it', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel, { timeoutMs: 1000 });
  const first = items.next();
  await flush();
  const request = requests(hub)[0];

  clock.advance(2999);
  await flush();
  clock.advance(1);
  await assert.rejects(first, (error) => error instanceof MessageTimeoutError);
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [request.id],
  );
  await stopApp(app, hub);
});

appTest('a stream the hub ends with an error answers its code', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel);
  const first = items.next();
  await flush();
  const request = requests(hub)[0];
  hub.send(streamEnd(request.id, 0, { code: ErrorCode.TIMEOUT, message: 'idle timeout' }));

  await assert.rejects(first, (error) => error instanceof MessageTimeoutError);
  await stopApp(app, hub);
});

appTest('a hub stream that ends with a stream open answers OUTCOME_UNKNOWN', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel);
  const first = items.next();
  await flush();
  hub.end();

  await assert.rejects(first, (error) => error instanceof OutcomeUnknownError);
  await app.shutdown();
});

appTest('a subscription returns the initial result and yields its updates under credit', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus, {
    initialCredit: 2,
  });
  await flush();
  const request = requests(hub)[0];
  assert.equal(request.mode, RequestMode.SUBSCRIPTION);
  assert.equal(request.kind, RequestKind.QUERY);
  assert.equal(request.initialCredit, 2);

  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  const sub = await opening;
  assert.deepEqual(sub.initial, { item: 'sku-1', level: 1 });
  // A window of two refills by one, and the initial result counts as consumed.
  assert.deepEqual(
    flows(hub).map((flow) => ({ id: flow.requestId, credits: flow.credits })),
    [{ id: request.id, credits: 1 }],
  );

  const update = sub.next();
  await flush();
  hub.send(gatherPart(request.id, 2, { item: 'sku-1', level: 2 }, 'stock-a', 'a1'));
  assert.deepEqual(await update, { done: false, value: { item: 'sku-1', level: 2 } });
  assert.equal(flows(hub).length, 2);

  const done = sub.next();
  await flush();
  hub.send(streamEnd(request.id, 2));
  assert.deepEqual(await done, { done: true, value: undefined });
  await stopApp(app, hub);
});

appTest('breaking out of a subscription cancels it at the hub', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus);
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  const sub = await opening;

  const seen = [];
  const reading = (async () => {
    for await (const update of sub) {
      seen.push(update);
      break;
    }
  })();
  await flush();
  hub.send(gatherPart(request.id, 2, { item: 'sku-1', level: 2 }, 'stock-a', 'a1'));
  await reading;

  assert.deepEqual(seen, [{ item: 'sku-1', level: 2 }]);
  assert.deepEqual(
    cancels(hub).map((cancel) => ({ id: cancel.requestId, reason: cancel.reason })),
    [{ id: request.id, reason: 'subscriber cancelled' }],
  );
  await stopApp(app, hub);
});

appTest('cancel() ends a subscription and writes one Cancel', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus);
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  const sub = await opening;

  sub.cancel();
  sub.cancel();
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [request.id],
  );
  assert.deepEqual(await sub.next(), { done: true, value: undefined });
  await stopApp(app, hub);
});

appTest('an abort after the initial result cancels the subscription and answers CANCELLED', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const controller = new AbortController();
  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus, {
    signal: controller.signal,
  });
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  const sub = await opening;

  controller.abort();
  await assert.rejects(sub.next(), (error) => error instanceof CancelledError);
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [request.id],
  );
  await stopApp(app, hub);
});

appTest('a subscription with no initial result is TIMEOUT and cancels it', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus, {
    timeoutMs: 1000,
  });
  await flush();
  const request = requests(hub)[0];

  clock.advance(1999);
  await flush();
  clock.advance(1);
  await assert.rejects(opening, (error) => error instanceof MessageTimeoutError);
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [request.id],
  );
  await stopApp(app, hub);
});

appTest('a gap in the updates is INVALID_REQUEST and cancels the subscription', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus);
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  const sub = await opening;

  const update = sub.next();
  await flush();
  hub.send(gatherPart(request.id, 3, { item: 'sku-1', level: 3 }, 'stock-a', 'a1'));
  await assert.rejects(update, (error) => error instanceof InvalidRequestError && /lost 1 part/.test(error.message));
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [request.id],
  );
  await stopApp(app, hub);
});

appTest('a subscription the hub ends with an error answers its code', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus);
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  const sub = await opening;

  const update = sub.next();
  await flush();
  hub.send(
    streamEnd(request.id, 1, { code: ErrorCode.RESOURCE_EXHAUSTED, message: 'subscriber buffer (256) exceeded' }),
  );
  await assert.rejects(update, (error) => error instanceof HandlerBusyError);
  await stopApp(app, hub);
});

appTest('a subscription the hub ends before its initial result is INVALID_REQUEST', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus);
  await flush();
  hub.send(streamEnd(requests(hub)[0].id, 0));
  await assert.rejects(opening, (error) => error instanceof InvalidRequestError);
  await stopApp(app, hub);
});

appTest('a hub stream lost after the initial result answers OUTCOME_UNKNOWN', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus);
  await flush();
  hub.send(gatherPart(requests(hub)[0].id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  const sub = await opening;

  const update = sub.next();
  await flush();
  hub.end();
  await assert.rejects(update, (error) => error instanceof OutcomeUnknownError);
  await app.shutdown();
});

// ---- Serving streaming and subscription handlers -------------------------------------------

const ListStock = message('stock.ListStock', { shape: t.object({ item: t.string() }) });

function incomingStream(type, payload, id, credit, headers = {}) {
  return ServerMessage.create({
    message: {
      $case: 'request',
      request: Request.create({
        id,
        kind: RequestKind.QUERY,
        type,
        payload: encoder.encode(JSON.stringify(payload)),
        headers,
        mode: RequestMode.STREAMING,
        initialCredit: credit,
      }),
    },
  });
}

function incomingSubscription(type, payload, id, headers = {}) {
  return ServerMessage.create({
    message: {
      $case: 'request',
      request: Request.create({
        id,
        kind: RequestKind.QUERY,
        type,
        payload: encoder.encode(JSON.stringify(payload)),
        headers,
        mode: RequestMode.SUBSCRIPTION,
      }),
    },
  });
}

function flow(id, credits) {
  return ServerMessage.create({ message: { $case: 'flow', flow: Flow.create({ requestId: id, credits }) } });
}

function hubCancel(id, reason) {
  return ServerMessage.create({ message: { $case: 'cancel', cancel: Cancel.create({ requestId: id, reason }) } });
}

appTest('a streaming handler registers its type and serves items under the caller credit', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  const seen = [];
  app.streamingQueryHandler(ListStock, InventoryLevel, async function* (query, ctx) {
    seen.push({ query, signal: ctx.signal, correlationId: ctx.correlationId });
    for (let level = 1; level <= 3; level += 1) {
      yield { item: query.item, level };
    }
  });

  await startApp(app, hub);
  assert.deepEqual(hub.registers[0].queryTypes, ['stock.ListStock']);
  assert.deepEqual(hub.registers[0].subscriptionQueryTypes, []);
  const contract = hub.registers[0].contracts[0];
  assert.equal(contract.kind, ContractKind.CONTRACT_KIND_QUERY);
  assert.equal(contract.subscription, false);
  assert.equal(contract.responseVersion, 1);

  hub.send(incomingStream('stock.ListStock', { item: 'sku-1' }, 's#1', 2, { correlationId: 'c-1' }));
  await flush();
  assert.deepEqual(
    parts(hub).map((part) => ({
      id: part.requestId,
      seq: Number(part.seq),
      value: JSON.parse(decoder.decode(part.payload)),
    })),
    [
      { id: 's#1', seq: 1, value: { item: 'sku-1', level: 1 } },
      { id: 's#1', seq: 2, value: { item: 'sku-1', level: 2 } },
    ],
  );
  assert.deepEqual(ends(hub), []);
  assert.equal(seen[0].query.item, 'sku-1');
  assert.equal(seen[0].correlationId, 'c-1');

  hub.send(flow('s#1', 1));
  await flush();
  assert.deepEqual(
    parts(hub).map((part) => Number(part.seq)),
    [1, 2, 3],
  );
  assert.equal(ends(hub)[0].requestId, 's#1');
  assert.equal(ends(hub)[0].parts, 3);
  assert.equal(ends(hub)[0].error, undefined);
  await stopApp(app, hub);
});

appTest('a streaming handler that throws ends the stream with its stable code', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.streamingQueryHandler(ListStock, InventoryLevel, async function* (query) {
    yield { item: query.item, level: 1 };
    throw new HandlerError('stock lookup failed', { details: { item: query.item } });
  });

  await startApp(app, hub);
  hub.send(incomingStream('stock.ListStock', { item: 'sku-1' }, 's#1', 4));
  await flush();

  const end = ends(hub)[0];
  assert.equal(end.parts, 1);
  assert.equal(end.error.code, ErrorCode.HANDLER_ERROR);
  assert.equal(end.error.message, 'stock lookup failed');
  assert.deepEqual(JSON.parse(decoder.decode(end.error.details)), { item: 'sku-1' });
  await stopApp(app, hub);
});

appTest('a streaming handler that runs out of credit ends TIMEOUT and aborts it', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, { streamCreditTimeout: 50 }, { clock });
  let aborted = false;
  app.streamingQueryHandler(ListStock, InventoryLevel, async function* (query, ctx) {
    ctx.signal.addEventListener('abort', () => {
      aborted = true;
    });
    yield { item: query.item, level: 1 };
    yield { item: query.item, level: 2 };
  });

  await startApp(app, hub);
  hub.send(incomingStream('stock.ListStock', { item: 'sku-1' }, 's#1', 1));
  await flush();
  assert.equal(parts(hub).length, 1);

  clock.advance(50);
  await flush();
  assert.equal(aborted, true);
  const end = ends(hub)[0];
  assert.equal(end.parts, 1);
  assert.equal(end.error.code, ErrorCode.TIMEOUT);
  assert.equal(end.error.message, 'no credit within 50ms');
  await stopApp(app, hub);
});

appTest('a hub Cancel stops a streaming handler and writes no ReplyEnd', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let aborted = false;
  app.streamingQueryHandler(ListStock, InventoryLevel, async function* (query, ctx) {
    ctx.signal.addEventListener('abort', () => {
      aborted = true;
    });
    yield { item: query.item, level: 1 };
    await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve));
    yield { item: query.item, level: 2 };
  });

  await startApp(app, hub);
  hub.send(incomingStream('stock.ListStock', { item: 'sku-1' }, 's#1', 4));
  await flush();
  assert.equal(parts(hub).length, 1);

  hub.send(hubCancel('s#1', 'caller stopped'));
  await flush();
  assert.equal(aborted, true);
  assert.deepEqual(ends(hub), []);
  await stopApp(app, hub);
});

appTest('a unary request to a streaming handler is INVALID_REQUEST naming the mode', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let called = 0;
  app.streamingQueryHandler(ListStock, InventoryLevel, async function* () {
    called += 1;
    yield { item: 'sku-1', level: 1 };
  });

  await startApp(app, hub);
  hub.send(incoming('stock.ListStock', { item: 'sku-1' }, RequestKind.QUERY, 'q-1'));
  await flush();

  const error = replies(hub)[0].result.error;
  assert.equal(error.code, ErrorCode.INVALID_REQUEST);
  assert.equal(error.message, 'stock.ListStock is a streaming query: send it with app.queries.stream (mode STREAMING)');
  assert.equal(called, 0);
  await stopApp(app, hub);
});

appTest('a streaming request to a command handler is NO_HANDLER in a ReplyEnd', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  hub.send(
    incomingStream('orders.PlaceOrder', { orderId: 'o-1', quantity: 1, placedAt: '2026-01-02T03:04:05Z' }, 's#1', 4),
  );
  await flush();

  assert.deepEqual(replies(hub), []);
  const error = ends(hub)[0].error;
  assert.equal(error.code, ErrorCode.NO_HANDLER);
  assert.equal(error.message, 'no handler for type orders.PlaceOrder');
  await stopApp(app, hub);
});

appTest('a finished streaming request returns its permit', async () => {
  const hub = scriptedHub();
  const app = newApp(hub, { maxConcurrentHandlers: 1 });
  app.streamingQueryHandler(ListStock, InventoryLevel, async function* (query) {
    yield { item: query.item, level: 1 };
  });

  await startApp(app, hub);
  hub.send(incomingStream('stock.ListStock', { item: 'sku-1' }, 's#1', 4));
  await flush();

  assert.equal(ends(hub)[0].parts, 1);
  assert.deepEqual(
    permits(hub).map((permit) => permit.count),
    [1],
  );
  await stopApp(app, hub);
});

appTest('a subscription handler registers the type and answers the initial request', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.subscriptionQueryHandler(WatchInventory, { initial: InventoryStatus, update: InventoryStatus }, (query) => ({
    item: query.item,
    level: 1,
  }));

  await startApp(app, hub);
  assert.deepEqual(hub.registers[0].queryTypes, ['stock.WatchInventory']);
  assert.deepEqual(hub.registers[0].subscriptionQueryTypes, ['stock.WatchInventory']);
  const contract = hub.registers[0].contracts[0];
  assert.equal(contract.kind, ContractKind.CONTRACT_KIND_QUERY);
  assert.equal(contract.subscription, true);
  assert.equal(contract.responseVersion, 1);
  const response = JSON.parse(decoder.decode(contract.responseSchema));
  assert.equal(response.title, 'stock.WatchInventory.Response');
  assert.deepEqual(Object.keys(response.$defs), ['initial', 'update']);

  hub.send(incoming('stock.WatchInventory', { item: 'sku-1' }, RequestKind.QUERY, 'w#0'));
  await flush();
  assert.deepEqual(JSON.parse(decoder.decode(replies(hub)[0].result.payload)), { item: 'sku-1', level: 1 });
  await stopApp(app, hub);
});

appTest('hubIds names the acknowledged hubs and subscriptionsServed counts the open subscriptions', async () => {
  const hub = scriptedHub({ hubId: 'hub-7' });
  const app = newApp(hub);
  app.subscriptionQueryHandler(WatchInventory, { initial: InventoryStatus, update: InventoryStatus }, (query) => ({
    item: query.item,
    level: 1,
  }));

  assert.deepEqual(app.hubIds(), []);
  assert.equal(app.subscriptionsServed, 0);
  await startApp(app, hub);
  assert.deepEqual(app.hubIds(), ['hub-7']);
  assert.equal(app.subscriptionsServed, 0);

  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-1' }, 'w#1'));
  await flush();
  assert.equal(app.subscriptionsServed, 1);

  await stopApp(app, hub);
  assert.deepEqual(app.hubIds(), []);
  assert.equal(app.subscriptionsServed, 0);
});

appTest('a subscription target gets the updates its match accepts and ends cleanly', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  const updates = app.subscriptionQueryHandler(
    WatchInventory,
    { initial: InventoryStatus, update: InventoryStatus },
    (query) => ({ item: query.item, level: 1 }),
  );

  await startApp(app, hub);
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-1' }, 'w#1'));
  await flush();

  assert.equal(
    updates.emit((query) => query.item === 'sku-1', { item: 'sku-1', level: 2 }),
    1,
  );
  assert.equal(
    updates.emit((query) => query.item === 'other', { item: 'other', level: 3 }),
    0,
  );
  assert.equal(updates.emit(undefined, { item: 'sku-1', level: 4 }), 1);
  await flush();
  assert.deepEqual(
    parts(hub).map((part) => ({
      id: part.requestId,
      seq: Number(part.seq),
      value: JSON.parse(decoder.decode(part.payload)),
    })),
    [
      { id: 'w#1', seq: 1, value: { item: 'sku-1', level: 2 } },
      { id: 'w#1', seq: 2, value: { item: 'sku-1', level: 4 } },
    ],
  );

  assert.equal(updates.complete(undefined), 1);
  await flush();
  const end = ends(hub)[0];
  assert.equal(end.requestId, 'w#1');
  assert.equal(end.parts, 2);
  assert.equal(end.error, undefined);
  await stopApp(app, hub);
});

appTest('an update emitted before a subscription is admitted is held, then written', async () => {
  const gate = deferred();
  const hub = scriptedHub();
  const app = newApp(
    hub,
    {},
    {
      identity: async () => {
        await gate.promise;
        return { subject: 'user-1', roles: [], claims: {} };
      },
    },
  );
  const updates = app.subscriptionQueryHandler(
    WatchInventory,
    { initial: InventoryStatus, update: InventoryStatus },
    (query) => ({ item: query.item, level: 1 }),
  );

  await startApp(app, hub);
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-1' }, 'w#1', { authorization: 'Bearer a.b.c' }));
  await flush();
  assert.equal(updates.emit(undefined, { item: 'sku-1', level: 2 }), 1);
  await flush();
  assert.deepEqual(parts(hub), []);

  gate.resolve();
  await flush();
  assert.deepEqual(
    parts(hub).map((part) => Number(part.seq)),
    [1],
  );
  await stopApp(app, hub);
});

appTest('a hub Cancel removes a subscription target and nothing more is emitted', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  const updates = app.subscriptionQueryHandler(
    WatchInventory,
    { initial: InventoryStatus, update: InventoryStatus },
    (query) => ({ item: query.item, level: 1 }),
  );

  await startApp(app, hub);
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-1' }, 'w#1'));
  await flush();
  updates.emit(undefined, { item: 'sku-1', level: 2 });
  hub.send(hubCancel('w#1', 'subscriber stopped'));
  await flush();
  assert.equal(updates.emit(undefined, { item: 'sku-1', level: 3 }), 0);

  assert.deepEqual(
    parts(hub).map((part) => Number(part.seq)),
    [1],
  );
  assert.deepEqual(ends(hub), []);
  await stopApp(app, hub);
});

appTest('a subscription limit refuses the next target with RESOURCE_EXHAUSTED', async () => {
  const hub = scriptedHub();
  const app = newApp(hub, { maxSubscriptions: 1 });
  app.subscriptionQueryHandler(WatchInventory, { initial: InventoryStatus, update: InventoryStatus }, (query) => ({
    item: query.item,
    level: 1,
  }));

  await startApp(app, hub);
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-1' }, 'w#1'));
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-2' }, 'w#2'));
  await flush();

  const end = ends(hub)[0];
  assert.equal(end.requestId, 'w#2');
  assert.equal(end.parts, 0);
  assert.equal(end.error.code, ErrorCode.RESOURCE_EXHAUSTED);
  assert.equal(end.error.message, 'subscription limit (1) reached');
  await stopApp(app, hub);
});

appTest('a duplicate subscription id is INVALID_REQUEST', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.subscriptionQueryHandler(WatchInventory, { initial: InventoryStatus, update: InventoryStatus }, (query) => ({
    item: query.item,
    level: 1,
  }));

  await startApp(app, hub);
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-1' }, 'w#1'));
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-2' }, 'w#1'));
  await flush();

  const end = ends(hub)[0];
  assert.equal(end.error.code, ErrorCode.INVALID_REQUEST);
  assert.equal(end.error.message, 'subscription w#1 is already open');
  await stopApp(app, hub);
});

appTest('updates.fail ends the subscription with HANDLER_ERROR', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  const updates = app.subscriptionQueryHandler(
    WatchInventory,
    { initial: InventoryStatus, update: InventoryStatus },
    (query) => ({ item: query.item, level: 1 }),
  );

  await startApp(app, hub);
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-1' }, 'w#1'));
  await flush();
  updates.emit(undefined, { item: 'sku-1', level: 2 });
  assert.equal(updates.fail(undefined, new HandlerError('emitter failed', { code: 'UNAUTHENTICATED' })), 1);
  await flush();

  const end = ends(hub)[0];
  assert.equal(end.parts, 1);
  assert.equal(end.error.requestId, 'w#1');
  assert.equal(end.error.code, ErrorCode.HANDLER_ERROR);
  assert.equal(end.error.message, 'emitter failed');
  await stopApp(app, hub);
});

appTest('a subscription request to a stream handler is INVALID_REQUEST', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.streamingQueryHandler(ListStock, InventoryLevel, async function* (query) {
    yield { item: query.item, level: 1 };
  });

  await startApp(app, hub);
  hub.send(incomingSubscription('stock.ListStock', { item: 'sku-1' }, 'w#1'));
  await flush();

  const error = ends(hub)[0].error;
  assert.equal(error.code, ErrorCode.INVALID_REQUEST);
  assert.equal(error.message, 'stock.ListStock is not a subscription query handler (it answers mode STREAMING)');
  await stopApp(app, hub);
});

appTest('a subscription request to a command handler is INVALID_REQUEST', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));

  await startApp(app, hub);
  hub.send(incomingSubscription('orders.PlaceOrder', { orderId: 'o-1' }, 'w#1'));
  await flush();

  const error = ends(hub)[0].error;
  assert.equal(error.code, ErrorCode.INVALID_REQUEST);
  assert.equal(error.message, 'no subscription handler for orders.PlaceOrder on this instance');
  await stopApp(app, hub);
});

appTest('a unary request that is not #0 to a subscription handler is INVALID_REQUEST', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let called = 0;
  app.subscriptionQueryHandler(WatchInventory, { initial: InventoryStatus, update: InventoryStatus }, (query) => {
    called += 1;
    return { item: query.item, level: 1 };
  });

  await startApp(app, hub);
  hub.send(incoming('stock.WatchInventory', { item: 'sku-1' }, RequestKind.QUERY, 'w-1'));
  await flush();

  const error = replies(hub)[0].result.error;
  assert.equal(error.code, ErrorCode.INVALID_REQUEST);
  assert.equal(
    error.message,
    'stock.WatchInventory is a subscription query: send it with app.queries.subscribe (mode SUBSCRIPTION)',
  );
  assert.equal(called, 0);
  await stopApp(app, hub);
});

appTest('stop ends the served subscriptions before the half-close', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  const updates = app.subscriptionQueryHandler(
    WatchInventory,
    { initial: InventoryStatus, update: InventoryStatus },
    (query) => ({ item: query.item, level: 1 }),
  );

  await startApp(app, hub);
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-1' }, 'w#1'));
  await flush();
  updates.emit(undefined, { item: 'sku-1', level: 2 });
  await flush();

  let atHalfClose;
  const stopping = app.shutdown();
  void hub.halfClosed.then(() => {
    atHalfClose = hub.received.map((message) => message.message?.$case);
    hub.end();
  });
  await stopping;

  assert.equal(ends(hub)[0].requestId, 'w#1');
  assert.ok(atHalfClose.indexOf('end') >= 0);
  assert.deepEqual(
    hub.received.filter((message) => message.message?.$case === 'cancel'),
    [],
  );
});

appTest('a gather, a stream or a subscription without a hub answers NEVER_SENT', async () => {
  const hub = scriptedHub();
  const app = newApp(hub, { hubEnabled: false });
  await app.start();

  await assert.rejects(
    app.queries.scatterGather(Inventory({ item: 'sku-1' }), InventoryLevel),
    (error) => error instanceof NeverSentError && /connects to no hub/.test(error.message),
  );
  await assert.rejects(
    app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus),
    (error) => error instanceof NeverSentError && /connects to no hub/.test(error.message),
  );
  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel);
  await assert.rejects(
    items.next(),
    (error) => error instanceof NeverSentError && /connects to no hub/.test(error.message),
  );
  assert.equal(hub.received.length, 0);
  await app.shutdown();
});

appTest('a subscription whose initial part is not seq 1 is INVALID_REQUEST', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus);
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 2, { item: 'sku-1', level: 2 }, 'stock-a', 'a1'));

  await assert.rejects(opening, (error) => error instanceof InvalidRequestError && /lost 1 part/.test(error.message));
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [request.id],
  );
  await stopApp(app, hub);
});

// ---- Fix round: hub Error, queued ends, finished readers, pending cancels ---------------------

function hubError(id, code, message) {
  return ServerMessage.create({
    message: { $case: 'error', error: WireError.create({ requestId: id, code, message }) },
  });
}

async function settledOrHang(promise) {
  return Promise.race([
    promise.then(
      (value) => ({ settled: value }),
      (error) => ({ settled: error }),
    ),
    new Promise((resolve) => setTimeout(() => resolve('HUNG'), 50)),
  ]);
}

appTest('a hub Error for a stream fails it at once with NO_HANDLER', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel, { timeoutMs: 1000 });
  const first = items.next();
  await flush();
  const request = requests(hub)[0];
  hub.send(hubError(request.id, ErrorCode.NO_HANDLER, 'no handler'));

  await assert.rejects(first, (error) => error instanceof NoHandlerError && error.code === 'NO_HANDLER');
  // The hub answered: no local guard fired and no Cancel was written.
  clock.advance(5000);
  await flush();
  assert.deepEqual(cancels(hub), []);
  await stopApp(app, hub);
});

appTest('a hub Error for a stream fails it at once with INVALID_REQUEST', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel, { timeoutMs: 1000 });
  const first = items.next();
  await flush();
  const request = requests(hub)[0];
  hub.send(hubError(request.id, ErrorCode.INVALID_REQUEST, 'not a streaming type'));

  await assert.rejects(first, (error) => error instanceof InvalidRequestError && error.code === 'INVALID_REQUEST');
  clock.advance(5000);
  await flush();
  assert.deepEqual(cancels(hub), []);
  await stopApp(app, hub);
});

appTest('a hub Error for a subscription fails it at once, before or after the initial result', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus);
  await flush();
  const firstRequest = requests(hub)[0];
  hub.send(hubError(firstRequest.id, ErrorCode.INVALID_REQUEST, 'not a subscription type'));
  await assert.rejects(opening, (error) => error instanceof InvalidRequestError);

  const opening2 = app.queries.subscribe(WatchInventory({ item: 'sku-2' }), InventoryStatus, InventoryStatus);
  await flush();
  const request = requests(hub)[1];
  hub.send(gatherPart(request.id, 1, { item: 'sku-2', level: 1 }, 'stock-a', 'a1'));
  const sub = await opening2;
  const pending = sub.next();
  await flush();
  hub.send(hubError(request.id, ErrorCode.CANCELLED, 'max subscription duration'));
  await assert.rejects(pending, (error) => error instanceof CancelledError);
  await stopApp(app, hub);
});

appTest('a subscription end queued before admission is written once admitted', async () => {
  const gate = deferred();
  const hub = scriptedHub();
  const app = newApp(
    hub,
    {},
    {
      identity: async () => {
        await gate.promise;
        return { subject: 'user-1', roles: [], claims: {} };
      },
    },
  );
  const updates = app.subscriptionQueryHandler(
    WatchInventory,
    { initial: InventoryStatus, update: InventoryStatus },
    (query) => ({ item: query.item, level: 1 }),
  );

  await startApp(app, hub);
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-1' }, 'w#1', { authorization: 'Bearer a.b.c' }));
  await flush();
  assert.equal(updates.emit(undefined, { item: 'sku-1', level: 2 }), 1);
  assert.equal(updates.complete(undefined), 1);
  await flush();
  assert.deepEqual(parts(hub), []);
  assert.deepEqual(ends(hub), []);

  gate.resolve();
  await flush();
  assert.deepEqual(
    parts(hub).map((part) => Number(part.seq)),
    [1],
  );
  assert.deepEqual(
    ends(hub).map((end) => ({ id: end.requestId, parts: end.parts })),
    [{ id: 'w#1', parts: 1 }],
  );
  await stopApp(app, hub);
});

appTest('a clean stream end finishes the reader: the map is empty and a second next is done', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel);
  const first = items.next();
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  assert.deepEqual((await first).value, { item: 'sku-1', level: 1 });
  hub.send(streamEnd(request.id, 1));
  assert.deepEqual(await items.next(), { done: true, value: undefined });

  assert.equal(app.outboundStreams.size, 0);
  const second = await settledOrHang(items.next());
  assert.deepEqual(second, { settled: { done: true, value: undefined } });
  await stopApp(app, hub);
});

appTest('a clean subscription end finishes the reader: the map is empty and a second next is done', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus);
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  const sub = await opening;
  hub.send(streamEnd(request.id, 1));
  assert.deepEqual(await sub.next(), { done: true, value: undefined });

  assert.equal(app.outboundStreams.size, 0);
  const second = await settledOrHang(sub.next());
  assert.deepEqual(second, { settled: { done: true, value: undefined } });
  await stopApp(app, hub);
});

appTest('a short clean end fails the reader without a Cancel and finishes it', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel);
  const first = items.next();
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  assert.deepEqual((await first).value, { item: 'sku-1', level: 1 });
  hub.send(streamEnd(request.id, 2));
  await assert.rejects(
    items.next(),
    (error) => error instanceof InvalidRequestError && /lost 1 part/.test(error.message),
  );

  assert.deepEqual(cancels(hub), []);
  assert.equal(app.outboundStreams.size, 0);
  assert.deepEqual(await items.next(), { done: true, value: undefined });
  await stopApp(app, hub);
});

appTest('returning a stream while a next is pending settles that next', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel);
  const pending = items.next();
  await flush();
  const returning = items.return();

  await assert.rejects(pending, (error) => error instanceof CancelledError);
  assert.deepEqual(await returning, { done: true, value: undefined });
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [requests(hub)[0].id],
  );
  await stopApp(app, hub);
});

appTest('cancelling a subscription while a next is pending settles that next', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus);
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  const sub = await opening;
  const pending = sub.next();
  await flush();
  sub.cancel();

  await assert.rejects(pending, (error) => error instanceof CancelledError);
  assert.deepEqual(
    cancels(hub).map((cancel) => cancel.requestId),
    [request.id],
  );
  await stopApp(app, hub);
});

appTest('a serving stream with initial_credit 0 sends the protocol window of 64 parts', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.streamingQueryHandler(ListStock, InventoryLevel, async function* (query) {
    for (let level = 1; level <= 65; level += 1) {
      yield { item: query.item, level };
    }
  });

  await startApp(app, hub);
  hub.send(incomingStream('stock.ListStock', { item: 'sku-1' }, 's#1', 0));
  await flush();
  assert.equal(parts(hub).length, 64);
  assert.deepEqual(ends(hub), []);

  hub.send(flow('s#1', 1));
  await flush();
  assert.equal(parts(hub).length, 65);
  assert.equal(ends(hub)[0].parts, 65);
  await stopApp(app, hub);
});

appTest('a quiet subscription has no idle timeout after the initial result', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus, {
    timeoutMs: 1000,
  });
  await flush();
  const request = requests(hub)[0];
  hub.send(gatherPart(request.id, 1, { item: 'sku-1', level: 1 }, 'stock-a', 'a1'));
  const sub = await opening;

  const pending = sub.next();
  // Past the unary guard a subscription's initial result would use, and below the heartbeat
  // eviction threshold: no update guard may fire, and the heartbeat echo keeps the stream alive.
  clock.advance(5000);
  await flush();
  assert.deepEqual(ends(hub), []);
  assert.deepEqual(cancels(hub), []);

  hub.send(gatherPart(request.id, 2, { item: 'sku-1', level: 2 }, 'stock-a', 'a1'));
  assert.deepEqual(await pending, { done: false, value: { item: 'sku-1', level: 2 } });
  hub.send(streamEnd(request.id, 2));
  assert.deepEqual(await sub.next(), { done: true, value: undefined });
  await stopApp(app, hub);
});

appTest('served subscriptions end after the empty Register ack, not before', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const app = newApp(hub, {}, { clock });
  app.subscriptionQueryHandler(WatchInventory, { initial: InventoryStatus, update: InventoryStatus }, (query) => ({
    item: query.item,
    level: 1,
  }));

  await startApp(app, hub);
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-1' }, 'w#1'));
  await flush();

  hub.holdRegisters();
  const stopping = app.shutdown();
  void hub.halfClosed.then(() => hub.end());
  await flush();
  // The empty Register is unanswered: the served subscription has not ended yet.
  assert.deepEqual(ends(hub), []);
  assert.equal(hub.registers.length, 1);

  clock.advance(1000);
  await flush();
  assert.equal(ends(hub)[0].requestId, 'w#1');
  assert.equal(hub.registers.length, 1); // the held Register was never accepted
  await stopping;
  hub.releaseRegisters();
});

appTest('a streaming handler holds its permit until the stream ends', async () => {
  const gate = deferred();
  const hub = scriptedHub();
  const app = newApp(hub, { maxConcurrentHandlers: 1 });
  app.streamingQueryHandler(ListStock, InventoryLevel, async function* (query) {
    yield { item: query.item, level: 1 };
    await gate.promise;
  });

  await startApp(app, hub);
  hub.send(incomingStream('stock.ListStock', { item: 'sku-1' }, 's#1', 2));
  await flush();
  assert.equal(parts(hub).length, 1);
  // The handler is still running: its one permit has not gone back.
  assert.deepEqual(permits(hub), []);

  gate.resolve();
  await flush();
  assert.equal(ends(hub)[0].parts, 1);
  assert.deepEqual(
    permits(hub).map((permit) => permit.count),
    [1],
  );
  await stopApp(app, hub);
});

appTest('maxResults is sent on a gather, a stream and a subscription', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  const gathering = app.queries.scatterGather(Inventory({ item: 'sku-1' }), InventoryLevel, { maxResults: 2 });
  await flush();
  assert.equal(requests(hub)[0].maxResults, 2);
  hub.send(gatherEnd(requests(hub)[0].id, 2));
  await gathering;

  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel, { maxResults: 1 });
  const first = items.next();
  await flush();
  assert.equal(requests(hub)[1].maxResults, 1);
  hub.send(streamEnd(requests(hub)[1].id, 0));
  await first;

  const opening = app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus, {
    maxResults: 3,
  });
  await flush();
  assert.equal(requests(hub)[2].maxResults, 3);
  hub.send(hubError(requests(hub)[2].id, ErrorCode.INVALID_REQUEST, 'stop'));
  await assert.rejects(opening, (error) => error instanceof InvalidRequestError);
  await stopApp(app, hub);
});

appTest('a maxResults outside the uint32 range is refused before anything is sent', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);

  await assert.rejects(
    app.queries.scatterGather(Inventory({ item: 'sku-1' }), InventoryLevel, { maxResults: -1 }),
    (error) => error instanceof ConfigurationError && /maxResults/.test(error.message),
  );
  const items = app.queries.stream(Inventory({ item: 'sku-1' }), InventoryLevel, { maxResults: 2 ** 32 });
  await assert.rejects(
    items.next(),
    (error) => error instanceof ConfigurationError && /maxResults/.test(error.message),
  );
  await assert.rejects(
    app.queries.subscribe(WatchInventory({ item: 'sku-1' }), InventoryStatus, InventoryStatus, { maxResults: 1.5 }),
    (error) => error instanceof ConfigurationError && /maxResults/.test(error.message),
  );
  assert.deepEqual(requests(hub), []);
  await stopApp(app, hub);
});

appTest('a queued subscription end is replaced by the admission refusal', async () => {
  const gate = deferred();
  const hub = scriptedHub();
  const app = newApp(
    hub,
    {},
    {
      identity: async () => {
        await gate.promise;
        throw new Error('bad token');
      },
    },
  );
  const updates = app.subscriptionQueryHandler(
    WatchInventory,
    { initial: InventoryStatus, update: InventoryStatus },
    (query) => ({ item: query.item, level: 1 }),
  );

  await startApp(app, hub);
  hub.send(incomingSubscription('stock.WatchInventory', { item: 'sku-1' }, 'w#1', { authorization: 'Bearer a.b.c' }));
  await flush();
  assert.equal(updates.complete(undefined), 1);
  gate.resolve();
  await flush();

  const end = ends(hub)[0];
  assert.equal(end.requestId, 'w#1');
  assert.equal(end.parts, 0);
  assert.equal(end.error.code, ErrorCode.UNAUTHENTICATED);
  assert.equal(end.error.message, 'bad token');
  await stopApp(app, hub);
});

// --- Task 10: processorControl.pause/resume, resetHandler ---

const OrderPlaced = message('orders.OrderPlaced', { shape: t.object({ orderId: t.string() }) });

/**
 * An app with event handlers on the hubless in-memory stores: its consumers run in-process, so a
 * pause, a resume and the status they report are the ones a deployment sees.
 */
function eventApp({ clock = fakeClock(0), store, eventStore, processors = ['default'] } = {}) {
  const memory = store ?? new MemoryStore({ clock: () => clock.now() });
  const events = eventStore ?? new MemoryEventStore({ segments: 1 });
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false, outboxEnabled: false },
    { clock, store: memory, eventStore: events },
  );
  for (const processor of processors) {
    app.eventHandler(OrderPlaced, () => {}, { processingGroup: processor });
  }
  return { app, store: memory, eventStore: events, clock };
}

/** The state a started processor reports, read from the App's control plane. */
function stateOf(app, processor) {
  return app
    .controlPlaneForTest()
    ?.statuses()
    .find((status) => status.name === processor)?.state;
}

/** The store's control port with every method delegated and `setPaused` recorded (or gated). */
function watchingControl(store, { hang = false } = {}) {
  const inner = store.control;
  const paused = [];
  store.control = {
    get: (processor) => inner.get(processor),
    setPaused: (processor, isPaused, by, now) => {
      paused.push({ processor, paused: isPaused, by });
      return hang ? new Promise(() => {}) : inner.setPaused(processor, isPaused, by, now);
    },
    lock: (processor, operation, lease, now) => inner.lock(processor, operation, lease, now),
    extend: (processor, operation, lease, now) => inner.extend(processor, operation, lease, now),
    release: (processor, operation, now) => inner.release(processor, operation, now),
    expire: (processor, now) => inner.expire(processor, now),
    setReplay: (processor, ranges, now) => inner.setReplay(processor, ranges, now),
    removeRange: (processor, range, now) => inner.removeRange(processor, range, now),
  };
  return paused;
}

appTest('processorControl.pause writes the pause by local and pauses the consumer; resume clears both', async () => {
  const { app, store } = eventApp();
  await app.start();
  try {
    assert.equal(stateOf(app, 'default'), ProcessorState.PROCESSOR_RUNNING);
    await app.processorControl.pause('default');
    const paused = await store.control.get('default');
    assert.equal(paused.paused, true);
    assert.equal(paused.pausedBy, 'local');
    await flush();
    assert.equal(stateOf(app, 'default'), ProcessorState.PROCESSOR_PAUSED);

    // Idempotent: a second pause keeps the same state and does not fail.
    await app.processorControl.pause('default');
    await flush();
    const again = await store.control.get('default');
    assert.equal(again.paused, true);
    assert.equal(again.pausedBy, 'local');
    assert.equal(stateOf(app, 'default'), ProcessorState.PROCESSOR_PAUSED);

    await app.processorControl.resume('default');
    const resumed = await store.control.get('default');
    assert.equal(resumed.paused, false);
    assert.equal(resumed.pausedBy, undefined);
    await flush();
    assert.equal(stateOf(app, 'default'), ProcessorState.PROCESSOR_RUNNING);
  } finally {
    await app.shutdown();
  }
});

appTest('processorControl.pause refuses a processor this instance does not run, naming it', async () => {
  const { app } = eventApp({ processors: ['default'] });
  await app.start();
  try {
    await assert.rejects(
      app.processorControl.pause('projections'),
      (error) =>
        error instanceof InvalidRequestError &&
        error.code === 'INVALID_REQUEST' &&
        /processor projections does not run on this instance/.test(error.message),
    );
    await assert.rejects(app.processorControl.resume('projections'), InvalidRequestError);
    assert.equal(app.controlPlaneForTest().statuses().length, 1);
  } finally {
    await app.shutdown();
  }
});

appTest('processorControl.pause before start and after stop refuses naming the state, as send does', async () => {
  const { app } = eventApp();
  await assert.rejects(
    app.processorControl.pause('default'),
    (error) =>
      error instanceof InvalidRequestError && /processorControl.pause: the app is not started/.test(error.message),
  );
  await assert.rejects(
    app.processorControl.resume('default'),
    (error) =>
      error instanceof InvalidRequestError && /processorControl.resume: the app is not started/.test(error.message),
  );
  await app.start();
  await app.shutdown();
  await assert.rejects(
    app.processorControl.pause('default'),
    (error) =>
      error instanceof InvalidRequestError && /processorControl.pause: the app was shut down/.test(error.message),
  );
  await assert.rejects(
    app.processorControl.resume('default'),
    (error) =>
      error instanceof InvalidRequestError && /processorControl.resume: the app was shut down/.test(error.message),
  );
});

appTest('the pause store write is bounded by timeoutMs', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const paused = watchingControl(store, { hang: true });
  const { app } = eventApp({ clock, store });
  await app.start();
  try {
    const pausing = app.processorControl.pause('default', { timeoutMs: 250 });
    clock.advance(250);
    await assert.rejects(
      pausing,
      (error) =>
        error instanceof OutcomeUnknownError &&
        /processorControl.pause: the message store did not answer within 250ms/.test(error.message),
    );
    assert.equal(paused.length, 1, 'the write was attempted once');
    assert.equal(
      stateOf(app, 'default'),
      ProcessorState.PROCESSOR_RUNNING,
      'a write that did not answer pauses nothing',
    );
  } finally {
    await app.shutdown();
  }
});

appTest('a signal aborted before the call refuses before anything is written', async () => {
  const { app, store } = eventApp();
  await app.start();
  try {
    const paused = watchingControl(store);
    const controller = new AbortController();
    controller.abort();
    await assert.rejects(
      app.processorControl.pause('default', { signal: controller.signal }),
      (error) =>
        error instanceof NeverSentError &&
        /processorControl.pause: the request was cancelled before it was sent/.test(error.message),
    );
    assert.deepEqual(paused, [], 'the store was never asked');
    assert.equal((await store.control.get('default')).paused, false);
    assert.equal(stateOf(app, 'default'), ProcessorState.PROCESSOR_RUNNING);
  } finally {
    await app.shutdown();
  }
});

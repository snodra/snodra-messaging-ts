import assert from 'node:assert/strict';
import test from 'node:test';
import { Reply, ReplyEnd, ReplyPart, RequestKind, RequestMode, ServerMessage } from '../dist/hubpb/hub.js';
import {
  App,
  authenticated,
  ConfigurationError,
  InvalidRequestError,
  message,
  NeverSentError,
  NoHandlerError,
  RemoteHandlerError,
  t,
  UnauthenticatedError,
} from '../dist/index.js';
import { scriptedHub } from './scripted-hub.mjs';

const appTest = (name, fn) => test(name, { timeout: 5000 }, fn);

const PlaceOrder = message('orders.PlaceOrder', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});
const OrderReceipt = message('orders.OrderReceipt', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});
const GetOrder = message('orders.GetOrder', { shape: t.object({ orderId: t.string() }) });
const Order = message('orders.Order', { shape: t.object({ orderId: t.string(), total: t.integer() }) });
const WatchOrders = message('orders.WatchOrders', { shape: t.object({ orderId: t.string() }) });
const OrderEvent = message('orders.OrderEvent', { shape: t.object({ orderId: t.string() }) });
const WatchSub = message('orders.WatchSub', { shape: t.object({ orderId: t.string() }) });
const Stock = message('stock.Stock', { shape: t.object({ available: t.boolean() }) });
const CheckStock = message('stock.CheckStock', { shape: t.object({ quantity: t.integer() }) });

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function placeOrder(orderId = 'o-1') {
  return PlaceOrder({ orderId, quantity: 1 });
}

function receipt(orderId = 'o-1') {
  return { orderId, total: 1 };
}

async function flush() {
  for (let i = 0; i < 4; i += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

async function stopApp(app, hub) {
  const stopping = app.shutdown();
  void hub.halfClosed.then(() => hub.end());
  await flush();
  await stopping;
}

function requests(hub) {
  return hub.received.filter((entry) => entry.message?.$case === 'request').map((entry) => entry.message.request);
}

function replyPayload(hub, id, payload) {
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'reply',
        reply: Reply.create({
          requestId: id,
          result: { $case: 'payload', payload: encoder.encode(JSON.stringify(payload)) },
        }),
      },
    }),
  );
}

function incoming(type, payload, id = 'r-1', headers = {}) {
  return ServerMessage.create({
    message: {
      $case: 'request',
      request: {
        id,
        kind: RequestKind.COMMAND,
        type,
        payload: encoder.encode(JSON.stringify(payload)),
        headers,
      },
    },
  });
}

/** An app with no hub at all; its dial would fail the test if anything tried to connect. */
function hubless(overrides = {}, options = {}) {
  return new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false, ...overrides },
    {
      dial: () => {
        throw new Error('a hubless app must not dial');
      },
      ...options,
    },
  );
}

/** An app over one scripted hub. */
function withHub(overrides = {}, options = {}) {
  const hub = scriptedHub();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000', ...overrides },
    { dial: () => hub.client, ...options },
  );
  return { app, hub };
}

// ---- no hub: D-29 rule 2 ----------------------------------------------------

appTest('a command of a type the instance serves is answered in-process', async () => {
  const app = hubless();
  let seen;
  app.commandHandler(PlaceOrder, OrderReceipt, (payload, context) => {
    seen = { payload, context };
    return receipt(payload.orderId);
  });
  await app.start();

  assert.deepEqual(await app.commands.send(placeOrder(), OrderReceipt), receipt());
  assert.deepEqual(seen.payload, placeOrder());
  // The handler sees the headers a request through the hub would carry, and no caller.
  assert.equal(seen.context.caller, undefined);
  assert.equal(seen.context.headers['snodra-schema-version'], '1');
  assert.equal(seen.context.headers['snodra-response-schema-version'], '1');
  assert.match(seen.context.correlationId, /^[0-9a-f-]{36}$/);
  await app.shutdown();
});

appTest('a point query of a type the instance serves is answered in-process', async () => {
  const app = hubless({ hubAddress: '' }); // no address at all is a service without a hub too
  app.queryHandler(CheckStock, Stock, () => ({ available: true }));
  await app.start();
  assert.deepEqual(await app.queries.send(CheckStock({ quantity: 1 }), Stock), { available: true });
  await app.shutdown();
});

appTest('a shared query of a type the instance serves is answered in-process too', async () => {
  // D-29 rule 2: without a hub the instance's own handler answers a shared query, as the Go
  // `localHandler` does (`h.cfg.shared && !a.cfg.withoutHubs` is the only case it leaves to a hub)
  // and Python's `LocalCalls.handler` (its `handler.shared and not ... hubless` check).
  const app = hubless();
  let ran = 0;
  app.queryHandler(
    CheckStock,
    Stock,
    () => {
      ran += 1;
      return { available: true };
    },
    { shared: true },
  );
  await app.start();
  assert.deepEqual(await app.queries.send(CheckStock({ quantity: 1 }), Stock), { available: true });
  assert.equal(ran, 1);
  await app.shutdown();
});

appTest('a local handler that throws answers the error a hub would relay', async () => {
  const app = hubless();
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    throw new Error('the order is locked');
  });
  await app.start();
  await assert.rejects(
    app.commands.send(placeOrder(), OrderReceipt),
    (error) => error instanceof RemoteHandlerError && error.code === 'HANDLER_ERROR',
  );
  await app.shutdown();
});

appTest('a local handler reply that does not match its definition answers HANDLER_ERROR', async () => {
  const app = hubless();
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1' }));
  await app.start();
  await assert.rejects(
    app.commands.send(placeOrder(), OrderReceipt),
    (error) => error instanceof RemoteHandlerError && error.code === 'HANDLER_ERROR',
  );
  await app.shutdown();
});

appTest('a nested local query carries the handled request correlation id', async () => {
  const app = hubless();
  let correlation;
  let nested;
  app.queryHandler(CheckStock, Stock, (_payload, context) => {
    nested = context.correlationId;
    return { available: true };
  });
  app.commandHandler(PlaceOrder, OrderReceipt, async (payload, context) => {
    correlation = context.correlationId;
    await app.queries.send(CheckStock({ quantity: payload.quantity }), Stock);
    return receipt();
  });
  await app.start();
  assert.deepEqual(await app.commands.send(placeOrder(), OrderReceipt), receipt());
  assert.equal(nested, correlation);
  await app.shutdown();
});

appTest('a point query of a streaming or subscription type is INVALID_REQUEST', async () => {
  const streaming = hubless();
  streaming.streamingQueryHandler(WatchOrders, OrderEvent, async function* () {});
  await streaming.start();
  await assert.rejects(
    streaming.queries.send(WatchOrders({ orderId: 'o-1' }), OrderEvent),
    (error) => error instanceof InvalidRequestError && /STREAMING/.test(error.message),
  );
  await streaming.shutdown();

  const subscribing = hubless();
  subscribing.subscriptionQueryHandler(WatchSub, { initial: OrderEvent, update: OrderEvent }, () => ({
    orderId: 'o-1',
  }));
  await subscribing.start();
  await assert.rejects(
    subscribing.queries.send(WatchSub({ orderId: 'o-1' }), OrderEvent),
    (error) => error instanceof InvalidRequestError && /SUBSCRIPTION/.test(error.message),
  );
  await subscribing.shutdown();
});

appTest('a kind the type is not served in, and an unknown type, are NO_HANDLER', async () => {
  const app = hubless();
  app.commandHandler(PlaceOrder, OrderReceipt, () => receipt());
  app.queryHandler(CheckStock, Stock, () => ({ available: true }));
  await app.start();
  await assert.rejects(
    app.queries.send(PlaceOrder({ orderId: 'o-1', quantity: 1 }), OrderReceipt),
    (error) => error instanceof NoHandlerError,
  );
  await assert.rejects(
    app.commands.send(GetOrder({ orderId: 'o-1' }), Order),
    (error) => error instanceof NoHandlerError,
  );
  await app.shutdown();
});

appTest('a gather, a stream and a subscription need a hub', async () => {
  const app = hubless();
  app.queryHandler(CheckStock, Stock, () => ({ available: true }), { shared: true });
  app.streamingQueryHandler(WatchOrders, OrderEvent, async function* () {});
  app.subscriptionQueryHandler(WatchSub, { initial: OrderEvent, update: OrderEvent }, () => ({
    orderId: 'o-1',
  }));
  await app.start();
  const refused = (error) => error instanceof NeverSentError && /connects to no hub/.test(error.message);
  await assert.rejects(app.queries.scatterGather(CheckStock({ quantity: 1 }), Stock), refused);
  await assert.rejects(app.queries.subscribe(WatchSub({ orderId: 'o-1' }), OrderEvent, OrderEvent), refused);
  const stream = app.queries.stream(WatchOrders({ orderId: 'o-1' }), OrderEvent);
  await assert.rejects(stream.next(), refused);
  await app.shutdown();
});

appTest('a guarded local handler refuses an anonymous caller', async () => {
  const app = hubless(
    {},
    {
      // A verifier is what makes a guard registrable at startup; nothing in this test presents a
      // token, so the caller is anonymous.
      identity: async () => ({ subject: 'user-1', roles: ['admin'], claims: {} }),
    },
  );
  app.commandHandler(PlaceOrder, OrderReceipt, () => receipt(), { guard: authenticated() });
  await app.start();
  await assert.rejects(
    app.commands.send(placeOrder(), OrderReceipt),
    (error) => error instanceof UnauthenticatedError && /requires authentication/.test(error.message),
  );
  await app.shutdown();
});

appTest('a guarded local handler refuses an anonymous caller before decoding the payload', async () => {
  const app = hubless(
    {},
    {
      identity: async () => ({ subject: 'user-1', roles: ['admin'], claims: {} }),
    },
  );
  // The same wire type, declared narrower on the caller's side: the bytes lack the `quantity` the
  // handler's definition requires. The hub path refuses an anonymous caller before decoding
  // (messages.md, Forwarded identity; L1-IDENTITY), and the in-process path must give the same
  // error: UNAUTHENTICATED, not INVALID_REQUEST (Go `local.go` `serveLocally`, Python
  // `_dispatch.py` `answer_checked`).
  const CallerPlaceOrder = message('orders.PlaceOrder', { shape: t.object({ orderId: t.string() }) });
  app.commandHandler(PlaceOrder, OrderReceipt, () => receipt(), { guard: authenticated() });
  await app.start();
  await assert.rejects(
    app.commands.send(CallerPlaceOrder({ orderId: 'o-1' }), OrderReceipt),
    (error) => error instanceof UnauthenticatedError && /requires authentication/.test(error.message),
  );
  await app.shutdown();
});

appTest('a hubless app opens no stream and its local handlers still answer', async () => {
  const hub = scriptedHub();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false },
    { dial: () => hub.client },
  );
  app.commandHandler(PlaceOrder, OrderReceipt, () => receipt());
  await app.start();
  assert.deepEqual(await app.commands.send(placeOrder(), OrderReceipt), receipt());
  assert.equal(hub.received.length, 0);
  await app.shutdown();
});

// ---- with a hub: D-29 rule 3 ------------------------------------------------

appTest('with a hub, an own non-shared command is answered in-process', async () => {
  // Go: `localHandler` returns the command handler when the flag is off; Python:
  // `LocalCalls.handler` returns it unless the type is shared.
  const { app, hub } = withHub();
  let ran = 0;
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    ran += 1;
    return receipt();
  });
  await app.start();
  await flush();
  assert.deepEqual(await app.commands.send(placeOrder(), OrderReceipt), receipt());
  assert.equal(ran, 1);
  assert.equal(requests(hub).length, 0);
  await stopApp(app, hub);
});

appTest('with a hub, an own non-shared point query is answered in-process', async () => {
  const { app, hub } = withHub();
  let ran = 0;
  app.queryHandler(CheckStock, Stock, () => {
    ran += 1;
    return { available: true };
  });
  await app.start();
  await flush();
  assert.deepEqual(await app.queries.send(CheckStock({ quantity: 1 }), Stock), { available: true });
  assert.equal(ran, 1);
  assert.equal(requests(hub).length, 0);
  await stopApp(app, hub);
});

appTest('with a hub, a shared query goes through the hub even when the instance serves it', async () => {
  // Go: `h.cfg.shared && !a.cfg.withoutHubs` leaves it to the hub; Python:
  // `handler.shared and not (pool is not None and pool.hubless)`.
  const { app, hub } = withHub();
  let ran = 0;
  app.queryHandler(
    CheckStock,
    Stock,
    () => {
      ran += 1;
      return { available: true };
    },
    { shared: true },
  );
  await app.start();
  await flush();

  const call = app.queries.send(CheckStock({ quantity: 1 }), Stock);
  await flush();
  const request = requests(hub)[0];
  assert.equal(request.type, 'stock.CheckStock');
  assert.equal(request.kind, RequestKind.QUERY);
  assert.equal(ran, 0);
  replyPayload(hub, request.id, { available: true });
  assert.deepEqual(await call, { available: true });
  await stopApp(app, hub);
});

appTest('with a hub, a multi-part call goes through the hub', async () => {
  const { app, hub } = withHub();
  app.queryHandler(CheckStock, Stock, () => ({ available: true }), { shared: true });
  await app.start();
  await flush();

  const call = app.queries.scatterGather(CheckStock({ quantity: 1 }), Stock);
  await flush();
  const request = requests(hub)[0];
  assert.equal(request.mode, RequestMode.SCATTER_GATHER);
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'part',
        part: ReplyPart.create({
          requestId: request.id,
          seq: 1n,
          responderService: 'stock-service',
          responderInstance: 'stock-1',
          payload: encoder.encode(JSON.stringify({ available: true })),
        }),
      },
    }),
  );
  hub.send(
    ServerMessage.create({
      message: { $case: 'end', end: ReplyEnd.create({ requestId: request.id, parts: 1 }) },
    }),
  );
  const gathered = await call;
  assert.equal(gathered.parts.length, 1);
  assert.deepEqual(gathered.parts[0].value, { available: true });
  await stopApp(app, hub);
});

appTest('with a hub, a point query of an own streaming type is answered locally INVALID_REQUEST', async () => {
  const { app, hub } = withHub();
  app.streamingQueryHandler(WatchOrders, OrderEvent, async function* () {});
  await app.start();
  await flush();
  await assert.rejects(
    app.queries.send(WatchOrders({ orderId: 'o-1' }), OrderEvent),
    (error) => error instanceof InvalidRequestError && /STREAMING/.test(error.message),
  );
  assert.equal(requests(hub).length, 0);
  await stopApp(app, hub);
});

appTest('with a hub, an own local query runs the guards with the caller of the handled request', async () => {
  // D-29 "with guards and the caller": the hub path's caller (verified token) reaches a local call.
  const { app, hub } = withHub(
    {},
    {
      identity: async (token) => {
        assert.equal(token, 'token-1');
        return { subject: 'user-1', roles: ['admin'], claims: {} };
      },
    },
  );
  let nested;
  app.queryHandler(
    CheckStock,
    Stock,
    (_payload, context) => {
      nested = context;
      return { available: true };
    },
    { guard: authenticated() },
  );
  app.commandHandler(PlaceOrder, OrderReceipt, async (payload) => {
    const stock = await app.queries.send(CheckStock({ quantity: payload.quantity }), Stock);
    return { orderId: payload.orderId, total: stock.available ? 1 : 0 };
  });
  await app.start();
  await flush();

  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2 }, 'r-1', { authorization: 'Bearer token-1' }));
  await flush();
  const reply = hub.received.find((entry) => entry.message?.$case === 'reply');
  assert.deepEqual(JSON.parse(decoder.decode(reply.message.reply.result.payload)), { orderId: 'o-1', total: 1 });
  assert.equal(nested.caller.subject, 'user-1');
  assert.equal(nested.headers.authorization, 'Bearer token-1');
  assert.equal(requests(hub).length, 0); // the query never went on the wire
  await stopApp(app, hub);
});

appTest('with a hub and always-route-through-hub, own commands and point queries go through the hub', async () => {
  const { app, hub } = withHub({ alwaysRouteThroughHub: true });
  let ran = 0;
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    ran += 1;
    return receipt();
  });
  app.queryHandler(CheckStock, Stock, () => {
    ran += 1;
    return { available: true };
  });
  await app.start();
  await flush();

  const command = app.commands.send(placeOrder(), OrderReceipt);
  await flush();
  const first = requests(hub)[0];
  assert.equal(first.type, 'orders.PlaceOrder');
  replyPayload(hub, first.id, receipt());
  assert.deepEqual(await command, receipt());

  const query = app.queries.send(CheckStock({ quantity: 1 }), Stock);
  await flush();
  const second = requests(hub)[1];
  assert.equal(second.type, 'stock.CheckStock');
  replyPayload(hub, second.id, { available: true });
  assert.deepEqual(await query, { available: true });
  assert.equal(ran, 0);
  await stopApp(app, hub);
});

// ---- the D-29 startup refusal ------------------------------------------------

appTest('always-route-through-hub without a hub is refused when the app is built', () => {
  assert.throws(
    () => hubless({ alwaysRouteThroughHub: true }),
    (error) =>
      error instanceof ConfigurationError &&
      /SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB/.test(error.message) &&
      /SNODRA_SERVER_ENABLED/.test(error.message),
  );
  assert.throws(
    () => new App({ serviceName: 'orders-service', hubAddress: '', alwaysRouteThroughHub: true }),
    (error) => error instanceof ConfigurationError && /connects to no hub/.test(error.message),
  );
});

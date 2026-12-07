import assert from 'node:assert/strict';
import test from 'node:test';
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

function placeOrder(orderId = 'o-1') {
  return PlaceOrder({ orderId, quantity: 1 });
}

function receipt(orderId = 'o-1') {
  return { orderId, total: 1 };
}

/** An app with no hub at all; its dial would fail the test if anything tried to connect. */
function hubless(overrides = {}, options = {}) {
  return new App(
    { service: 'orders-service', instance: 'instance-1', hubEnabled: false, ...overrides },
    {
      dial: () => {
        throw new Error('a hubless app must not dial');
      },
      ...options,
    },
  );
}

// ---- commands and point queries --------------------------------------------------------------

appTest('a command of a type the instance serves is answered in-process', async () => {
  const app = hubless();
  let seen;
  app.commandHandler(PlaceOrder, OrderReceipt, (payload, context) => {
    seen = { payload, context };
    return receipt(payload.orderId);
  });
  await app.start();

  assert.deepEqual(await app.send(placeOrder(), OrderReceipt), receipt());
  assert.deepEqual(seen.payload, placeOrder());
  // The handler sees the headers a request through the hub would carry, and no caller.
  assert.equal(seen.context.caller, undefined);
  assert.equal(seen.context.headers['snodra-schema-version'], '1');
  assert.equal(seen.context.headers['snodra-response-schema-version'], '1');
  assert.match(seen.context.correlationId, /^[0-9a-f-]{36}$/);
  await app.stop();
});

appTest('a point query of a type the instance serves is answered in-process', async () => {
  const app = hubless({ address: '' }); // no address at all is a service without a hub too
  app.queryHandler(CheckStock, Stock, () => ({ available: true }));
  await app.start();
  assert.deepEqual(await app.query(CheckStock({ quantity: 1 }), Stock), { available: true });
  await app.stop();
});

appTest('a local handler that throws answers the error a hub would relay', async () => {
  const app = hubless();
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    throw new Error('the order is locked');
  });
  await app.start();
  await assert.rejects(
    app.send(placeOrder(), OrderReceipt),
    (error) => error instanceof RemoteHandlerError && error.code === 'HANDLER_ERROR',
  );
  await app.stop();
});

appTest('a local handler reply that does not match its definition answers HANDLER_ERROR', async () => {
  const app = hubless();
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1' }));
  await app.start();
  await assert.rejects(
    app.send(placeOrder(), OrderReceipt),
    (error) => error instanceof RemoteHandlerError && error.code === 'HANDLER_ERROR',
  );
  await app.stop();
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
    await app.query(CheckStock({ quantity: payload.quantity }), Stock);
    return receipt();
  });
  await app.start();
  assert.deepEqual(await app.send(placeOrder(), OrderReceipt), receipt());
  assert.equal(nested, correlation);
  await app.stop();
});

// ---- the mode table --------------------------------------------------------------------------

appTest('a point query of a streaming or subscription type is INVALID_REQUEST', async () => {
  const streaming = hubless();
  streaming.streamHandler(WatchOrders, OrderEvent, async function* () {});
  await streaming.start();
  await assert.rejects(
    streaming.query(WatchOrders({ orderId: 'o-1' }), OrderEvent),
    (error) => error instanceof InvalidRequestError && /STREAMING/.test(error.message),
  );
  await streaming.stop();

  const subscribing = hubless();
  subscribing.subscriptionHandler(WatchSub, { initial: OrderEvent, update: OrderEvent }, () => ({
    orderId: 'o-1',
  }));
  await subscribing.start();
  await assert.rejects(
    subscribing.query(WatchSub({ orderId: 'o-1' }), OrderEvent),
    (error) => error instanceof InvalidRequestError && /SUBSCRIPTION/.test(error.message),
  );
  await subscribing.stop();
});

appTest('a kind the type is not served in, and an unknown type, are NO_HANDLER', async () => {
  const app = hubless();
  app.commandHandler(PlaceOrder, OrderReceipt, () => receipt());
  app.queryHandler(CheckStock, Stock, () => ({ available: true }));
  await app.start();
  await assert.rejects(
    app.query(PlaceOrder({ orderId: 'o-1', quantity: 1 }), OrderReceipt),
    (error) => error instanceof NoHandlerError,
  );
  await assert.rejects(app.send(GetOrder({ orderId: 'o-1' }), Order), (error) => error instanceof NoHandlerError);
  await app.stop();
});

appTest('a shared query type needs a hub', async () => {
  const app = hubless();
  app.queryHandler(CheckStock, Stock, () => ({ available: true }), { shared: true });
  await app.start();
  await assert.rejects(
    app.query(CheckStock({ quantity: 1 }), Stock),
    (error) => error instanceof NeverSentError && /connects to no hub/.test(error.message),
  );
  await app.stop();
});

appTest('a gather, a stream and a subscription need a hub', async () => {
  const app = hubless();
  app.queryHandler(CheckStock, Stock, () => ({ available: true }), { shared: true });
  app.streamHandler(WatchOrders, OrderEvent, async function* () {});
  app.subscriptionHandler(WatchSub, { initial: OrderEvent, update: OrderEvent }, () => ({
    orderId: 'o-1',
  }));
  await app.start();
  const refused = (error) => error instanceof NeverSentError && /connects to no hub/.test(error.message);
  await assert.rejects(app.gather(CheckStock({ quantity: 1 }), Stock), refused);
  await assert.rejects(app.subscribe(WatchSub({ orderId: 'o-1' }), OrderEvent, OrderEvent), refused);
  const stream = app.stream(WatchOrders({ orderId: 'o-1' }), OrderEvent);
  await assert.rejects(stream.next(), refused);
  await app.stop();
});

// ---- guards ----------------------------------------------------------------------------------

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
    app.send(placeOrder(), OrderReceipt),
    (error) => error instanceof UnauthenticatedError && /requires authentication/.test(error.message),
  );
  await app.stop();
});

// ---- always-route-through-hub ----------------------------------------------------------------

appTest('always-route-through-hub without a hub is refused when the app is built', () => {
  assert.throws(
    () => hubless({ alwaysRouteThroughHub: true }),
    (error) =>
      error instanceof ConfigurationError &&
      /SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB/.test(error.message) &&
      /SNODRA_SERVER_ENABLED/.test(error.message),
  );
  assert.throws(
    () => new App({ service: 'orders-service', address: '', alwaysRouteThroughHub: true }),
    (error) => error instanceof ConfigurationError && /connects to no hub/.test(error.message),
  );
});

appTest('a hubless app opens no stream and its local handlers still answer', async () => {
  const hub = scriptedHub();
  const app = new App(
    { service: 'orders-service', instance: 'instance-1', hubEnabled: false },
    { dial: () => hub.client },
  );
  app.commandHandler(PlaceOrder, OrderReceipt, () => receipt());
  await app.start();
  assert.deepEqual(await app.send(placeOrder(), OrderReceipt), receipt());
  assert.equal(hub.received.length, 0);
  await app.stop();
});

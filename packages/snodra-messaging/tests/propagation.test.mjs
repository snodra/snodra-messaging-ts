import assert from 'node:assert/strict';
import test from 'node:test';
import { Request, RequestKind, ServerMessage } from '../dist/hubpb/hub.js';
import { App, message, t } from '../dist/index.js';
import { claimsAt, jwksEndpoint, signToken } from './jwks-fixture.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const appTest = (name, fn) => test(name, { timeout: 5000 }, fn);

async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

const ISSUER = 'https://issuer.test/';
const VALID = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';

const PlaceOrder = message('orders.PlaceOrder', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});
const OrderReceipt = message('orders.OrderReceipt', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});
const CheckStock = message('stock.CheckStock', { shape: t.object({ quantity: t.integer() }) });
const Stock = message('stock.Stock', { shape: t.object({ available: t.boolean() }) });

const encoder = new TextEncoder();

const resources = [];
function newApp(hub, endpoint, overrides = {}) {
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'static://hub:7000',
      jwksUrl: 'https://issuer.test/keys',
      issuer: ISSUER,
      ...overrides,
    },
    { dial: () => hub.client, jwksHttp: endpoint.http },
  );
  resources.push({ app, hub });
  return app;
}

test.afterEach(async () => {
  for (const { app, hub } of resources) {
    const stopping = app.shutdown();
    void hub.halfClosed.then(() => hub.end());
    try {
      await stopping;
    } catch {
      // A test that already failed must not fail again in its cleanup.
    }
  }
  resources.length = 0;
});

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

function incoming(headers) {
  return ServerMessage.create({
    message: {
      $case: 'request',
      request: Request.create({
        id: 'r-1',
        kind: RequestKind.COMMAND,
        type: 'orders.PlaceOrder',
        payload: encoder.encode(JSON.stringify({ orderId: 'o-1', quantity: 2 })),
        headers,
      }),
    },
  });
}

function requests(hub) {
  return hub.received
    .filter((message) => message.message?.$case === 'request')
    .map((message) => message.message.request);
}

function token(claims = {}) {
  return `Bearer ${signToken(claimsAt(Date.now(), ISSUER, claims))}`;
}

/** An app whose command handler sends a query, so the nested request's headers can be read. */
async function nestedApp(hub, endpoint, overrides = {}) {
  const app = newApp(hub, endpoint, overrides);
  app.commandHandler(PlaceOrder, OrderReceipt, (payload) => {
    void app.queries.send(CheckStock({ quantity: payload.quantity }), Stock).catch(() => {});
    return { orderId: payload.orderId, total: 1 };
  });
  await startApp(app, hub);
  return app;
}

appTest('a nested request carries the handled request trace context', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = await nestedApp(hub, endpoint);
  const authorization = token();
  hub.send(
    incoming({
      authorization,
      correlationId: 'c-1',
      traceparent: VALID,
      tracestate: 'vendor=value,other=one',
    }),
  );
  await flush();

  const [nested] = requests(hub);
  assert.equal(nested.headers.traceparent, VALID);
  assert.equal(nested.headers.tracestate, 'vendor=value,other=one');
  assert.equal(nested.headers.correlationId, 'c-1');
  assert.equal(nested.headers.authorization, authorization);

  await stopApp(app, hub);
});

appTest('an invalid traceparent is dropped and its tracestate with it', async () => {
  const invalid = [
    '01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01', // another version
    '00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01', // upper case
    '00-00000000000000000000000000000000-00f067aa0ba902b7-01', // zero trace id
    '00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01', // zero parent id
    '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7', // missing flags
    'not-a-traceparent',
  ];
  for (const traceparent of invalid) {
    const hub = scriptedHub();
    const endpoint = jwksEndpoint();
    const app = await nestedApp(hub, endpoint);
    hub.send(incoming({ traceparent, tracestate: 'vendor=value' }));
    await flush();

    const [nested] = requests(hub);
    assert.equal(nested.headers.traceparent, undefined, traceparent);
    assert.equal(nested.headers.tracestate, undefined, traceparent);
    await stopApp(app, hub);
  }
});

appTest('a request sent outside a handler carries no trace context', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint);
  await startApp(app, hub);
  const sent = app.commands.send(PlaceOrder({ orderId: 'o-1', quantity: 2 }), OrderReceipt).catch(() => {});
  await flush();

  const [request] = requests(hub);
  assert.equal(request.headers.traceparent, undefined);
  assert.equal(request.headers.tracestate, undefined);
  void sent;
  await stopApp(app, hub);
});

appTest('forwardJwt false keeps the caller but sends no authorization on', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint, { forwardJwt: false });
  let seen;
  app.commandHandler(PlaceOrder, OrderReceipt, (payload, context) => {
    seen = context.caller;
    void app.queries.send(CheckStock({ quantity: payload.quantity }), Stock).catch(() => {});
    return { orderId: payload.orderId, total: 1 };
  });
  await startApp(app, hub);
  hub.send(incoming({ authorization: token(), traceparent: VALID }));
  await flush();

  assert.equal(seen.subject, 'u-1');
  const [nested] = requests(hub);
  assert.equal(nested.headers.authorization, undefined);
  // The trace floor is independent of the token setting.
  assert.equal(nested.headers.traceparent, VALID);

  await stopApp(app, hub);
});

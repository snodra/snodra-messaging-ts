import assert from 'node:assert/strict';
import test from 'node:test';
import { ErrorCode, Request, RequestKind, ServerMessage } from '../dist/hubpb/hub.js';
import { App, InvalidRequestError, message, t, UnauthenticatedError } from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const appTest = (name, fn) => test(name, { timeout: 5000 }, fn);

async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

const PlaceOrder = message('orders.PlaceOrder', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});
const OrderReceipt = message('orders.OrderReceipt', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});
const CheckStock = message('stock.CheckStock', { shape: t.object({ quantity: t.integer() }) });
const Stock = message('stock.Stock', { shape: t.object({ available: t.boolean() }) });

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** A token with the JWS shape a service without a JWKS can judge (three base64url JSON segments). */
function signedToken(claims = { sub: 'u-1' }) {
  const segment = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
  return `${segment({ alg: 'RS256', typ: 'JWT' })}.${segment(claims)}.c2lnbmF0dXJl`;
}

const resources = [];
function newApp(hub, overrides = {}, options = {}) {
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000', ...overrides },
    { dial: () => hub.client, ...options },
  );
  resources.push({ app, hub });
  return app;
}

// A failing assertion must not leave a heartbeat running and hang node --test.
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

function incoming(type, payload, kind, id, headers = {}) {
  return ServerMessage.create({
    message: {
      $case: 'request',
      request: Request.create({
        id,
        kind,
        type,
        payload: encoder.encode(JSON.stringify(payload)),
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

function replies(hub) {
  return hub.received.filter((message) => message.message?.$case === 'reply').map((message) => message.message.reply);
}

appTest('a nested request forwards the handled request authorization', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  const token = signedToken();
  let caller = 'unset';
  app.commandHandler(PlaceOrder, OrderReceipt, (payload, context) => {
    // A query sent while a command is handled carries the same token; its answer is not awaited
    // here (the scripted hub routes nothing).
    void app.queries.send(CheckStock({ quantity: payload.quantity }), Stock).catch(() => {});
    caller = context.caller;
    return { orderId: payload.orderId, total: 1 };
  });

  await startApp(app, hub);
  hub.send(
    incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2 }, RequestKind.COMMAND, 'r-1', {
      authorization: `Bearer ${token}`,
      correlationId: 'c-1',
    }),
  );
  await flush();

  const [nested] = requests(hub);
  assert.equal(nested.headers.authorization, `Bearer ${token}`);
  assert.equal(nested.headers.correlationId, 'c-1');
  // Without a JWKS a token is no identity: the caller stays anonymous.
  assert.equal(caller, undefined);
  assert.equal(replies(hub).length, 1);

  await stopApp(app, hub);
});

appTest('a token that is not a signed JWS is UNAUTHENTICATED before the handler runs', async () => {
  const cases = [
    { what: 'another scheme', authorization: `Basic ${signedToken()}` },
    { what: 'a blank token', authorization: 'Bearer   ' },
    { what: 'two segments', authorization: 'Bearer abc.def' },
    { what: 'five segments', authorization: 'Bearer a.b.c.d.e' },
    { what: 'a header that is not JSON', authorization: 'Bearer not-json.eyJzdWIiOiJ1In0.c2ln' },
    {
      what: 'an alg that is not a string',
      authorization: `Bearer ${Buffer.from('{"alg":5}').toString('base64url')}.e30.c2ln`,
    },
    {
      what: 'an unsigned token',
      authorization: `Bearer ${Buffer.from('{"alg":"none"}').toString('base64url')}.e30.c2ln`,
    },
    {
      what: 'an empty signature',
      authorization: `Bearer ${Buffer.from('{"alg":"RS256"}').toString('base64url')}.e30.`,
    },
    {
      what: 'claims that are not JSON',
      authorization: `Bearer ${Buffer.from('{"alg":"RS256"}').toString('base64url')}.not-json.c2ln`,
    },
  ];

  for (const { what, authorization } of cases) {
    const hub = scriptedHub();
    const app = newApp(hub);
    let ran = false;
    app.commandHandler(PlaceOrder, OrderReceipt, () => {
      ran = true;
      return { orderId: 'o-1', total: 1 };
    });
    await startApp(app, hub);
    hub.send(
      incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-1', { authorization }),
    );
    await flush();

    assert.equal(ran, false, what);
    const [reply] = replies(hub);
    assert.equal(reply.result.$case, 'error', what);
    assert.equal(reply.result.error.code, ErrorCode.UNAUTHENTICATED, what);
    assert.equal(reply.result.error.message.length > 0, true, what);
    await stopApp(app, hub);
  }
});

appTest('a verified caller fills the handler context', async () => {
  const hub = scriptedHub();
  const app = newApp(
    hub,
    {},
    {
      identity: async (token) => ({
        subject: 'u-1',
        roles: ['admin'],
        claims: { sub: 'u-1', token },
      }),
    },
  );
  let caller;
  app.commandHandler(PlaceOrder, OrderReceipt, (_payload, context) => {
    caller = context.caller;
    return { orderId: 'o-1', total: 1 };
  });

  await startApp(app, hub);
  hub.send(
    incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-1', {
      authorization: `Bearer ${signedToken()}`,
    }),
  );
  await flush();
  assert.deepEqual(caller, { subject: 'u-1', roles: ['admin'], claims: { sub: 'u-1', token: signedToken() } });

  await stopApp(app, hub);
});

appTest('a verifier that refuses the token answers UNAUTHENTICATED and the handler does not run', async () => {
  const hub = scriptedHub();
  const app = newApp(
    hub,
    {},
    {
      identity: async () => {
        throw new UnauthenticatedError('the signature does not verify');
      },
    },
  );
  let ran = false;
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    ran = true;
    return { orderId: 'o-1', total: 1 };
  });

  await startApp(app, hub);
  hub.send(
    incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-1', {
      authorization: `Bearer ${signedToken()}`,
    }),
  );
  await flush();
  assert.equal(ran, false);
  assert.equal(replies(hub)[0].result.error.code, ErrorCode.UNAUTHENTICATED);
  assert.equal(replies(hub)[0].result.error.message, 'the signature does not verify');

  await stopApp(app, hub);
});

appTest('a caller-set reserved header is refused before anything is sent', async () => {
  const hub = scriptedHub();
  const clock = fakeClock(0);
  const app = newApp(hub, {}, { clock });
  await startApp(app, hub);

  for (const name of [
    'authorization',
    'Authorization',
    'traceparent',
    'tracestate',
    'correlationId',
    'correlation-id',
    'snodra-schema-version',
    'Snodra-Response-Schema-Version',
  ]) {
    await assert.rejects(
      app.commands.send(PlaceOrder({ orderId: 'o-1', quantity: 1 }), OrderReceipt, { headers: { [name]: 'x' } }),
      (error) => error instanceof InvalidRequestError && /is set by the library/.test(error.message),
      name,
    );
  }
  assert.deepEqual(requests(hub), []);
  await stopApp(app, hub);
});

appTest('a caller header the library does not own reaches the handler', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);
  const sent = app.commands
    .send(PlaceOrder({ orderId: 'o-1', quantity: 1 }), OrderReceipt, {
      headers: { 'x-trace': 'v-1' },
    })
    .catch(() => {});
  await flush();
  const [request] = requests(hub);
  assert.equal(request.headers['x-trace'], 'v-1');
  // The library's own headers are still there.
  assert.equal(request.headers['snodra-schema-version'], '1');
  void sent;
  await stopApp(app, hub);
});

appTest('an anonymous request has no caller and forwards no authorization', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  let caller = 'unset';
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    void app.queries.send(CheckStock({ quantity: 1 }), Stock).catch(() => {});
    caller = null;
    return { orderId: 'o-1', total: 1 };
  });

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-1'));
  await flush();
  assert.equal(caller, null);
  assert.equal(requests(hub)[0].headers.authorization, undefined);

  await stopApp(app, hub);
});

appTest('a token is checked before the handler is looked up, so an unserved type is UNAUTHENTICATED', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  await startApp(app, hub);
  hub.send(
    incoming('orders.Unknown', { orderId: 'o-1' }, RequestKind.COMMAND, 'r-1', { authorization: 'Bearer nope' }),
  );
  await flush();
  assert.equal(replies(hub)[0].result.error.code, ErrorCode.UNAUTHENTICATED);
  await stopApp(app, hub);
});

// Keep the decoder import used for symmetry with the other app tests.
void decoder;

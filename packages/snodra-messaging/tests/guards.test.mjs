import assert from 'node:assert/strict';
import test from 'node:test';
import { ErrorCode, Request, RequestKind, ServerMessage } from '../dist/hubpb/hub.js';
import {
  App,
  authenticated,
  ConfigurationError,
  callerMatches,
  message,
  messageMatches,
  role,
  t,
} from '../dist/index.js';
import { claimsAt, jwksEndpoint, signToken, signWithOtherKey } from './jwks-fixture.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const appTest = (name, fn) => test(name, { timeout: 5000 }, fn);

async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

const ISSUER = 'https://issuer.test/';

const PlaceOrder = message('orders.PlaceOrder', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});
const OrderReceipt = message('orders.OrderReceipt', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});
const OwnOrder = message('orders.OwnOrder', {
  shape: t.object({ orderId: t.string(), owner: t.string() }),
});
const GetOrder = message('orders.GetOrder', { shape: t.object({ orderId: t.string() }) });
const Order = message('orders.Order', { shape: t.object({ orderId: t.string(), total: t.integer() }) });

const encoder = new TextEncoder();

const resources = [];
function newApp(hub, endpoint, overrides = {}, options = {}) {
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'static://hub:7000',
      jwksUrl: 'https://issuer.test/keys',
      issuer: ISSUER,
      ...overrides,
    },
    { dial: () => hub.client, jwksHttp: endpoint.http, ...options },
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

function incoming(type, payload, kind, id, headers = {}) {
  return ServerMessage.create({
    message: {
      $case: 'request',
      request: Request.create({
        id,
        kind,
        type,
        payload: typeof payload === 'string' ? encoder.encode(payload) : encoder.encode(JSON.stringify(payload)),
        headers,
      }),
    },
  });
}

function replies(hub) {
  return hub.received.filter((message) => message.message?.$case === 'reply').map((message) => message.message.reply);
}

function token(claims = {}) {
  return `Bearer ${signToken(claimsAt(Date.now(), ISSUER, claims))}`;
}

appTest('role allows a caller with the role and refuses one without it', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint);
  let runs = 0;
  let seen;
  app.commandHandler(
    PlaceOrder,
    OrderReceipt,
    (payload, context) => {
      runs += 1;
      seen = context.caller;
      return { orderId: payload.orderId, total: 1 };
    },
    { guard: role('admin') },
  );

  await startApp(app, hub);
  hub.send(
    incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-1', {
      authorization: token({ roles: ['admin', 'reader'] }),
    }),
  );
  await flush();
  assert.equal(runs, 1);
  assert.equal(seen.subject, 'u-1');
  assert.deepEqual(seen.roles, ['admin', 'reader']);
  assert.equal(replies(hub)[0].result.$case, 'payload');

  hub.send(
    incoming('orders.PlaceOrder', { orderId: 'o-2', quantity: 1 }, RequestKind.COMMAND, 'r-2', {
      authorization: token({ roles: ['reader'] }),
    }),
  );
  await flush();
  assert.equal(runs, 1);
  assert.equal(replies(hub)[1].result.error.code, ErrorCode.PERMISSION_DENIED);
  assert.equal(replies(hub)[1].result.error.message, 'access denied');

  await stopApp(app, hub);
});

appTest('authenticated() lets a verified caller in and refuses an anonymous one', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint);
  let runs = 0;
  app.commandHandler(
    PlaceOrder,
    OrderReceipt,
    () => {
      runs += 1;
      return { orderId: 'o-1', total: 1 };
    },
    { guard: authenticated() },
  );

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-1'));
  await flush();
  assert.equal(runs, 0);
  assert.equal(replies(hub)[0].result.error.code, ErrorCode.UNAUTHENTICATED);
  assert.equal(replies(hub)[0].result.error.message, 'handler requires authentication');

  hub.send(
    incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-2', {
      authorization: token(),
    }),
  );
  await flush();
  assert.equal(runs, 1);

  await stopApp(app, hub);
});

appTest('an anonymous caller is refused before the payload is decoded', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint);
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }), {
    guard: authenticated(),
  });

  await startApp(app, hub);
  // A payload that is not even JSON: an anonymous caller cannot probe the shape, so the guard's
  // refusal comes first, not INVALID_REQUEST.
  hub.send(incoming('orders.PlaceOrder', 'not json', RequestKind.COMMAND, 'r-1'));
  await flush();
  assert.equal(replies(hub)[0].result.error.code, ErrorCode.UNAUTHENTICATED);

  await stopApp(app, hub);
});

appTest('a wrong role learns a bad payload is INVALID_REQUEST, not PERMISSION_DENIED', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint);
  let runs = 0;
  app.commandHandler(
    PlaceOrder,
    OrderReceipt,
    () => {
      runs += 1;
      return { orderId: 'o-1', total: 1 };
    },
    { guard: role('admin') },
  );

  await startApp(app, hub);
  hub.send(
    incoming('orders.PlaceOrder', 'not json', RequestKind.COMMAND, 'r-1', {
      authorization: token({ roles: ['reader'] }),
    }),
  );
  await flush();
  assert.equal(runs, 0);
  assert.equal(replies(hub)[0].result.error.code, ErrorCode.INVALID_REQUEST);

  await stopApp(app, hub);
});

appTest('callerMatches reads the verified caller', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint);
  let runs = 0;
  app.queryHandler(
    GetOrder,
    Order,
    (payload) => {
      runs += 1;
      return { orderId: payload.orderId, total: 1 };
    },
    { guard: callerMatches((caller) => caller.subject === 'u-1') },
  );

  await startApp(app, hub);
  hub.send(
    incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.QUERY, 'r-1', {
      authorization: token({ sub: 'u-1' }),
    }),
  );
  await flush();
  assert.equal(runs, 1);

  hub.send(
    incoming('orders.GetOrder', { orderId: 'o-1' }, RequestKind.QUERY, 'r-2', {
      authorization: token({ sub: 'u-2' }),
    }),
  );
  await flush();
  assert.equal(runs, 1);
  assert.equal(replies(hub)[1].result.error.code, ErrorCode.PERMISSION_DENIED);

  await stopApp(app, hub);
});

appTest('messageMatches reads the decoded message', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint);
  let runs = 0;
  app.commandHandler(
    OwnOrder,
    OrderReceipt,
    (payload) => {
      runs += 1;
      return { orderId: payload.orderId, total: 1 };
    },
    { guard: messageMatches((caller, payload) => payload.owner === caller.subject) },
  );

  await startApp(app, hub);
  hub.send(
    incoming('orders.OwnOrder', { orderId: 'o-1', owner: 'u-1' }, RequestKind.COMMAND, 'r-1', {
      authorization: token({ sub: 'u-1' }),
    }),
  );
  await flush();
  assert.equal(runs, 1);

  hub.send(
    incoming('orders.OwnOrder', { orderId: 'o-1', owner: 'u-2' }, RequestKind.COMMAND, 'r-2', {
      authorization: token({ sub: 'u-1' }),
    }),
  );
  await flush();
  assert.equal(runs, 1);
  assert.equal(replies(hub)[1].result.error.code, ErrorCode.PERMISSION_DENIED);

  // The message guard still refuses an anonymous caller before the payload decodes.
  hub.send(incoming('orders.OwnOrder', 'not json', RequestKind.COMMAND, 'r-3'));
  await flush();
  assert.equal(replies(hub)[2].result.error.code, ErrorCode.UNAUTHENTICATED);

  await stopApp(app, hub);
});

appTest('several guards all must allow', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint);
  let runs = 0;
  app.commandHandler(
    PlaceOrder,
    OrderReceipt,
    () => {
      runs += 1;
      return { orderId: 'o-1', total: 1 };
    },
    { guard: [authenticated(), role('admin')] },
  );

  await startApp(app, hub);
  hub.send(
    incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-1', {
      authorization: token({ roles: ['reader'] }),
    }),
  );
  await flush();
  assert.equal(runs, 0);
  assert.equal(replies(hub)[0].result.error.code, ErrorCode.PERMISSION_DENIED);

  hub.send(
    incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-2', {
      authorization: token({ roles: ['admin'] }),
    }),
  );
  await flush();
  assert.equal(runs, 1);

  await stopApp(app, hub);
});

appTest('a guard that throws refuses the caller', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint);
  let runs = 0;
  app.commandHandler(
    PlaceOrder,
    OrderReceipt,
    () => {
      runs += 1;
      return { orderId: 'o-1', total: 1 };
    },
    {
      guard: callerMatches(() => {
        throw new Error('a broken rule');
      }),
    },
  );

  await startApp(app, hub);
  hub.send(
    incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-1', {
      authorization: token(),
    }),
  );
  await flush();
  assert.equal(runs, 0);
  assert.equal(replies(hub)[0].result.error.code, ErrorCode.PERMISSION_DENIED);

  await stopApp(app, hub);
});

appTest('the roles come from the configured claim path', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint, { rolesClaim: 'realm_access.roles' });
  let runs = 0;
  app.commandHandler(
    PlaceOrder,
    OrderReceipt,
    () => {
      runs += 1;
      return { orderId: 'o-1', total: 1 };
    },
    { guard: role('admin') },
  );

  await startApp(app, hub);
  hub.send(
    incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-1', {
      authorization: token({ realm_access: { roles: ['admin'] }, roles: ['reader'] }),
    }),
  );
  await flush();
  assert.equal(runs, 1);

  await stopApp(app, hub);
});

appTest('a guard allows only a true rule result', () => {
  const caller = { subject: 'u-1', roles: ['admin'], claims: {} };
  assert.equal(authenticated().allows(caller), true);
  assert.equal(role('admin').allows(caller), true);
  assert.equal(role('reader').allows(caller), false);
  assert.equal(callerMatches(() => 1).allows(caller), false);
  assert.equal(callerMatches(() => 'yes').allows(caller), false);
  assert.equal(callerMatches(() => true).allows(caller), true);
  assert.equal(messageMatches((_caller, payload) => payload.owner === 'u-1').allows(caller, { owner: 'u-1' }), true);
  assert.equal(messageMatches((_caller, payload) => payload.owner === 'u-1').allows(caller, { owner: 'u-2' }), false);
  assert.equal(authenticated().readsMessage, false);
  assert.equal(messageMatches(() => true).readsMessage, true);
});

appTest('a token that does not verify is UNAUTHENTICATED before a guard runs', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint);
  let runs = 0;
  app.commandHandler(
    PlaceOrder,
    OrderReceipt,
    () => {
      runs += 1;
      return { orderId: 'o-1', total: 1 };
    },
    { guard: authenticated() },
  );

  await startApp(app, hub);
  hub.send(
    incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-1', {
      authorization: `Bearer ${signWithOtherKey(claimsAt(Date.now(), ISSUER))}`,
    }),
  );
  await flush();
  assert.equal(runs, 0);
  assert.equal(replies(hub)[0].result.error.code, ErrorCode.UNAUTHENTICATED);

  await stopApp(app, hub);
});

appTest('an unguarded handler still serves an anonymous caller', async () => {
  const hub = scriptedHub();
  const endpoint = jwksEndpoint();
  const app = newApp(hub, endpoint);
  let runs = 0;
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    runs += 1;
    return { orderId: 'o-1', total: 1 };
  });

  await startApp(app, hub);
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, RequestKind.COMMAND, 'r-1'));
  await flush();
  assert.equal(runs, 1);
  assert.equal(replies(hub)[0].result.$case, 'payload');

  await stopApp(app, hub);
});

appTest('a guarded handler without a JWKS fails start with a ConfigurationError', async () => {
  const hub = scriptedHub();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000' },
    { dial: () => hub.client },
  );
  resources.push({ app, hub });
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }), {
    guard: role('admin'),
  });

  await assert.rejects(
    app.start(),
    (error) =>
      error instanceof ConfigurationError &&
      /orders\.PlaceOrder/.test(error.message) &&
      /SNODRA_JWKS_URL/.test(error.message),
  );
  assert.equal(hub.registers.length, 0);
});

appTest('a guard that is not a guard is refused at registration', () => {
  const hub = scriptedHub();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000' },
    { dial: () => hub.client },
  );
  assert.throws(() => app.commandHandler(PlaceOrder, OrderReceipt, () => ({}), { guard: { allows: 1 } }), TypeError);
  assert.throws(() => role(''), TypeError);
  assert.throws(() => role('  '), TypeError);
  assert.throws(() => callerMatches(5), TypeError);
  assert.throws(() => messageMatches(null), TypeError);
});

import assert from 'node:assert/strict';
import { copyFileSync, mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { credentials as grpcCredentials, status } from '@grpc/grpc-js';
import { outcomeOf } from '../dist/app.js';
import {
  ErrorCode,
  Reply,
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
  HandlerBusyError,
  HandlerDisconnectedError,
  HandlerError,
  InvalidRequestError,
  MessageTimeoutError,
  message,
  NeverSentError,
  NoHandlerError,
  NoTelemetry,
  OutcomeUnknownError,
  PermissionDeniedError,
  RegistrationClosedError,
  RemoteHandlerError,
  t,
  UnauthenticatedError,
} from '../dist/index.js';
import { buildCredentials, TokenAnswerTooLarge, TokenError } from '../dist/internal/credentials.js';
import { resolveSettings } from '../dist/settings.js';
import { fakeClock } from './fake-clock.mjs';
import { RecordingTelemetry } from './recorder-telemetry.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const telemetryTest = (name, fn) => test(name, { timeout: 5000 }, fn);

const sagaHooks = [
  ['sagaStarted', 'orders.Payment'],
  ['sagaEnded', 'orders.Payment'],
  ['sagaEvent', 'orders.Payment', 'conflict'],
  ['deadlineFired', 'expire'],
  ['externalCall', 'orders.Charge', 'retryable'],
  ['sagaCommandFailure', 'orders.Charge', 'EXHAUSTED'],
];

test('NoTelemetry provides no-op saga and external hooks', () => {
  const telemetry = new NoTelemetry();
  assert.equal(telemetry.countsSagas, false);
  for (const [hook, ...args] of sagaHooks) {
    assert.equal(typeof telemetry[hook], 'function', hook);
    assert.equal(telemetry[hook](...args), undefined);
  }
});

test('App guards and forwards every saga hook with its receiver', () => {
  const telemetry = new RecordingTelemetry();
  const received = [];
  for (const [hook] of sagaHooks) {
    telemetry[hook] = function (...args) {
      assert.equal(this, telemetry);
      received.push([hook, ...args]);
      if (hook === 'sagaEvent') throw new Error('metrics offline');
    };
  }
  const app = new App({ serviceName: 'orders-service', hubEnabled: false }, { telemetry });
  const { warnings, restore } = captureWarnings();
  try {
    for (const [hook, ...args] of sagaHooks) {
      assert.doesNotThrow(() => app.telemetry[hook](...args));
    }
    assert.deepEqual(received, sagaHooks);
    assert.equal(warnings.length, 1);
    assert.match(warnings[0].warning, /sagaEvent/);
  } finally {
    restore();
  }
});

test('a telemetry implementation without the new hooks remains usable', () => {
  const app = new App({ serviceName: 'orders-service', hubEnabled: false }, { telemetry: {} });
  for (const [hook, ...args] of sagaHooks) {
    app.telemetry[hook](...args);
  }
  assert.equal(app.telemetry.countsSagas, false);
});

const unsampledSagas = {
  sagasSampled: false,
  sagasActive: new Map(),
  sagaDispatchPending: 0,
  deadlinesDue: new Map(),
};

const resources = [];
function track(app, hub, clock) {
  resources.push({ app, hub, clock });
  return app;
}
test.afterEach(async () => {
  for (const { app, hub, clock } of resources) {
    const stopping = app.shutdown();
    if (hub !== undefined) {
      void hub.halfClosed.then(() => hub.end());
    }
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
      { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000', ...overrides },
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
  const stopping = app.shutdown();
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

function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function replies(hub) {
  return hub.received.filter((message) => message.message?.$case === 'reply').map((message) => message.message.reply);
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

  const sent = app.commands.send(placeOrder(), OrderReceipt);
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

  const sent = app.queries.send(GetOrder({ orderId: 'o-1' }), Order);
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

  assert.deepEqual(await app.commands.send(placeOrder(), OrderReceipt), { orderId: 'o-1', total: 42 });
  assert.equal(handled, 1);
  assert.deepEqual(telemetry.calls, []);

  await stopApp(app, hub);
});

telemetryTest('a call whose options refuse records nothing', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
  await startApp(app, hub);

  await assert.rejects(
    app.commands.send(placeOrder(), OrderReceipt, { headers: { traceparent: 'x' } }),
    InvalidRequestError,
  );
  await assert.rejects(
    app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 1.5 }),
    /timeoutMs must be an integer/,
  );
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
  const sent = app.commands.send(placeOrder(), OrderReceipt, { signal: controller.signal });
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
    const sent = app.commands.send(placeOrder(), OrderReceipt);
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

  const sent = app.commands.send(placeOrder(), OrderReceipt);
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

  const sent = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 100 });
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
  assert.deepEqual(telemetry.gauges(), {
    handlersInFlight: 0,
    connectedHubs: 1,
    outboxCounted: false,
    outboxPending: 0,
    outboxOldestAgeSeconds: 0,
    ...unsampledSagas,
    processors: [],
  });

  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05.000Z' }));
  await flush();
  assert.deepEqual(inFlight, {
    handlersInFlight: 1,
    connectedHubs: 1,
    outboxCounted: false,
    outboxPending: 0,
    outboxOldestAgeSeconds: 0,
    ...unsampledSagas,
    processors: [],
  });
  assert.deepEqual(telemetry.gauges(), {
    handlersInFlight: 0,
    connectedHubs: 1,
    outboxCounted: false,
    outboxPending: 0,
    outboxOldestAgeSeconds: 0,
    ...unsampledSagas,
    processors: [],
  });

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
      void app.queries.send(GetOrder({ orderId: 'nested' }), Order).catch(() => {});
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

  const sent = app.commands.send(placeOrder(), OrderReceipt);
  await flush();
  const [request] = requests(hub);
  assert.equal(request.headers.traceparent, undefined);
  assert.equal(request.headers.tracestate, undefined);
  replyTo(hub, request.id, { orderId: 'o-1', total: 42 });
  await sent;

  await stopApp(app, hub);
});

// ---- credentials -----------------------------------------------------------------------------

const credentialSettings = resolveSettings({
  serviceName: 'orders-service',
  instanceId: 'instance-1',
  hubAddress: 'static://hub:7000',
  oauth2TokenUrl: 'https://idp.test/token',
  oauth2ClientSecret: 's3cret',
});

function tokenResponse(value) {
  return { status: 200, body: JSON.stringify({ access_token: value, token_type: 'Bearer', expires_in: 100 }) };
}

test('a token fetch is reported by its result', async () => {
  const clock = fakeClock(0);
  const answers = [
    tokenResponse('jwt-1'),
    { status: 401, body: JSON.stringify({ error: 'invalid_client', error_description: 'bad secret' }) },
    { status: 500, body: '<html>down</html>' },
    { status: 200, body: 'not json' },
    { status: 200, body: JSON.stringify({ token_type: 'Bearer' }) },
    new Error('the endpoint is unreachable'),
    tokenResponse('jwt-2'),
  ];
  const results = [];
  const provider = buildCredentials(
    credentialSettings,
    clock,
    () => 0.5,
    async () => {
      const next = answers.shift();
      if (next instanceof Error) {
        throw next;
      }
      return next;
    },
    (result) => results.push(result),
  );

  await provider.forRegister();
  for (const expected of ['oauth_error', 'http_error', 'bad_response', 'bad_response', 'io_error']) {
    clock.advance(200_000);
    await assert.rejects(provider.forRegister(), TokenError, expected);
  }
  clock.advance(200_000);
  await provider.forRegister();
  provider.close();

  assert.deepEqual(results, ['ok', 'oauth_error', 'http_error', 'bad_response', 'bad_response', 'io_error', 'ok']);
});

telemetryTest('the app reports the token it fetched at start', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(
    hub,
    telemetry,
    { oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' },
    { tokenHttp: async () => tokenResponse('jwt-1') },
  );
  await startApp(app, hub);
  assert.deepEqual(telemetry.tokens, ['ok']);
  await stopApp(app, hub);
});

telemetryTest('a renewed client certificate is a rotation', async () => {
  const directory = mkdtempSync(join(tmpdir(), 'snodra-telemetry-'));
  const liveCert = join(directory, 'client.pem');
  const liveKey = join(directory, 'client.key');
  const fixtures = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));
  copyFileSync(join(fixtures, 'client-cert.pem'), liveCert);
  copyFileSync(join(fixtures, 'client-key.pem'), liveKey);
  const presented = [];
  const seams = {
    createSsl: (_ca, _key, cert) => {
      presented.push(cert?.toString() ?? '');
      return grpcCredentials.createInsecure();
    },
    createInsecure: () => grpcCredentials.createInsecure(),
  };
  const telemetry = new RecordingTelemetry();
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: '127.0.0.1:1',
      tls: true,
      clientCert: liveCert,
      clientKey: liveKey,
      reconnectBackoffMin: 1,
      reconnectBackoffMax: 1,
    },
    { tlsSeams: seams, telemetry },
  );
  const secondPem = readFileSync(join(fixtures, 'client-cert-2.pem'), 'utf8');
  const waitFor = async (predicate) => {
    for (let attempt = 0; attempt < 400; attempt += 1) {
      if (predicate()) {
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    throw new Error('the condition was not reached');
  };
  try {
    await app.start();
    await waitFor(() => presented.length > 0);
    assert.equal(telemetry.rotations, 0);
    copyFileSync(join(fixtures, 'client-cert-2.pem'), liveCert);
    copyFileSync(join(fixtures, 'client-key-2.pem'), liveKey);
    await waitFor(() => presented.includes(secondPem));
    assert.equal(telemetry.rotations, 1);
  } finally {
    await app.shutdown();
  }
});

telemetryTest('a credentials refresh written to a stream is reported', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1_000_000 });
  const telemetry = new RecordingTelemetry();
  const answers = [tokenResponse('jwt-1'), tokenResponse('jwt-2')];
  const app = newApp(
    hub,
    telemetry,
    { oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' },
    {
      clock,
      tokenHttp: async () => answers.shift(),
    },
  );
  await startApp(app, hub);
  assert.deepEqual(telemetry.tokens, ['ok']);
  assert.equal(telemetry.refreshes, 0);

  clock.advance(80_000);
  await flush();
  assert.deepEqual(telemetry.tokens, ['ok', 'ok']);
  assert.equal(telemetry.refreshes, 1);

  await stopApp(app, hub);
});

// ---- handling --------------------------------------------------------------------------------

telemetryTest('a handled request runs in the handling context with its type, kind and traceparent', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry);
  let active;
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    active = telemetry.handlingActive;
    return { orderId: 'o-1', total: 42 };
  });
  await startApp(app, hub);

  const traceparent = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';
  const request = incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05.000Z' });
  request.message.request.headers = { traceparent, tracestate: 'v=1' };
  hub.send(request);
  await flush();

  assert.equal(active, 1);
  assert.deepEqual(telemetry.handlingRecords, [
    { type: 'orders.PlaceOrder', kind: 'command', traceparent, tracestate: 'v=1' },
  ]);
  await stopApp(app, hub);
});

telemetryTest('an invalid traceparent is not a handling parent', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry);
  app.queryHandler(GetOrder, Order, () => ({ orderId: 'o-1', total: 42 }));
  await startApp(app, hub);

  const request = incoming('orders.GetOrder', { orderId: 'o-1' }, 'q-1');
  request.message.request.kind = RequestKind.QUERY;
  request.message.request.headers = { traceparent: 'garbage', tracestate: 'v=1' };
  hub.send(request);
  await flush();

  assert.deepEqual(telemetry.handlingRecords, [
    { type: 'orders.GetOrder', kind: 'query', traceparent: undefined, tracestate: undefined },
  ]);
  await stopApp(app, hub);
});

telemetryTest('a streaming handler runs in the handling context', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry);
  const Watch = message('orders.Watch', { shape: t.object({ id: t.string() }) });
  const Tick = message('orders.Tick', { shape: t.object({ n: t.integer() }) });
  let active;
  app.streamingQueryHandler(Watch, Tick, async function* () {
    active = telemetry.handlingActive;
    yield { n: 1 };
  });
  await startApp(app, hub);

  const request = incoming('orders.Watch', { id: 'w-1' }, 's-1');
  request.message.request.kind = RequestKind.QUERY;
  request.message.request.mode = RequestMode.STREAMING;
  hub.send(request);
  await flush();
  await flush();

  assert.equal(active, 1);
  assert.deepEqual(
    telemetry.handlingRecords.map((record) => [record.type, record.kind]),
    [['orders.Watch', 'query']],
  );
  await stopApp(app, hub);
});

telemetryTest('an in-process call runs in its own handling context inside the caller one', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry);
  let nestedActive;
  const Local = message('orders.Local', { shape: t.object({ id: t.string() }) });
  const LocalReply = message('orders.LocalReply', { shape: t.object({ total: t.integer() }) });
  app.queryHandler(Local, LocalReply, () => {
    nestedActive = telemetry.handlingActive;
    return { total: 7 };
  });
  app.commandHandler(PlaceOrder, OrderReceipt, async () => {
    await app.queries.send(Local({ id: 'l-1' }), LocalReply);
    return { orderId: 'o-1', total: 42 };
  });
  await startApp(app, hub);

  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05.000Z' }));
  await flush();
  await flush();

  assert.equal(nestedActive, 2);
  assert.deepEqual(
    telemetry.handlingRecords.map((record) => [record.type, record.traceparent]),
    [
      ['orders.PlaceOrder', undefined],
      ['orders.Local', undefined],
    ],
  );
  await stopApp(app, hub);
});

// ---- calls that cannot reach a hub ------------------------------------------------------------

telemetryTest('a hubless call records no_handler', async () => {
  const telemetry = new RecordingTelemetry();
  const app = track(
    new App({ serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false }, { telemetry }),
    undefined,
    undefined,
  );
  await app.start();
  await assert.rejects(app.commands.send(placeOrder(), OrderReceipt), NoHandlerError);
  assert.deepEqual(
    telemetry.calls.map((call) => [call.kind, call.type, call.outcome]),
    [['command', 'orders.PlaceOrder', 'no_handler']],
  );
  await app.shutdown();
});

telemetryTest('a call of a stopped or not-started app records unavailable', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const notStarted = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
  await assert.rejects(notStarted.commands.send(placeOrder(), OrderReceipt), RegistrationClosedError);
  await notStarted.shutdown();

  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
  await startApp(app, hub);
  await stopApp(app, hub);
  await assert.rejects(
    app.commands.send(placeOrder(), OrderReceipt),
    (error) =>
      error instanceof NeverSentError &&
      error.message === "'orders.PlaceOrder' not sent: the app is shutting down",
  );

  assert.deepEqual(
    telemetry.calls.map((call) => call.outcome),
    ['unavailable', 'unavailable'],
  );
});

telemetryTest('a call that waits for a live hub records the wait in its duration', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  hub.holdRegisters();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true }, { clock });
  const starting = app.start();
  await flush();
  assert.equal(hub.registers.length, 0);

  const sent = app.commands.send(placeOrder(), OrderReceipt);
  await flush();
  clock.advance(30);
  hub.releaseRegisters();
  await starting;
  await flush();
  const [request] = requests(hub);
  replyTo(hub, request.id, { orderId: 'o-1', total: 42 });
  await sent;
  assert.deepEqual(telemetry.calls, [{ kind: 'command', type: 'orders.PlaceOrder', outcome: 'ok', seconds: 0.03 }]);

  await stopApp(app, hub);
});

telemetryTest('a wait for a live hub that runs out records unavailable with its duration', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  hub.holdRegisters();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true }, { clock });
  void app.start();
  await flush();

  const sent = app.commands.send(placeOrder(), OrderReceipt);
  await flush();
  clock.advance(5000);
  await assert.rejects(sent, NeverSentError);
  assert.deepEqual(telemetry.calls, [
    { kind: 'command', type: 'orders.PlaceOrder', outcome: 'unavailable', seconds: 5 },
  ]);

  await app.shutdown();
});

// ---- the remaining outcomes, gauges and call modes ---------------------------------------------

telemetryTest('handler_disconnected and resource_exhausted are their own outcomes', async () => {
  for (const [code, error, outcome] of [
    [ErrorCode.HANDLER_DISCONNECTED, HandlerDisconnectedError, 'handler_disconnected'],
    [ErrorCode.RESOURCE_EXHAUSTED, HandlerBusyError, 'resource_exhausted'],
  ]) {
    const hub = scriptedHub();
    const telemetry = new RecordingTelemetry();
    const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
    await startApp(app, hub);
    const sent = app.commands.send(placeOrder(), OrderReceipt);
    await flush();
    const [request] = requests(hub);
    hub.send(
      ServerMessage.create({
        message: { $case: 'error', error: WireError.create({ requestId: request.id, code, message: 'nope' }) },
      }),
    );
    await assert.rejects(sent, error);
    assert.deepEqual(
      telemetry.calls.map((call) => call.outcome),
      [outcome],
    );
    await stopApp(app, hub);
  }
});

telemetryTest('a subscription the app opens records no call outcome', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
  const Watch = message('orders.Watch', { shape: t.object({ item: t.string() }) });
  const Status = message('orders.Status', { shape: t.object({ level: t.integer() }) });
  const StatusUpdate = message('orders.StatusUpdate', { shape: t.object({ level: t.integer() }) });
  await startApp(app, hub);

  const subscribing = app.queries.subscribe(Watch({ item: 'widget' }), Status, StatusUpdate);
  await flush();
  const [request] = requests(hub);
  assert.equal(request.mode, RequestMode.SUBSCRIPTION);
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'part',
        part: ReplyPart.create({ requestId: request.id, seq: 1n, payload: encoder.encode('{"level":1}') }),
      },
    }),
  );
  const subscription = await subscribing;
  assert.deepEqual(subscription.initial, { level: 1 });
  assert.deepEqual(telemetry.calls, []);
  subscription.cancel();

  await stopApp(app, hub);
});

telemetryTest("a subscription handler's initial request opens a handling context", async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry);
  const Watch = message('orders.Watch', { shape: t.object({ item: t.string() }) });
  const Status = message('orders.Status', { shape: t.object({ level: t.integer() }) });
  const StatusUpdate = message('orders.StatusUpdate', { shape: t.object({ level: t.integer() }) });
  let active;
  app.subscriptionQueryHandler(Watch, { initial: Status, update: StatusUpdate }, () => {
    active = telemetry.handlingActive;
    return { level: 1 };
  });
  await startApp(app, hub);

  const initial = incoming('orders.Watch', { item: 'widget' }, 'sub-1#0');
  initial.message.request.kind = RequestKind.QUERY;
  hub.send(initial);
  await flush();

  assert.equal(active, 1);
  assert.deepEqual(
    telemetry.handlingRecords.map((record) => [record.type, record.kind]),
    [['orders.Watch', 'query']],
  );
  await stopApp(app, hub);
});

telemetryTest('a request waiting for a handler permit is counted in flight', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { maxConcurrentHandlers: 1 });
  const release = deferred();
  let started = 0;
  app.commandHandler(PlaceOrder, OrderReceipt, async () => {
    started += 1;
    await release.promise;
    return { orderId: 'o-1', total: 42 };
  });
  await startApp(app, hub);

  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05.000Z' }, 'r-1'));
  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-2', quantity: 2, placedAt: '2026-01-02T03:04:05.000Z' }, 'r-2'));
  await flush();
  // One handler runs and the second waits for the instance's single slot: both are in flight.
  assert.equal(started, 1);
  assert.deepEqual(telemetry.gauges(), {
    handlersInFlight: 2,
    connectedHubs: 1,
    outboxCounted: false,
    outboxPending: 0,
    outboxOldestAgeSeconds: 0,
    ...unsampledSagas,
    processors: [],
  });
  release.resolve();
  await flush();
  assert.equal(started, 2);
  assert.deepEqual(telemetry.gauges(), {
    handlersInFlight: 0,
    connectedHubs: 1,
    outboxCounted: false,
    outboxPending: 0,
    outboxOldestAgeSeconds: 0,
    ...unsampledSagas,
    processors: [],
  });

  await stopApp(app, hub);
});

telemetryTest('a token answer over the bound is a bad_response, not an io_error', async () => {
  const clock = fakeClock(0);
  const results = [];
  const provider = buildCredentials(
    credentialSettings,
    clock,
    () => 0.5,
    async () => {
      throw new TokenAnswerTooLarge('the answer is over 1048576 bytes');
    },
    (result) => results.push(result),
  );
  await assert.rejects(provider.forRegister(), TokenError);
  provider.close();
  assert.deepEqual(results, ['bad_response']);
});

// ---- a telemetry that throws -------------------------------------------------------------------

function captureWarnings() {
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, options) => {
    warnings.push({ warning: String(warning), code: typeof options === 'object' ? options.code : undefined });
  };
  return { warnings, restore: () => (process.emitWarning = original) };
}

telemetryTest('a throwing telemetry never fails a call, a handler or a send, and warns once', async () => {
  const hub = scriptedHub();
  const warnings = captureWarnings();
  class Throwing extends NoTelemetry {
    requestDone() {
      throw new Error('requestDone failed');
    }
    tokenFetched() {
      throw new Error('tokenFetched failed');
    }
    certificateRotated() {
      throw new Error('certificateRotated failed');
    }
    credentialsRefreshSent() {
      throw new Error('credentialsRefreshSent failed');
    }
    observeGauges() {
      throw new Error('observeGauges failed');
    }
    async handle() {
      throw new Error('handle failed before the body');
    }
    inject() {
      throw new Error('inject failed');
    }
  }
  const app = newApp(hub, new Throwing(), { alwaysRouteThroughHub: true });
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 42 }));
  try {
    await startApp(app, hub);
    const sent = app.commands.send(placeOrder(), OrderReceipt);
    await flush();
    const [request] = requests(hub);
    replyTo(hub, request.id, { orderId: 'o-1', total: 42 });
    assert.deepEqual(await sent, { orderId: 'o-1', total: 42 });

    // The handler ran plainly when the telemetry failed before its body, and answered.
    hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05.000Z' }));
    await flush();
    assert.equal(replies(hub).length, 1);

    assert.equal(warnings.warnings.length, 1);
    assert.equal(warnings.warnings[0].code, 'SNODRA_TELEMETRY');
    assert.match(warnings.warnings[0].warning, /telemetry implementation threw/);
  } finally {
    warnings.restore();
    await stopApp(app, hub);
  }
});

telemetryTest("a telemetry that fails after the handler settled keeps the handler's answer", async () => {
  const hub = scriptedHub();
  const warnings = captureWarnings();
  class ThrowingAfter extends NoTelemetry {
    async handle(_handling, run) {
      await run();
      throw new Error('handle failed after the body');
    }
  }
  const app = newApp(hub, new ThrowingAfter());
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 42 }));
  try {
    await startApp(app, hub);
    hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05.000Z' }));
    await flush();
    const [reply] = replies(hub);
    assert.equal(reply.result.$case, 'payload');
    assert.equal(warnings.warnings.length, 1);
  } finally {
    warnings.restore();
    await stopApp(app, hub);
  }
});

telemetryTest('a token fetch reports one result even when its hook throws', async () => {
  const clock = fakeClock(0);
  const results = [];
  const provider = buildCredentials(
    credentialSettings,
    clock,
    () => 0.5,
    async () => tokenResponse('jwt-1'),
    (result) => {
      results.push(result);
      throw new Error('the hook failed');
    },
  );
  const credentials = await provider.forRegister();
  provider.close();
  assert.equal(credentials.kind.$case, 'jwt');
  assert.equal(credentials.kind.jwt, 'jwt-1');
  assert.deepEqual(results, ['ok']);
});

telemetryTest('a local request sent by a handler is injected too, inside its handling context', async () => {
  const hub = scriptedHub();
  const telemetry = new RecordingTelemetry();
  const traceId = '4bf92f3577b34da6a3ce929d0e0e4736';
  telemetry.injectWith = (headers) => {
    headers.traceparent = `00-${traceId}-00f067aa0ba902b7-01`;
  };
  const app = newApp(hub, telemetry);
  const Local = message('orders.Local', { shape: t.object({ id: t.string() }) });
  const LocalReply = message('orders.LocalReply', { shape: t.object({ total: t.integer() }) });
  app.queryHandler(Local, LocalReply, () => ({ total: 7 }));
  app.commandHandler(PlaceOrder, OrderReceipt, async () => {
    await app.queries.send(Local({ id: 'l-1' }), LocalReply);
    return { orderId: 'o-1', total: 42 };
  });
  await startApp(app, hub);

  hub.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 2, placedAt: '2026-01-02T03:04:05.000Z' }));
  await flush();
  await flush();

  // The outer send of the test is outside any handling; the handler's local query is inside one.
  assert.deepEqual(
    telemetry.injections.map((injection) => injection.insideHandling),
    [true],
  );
  assert.deepEqual(telemetry.calls, []);

  await stopApp(app, hub);
});

// ---- the handler's outcome survives any telemetry ----------------------------------------------

function localApp(hub, telemetry, handler) {
  const Local = message('orders.Local', { shape: t.object({ id: t.string() }) });
  const LocalReply = message('orders.LocalReply', { shape: t.object({ total: t.integer() }) });
  const app = newApp(hub, telemetry);
  app.queryHandler(Local, LocalReply, handler);
  return { app, Local, LocalReply };
}

const HANDLER_ANSWER = { total: 7 };
const TELEMETRY_ANSWER = { total: 1 };

for (const [name, handleImpl, throws] of [
  ['resolves without running the handler', async () => TELEMETRY_ANSWER, false],
  [
    'runs the handler, catches its error and resolves',
    async (run) => {
      try {
        await run();
      } catch {
        // swallowed
      }
      return TELEMETRY_ANSWER;
    },
    true,
  ],
  [
    'resolves before the handler settles',
    async (run) => {
      void run();
      return TELEMETRY_ANSWER;
    },
    false,
  ],
  [
    'runs the handler and resolves a different value',
    async (run) => {
      await run();
      return TELEMETRY_ANSWER;
    },
    false,
  ],
  [
    'runs the handler, catches its error and throws its own',
    async (run) => {
      try {
        await run();
      } catch {
        throw new Error('telemetry failed');
      }
    },
    true,
  ],
]) {
  telemetryTest(`the handler's outcome survives a telemetry that ${name}`, async () => {
    const hub = scriptedHub();
    const warnings = captureWarnings();
    class HandleTelemetry extends NoTelemetry {
      async handle(_handling, run) {
        return handleImpl(run);
      }
    }
    let ran = 0;
    const { app, Local, LocalReply } = localApp(hub, new HandleTelemetry(), () => {
      ran += 1;
      if (throws) {
        throw new Error('the handler failed');
      }
      return HANDLER_ANSWER;
    });
    try {
      await startApp(app, hub);
      const sent = app.queries.send(Local({ id: 'l-1' }), LocalReply);
      if (throws) {
        await assert.rejects(sent, /the handler failed/);
      } else {
        assert.deepEqual(await sent, HANDLER_ANSWER);
      }
      assert.equal(ran, 1);
    } finally {
      warnings.restore();
      await stopApp(app, hub);
    }
  });
}

telemetryTest(
  "a telemetry that throws after the handler's error still gets the handler's error and one warning",
  async () => {
    const hub = scriptedHub();
    const warnings = captureWarnings();
    class ThrowAfterError extends NoTelemetry {
      async handle(_handling, run) {
        try {
          await run();
        } catch {
          throw new Error('telemetry failed');
        }
      }
    }
    const { app, Local, LocalReply } = localApp(hub, new ThrowAfterError(), () => {
      throw new Error('the handler failed');
    });
    try {
      await startApp(app, hub);
      await assert.rejects(app.queries.send(Local({ id: 'l-1' }), LocalReply), /the handler failed/);
      assert.equal(warnings.warnings.length, 1);
      assert.equal(warnings.warnings[0].code, 'SNODRA_TELEMETRY');
    } finally {
      warnings.restore();
      await stopApp(app, hub);
    }
  },
);

// ---- a pre-aborted call reports nothing, whatever the app's state ------------------------------

telemetryTest('a pre-aborted call of a hubless, stopped or not-started app reports nothing', async () => {
  const telemetry = new RecordingTelemetry();
  const aborted = () => {
    const controller = new AbortController();
    controller.abort();
    return controller.signal;
  };

  const hubless = track(
    new App({ serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false }, { telemetry }),
    undefined,
    undefined,
  );
  await hubless.start();
  await assert.rejects(hubless.commands.send(placeOrder(), OrderReceipt, { signal: aborted() }), NeverSentError);
  await hubless.shutdown();

  const hub = scriptedHub();
  const notStarted = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
  await assert.rejects(notStarted.commands.send(placeOrder(), OrderReceipt, { signal: aborted() }), NeverSentError);
  await notStarted.shutdown();

  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true });
  await startApp(app, hub);
  // A live hub: the same pre-aborted signal writes nothing and reports nothing.
  await assert.rejects(app.commands.send(placeOrder(), OrderReceipt, { signal: aborted() }), NeverSentError);
  assert.deepEqual(requests(hub), []);
  await stopApp(app, hub);
  await assert.rejects(app.commands.send(placeOrder(), OrderReceipt, { signal: aborted() }), NeverSentError);

  assert.deepEqual(telemetry.calls, []);
});

telemetryTest('a stop during the hub wait is unavailable', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  hub.holdRegisters();
  const telemetry = new RecordingTelemetry();
  const app = newApp(hub, telemetry, { alwaysRouteThroughHub: true }, { clock });
  void app.start();
  await flush();

  const sent = app.commands.send(placeOrder(), OrderReceipt);
  await flush();
  const stopping = app.shutdown();
  await assert.rejects(sent, NeverSentError);
  await stopping;
  assert.deepEqual(
    telemetry.calls.map((call) => call.outcome),
    ['unavailable'],
  );
});

test('every error maps to its outcome label', () => {
  const cases = [
    [new NoHandlerError('orders.PlaceOrder'), 'no_handler'],
    [new MessageTimeoutError('orders.PlaceOrder'), 'timeout'],
    [new HandlerDisconnectedError('orders.PlaceOrder'), 'handler_disconnected'],
    [new HandlerBusyError('orders.PlaceOrder'), 'resource_exhausted'],
    [new HandlerError('failed'), 'handler_error'],
    [new RemoteHandlerError('orders.PlaceOrder', 'failed'), 'handler_error'],
    [new UnauthenticatedError('no'), 'denied'],
    [new PermissionDeniedError('no'), 'denied'],
    [new InvalidRequestError('bad'), 'invalid_request'],
    [new CancelledError('cancelled'), 'cancelled'],
    [new NeverSentError('no hub'), 'unavailable'],
    [new OutcomeUnknownError('lost'), 'unavailable'],
    [new RegistrationClosedError('stopped'), 'unavailable'],
    [new TypeError('a bug'), 'error'],
  ];
  for (const [error, outcome] of cases) {
    assert.equal(outcomeOf(error), outcome, String(error));
  }
});

import assert from 'node:assert/strict';
import test from 'node:test';
import { status } from '@grpc/grpc-js';
import {
  App,
  ConfigurationError,
  InvalidRequestError,
  MemoryEventStore,
  MemoryStore,
  message,
  Rejected,
  t,
} from '../dist/index.js';
import * as api from '../dist/index.js';
import { resolveSettings, settingsFromEnv } from '../dist/settings.js';
import { durationText } from '../dist/index.js';
import { ErrorCode, Reply, RequestKind, ServerMessage } from '../dist/hubpb/hub.js';
import { fakeClock } from './fake-clock.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const encoder = new TextEncoder();

async function flush() {
  for (let i = 0; i < 8; i += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

test('durationText writes the largest exact unit with no space, 0ms below a millisecond', () => {
  const cases = [
    [0, '0ms'],
    [0.4, '0ms'],
    [1.5, '1ms'],
    [300, '300ms'],
    [1500, '1500ms'],
    [5000, '5s'],
    [90_000, '90s'],
    [120_000, '2m'],
    [3 * 3_600_000, '3h'],
    [86_400_000, '1d'],
    [36 * 3_600_000, '36h'],
    [-2000, '-2s'],
  ];
  for (const [ms, text] of cases) {
    assert.equal(durationText(ms), text, String(ms));
  }
});

test('the retry multiplier accepts decimal forms with a sign and exponent, never hex or binary', () => {
  for (const [text, expected] of [
    ['2', 2],
    ['2.0', 2],
    ['2.5', 2.5],
    ['+2', 2],
    ['2.', 2],
    ['1e1', 10],
    ['1E+1', 10],
  ]) {
    assert.equal(parseFloat(String(expected)), expected);
    assert.equal(
      settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_RETRY_ENABLED: 'true', SNODRA_SERVER_RETRY_MULTIPLIER: text })
        .retry?.multiplier,
      expected,
      text,
    );
  }
  for (const bad of ['0x10', '0b10', 'inf', 'Infinity', 'NaN', '1e']) {
    assert.throws(
      () =>
        settingsFromEnv({
          SNODRA_SERVICE_NAME: 'svc',
          SNODRA_SERVER_RETRY_ENABLED: 'true',
          SNODRA_SERVER_RETRY_MULTIPLIER: bad,
        }),
      (error) => error instanceof ConfigurationError && error.message.includes('SNODRA_SERVER_RETRY_MULTIPLIER'),
      bad,
    );
  }
  // .5 is a valid decimal form but below the minimum of 1.
  assert.throws(
    () =>
      settingsFromEnv({
        SNODRA_SERVICE_NAME: 'svc',
        SNODRA_SERVER_RETRY_ENABLED: 'true',
        SNODRA_SERVER_RETRY_MULTIPLIER: '.5',
      }),
    /SNODRA_SERVER_RETRY_MULTIPLIER/,
  );
});

test('the saga relay lease at or below the 10ms heartbeat floor is refused naming the setting and value', () => {
  for (const lease of [1, 10]) {
    assert.throws(
      () => resolveSettings({ serviceName: 'svc', sagasRelayLease: lease }),
      (error) =>
        error instanceof ConfigurationError &&
        /SNODRA_SAGAS_RELAY_LEASE_MS/.test(error.message) &&
        /10ms/.test(error.message) &&
        error.message.includes(`${lease}ms`),
      `input ${lease}`,
    );
    assert.throws(
      () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SAGAS_RELAY_LEASE_MS: String(lease) }),
      (error) =>
        error instanceof ConfigurationError &&
        error.message.includes('SNODRA_SAGAS_RELAY_LEASE_MS') &&
        error.message.includes('10ms') &&
        error.message.includes(`${lease}ms`),
      `env ${lease}`,
    );
  }
  assert.equal(resolveSettings({ serviceName: 'svc', sagasRelayLease: 11 }).sagasRelayLease, 11);
  assert.equal(
    settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SAGAS_RELAY_LEASE: '11ms' }).sagasRelayLease,
    11,
  );
});

test('a retention not longer than the lease it guards fails the app naming both settings', async () => {
  const base = new MemoryStore();
  for (const [retentions, overrides, expected] of [
    [
      { externalCalls: 300_000, sagasDispatch: 86_400_000 },
      {},
      'SNODRA_EXTERNAL_CALLS_RETENTION_MS must be longer than SNODRA_EXTERNAL_CALLS_LEASE_MS: 5m is not longer than 5m',
    ],
    [
      { externalCalls: 86_400_000, sagasDispatch: 30_000 },
      {},
      'SNODRA_SAGAS_DISPATCH_RETENTION_MS must be longer than SNODRA_SAGAS_RELAY_LEASE_MS: 30s is not longer than 30s',
    ],
    [
      { externalCalls: 120_000, sagasDispatch: 86_400_000 },
      { externalCallsLease: 300_000 },
      'SNODRA_EXTERNAL_CALLS_RETENTION_MS must be longer than SNODRA_EXTERNAL_CALLS_LEASE_MS: 2m is not longer than 5m',
    ],
  ]) {
    const store = new Proxy(base, {
      get(target, property) {
        if (property === 'retentions') return () => retentions;
        const value = Reflect.get(target, property, target);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    assert.throws(
      () => new App({ serviceName: 'svc', ...overrides }, { store }),
      (error) => error instanceof ConfigurationError && error.message.includes(expected),
    );
  }
  const long = 24 * 3_600_000;
  const okay = new Proxy(base, {
    get(target, property) {
      if (property === 'retentions') return () => ({ externalCalls: long, sagasDispatch: long });
      const value = Reflect.get(target, property, target);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  const app = new App({ serviceName: 'svc', hubEnabled: false }, { store: okay });
  await app.start();
  await app.shutdown();
});

test('hub address repeats and blanks are dropped; http/https refused naming SNODRA_SERVER_ADDRESS', () => {
  assert.deepEqual(resolveSettings({ serviceName: 'svc', hubAddress: 'hub:7000, hub:7000, ,other:7001' }).hubs, [
    'hub:7000',
    'other:7001',
  ]);
  for (const address of ['http://hub:7000', 'https://hub:7000', 'grpc://hub:7000']) {
    assert.throws(
      () => resolveSettings({ serviceName: 'svc', hubAddress: address }),
      (error) => error instanceof ConfigurationError && error.message.includes('SNODRA_SERVER_ADDRESS'),
      address,
    );
  }
});

test('a present but empty correlationId header is no correlation id', async () => {
  const hub = scriptedHub();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'i-1', hubAddress: 'hub:7000' },
    { dial: () => hub.client },
  );
  let seen;
  app.commandHandler(
    message('orders.Do', { shape: t.object({ id: t.string() }) }),
    message('orders.Done', { shape: t.object({ id: t.string() }) }),
    (payload, context) => {
      seen = context.correlationId;
      return payload;
    },
  );
  await app.start();
  await flush();
  const requestId = 'request-1';
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'request',
        request: {
          id: requestId,
          kind: RequestKind.COMMAND,
          type: 'orders.Do',
          payload: encoder.encode('{"id":"x"}'),
          headers: { correlationId: '' },
        },
      },
    }),
  );
  await flush();
  assert.equal(seen, requestId, 'the handled request falls back to its own id');
  await app.shutdown();
});

test('lost parts are the invalid-message error, not a separate LOST_PARTS code', () => {
  assert.equal('LostPartsError' in api, false);
  assert.equal(api.InvalidRequestError.name, 'InvalidRequestError');
});

test('a reset handler of default starts beside a saga with no event handler', async () => {
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'i-1', hubEnabled: false },
    { store: new MemoryStore(), eventStore: new MemoryEventStore() },
  );
  const Started = message('orders.Started', { shape: t.object({ orderId: t.string() }) });
  app.saga(
    api
      .saga('orders.Payment', { state: t.object({ orderId: t.string() }) })
      .initial(() => ({ orderId: '' }))
      .start(Started, { association: 'orderId' }, (state, event) => {
        state.orderId = event.orderId;
      }),
  );
  app.resetHandler(() => {});
  await app.start();
  await app.shutdown();
});

test('a reset handler with no handler in its processor fails startup naming the processor', async () => {
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'i-1', hubEnabled: false },
    { store: new MemoryStore(), eventStore: new MemoryEventStore() },
  );
  app.resetHandler(() => {}, { processingGroup: 'notifications' });
  app.eventHandler(message('orders.Happened', { shape: t.object({}) }), () => {}, {
    processingGroup: 'projections',
  });
  await assert.rejects(
    app.start(),
    (error) => error instanceof ConfigurationError && /notifications/.test(error.message),
  );
  await app.shutdown();
});

test('a store missing the processor-control or dead-letter port fails startup naming the port', async () => {
  const base = new MemoryStore();
  const storeWith = (overrides) =>
    new Proxy(base, {
      get(target, property) {
        if (property in overrides) {
          if (overrides[property] === undefined) throw new Error(`no ${String(property)} here`);
          return overrides[property];
        }
        const value = Reflect.get(target, property, target);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
  const definition = message('orders.Happened', { shape: t.object({}) });
  for (const [overrides, pattern] of [
    [{ processorControl: undefined, control: undefined }, /no processor-control port/],
    [{ deadLetters: undefined }, /no dead-letter port/],
  ]) {
    const app = new App(
      { serviceName: 'orders-service', instanceId: 'i-1', hubEnabled: false },
      { store: storeWith(overrides), eventStore: new MemoryEventStore() },
    );
    app.eventHandler(definition, () => {});
    await assert.rejects(
      app.start(),
      (error) =>
        error instanceof ConfigurationError &&
        pattern.test(error.message) &&
        error.message.includes('memory') &&
        (pattern.source.includes('dead-letter') ? error.message.includes('SNODRA_EVENTS_DEAD_LETTER_MODE') : true),
    );
    await app.shutdown();
  }
  // Mode log needs no dead-letter port.
  const logStore = storeWith({ deadLetters: undefined });
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'i-1',
      hubEnabled: false,
      deadLetterMode: 'log',
    },
    { store: logStore, eventStore: new MemoryEventStore() },
  );
  app.eventHandler(definition, () => {});
  await app.start();
  await app.shutdown();
});

// ---- ready() ---------------------------------------------------------------------------------

test('ready() waits to its timeout and reports false when not started, hubless, stopped or unacked', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  hub.holdRegisters();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'i-1', hubAddress: 'hub:7000' },
    { dial: () => hub.client, clock },
  );
  let outcome = 'pending';
  const notStarted = app.ready(50).then((value) => {
    outcome = value;
  });
  await flush();
  assert.equal(outcome, 'pending', 'before start the wait runs to its timeout');
  clock.advance(50);
  await notStarted;
  assert.equal(outcome, false);

  await app.start();
  await flush();
  const waiting = app.ready(100);
  await flush();
  clock.advance(100);
  assert.equal(await waiting, false, 'no ack within the timeout is false');

  const hubless = new App(
    { serviceName: 'orders-service', instanceId: 'i-2', hubEnabled: false },
    { clock },
  );
  await hubless.start();
  const hublessWait = hubless.ready(30);
  await flush();
  clock.advance(30);
  assert.equal(await hublessWait, false, 'a hubless app times out not ready');
  await hubless.shutdown();

  const stopping = app.shutdown();
  void hub.halfClosed.then(() => hub.end());
  clock.advance(5000);
  await stopping;
  const afterStop = app.ready(20);
  await flush();
  clock.advance(20);
  assert.equal(await afterStop, false, 'a stopped app times out not ready');
  assert.equal(clock.pendingTimers(), 0);
});

test('ready() resolves true only when every configured hub acknowledged', async () => {
  const clock = fakeClock(0);
  const hubs = [];
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'i-1', hubAddress: 'hub-a:7000,hub-b:7000' },
    {
      clock,
      dial: (target) => {
        const hub = scriptedHub({ hubId: target });
        if (target === 'hub-b:7000') hub.holdRegisters();
        hubs.push({ target, hub });
        return hub.client;
      },
    },
  );
  await app.start();
  await flush();
  const waiting = app.ready(100);
  await flush();
  let settled = false;
  void waiting.then((value) => {
    settled = value;
  });
  await flush();
  assert.equal(settled, false, 'one hub being live is not every hub');
  const second = hubs.find((entry) => entry.target === 'hub-b:7000').hub;
  second.releaseRegisters();
  assert.equal(await waiting, true);
  const stopping = app.shutdown();
  for (const { hub } of hubs) void hub.halfClosed.then(() => hub.end());
  clock.advance(10_000);
  await stopping;
});

test('ready() fails at once with the refusal while waiting', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  let dials = 0;
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'i-1', hubAddress: 'hub:7000' },
    {
      clock,
      dial: () => {
        dials += 1;
        if (dials === 1) hub.refuseNextRegister(status.ALREADY_EXISTS, 'type is owned');
        return hub.client;
      },
    },
  );
  await app.start();
  await flush();
  await assert.rejects(
    app.ready(5000),
    (error) => error instanceof Rejected && error.rejectionCode === 'ALREADY_EXISTS',
  );
  await app.shutdown();
  clock.advance(10_000);
});

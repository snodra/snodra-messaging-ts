import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlRequest } from '../dist/hubpb/hub.js';
import {
  App,
  ConfigurationError,
  MemoryEventStore,
  MemoryStore,
  MessageStoreInvalidMessageError,
  message,
  NeverSentError,
  RegistrationClosedError,
  settingsFromEnv,
  t,
} from '../dist/index.js';
import { outgoingEvent } from '../dist/internal/event-build.js';
import { EventRegistry } from '../dist/internal/event-registry.js';
import { runInEventHandler, runInHandlerContext } from '../dist/internal/scope.js';
import { headerVersion, malformed, parseVersion } from '../dist/internal/versions.js';
import { fakeClock } from './fake-clock.mjs';

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const TRACEPARENT = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';

const eventsTest = (name, fn) => test(name, { timeout: 10_000 }, fn);

const OrderPlaced = message('orders.OrderPlaced', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});
const OrderShipped = message('orders.OrderShipped', {
  version: 2,
  shape: t.object({ orderId: t.string() }),
});
const Listing = message('orders.Listing', { shape: t.array(t.string()) });
const Deep = message('orders.Deep', { shape: t.object({ data: t.anyJson() }) });

function placed(orderId = 'o-1') {
  return OrderPlaced({ orderId, quantity: 2 });
}

/** A stand-in event store that records what the relay publishes and never subscribes. */
class RecordingEventStore {
  constructor() {
    this.name = 'recording';
    this.capabilities = new Set();
    this.published = [];
  }

  supports() {
    return false;
  }

  async publish(event) {
    this.published.push(event);
  }

  async subscribe() {
    throw new Error('the recording event store does not subscribe');
  }

  admin() {
    throw new Error('the recording event store has no admin');
  }

  compare() {
    return 0;
  }
}

function newApp({ clock = fakeClock(Date.parse('2026-12-07T10:00:00.000Z')), settings = {}, telemetry } = {}) {
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new RecordingEventStore();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: '', ...settings },
    { clock, store, eventStore, ...(telemetry === undefined ? {} : { telemetry }) },
  );
  return { app, store, eventStore, clock };
}

async function entries(store, limit = 100) {
  return store.outbox.claim('test-reader', 60_000, limit);
}

async function flush() {
  for (let index = 0; index < 4; index += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

async function nextDelivery(subscription) {
  for (;;) {
    const event = await subscription.next();
    if (event.kind === 'delivery') {
      return event;
    }
  }
}

function context(overrides = {}) {
  return {
    signal: new AbortController().signal,
    correlationId: 'correlation-1',
    caller: undefined,
    headers: {},
    ...overrides,
  };
}

eventsTest(
  'a published event carries the seven headers, its creation time and an explicit schema version',
  async () => {
    const clock = fakeClock(Date.parse('2026-12-07T10:00:00.000Z'));
    const { app, store } = newApp({ clock });

    await app.events.publish(placed(), { key: 'o-1' });

    const [entry] = await entries(store);
    assert.ok(entry);
    const event = outgoingEvent(entry, 'snodra.events', 'orders-service');
    assert.equal(event.type, 'orders.OrderPlaced');
    assert.match(event.id, UUID);
    assert.equal(event.headers.type, 'orders.OrderPlaced');
    assert.equal(event.headers.id, entry.id);
    assert.equal(event.headers.timestamp, '2026-12-07T10:00:00.000Z');
    assert.equal(event.headers.source, 'orders-service');
    assert.match(event.headers.correlationId, UUID);
    assert.equal(event.headers.userId, '');
    assert.equal(event.headers.traceparent, undefined);
    assert.equal(event.headers['snodra-schema-version'], '1');
    assert.equal(event.key, 'o-1');
    assert.deepEqual(JSON.parse(new TextDecoder().decode(event.payload)), { orderId: 'o-1', quantity: 2 });
    // The entry keeps only what the relay does not add from itself.
    assert.deepEqual(Object.keys(entry.headers).sort(), ['correlationId', 'snodra-schema-version', 'userId']);
  },
);

eventsTest('a version 2 event names its version, always explicitly', async () => {
  const { app, store } = newApp();

  await app.events.publish(OrderShipped({ orderId: 'o-1' }));

  const [entry] = await entries(store);
  assert.ok(entry);
  assert.equal(entry.headers['snodra-schema-version'], '2');
});

eventsTest('a publish outside any handling gets a fresh correlationId, never empty', async () => {
  const { app, store } = newApp();

  await app.events.publish(placed('o-1'));
  await app.events.publish(placed('o-2'));

  const claimed = await entries(store);
  assert.equal(claimed.length, 2);
  const [first, second] = claimed;
  assert.ok(first && second);
  assert.match(first.headers.correlationId, UUID);
  assert.match(second.headers.correlationId, UUID);
  assert.notEqual(first.headers.correlationId, second.headers.correlationId);
});

eventsTest('inside a handler the event carries the handled correlation id and traceparent', async () => {
  const { app, store } = newApp();
  const handled = context({ correlationId: 'correlation-7', headers: { traceparent: TRACEPARENT } });

  await runInHandlerContext(handled, undefined, () => app.events.publish(placed()));

  const [entry] = await entries(store);
  assert.ok(entry);
  assert.equal(entry.headers.correlationId, 'correlation-7');
  assert.equal(entry.headers.traceparent, TRACEPARENT);
  assert.equal(entry.headers.userId, '');
});

eventsTest('userId is the verified caller subject, and a token never becomes a header', async () => {
  const { app, store } = newApp();
  const handled = context({
    correlationId: 'correlation-8',
    caller: { subject: 'user-1', roles: ['orders'], claims: { sub: 'user-1' } },
    headers: { traceparent: TRACEPARENT },
  });

  await runInHandlerContext(handled, 'Bearer a-secret-token', () => app.events.publish(placed()));

  const [entry] = await entries(store);
  assert.ok(entry);
  assert.equal(entry.headers.userId, 'user-1');
  assert.equal(Object.hasOwn(entry.headers, 'authorization'), false);
});

eventsTest('inside an event handler the event carries the handled event userId', async () => {
  const { app, store } = newApp();
  const handled = context({
    correlationId: 'correlation-9',
    headers: { type: 'orders.Placed', id: 'event-1', correlationId: 'correlation-9', userId: 'user-2' },
  });

  await runInEventHandler(handled, 'user-2', () => app.events.publish(placed()));

  const [entry] = await entries(store);
  assert.ok(entry);
  assert.equal(entry.headers.userId, 'user-2');
  assert.equal(entry.headers.correlationId, 'correlation-9');
});

eventsTest('a userId header a caller supplied to a request never becomes an event header', async () => {
  const { app, store } = newApp();
  const handled = context({ caller: undefined, headers: { userId: 'spoofed' } });

  await runInHandlerContext(handled, undefined, () => app.events.publish(placed()));

  const [entry] = await entries(store);
  assert.ok(entry);
  assert.equal(entry.headers.userId, '');
});

eventsTest('publish inside store.transaction() joins it, and a rollback leaves no entry', async () => {
  const { app, store } = newApp();

  await store.transaction(async () => {
    await app.events.publish(placed('o-1'));
  });
  assert.equal(await store.outbox.pending(), 1);

  await assert.rejects(
    store.transaction(async () => {
      await app.events.publish(placed('o-2'));
      throw new Error('the handler failed');
    }),
    /the handler failed/,
  );
  assert.equal(await store.outbox.pending(), 1);
});

eventsTest('a transaction that appends and records a marker, then throws, leaves neither', async () => {
  const { app, store } = newApp();
  const marker = {
    id: 'processor:default:event-1',
    type: 'orders.OrderPlaced',
    processedAtMs: 1,
    processor: 'default',
    source: 'snodra.events',
    segment: '0',
    position: '0',
  };

  await assert.rejects(
    runInHandlerContext(context(), undefined, () =>
      store.transaction(async () => {
        await app.events.publish(placed());
        await store.processed.record(marker);
        throw new Error('the handler failed');
      }),
    ),
    /the handler failed/,
  );

  assert.equal(await store.outbox.pending(), 0);
  assert.equal(await store.processed.exists(marker.id), false);
});

eventsTest('a publish whose signal is aborted rejects before appending', async () => {
  const { app, store } = newApp();
  const controller = new AbortController();
  controller.abort();

  await assert.rejects(app.events.publish(placed(), { signal: controller.signal }), NeverSentError);
  assert.equal(await store.outbox.pending(), 0);
});

eventsTest('a value not built by a message definition is refused', async () => {
  const { app, store } = newApp();

  await assert.rejects(app.events.publish({ orderId: 'o-1', quantity: 2 }), ConfigurationError);
  assert.equal(await store.outbox.pending(), 0);
});

eventsTest('a payload that is not a JSON object, or is too deep, is refused before the store sees it', async () => {
  const { app, store } = newApp();

  await assert.rejects(app.events.publish(Listing(['a'])), MessageStoreInvalidMessageError);
  let deep = 1;
  for (let level = 0; level < 101; level += 1) {
    deep = { nested: deep };
  }
  await assert.rejects(app.events.publish(Deep({ data: deep })), MessageStoreInvalidMessageError);
  assert.equal(await store.outbox.pending(), 0);
});

eventsTest('publishing without a store or an event store names the missing add-on', async () => {
  const clock = fakeClock(0);
  const withoutStore = new App({ serviceName: 'orders-service', hubAddress: '' }, { clock });
  await assert.rejects(withoutStore.events.publish(placed()), /message store/);

  const withoutEventStore = new App(
    { serviceName: 'orders-service', hubAddress: '' },
    { clock, store: new MemoryStore({ clock: () => clock.now() }) },
  );
  await assert.rejects(withoutEventStore.events.publish(placed()), /event store/);
});

eventsTest('the relay publishes a committed entry to the event store', async () => {
  const clock = fakeClock(Date.parse('2026-12-07T10:00:00.000Z'));
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new MemoryEventStore();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: '', outboxPollInterval: 60_000 },
    { clock, store, eventStore },
  );
  const subscription = await eventStore.subscribe({ name: 'orders.projector', source: 'snodra.events' });
  try {
    await app.start();
    await app.events.publish(placed(), { key: 'o-1' });

    const delivery = await nextDelivery(subscription);
    assert.equal(delivery.key, 'o-1');
    assert.equal(delivery.headers.type, 'orders.OrderPlaced');
    assert.equal(delivery.headers.source, 'orders-service');
    assert.equal(delivery.headers['snodra-schema-version'], '1');
    assert.equal(delivery.headers.timestamp, '2026-12-07T10:00:00.000Z');
    assert.deepEqual(JSON.parse(new TextDecoder().decode(delivery.payload)), { orderId: 'o-1', quantity: 2 });
    // Delivery can be observed before the relay's separate markSent write settles.
    await flush();
    assert.equal(await store.outbox.pending(), 0);
  } finally {
    await app.shutdown();
    await subscription.close();
  }
});

eventsTest('SNODRA_OUTBOX_ENABLED=false starts no relay', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new RecordingEventStore();
  const settings = settingsFromEnv({ SNODRA_SERVICE_NAME: 'orders-service', SNODRA_OUTBOX_ENABLED: 'false' });
  const app = new App({ ...settings, hubAddress: '' }, { clock, store, eventStore });
  try {
    await app.start();
    await app.events.publish(placed());
    await flush();
    assert.equal(await store.outbox.pending(), 1);
    assert.equal(eventStore.published.length, 0);
  } finally {
    await app.shutdown();
  }
});

eventsTest('the outbox settings have their documented defaults and refuse a lease no longer than a send', () => {
  const defaults = settingsFromEnv({ SNODRA_SERVICE_NAME: 'orders-service' });
  assert.equal(defaults.eventsSource, 'snodra.events');
  assert.equal(defaults.subscriptionPrefix, undefined);
  assert.equal(defaults.outboxEnabled, true);
  assert.equal(defaults.outboxPollInterval, 200);
  assert.equal(defaults.outboxBatchSize, 100);
  assert.equal(defaults.outboxMaxAttempts, 10);
  assert.equal(defaults.outboxLease, 120_000);
  assert.equal(defaults.storeInitSchema, true);

  const configured = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'orders-service',
    SNODRA_EVENTS_SOURCE: 'orders.events',
    SNODRA_EVENTS_SUBSCRIPTION_PREFIX: 'orders',
    SNODRA_OUTBOX_ENABLED: 'false',
    SNODRA_OUTBOX_POLL_INTERVAL_MS: '50',
    SNODRA_OUTBOX_BATCH_SIZE: '7',
    SNODRA_OUTBOX_MAX_ATTEMPTS: '3',
    SNODRA_OUTBOX_LEASE_MS: '90000',
    SNODRA_STORE_INIT_SCHEMA: 'false',
  });
  assert.equal(configured.eventsSource, 'orders.events');
  assert.equal(configured.subscriptionPrefix, 'orders');
  assert.equal(configured.outboxEnabled, false);
  assert.equal(configured.outboxPollInterval, 50);
  assert.equal(configured.outboxBatchSize, 7);
  assert.equal(configured.outboxMaxAttempts, 3);
  assert.equal(configured.outboxLease, 90_000);
  assert.equal(configured.storeInitSchema, false);

  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'orders-service', SNODRA_OUTBOX_LEASE_MS: '45000' }),
    ConfigurationError,
  );
  assert.throws(() => new App({ serviceName: 'orders-service', eventsSource: '   ' }), ConfigurationError);
});

eventsTest('the version header grammar is one parser for requests and events', () => {
  assert.equal(parseVersion('1'), 1);
  assert.equal(parseVersion('4294967295'), 4294967295);
  assert.equal(parseVersion('4294967296'), undefined);
  assert.equal(parseVersion('0'), undefined);
  assert.equal(parseVersion('01'), undefined);
  assert.equal(parseVersion(' 1'), undefined);
  assert.equal(parseVersion('1.0'), undefined);
  assert.equal(parseVersion('-1'), undefined);
  assert.equal(parseVersion('1e3'), undefined);

  assert.equal(headerVersion({}), 1);
  assert.equal(headerVersion({ 'snodra-schema-version': '3' }), 3);
  assert.equal(headerVersion({ 'snodra-schema-version': 'x' }), undefined);
  assert.match(malformed({ 'snodra-schema-version': 'x' }), /is not a version \(a positive integer up to 4294967295\)/);
});

eventsTest('an event handler records whether it replays, true by default', () => {
  const registry = new EventRegistry();

  assert.equal(registry.add(OrderPlaced, () => {}).replay, true);
  assert.equal(registry.add(OrderPlaced, () => {}, { replay: true }).replay, true);
  assert.equal(registry.add(OrderPlaced, () => {}, { processingGroup: 'projections', replay: false }).replay, false);
});

// --- Task 10: resetHandler, and the ResetContext a reset carries ---

const encoderOut = new TextEncoder();

/** An event as the event store delivers it: the seven standard headers and a JSON payload. */
function delivered(id, orderId) {
  return {
    source: 'snodra.events',
    id,
    type: 'orders.OrderPlaced',
    key: orderId,
    headers: {
      type: 'orders.OrderPlaced',
      id,
      correlationId: `correlation-${id}`,
      timestamp: '2026-12-07T10:00:00.000Z',
      source: 'orders-service',
      'snodra-schema-version': '1',
    },
    payload: encoderOut.encode(JSON.stringify({ orderId, quantity: 2 })),
  };
}

/** An app whose event processors run on the in-memory stores, without a hub. */
function runtimeApp({ clock = fakeClock(0) } = {}) {
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new MemoryEventStore({ segments: 1 });
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false, outboxEnabled: false },
    { clock, store, eventStore },
  );
  return { app, store, eventStore, clock };
}

/** Waits for `done`, failing after `ms` real time. */
async function waitUntil(done, what, ms = 5000) {
  const deadline = Date.now() + ms;
  while (!(await done())) {
    if (Date.now() > deadline) {
      assert.fail(`timed out waiting for ${what}`);
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
}

/** A fake hub connection: it records every frame the control plane answers on it. */
function controlSink() {
  return {
    sent: [],
    send(frame) {
      this.sent.push(frame);
    },
  };
}

/** The reply the plane sent for `controlId`, waiting for it to arrive. */
async function controlReply(connection, controlId) {
  await waitUntil(
    () => connection.sent.some((frame) => frame.message?.controlReply?.controlId === controlId),
    `the reply to ${controlId}`,
  );
  return connection.sent.find((frame) => frame.message?.controlReply?.controlId === controlId).message.controlReply;
}

eventsTest(
  'resetHandler registers before start; after it is RegistrationClosedError, and an orphan fails startup',
  async () => {
    const { app } = runtimeApp();
    app.eventHandler(OrderPlaced, () => {}, { processingGroup: 'projections' });
    // A processor with an event handler takes one; the default processor has none here.
    app.resetHandler(() => {}, { processingGroup: 'projections' });
    app.resetHandler(() => {});
    app.resetHandler(() => {}, { processingGroup: 'notifications' });
    assert.throws(
      () => app.resetHandler(() => {}, { processingGroup: 'Projections!' }),
      (error) => error instanceof ConfigurationError && /processor name/.test(error.message),
    );
    await assert.rejects(
      app.start(),
      (error) =>
        error instanceof ConfigurationError &&
        (/'notifications' needs an event handler/.test(error.message) ||
          /'default' needs an event handler/.test(error.message)),
    );
    await app.shutdown();

    const { app: good } = runtimeApp();
    good.eventHandler(OrderPlaced, () => {});
    good.resetHandler(() => {});
    await good.start();
    try {
      assert.throws(() => good.resetHandler(() => {}, { processingGroup: 'projections' }), RegistrationClosedError);
    } finally {
      await good.shutdown();
    }
  },
);

eventsTest(
  'a reset of the app runs the registered handler with the processor, operation, target and ranges',
  async () => {
    const { app, store, eventStore } = runtimeApp();
    app.eventHandler(OrderPlaced, () => {}, { processingGroup: 'default' });
    const seen = [];
    app.resetHandler((reset) => {
      seen.push(reset);
    });
    await app.start();
    try {
      await eventStore.publish(delivered('id-1', 'o-1'));
      await waitUntil(() => store.processed.exists('processor:default:id-1'), 'the record to be handled');

      const connection = controlSink();
      const plane = app.controlPlaneForTest();
      assert.ok(plane !== undefined, 'the app built its control plane');
      plane.handle(
        ControlRequest.create({
          controlId: 'p',
          processor: 'default',
          action: { $case: 'resetPrepare', resetPrepare: { operationId: 'op-1', leaseMs: 6_000n } },
        }),
        connection,
      );
      assert.equal((await controlReply(connection, 'p')).result.$case, 'ok');
      plane.handle(
        ControlRequest.create({
          controlId: 'e',
          processor: 'default',
          action: {
            $case: 'resetExecute',
            resetExecute: { operationId: 'op-1', target: { to: { $case: 'earliest', earliest: true } } },
          },
        }),
        connection,
      );
      const reply = await controlReply(connection, 'e');
      assert.equal(reply.result.$case, 'reset');
      assert.equal(seen.length, 1, 'the App-registered handler ran once');
      assert.equal(seen[0].processor, 'default');
      assert.equal(seen[0].operationId, 'op-1');
      assert.deepEqual(seen[0].target, { kind: 'earliest' });
      assert.deepEqual(
        seen[0].ranges.map(({ source, segment, start, until }) => ({ source, segment, start, until })),
        [{ source: 'snodra.events', segment: '0', start: '0', until: '1' }],
      );
    } finally {
      await app.shutdown();
    }
  },
);

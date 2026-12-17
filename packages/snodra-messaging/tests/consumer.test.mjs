import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { ControlRequest, ProcessorState, Request, RequestKind, ServerMessage } from '../dist/hubpb/hub.js';
import {
  App,
  ConfigurationError,
  EVENT_HEADERS,
  MemoryEventStore,
  MemoryStore,
  message,
  SagaError,
  saga,
  settingsFromEnv,
  t,
} from '../dist/index.js';
import { DEFAULT_EVENT_BACKOFF, EventConsumer, FAILING_WINDOW_MS } from '../dist/internal/consumer.js';
import { DEAD_LETTER_SAMPLE_MS } from '../dist/internal/control.js';
import { EventRegistry } from '../dist/internal/event-registry.js';
import { decodeMessageValue } from '../dist/message.js';
import { fakeClock } from './fake-clock.mjs';
import { RecordingTelemetry } from './recorder-telemetry.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const consumerTest = (name, fn) => test(name, { timeout: 15_000 }, fn);

function durationFor(ms) {
  if (ms % 86_400_000 === 0) return `${ms / 86_400_000}d`;
  if (ms % 3_600_000 === 0) return `${ms / 3_600_000}h`;
  if (ms % 60_000 === 0) return `${ms / 60_000}m`;
  if (ms % 1_000 === 0) return `${ms / 1_000}s`;
  return `${ms}ms`;
}

const encoder = new TextEncoder();

const OrderPlaced = message('orders.OrderPlaced', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});
const OrderShipped = message('orders.OrderShipped', { shape: t.object({ orderId: t.string() }) });

function shippingSaga(handler) {
  return saga('orders.Shipping', { state: t.object({}) })
    .initial(() => ({}))
    .start(OrderPlaced, { association: 'orderId' }, handler);
}

consumerTest('sequencing precedes ordinary decoding and still lets the saga apply a keyed record', async () => {
  const state = { acks: [] };
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = watchingEventStore(new MemoryEventStore({ segments: 1 }), state);
  const registry = new EventRegistry();
  const ordinary = [];
  registry.add(OrderPlaced, (value) => {
    ordinary.push(value.quantity);
    throw new Error('head failed');
  });
  const { SagaStage } = await import('../dist/internal/saga-stage.js');
  const { SagaRegistry } = await import('../dist/internal/saga-registry.js');
  const sagaRegistry = new SagaRegistry();
  const sagaEvents = [];
  const LenientOrder = message(OrderPlaced.type, { shape: t.object({ orderId: t.string(), quantity: t.anyJson() }) });
  sagaRegistry.add(
    saga('orders.Shipping', { state: t.object({}) })
      .initial(() => ({}))
      .start(
        LenientOrder,
        { key: 'orderId', value: (value) => (typeof value.quantity === 'string' ? value.orderId : undefined) },
        (_state, value) => sagaEvents.push(value.quantity),
      ),
  );
  const telemetry = new RecordingTelemetry();
  const sagaStage = new SagaStage({ store, registry: sagaRegistry, clock, maxAttempts: 1, telemetry });
  const { consumer } = consumerHarness({ clock, store, eventStore, registry, telemetry, sagaStage });
  try {
    await consumer.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id: 'head', key: 'same' }));
    await waitFor(() => state.acks.length === 1, 'the head letter');
    await eventStore.publish(
      event(OrderPlaced.type, { orderId: 'o-1', quantity: 'valid for saga' }, { id: 'second', key: 'same' }),
    );
    await waitFor(() => state.acks.length === 2, 'the sequenced letter');
    const letters = await lettersOf(store);
    assert.deepEqual(
      letters.map(({ reason }) => reason),
      ['HANDLER_FAILED', 'SEQUENCED'],
    );
    assert.equal(letters[1].blockedBy, letters[0].id);
    assert.equal(letters[1].attempts, 0);
    assert.deepEqual(ordinary, [1]);
    assert.deepEqual(sagaEvents, ['valid for saga']);
    assert.equal(await store.sagas.markers.exists('saga:orders.Shipping:second'), true);
  } finally {
    await consumer.stop();
  }
});

consumerTest(
  'a saga-only app joins default, accepts its event version and refuses App operations in the saga scope',
  async () => {
    const state = { acks: [] };
    const { app, store, eventStore } = newApp({ eventStore: watchingEventStore(new MemoryEventStore(), state) });
    let ran = 0;
    app.saga(
      shippingSaga(async (_state, value) => {
        await Promise.resolve();
        const refusal = (path, contextMethod) => (error) =>
          error instanceof SagaError &&
          error.message ===
            `app.${path} cannot be used in a saga handler; use SagaContext.${contextMethod} to record an effect`;
        assert.throws(() => app.commands.send(value, OrderShipped), refusal('commands.send', 'send'));
        assert.throws(() => app.queries.send(value, OrderShipped), refusal('queries.send', 'send'));
        assert.throws(() => app.queries.stream(value, OrderShipped), refusal('queries.stream', 'send'));
        assert.throws(
          () => app.queries.scatterGatherStream(value, OrderShipped),
          refusal('queries.scatterGatherStream', 'send'),
        );
        await assert.rejects(app.events.publish(value), refusal('events.publish', 'publish'));
        await assert.rejects(app.queries.scatterGather(value, OrderShipped), refusal('queries.scatterGather', 'send'));
        await assert.rejects(
          app.queries.subscribe(value, OrderShipped, OrderShipped),
          refusal('queries.subscribe', 'send'),
        );
        ran += 1;
      }),
    );
    try {
      await app.start();
      await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id: 'wrong', version: 2 }));
      await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id: 'right' }));
      await waitFor(() => state.acks.length === 2, 'the saga-only subscription to acknowledge both versions');
      assert.equal(ran, 1);
      assert.equal(await store.sagas.markers.exists('saga:orders.Shipping:wrong'), false);
      assert.equal(await store.sagas.markers.exists('saga:orders.Shipping:right'), true);
      assert.equal(await store.processed.exists('processor:default:right'), false);
    } finally {
      await app.shutdown();
    }
  },
);

consumerTest(
  'a registered saga requires both add-ons; disabling it still validates and reserves its name',
  async () => {
    const settings = { serviceName: 'orders-service', hubEnabled: false };
    const def = shippingSaga(() => assert.fail('disabled saga ran'));
    for (const [options, missing] of [
      [{ eventStore: new MemoryEventStore() }, /message store/],
      [{ store: new MemoryStore() }, /event store/],
    ]) {
      const app = new App(settings, options);
      app.saga(def);
      await assert.rejects(app.start(), { name: 'ConfigurationError', message: missing });
    }
    const disabled = settingsFromEnv({ SNODRA_SERVICE_NAME: 'orders-service', SNODRA_SAGAS_ENABLED: 'false' });
    const app = new App({ ...disabled, ...settings });
    assert.throws(() => app.saga(saga('orders.Bad', { state: t.object({}) }).initial(() => ({}))), SagaError);
    assert.throws(
      () =>
        app.saga(
          saga('orders.Bad', { state: t.object({ count: t.integer() }) })
            .initial(() => ({ count: null }))
            .start(OrderPlaced, { association: 'orderId' }, () => {}),
        ),
      /round-trip/,
    );
    app.saga(def);
    assert.throws(() => app.saga(def), SagaError);
    await app.start();
    try {
      assert.deepEqual(app.contracts().events, []);
    } finally {
      await app.shutdown();
    }
    const state = { acks: [] };
    const running = newApp({
      settings: { sagasEnabled: disabled.sagasEnabled },
      eventStore: watchingEventStore(new MemoryEventStore(), state),
    });
    running.app.saga(def);
    running.app.eventHandler(OrderPlaced, () => {});
    try {
      await running.app.start();
      await running.eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id: 'disabled' }));
      await waitFor(() => state.acks.length === 1, 'the ordinary handler to acknowledge');
      assert.equal(await running.store.sagas.markers.exists('saga:orders.Shipping:disabled'), false);
      assert.deepEqual(await running.store.sagas.failures.list(), []);
    } finally {
      await running.app.shutdown();
    }
  },
);

consumerTest(
  'stage 2 commits despite stage-1 failure and sequencing, and a dead-letter retry runs stage 1 only',
  async () => {
    const clock = fakeClock(0);
    const hub = scriptedHub();
    const store = new MemoryStore();
    const state = { acks: [] };
    const eventStore = watchingEventStore(new MemoryEventStore({ segments: 1 }), state);
    const telemetry = new RecordingTelemetry();
    const app = new App(
      { serviceName: 'orders-service', hubAddress: 'static://hub:7000', outboxEnabled: false, consumerMaxAttempts: 2 },
      { store, eventStore, clock, telemetry, dial: () => hub.client },
    );
    const order = [];
    let failing = true;
    app.eventHandler(OrderPlaced, (value) => {
      order.push(`ordinary-${value.quantity}`);
      if (failing) throw new Error('ordinary failed');
    });
    app.saga(
      shippingSaga((_state, value) => {
        order.push(`saga-${value.quantity}`);
      }),
    );
    try {
      await app.start();
      await app.ready();
      await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id: 'first', key: 'same' }));
      await waitFor(() => store.sagas.markers.exists('saga:orders.Shipping:first'), 'stage 2 before stage-1 retry');
      assert.deepEqual(order, ['ordinary-1', 'saga-1']);
      assert.deepEqual(telemetry.consumed, []);
      clock.advance(1000);
      await waitFor(() => state.acks.length === 1, 'stage 1 to exhaust its attempts');
      const [head] = await lettersOf(store);
      assert.equal(head.reason, 'HANDLER_FAILED');
      assert.equal(head.attempts, 2);
      // The durable marker must be present before the acknowledgment of the sequenced record.
      await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 2 }, { id: 'second', key: 'same' }));
      await waitFor(() => state.acks.length === 2, 'the sequenced letter');
      const letters = await lettersOf(store);
      const sequenced = letters.find((letter) => letter.reason === 'SEQUENCED');
      assert.equal(sequenced.eventId, 'second');
      assert.equal(await store.sagas.markers.exists('saga:orders.Shipping:second'), true);
      assert.deepEqual(order, ['ordinary-1', 'saga-1', 'ordinary-1', 'saga-2']);
      // Seed a letter whose saga marker is absent: a stray stage-2 call on retry would be visible.
      await store.deadLetters.park({
        ...head,
        id: 'default:snodra.events:0:8',
        position: '8',
        key: 'other',
        eventId: 'letter-only',
        headers: { ...head.headers, id: 'letter-only' },
      });
      failing = false;
      hub.send(
        ServerMessage.create({
          message: {
            $case: 'control',
            control: ControlRequest.create({
              controlId: 'retry',
              processor: 'default',
              action: { $case: 'deadLetterRetry', deadLetterRetry: { letterId: 'default:snodra.events:0:8' } },
            }),
          },
        }),
      );
      await waitFor(async () => (await lettersOf(store)).length === 2, 'the dead letter to be retried and deleted');
      assert.equal(await store.sagas.markers.exists('saga:orders.Shipping:letter-only'), false);
      assert.deepEqual(order, ['ordinary-1', 'saga-1', 'ordinary-1', 'saga-2', 'ordinary-1']);
      assert.deepEqual(
        telemetry.consumed.map(({ outcome }) => outcome),
        ['parked', 'parked'],
      );
    } finally {
      const stopping = app.shutdown();
      await hub.halfClosed;
      hub.end();
      await stopping;
    }
  },
);

consumerTest('a replay does not run stage 2, including a replay sequenced behind a live dead letter', async () => {
  const state = { acks: [] };
  const { app, store, eventStore } = newApp({
    eventStore: watchingEventStore(new MemoryEventStore({ segments: 1 }), state),
    settings: { consumerMaxAttempts: 1 },
  });
  const ordinary = [];
  const sagas = [];
  app.eventHandler(OrderPlaced, (value) => {
    ordinary.push(value.quantity);
    if (value.quantity === 1) throw new Error('make a head letter');
  });
  app.saga(
    shippingSaga((_state, value) => {
      sagas.push(value.quantity);
    }),
  );
  await store.control.setReplay('default', [{ source: 'snodra.events', segment: '0', start: '0', until: '3' }], 0);
  try {
    await app.start();
    for (const quantity of [1, 2, 3]) {
      await eventStore.publish(
        event(
          OrderPlaced.type,
          { orderId: 'o-1', quantity },
          { id: `e-${quantity}`, key: quantity === 3 ? 'other' : 'same' },
        ),
      );
    }
    await waitFor(() => state.acks.length === 3, 'all replayed records');
    assert.deepEqual(ordinary, [1, 3]);
    assert.deepEqual(sagas, []);
    assert.deepEqual(
      (await lettersOf(store)).map(({ reason, replay }) => [reason, replay]),
      [
        ['HANDLER_FAILED', true],
        ['SEQUENCED', true],
      ],
    );
    assert.equal(await store.sagas.markers.exists('saga:orders.Shipping:e-3'), false);
  } finally {
    await app.shutdown();
  }
});

consumerTest(
  'an exhausted saga-only infrastructure failure is counted once and skipped without dead-lettering',
  async () => {
    const store = new MemoryStore();
    let parkingAttempts = 0;
    store.sagas.failures.save = () => {
      parkingAttempts += 1;
      throw new Error('parking unavailable');
    };
    const state = { acks: [] };
    const telemetry = new RecordingTelemetry();
    const { app, clock, eventStore } = newApp({
      store,
      telemetry,
      settings: { consumerMaxAttempts: 2, sagasMaxAttempts: 1 },
      eventStore: watchingEventStore(new MemoryEventStore({ segments: 1 }), state),
    });
    let ordinary = 0;
    app.eventHandler(OrderPlaced, () => {
      ordinary += 1;
    });
    app.saga(
      shippingSaga((_state, value) => {
        if (value.quantity === 1) throw new Error('saga failed');
      }),
    );
    try {
      await app.start();
      await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id: 'first' }));
      await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-2', quantity: 2 }, { id: 'next' }));
      await waitFor(() => parkingAttempts === 1, 'the first failed park');
      assert.deepEqual(state.acks, []);
      clock.advance(1000);
      await waitFor(() => state.acks.length === 2, 'the failed record to be skipped and the next record to be handled');
      assert.equal(parkingAttempts, 2);
      assert.equal(ordinary, 2, 'stage 1 was deduplicated on the retry');
      assert.deepEqual(await lettersOf(store), []);
      assert.deepEqual(
        telemetry.consumed.map(({ outcome }) => outcome),
        ['failed', 'handled'],
      );
      assert.equal(await store.sagas.markers.exists('saga:orders.Shipping:first'), false);
      assert.equal(await store.sagas.markers.exists('saga:orders.Shipping:next'), true);
    } finally {
      await app.shutdown();
    }
  },
);

/** An event as the event store delivers it: the seven headers, an id and a JSON object payload. */
function event(type, payload, options = {}) {
  const id = options.id ?? randomUUID();
  const body = options.raw ?? JSON.stringify(payload);
  const headers = {
    [EVENT_HEADERS.type]: type,
    [EVENT_HEADERS.id]: id,
    [EVENT_HEADERS.correlationId]: `correlation-${id}`,
    [EVENT_HEADERS.timestamp]: '2026-12-07T10:00:00.000Z',
    [EVENT_HEADERS.source]: 'orders-service',
    [EVENT_HEADERS.userId]: 'user-1',
    [EVENT_HEADERS.schemaVersion]: String(options.version ?? 1),
    ...(options.headers ?? {}),
  };
  for (const [name, value] of Object.entries(headers)) {
    if (value === undefined) {
      delete headers[name];
    }
  }
  return {
    source: 'snodra.events',
    id,
    type,
    key: options.key,
    headers,
    payload: encoder.encode(body),
  };
}

function newApp({ clock = fakeClock(0), settings = {}, telemetry, store, eventStore } = {}) {
  const memory = store ?? new MemoryStore({ clock: () => clock.now() });
  const events = eventStore ?? new MemoryEventStore();
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubEnabled: false,
      outboxEnabled: false,
      ...settings,
    },
    {
      clock,
      store: memory,
      eventStore: events,
      ...(telemetry === undefined ? {} : { telemetry }),
    },
  );
  return { app, store: memory, eventStore: events, clock };
}

/** The dead letters of `store` for the default processor, ordered by park time. */
async function lettersOf(store, processor = 'default') {
  return store.deadLetters.list(processor);
}

async function flush() {
  for (let index = 0; index < 6; index += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

/** Waits for `done` over the microtask queue, failing after `ms` real time. */
async function waitFor(done, what, ms = 3000) {
  const deadline = Date.now() + ms;
  while (!(await done())) {
    if (Date.now() > deadline) {
      assert.fail(`timed out waiting for ${what}`);
    }
    await flush();
  }
}

/** A message store that records the order of its transactions and the markers it records. */
class OrderedStore extends MemoryStore {
  constructor(options = {}, order = []) {
    super(options);
    this.order = order;
    this.markers = [];
    const inner = this.processed;
    this.processed = {
      record: async (marker, tx) => {
        this.order.push('record');
        this.markers.push(marker);
        return inner.record(marker, tx);
      },
      exists: (id) => inner.exists(id),
      deleteMarkers: (processor, ranges) => inner.deleteMarkers(processor, ranges),
      purge: (beforeMs) => inner.purge(beforeMs),
    };
  }

  async transaction(body) {
    this.order.push('begin');
    const result = await super.transaction(body);
    this.order.push('commit');
    return result;
  }
}

/** An event store that records every ack in `state.acks` and hands every subscribe to `inner`. */
function watchingEventStore(inner, state) {
  return {
    name: inner.name,
    capabilities: inner.capabilities,
    supports: (capability) => inner.supports(capability),
    publish: (event) => inner.publish(event),
    admin: (spec) => inner.admin(spec),
    compare: (a, b) => inner.compare(a, b),
    async subscribe(spec) {
      const subscription = await inner.subscribe(spec);
      state.subscription = subscription;
      return {
        next: () => subscription.next(),
        ack: async (segment, position) => {
          state.acks.push({ segment, position });
          state.order?.push('ack');
          return subscription.ack(segment, position);
        },
        redeliver: (segment, position) => subscription.redeliver(segment, position),
        pause: () => subscription.pause(),
        resume: () => subscription.resume(),
        segments: () => subscription.segments(),
        takeError: () => subscription.takeError(),
        close: () => subscription.close(),
      };
    },
  };
}

consumerTest('a delivery runs the handlers and records the marker, and the ack waits for the commit', async () => {
  const clock = fakeClock(0);
  const state = { acks: [], order: [] };
  const store = new OrderedStore({ clock: () => clock.now() }, state.order);
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const { app } = newApp({ clock, store, eventStore });
  let seen;
  app.eventHandler(OrderPlaced, (payload, context) => {
    seen = { payload, context };
  });
  try {
    await app.start();
    const id = randomUUID();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 2 }, { id, key: 'o-1' }));
    await waitFor(() => state.order.includes('ack'), 'the record to be acknowledged');

    // One interleaved log: the ack comes after the marker's transaction committed, never before.
    assert.deepEqual(state.order, ['begin', 'record', 'commit', 'ack']);
    assert.deepEqual(seen.payload, { orderId: 'o-1', quantity: 2 });
    assert.equal(seen.context.caller, undefined);
    assert.equal(seen.context.correlationId, `correlation-${id}`);
    assert.equal(seen.context.headers['snodra-schema-version'], '1');
    assert.ok(seen.context.signal instanceof AbortSignal);
    const [marker] = store.markers;
    assert.equal(marker.id, `processor:default:${id}`);
    assert.equal(marker.type, 'orders.OrderPlaced');
    assert.equal(marker.processor, 'default');
    assert.equal(marker.source, 'snodra.events');
    assert.equal(marker.position, '0');
    assert.equal(typeof marker.segment, 'string');
    assert.equal(marker.processedAtMs, 0);
    assert.equal(await store.processed.exists(`processor:default:${id}`), true);
  } finally {
    await app.shutdown();
  }
});

consumerTest('an existing marker skips the handlers, counts a duplicate and still acknowledges', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const telemetry = new RecordingTelemetry();
  const state = { acks: [] };
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const { app } = newApp({ clock, store, telemetry, eventStore });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
  });
  try {
    await app.start();
    const id = randomUUID();
    await store.processed.record({
      id: `processor:default:${id}`,
      type: 'orders.OrderPlaced',
      processedAtMs: 0,
      processor: 'default',
    });
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id }));
    await waitFor(() => telemetry.consumed.length === 1, 'the duplicate to be counted');

    assert.equal(calls, 0);
    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'orders.OrderPlaced', outcome: 'duplicate' }]);
    assert.equal(telemetry.handled.length, 1);
    assert.equal(telemetry.handled[0].processor, 'default');
    assert.equal(state.acks.length, 1);
  } finally {
    await app.shutdown();
  }
});

consumerTest('a type no handler handles is acknowledged, counted skipped and runs nothing', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const state = { acks: [] };
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const { app } = newApp({ clock, telemetry, eventStore });
  app.eventHandler(OrderShipped, () => {});
  try {
    await app.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }));
    await waitFor(() => telemetry.consumed.length === 1, 'the record to be counted');
    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'other', outcome: 'skipped' }]);
    assert.equal(telemetry.handled.length, 0);
    assert.equal(state.acks.length, 1);
  } finally {
    await app.shutdown();
  }
});

consumerTest('another version of a type is skipped and acknowledged, a malformed one is parked INVALID', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const state = { acks: [] };
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const { app, store } = newApp({ clock, telemetry, eventStore });
  app.eventHandler(OrderPlaced, () => {});
  try {
    await app.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { version: 2 }));
    await waitFor(() => telemetry.consumed.length === 1, 'the other version to be skipped');
    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'orders.OrderPlaced', outcome: 'skipped' }]);

    await eventStore.publish(
      event(OrderPlaced.type, { orderId: 'o-2', quantity: 1 }, { headers: { 'snodra-schema-version': 'x' } }),
    );
    await waitFor(() => telemetry.consumed.length === 2, 'the malformed version to be parked');
    assert.deepEqual(telemetry.consumed[1], {
      processor: 'default',
      type: 'orders.OrderPlaced',
      outcome: 'parked',
    });
    assert.equal(telemetry.handled.length, 0);
    assert.equal(state.acks.length, 2);
    const letters = await store.deadLetters.list('default');
    assert.equal(letters.length, 1);
    assert.equal(letters[0].reason, 'INVALID');
    assert.equal(letters[0].attempts, 0);
    assert.equal(letters[0].error.type, 'InvalidMessage');
  } finally {
    await app.shutdown();
  }
});

consumerTest('an absent version reads as 1 and is handled', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const { app, eventStore } = newApp({ clock, telemetry });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
  });
  try {
    await app.start();
    await eventStore.publish(
      event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { headers: { 'snodra-schema-version': undefined } }),
    );
    await waitFor(() => calls === 1, 'the record to be handled');
    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'orders.OrderPlaced', outcome: 'handled' }]);
  } finally {
    await app.shutdown();
  }
});

consumerTest('a payload that does not decode, and one above 2^53, are parked without a retry', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const store = new MemoryStore({ clock: () => clock.now() });
  const state = { acks: [] };
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const { app } = newApp({ clock, store, telemetry, eventStore });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
  });
  try {
    await app.start();
    const first = randomUUID();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 5, quantity: 1 }, { id: first, key: 'o-1' }));
    await waitFor(() => telemetry.consumed.length === 1, 'the undecodable payload to be parked');

    const second = randomUUID();
    await eventStore.publish(
      event(OrderPlaced.type, null, {
        id: second,
        key: 'o-2',
        raw: '{"orderId":"o-2","quantity":9007199254740993}',
      }),
    );
    await waitFor(() => telemetry.consumed.length === 2, 'the unsafe integer to be parked');

    assert.equal(calls, 0);
    // Each record is timed once, as every released consumer times the decode inside its stage-1 attempt,
    // even though neither is retried: a payload no handler can read never redelivers.
    assert.deepEqual(
      telemetry.handled.map((record) => [record.processor, record.type, typeof record.seconds]),
      [
        ['default', 'orders.OrderPlaced', 'number'],
        ['default', 'orders.OrderPlaced', 'number'],
      ],
    );
    // A payload its handler's message cannot hold is HANDLER_FAILED with one attempt, as every
    // released consumer parks its InvalidMessageException.
    assert.deepEqual(
      telemetry.consumed.map((record) => record.outcome),
      ['parked', 'parked'],
    );
    assert.equal(await store.processed.exists(`processor:default:${first}`), false);
    assert.equal(await store.processed.exists(`processor:default:${second}`), false);
    const letters = await store.deadLetters.list('default');
    // One attempt, as every released consumer parks its InvalidMessage after the first try.
    assert.deepEqual(
      letters.map((letter) => [letter.reason, letter.attempts]),
      [
        ['HANDLER_FAILED', 1],
        ['HANDLER_FAILED', 1],
      ],
    );
    // Both were acknowledged: a payload no handler can read never redelivers.
    assert.equal(state.acks.length, 2);
  } finally {
    await app.shutdown();
  }
});

consumerTest('a failing handler is retried once a second, not sooner, and then parked as a dead letter', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const { app, eventStore, store } = newApp({ clock, telemetry, settings: { consumerMaxAttempts: 3 } });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
    throw new Error('the handler failed');
  });
  try {
    await app.start();
    const id = randomUUID();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id, key: 'o-1' }));
    await waitFor(() => calls === 1, 'the first attempt');

    // The wait is a fixed second, as every released consumer waits: 999 ms is not enough.
    clock.advance(999);
    await flush();
    assert.equal(calls, 1);
    clock.advance(1);
    await waitFor(() => calls === 2, 'the second attempt');

    clock.advance(999);
    await flush();
    assert.equal(calls, 2);
    clock.advance(1);
    await waitFor(() => telemetry.consumed.length === 1, 'the record to be given up');

    assert.equal(calls, 3);
    // The record was handed to the dead letters: one letter, at the attempts cap, never redelivered.
    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'orders.OrderPlaced', outcome: 'parked' }]);
    assert.equal(telemetry.handled.length, 3);
    const letters = await store.deadLetters.list('default');
    assert.equal(letters.length, 1);
    assert.equal(letters[0].reason, 'HANDLER_FAILED');
    assert.equal(letters[0].attempts, 3);
    assert.equal(letters[0].key, 'o-1');
    assert.equal(letters[0].eventId, id);
    assert.equal(letters[0].expireAtMs, clock.now() + 2_592_000_000);
    assert.equal(letters[0].replay, false);
  } finally {
    await app.shutdown();
  }
});

consumerTest('a handler that publishes joins the same transaction, so a rollback leaves no event', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const { app, eventStore } = newApp({ clock, store, settings: { consumerMaxAttempts: 2 } });
  let calls = 0;
  app.eventHandler(OrderPlaced, async (payload) => {
    calls += 1;
    await app.events.publish(OrderShipped({ orderId: payload.orderId }));
    throw new Error('the handler failed after publishing');
  });
  try {
    await app.start();
    const id = randomUUID();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id }));
    await waitFor(() => calls === 1, 'the first attempt');
    clock.advance(1000);
    await waitFor(() => calls === 2, 'the second attempt');
    await flush();

    assert.equal(await store.outbox.pending(), 0);
    assert.equal(await store.processed.exists(`processor:default:${id}`), false);
  } finally {
    await app.shutdown();
  }
});

consumerTest('a handler that publishes commits its event with the marker', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const { app, eventStore } = newApp({ clock, store });
  let handled = false;
  app.eventHandler(OrderPlaced, async (payload) => {
    await app.events.publish(OrderShipped({ orderId: payload.orderId }), { key: payload.orderId });
    handled = true;
  });
  try {
    await app.start();
    const id = randomUUID();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id }));
    await waitFor(() => handled, 'the handler to run');
    await flush();

    assert.equal(await store.outbox.pending(), 1);
    const [entry] = await store.outbox.claim('reader', 60_000, 10);
    assert.equal(entry.type, 'orders.OrderShipped');
    assert.equal(entry.key, 'o-1');
    assert.equal(entry.headers[EVENT_HEADERS.userId], 'user-1');
    assert.equal(entry.headers[EVENT_HEADERS.correlationId], `correlation-${id}`);
  } finally {
    await app.shutdown();
  }
});

/** An event store whose first `failures` subscriptions fail at `next`, then one delivers. */
function flakyEventStore(clock, failures) {
  const subscribes = [];
  const deliveries = [];
  let count = 0;
  return {
    name: 'flaky',
    capabilities: new Set(),
    subscribes,
    deliveries,
    supports: () => false,
    publish: async (value) => {
      deliveries.push(value);
    },
    admin: () => {
      throw new Error('no admin');
    },
    compare: () => 0,
    async subscribe() {
      count += 1;
      const index = count;
      subscribes.push(clock.now());
      return {
        next: () => (index <= failures ? Promise.reject(new Error('the subscription failed')) : new Promise(() => {})),
        ack: async () => {},
        redeliver: async () => {},
        pause: () => {},
        resume: () => {},
        segments: () => [],
        takeError: () => undefined,
        close: async () => {},
      };
    },
  };
}

consumerTest('a failing subscription is joined again after a doubling backoff', async () => {
  const clock = fakeClock(0);
  const eventStore = flakyEventStore(clock, 2);
  const { app } = newApp({ clock, eventStore });
  app.eventHandler(OrderPlaced, () => {});
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, options) => {
    warnings.push({ warning: String(warning), code: typeof options === 'object' ? options.code : undefined });
  };
  const announced = (ms) =>
    warnings.filter((entry) => entry.warning.includes(`subscribing again in ${durationFor(ms)}`)).length;
  try {
    await app.start();
    await waitFor(() => eventStore.subscribes.length === 1, 'the first subscription');
    // The warning names the wait it is about to take; the sleep is armed in the same tick.
    await waitFor(() => announced(1000) === 1, 'the first backoff');
    clock.advance(1000);
    await waitFor(() => eventStore.subscribes.length === 2, 'the second subscription');
    await waitFor(() => announced(2000) === 1, 'the doubled backoff');
    clock.advance(2000);
    await waitFor(() => eventStore.subscribes.length === 3, 'the third subscription');
    assert.deepEqual(eventStore.subscribes, [0, 1000, 3000]);
  } finally {
    process.emitWarning = original;
    await app.shutdown();
  }
});

consumerTest('a next() that never answers is abandoned on stop, and its timer does not survive', async () => {
  const clock = fakeClock(0);
  let nextCalls = 0;
  let closes = 0;
  const eventStore = {
    name: 'silent',
    capabilities: new Set(),
    supports: () => false,
    publish: async () => {},
    admin: () => {
      throw new Error('no admin');
    },
    compare: () => 0,
    async subscribe() {
      return {
        next: () => {
          nextCalls += 1;
          return new Promise(() => {});
        },
        ack: async () => {},
        redeliver: async () => {},
        pause: () => {},
        resume: () => {},
        segments: () => [],
        takeError: () => undefined,
        close: async () => {
          closes += 1;
        },
      };
    },
  };
  const { app } = newApp({ clock, eventStore });
  app.eventHandler(OrderPlaced, () => {});
  await app.start();
  await waitFor(() => nextCalls === 1, 'the first read');
  await app.shutdown();
  assert.ok(closes >= 1);
  assert.equal(nextCalls, 1);
  assert.equal(clock.pendingTimers(), 0);
});

consumerTest('a wait dropped mid-run carries the read, so the event still runs its handler', async () => {
  const clock = fakeClock(0);
  let nextCalls = 0;
  let closes = 0;
  const acks = [];
  let deliver;
  const eventStore = {
    name: 'gated',
    capabilities: new Set(),
    supports: () => false,
    publish: async () => {},
    admin: () => {
      throw new Error('no admin');
    },
    compare: () => 0,
    async subscribe() {
      return {
        next: () => {
          nextCalls += 1;
          return new Promise((resolve) => {
            deliver = resolve;
          });
        },
        ack: async (segment, position) => {
          acks.push({ segment, position });
        },
        redeliver: async () => {},
        pause: () => {},
        resume: () => {},
        segments: () => [],
        takeError: () => undefined,
        close: async () => {
          closes += 1;
        },
      };
    },
  };
  const { app } = newApp({ clock, eventStore });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
  });
  try {
    await app.start();
    await waitFor(() => nextCalls === 1, 'the first read');

    // The read slice ends before the store answers: the same promise is carried, not re-issued.
    clock.advance(1000);
    await flush();
    assert.equal(nextCalls, 1);

    const delivery = {
      kind: 'delivery',
      segment: '0',
      position: '0',
      key: undefined,
      headers: event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }).headers,
      payload: encoder.encode(JSON.stringify({ orderId: 'o-1', quantity: 1 })),
      timestampMs: 0,
    };
    deliver(delivery);
    await waitFor(() => calls === 1, 'the carried event to be handled');
    assert.deepEqual(acks, [{ segment: '0', position: '0' }]);
    await waitFor(() => nextCalls === 2, 'the second read');
  } finally {
    await app.shutdown();
  }
  // The only read abandoned is the one stop left behind: the second read was started after the
  // first event was handled, and stop abandoned it.
  assert.equal(nextCalls, 2);
  assert.ok(closes >= 1);
  assert.equal(clock.pendingTimers(), 0);
});

consumerTest('one event type reaches two processors and a failure in one leaves the other marker', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const telemetry = new RecordingTelemetry();
  const { app, eventStore } = newApp({
    clock,
    store,
    telemetry,
    settings: { consumerMaxAttempts: 2 },
  });
  let billingCalls = 0;
  app.eventHandler(OrderPlaced, () => {
    throw new Error('the default processor fails');
  });
  app.eventHandler(
    OrderPlaced,
    () => {
      billingCalls += 1;
    },
    { processingGroup: 'billing' },
  );
  try {
    await app.start();
    const id = randomUUID();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id }));
    await waitFor(() => billingCalls === 1, 'the billing handler');
    clock.advance(1000);
    await waitFor(
      () => telemetry.consumed.filter((record) => record.outcome === 'parked').length === 1,
      'the default processor to give up',
    );

    assert.equal(await store.processed.exists(`processor:billing:${id}`), true);
    assert.equal(await store.processed.exists(`processor:default:${id}`), false);
    assert.deepEqual(telemetry.consumed.map((record) => [record.processor, record.outcome]).sort(), [
      ['billing', 'handled'],
      ['default', 'parked'],
    ]);
    assert.equal(await (await store.deadLetters.list('default')).length, 1);
  } finally {
    await app.shutdown();
  }
});

consumerTest('eventConsumed is once per record and eventHandled times every stage-1 attempt', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const { app, eventStore } = newApp({ clock, telemetry });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
    if (calls === 1) {
      throw new Error('the first attempt fails');
    }
  });
  try {
    await app.start();
    const id = randomUUID();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id }));
    await waitFor(() => calls === 1, 'the first attempt');
    clock.advance(1000);
    await waitFor(() => telemetry.consumed.length === 1, 'the record to be handled');

    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'orders.OrderPlaced', outcome: 'handled' }]);
    assert.equal(telemetry.handled.length, 2);
    for (const record of telemetry.handled) {
      assert.equal(record.processor, 'default');
      assert.equal(record.type, 'orders.OrderPlaced');
      assert.equal(typeof record.seconds, 'number');
    }
  } finally {
    await app.shutdown();
  }
});

consumerTest('a handler that blocks the event loop warns once and the healthy stream stays', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 100 });
  const store = new MemoryStore({ clock: () => clock.now() });
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'static://hub:7000',
      outboxEnabled: false,
    },
    { dial: () => hub.client, clock, store, eventStore: new MemoryEventStore() },
  );
  const PlaceOrder = message('orders.PlaceOrder', { shape: t.object({ id: t.string() }) });
  const Receipt = message('orders.Receipt', { shape: t.object({ id: t.string() }) });
  let calls = 0;
  app.commandHandler(PlaceOrder, Receipt, (payload) => {
    calls += 1;
    // A synchronous handler that blocks the loop for more than one heartbeat interval.
    const until = Date.now() + 250;
    while (Date.now() < until) {
      // block
    }
    return { id: payload.id };
  });
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, options) => {
    warnings.push({ warning: String(warning), code: typeof options === 'object' ? options.code : undefined });
  };
  try {
    await app.start();
    await flush();
    assert.equal(hub.acks.length, 1);
    // Let the event-loop monitor take its first sample, so the block below is one it can see.
    await new Promise((resolve) => setTimeout(resolve, 30));
    hub.send(
      ServerMessage.create({
        message: {
          $case: 'request',
          request: Request.create({
            id: 'r-1',
            kind: RequestKind.COMMAND,
            type: 'orders.PlaceOrder',
            payload: encoder.encode(JSON.stringify({ id: 'o-1' })),
            headers: {},
          }),
        },
      }),
    );
    await flush();
    assert.equal(calls, 1);
    // One real tick of the monitor records the block before the watch reads its histogram.
    await new Promise((resolve) => setTimeout(resolve, 30));

    // The heartbeat ticks and the watch's check run; the echoes are read between them.
    for (let step = 0; step < 10; step += 1) {
      clock.advance(100);
      await flush();
    }
    const delayWarnings = warnings.filter((entry) => entry.code === 'SNODRA_EVENT_LOOP');
    assert.equal(delayWarnings.length, 1);
    assert.match(delayWarnings[0].warning, /the event loop was blocked for \d+ms/);
    assert.match(delayWarnings[0].warning, /100ms heartbeat interval/);

    // The healthy stream is not judged silent, and a second block does not warn again.
    assert.deepEqual(app.hubIds(), ['hub-1']);
    assert.equal(hub.acks.length, 1);
    hub.send(
      ServerMessage.create({
        message: {
          $case: 'request',
          request: Request.create({
            id: 'r-2',
            kind: RequestKind.COMMAND,
            type: 'orders.PlaceOrder',
            payload: encoder.encode(JSON.stringify({ id: 'o-2' })),
            headers: {},
          }),
        },
      }),
    );
    await flush();
    for (let step = 0; step < 10; step += 1) {
      clock.advance(100);
      await flush();
    }
    assert.equal(warnings.filter((entry) => entry.code === 'SNODRA_EVENT_LOOP').length, 1);
    assert.deepEqual(app.hubIds(), ['hub-1']);
  } finally {
    process.emitWarning = original;
    const stopping = app.shutdown();
    await hub.halfClosed;
    hub.end();
    await stopping;
  }
});

consumerTest('a subscription that delivered a record starts its re-subscribe wait over', async () => {
  const clock = fakeClock(0);
  const subscribes = [];
  let count = 0;
  const delivery = {
    kind: 'delivery',
    segment: '0',
    position: '0',
    key: undefined,
    headers: event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }).headers,
    payload: encoder.encode(JSON.stringify({ orderId: 'o-1', quantity: 1 })),
    timestampMs: 0,
  };
  const eventStore = {
    name: 'flaky-delivering',
    capabilities: new Set(),
    supports: () => false,
    publish: async () => {},
    admin: () => {
      throw new Error('no admin');
    },
    compare: () => 0,
    async subscribe() {
      count += 1;
      const index = count;
      subscribes.push(clock.now());
      let step = 0;
      return {
        next: () => {
          if (index === 1) {
            return Promise.reject(new Error('the subscription failed'));
          }
          if (index === 2) {
            step += 1;
            return step === 1
              ? Promise.resolve(delivery)
              : Promise.reject(new Error('the subscription failed after a record'));
          }
          return new Promise(() => {});
        },
        ack: async () => {},
        redeliver: async () => {},
        pause: () => {},
        resume: () => {},
        segments: () => [],
        takeError: () => undefined,
        close: async () => {},
      };
    },
  };
  const { app } = newApp({ clock, eventStore });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
  });
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, options) => {
    warnings.push({ warning: String(warning), code: typeof options === 'object' ? options.code : undefined });
  };
  const announced = (ms) =>
    warnings.filter((entry) => entry.warning.includes(`subscribing again in ${durationFor(ms)}`)).length;
  try {
    await app.start();
    await waitFor(() => subscribes.length === 1, 'the first subscription');
    await waitFor(() => announced(1000) === 1, 'the first backoff');
    clock.advance(1000);
    await waitFor(() => calls === 1, 'the delivered record');
    await waitFor(() => announced(1000) === 2, 'the reset backoff');
    clock.advance(1000);
    await waitFor(() => subscribes.length === 3, 'the third subscription');
    // The second subscription delivered a record, so the wait went back to 1 s, not 2 s.
    assert.deepEqual(subscribes, [0, 1000, 2000]);
  } finally {
    process.emitWarning = original;
    await app.shutdown();
  }
});

consumerTest('a record without a type header is parked INVALID and never blocks its key', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const state = { acks: [] };
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const { app, store } = newApp({ clock, telemetry, eventStore });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
  });
  try {
    await app.start();
    await eventStore.publish(
      event(
        OrderPlaced.type,
        { orderId: 'o-1', quantity: 1 },
        { headers: { [EVENT_HEADERS.type]: undefined }, key: 'o-1' },
      ),
    );
    await waitFor(() => telemetry.consumed.length === 1, 'the typeless record to be parked');

    assert.equal(calls, 0);
    assert.equal(telemetry.handled.length, 0);
    // No type is the other label: the type label holds only the types the processor handles.
    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'other', outcome: 'parked' }]);
    assert.equal(state.acks.length, 1);
    const letters = await store.deadLetters.list('default');
    assert.equal(letters.length, 1);
    assert.equal(letters[0].reason, 'INVALID');
    assert.equal(letters[0].eventType, undefined);
    // An INVALID letter never blocks its key: a later record of it runs its handlers.
    assert.equal(await store.deadLetters.head('default', 'o-1'), undefined);
  } finally {
    await app.shutdown();
  }
});

consumerTest('the subscription is <prefix>.<processor> on the events source', async () => {
  const clock = fakeClock(0);
  const specs = [];
  const eventStore = {
    name: 'capture',
    capabilities: new Set(),
    supports: () => false,
    publish: async () => {},
    admin: () => {
      throw new Error('no admin');
    },
    compare: () => 0,
    async subscribe(spec) {
      specs.push({ ...spec });
      return {
        next: () => new Promise(() => {}),
        ack: async () => {},
        redeliver: async () => {},
        pause: () => {},
        resume: () => {},
        segments: () => [],
        takeError: () => undefined,
        close: async () => {},
      };
    },
  };

  const prefixed = newApp({ clock, eventStore, settings: { subscriptionPrefix: 'orders' } });
  prefixed.app.eventHandler(OrderPlaced, () => {});
  prefixed.app.eventHandler(OrderPlaced, () => {}, { processingGroup: 'billing' });
  try {
    await prefixed.app.start();
    await waitFor(() => specs.length === 2, 'both processors to subscribe');
    assert.deepEqual(specs.map((spec) => spec.name).sort(), ['orders.billing', 'orders.default']);
    for (const spec of specs) {
      assert.equal(spec.source, 'snodra.events');
    }
  } finally {
    await prefixed.app.shutdown();
  }

  specs.length = 0;
  const unprefixed = newApp({ clock, eventStore });
  unprefixed.app.eventHandler(OrderPlaced, () => {});
  try {
    await unprefixed.app.start();
    await waitFor(() => specs.length === 1, 'the default processor to subscribe');
    // Without SNODRA_EVENTS_SUBSCRIPTION_PREFIX the prefix is the service name.
    assert.equal(specs[0].name, 'orders-service.default');
    assert.equal(specs[0].source, 'snodra.events');
  } finally {
    await unprefixed.app.shutdown();
  }
});

consumerTest('the skipped-version table stops at 1024 and reports it once', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const { app, eventStore } = newApp({ clock, telemetry });
  app.eventHandler(OrderPlaced, () => {});
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, options) => {
    warnings.push({ warning: String(warning), code: typeof options === 'object' ? options.code : undefined });
  };
  try {
    await app.start();
    for (let version = 2; version <= 1026; version += 1) {
      await eventStore.publish(event(OrderPlaced.type, { orderId: `o-${version}`, quantity: 1 }, { version }));
    }
    await waitFor(() => telemetry.consumed.length === 1025, 'every skipped record', 10_000);

    const skips = warnings.filter((entry) => /skips the records of orders\.OrderPlaced/.test(entry.warning));
    const full = warnings.filter((entry) => /too many distinct skipped event versions/.test(entry.warning));
    assert.equal(skips.length, 1024);
    assert.equal(full.length, 1);
    assert.equal(
      telemetry.consumed.every((record) => record.outcome === 'skipped'),
      true,
    );
  } finally {
    process.emitWarning = original;
    await app.shutdown();
  }
});

consumerTest('a store that resolves no subscription is reported, not an unhandled rejection', async () => {
  const clock = fakeClock(0);
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, options) => {
    warnings.push({ warning: String(warning), code: typeof options === 'object' ? options.code : undefined });
  };
  const eventStore = {
    name: 'broken',
    capabilities: new Set(),
    supports: () => false,
    publish: async () => {},
    admin: () => {
      throw new Error('no admin');
    },
    compare: () => 0,
    async subscribe() {
      return undefined;
    },
  };
  const { app } = newApp({ clock, eventStore });
  app.eventHandler(OrderPlaced, () => {});
  try {
    await app.start();
    await waitFor(
      () => warnings.some((entry) => /was handed no subscription to close/.test(entry.warning)),
      'the missing subscription to be reported',
    );
  } finally {
    process.emitWarning = original;
    await app.shutdown();
  }
  assert.equal(clock.pendingTimers(), 0);
});

// ---- The dead letters (level 3) ----

consumerTest(
  'a second record of a key with a live letter is parked SEQUENCED behind it, never its handlers',
  async () => {
    const clock = fakeClock(0);
    const telemetry = new RecordingTelemetry();
    const { app, eventStore, store } = newApp({ clock, telemetry, settings: { consumerMaxAttempts: 2 } });
    let calls = 0;
    app.eventHandler(OrderPlaced, () => {
      calls += 1;
      throw new Error('the handler failed');
    });
    try {
      await app.start();
      const first = randomUUID();
      const second = randomUUID();
      await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id: first, key: 'k-1' }));
      await waitFor(() => calls === 1, 'the first attempt');
      clock.advance(1000);
      await waitFor(() => calls === 2, 'the first record to be given up');
      await waitFor(async () => (await lettersOf(store)).length === 1, 'the first record to be parked');

      // The same key, a record behind the live letter: parked SEQUENCED, its handlers never run.
      await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-2', quantity: 1 }, { id: second, key: 'k-1' }));
      await waitFor(async () => (await lettersOf(store)).length === 2, 'the second record to be parked');
      assert.equal(calls, 2);
      const letters = await lettersOf(store);
      const sequenced = letters.find((letter) => letter.eventId === second);
      assert.ok(sequenced, 'the second record is parked');
      assert.equal(sequenced.reason, 'SEQUENCED');
      assert.equal(sequenced.attempts, 0);
      assert.equal(sequenced.error.type, 'Sequenced');
      const head = letters.find((letter) => letter.eventId === first);
      assert.equal(sequenced.blockedBy, head.id);
      assert.deepEqual(
        telemetry.consumed.map((record) => record.outcome),
        ['parked', 'parked'],
      );
      // The key's head is the failed record, not the sequenced one behind it.
      assert.equal(await store.deadLetters.head('default', 'k-1'), head.id);
    } finally {
      await app.shutdown();
    }
  },
);

consumerTest('a redelivery of a record whose own letter is parked is acknowledged as a duplicate', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const state = { acks: [] };
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const { app, store } = newApp({ clock, telemetry, eventStore, settings: { consumerMaxAttempts: 1 } });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
    throw new Error('the handler failed');
  });
  try {
    await app.start();
    const id = randomUUID();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id, key: 'k-1' }));
    await waitFor(async () => (await lettersOf(store)).length === 1, 'the record to be parked');
    const before = calls;

    // The record comes again (a redeliver): its own letter is the head of its key, so the
    // delivery is a duplicate — acknowledged, no second letter, the handlers never run.
    const [letter] = await lettersOf(store);
    await state.subscription.redeliver(letter.segment, letter.position);
    await waitFor(() => telemetry.consumed.length === 2, 'the redelivery to be counted');
    assert.equal(calls, before);
    assert.deepEqual(
      telemetry.consumed.map((record) => record.outcome),
      ['parked', 'duplicate'],
    );
    assert.equal((await lettersOf(store)).length, 1);
  } finally {
    await app.shutdown();
  }
});

consumerTest('a letter parked inside a handler transaction that rolls back stays parked', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const telemetry = new RecordingTelemetry();
  const { app, eventStore } = newApp({ clock, store, telemetry, settings: { consumerMaxAttempts: 1 } });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
    throw new Error('the handler failed');
  });
  try {
    await app.start();
    const id = randomUUID();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id, key: 'k-1' }));
    await waitFor(async () => (await store.deadLetters.list('default')).length === 1, 'the letter to be parked');
    // The letters are written outside the handler's transaction: a rollback of the handler's own
    // write cannot take the letter back.
    assert.equal(calls, 1);
    assert.equal(await store.processed.exists(`processor:default:${id}`), false);
    assert.equal((await store.deadLetters.list('default')).length, 1);
  } finally {
    await app.shutdown();
  }
});

consumerTest('mode log keeps level 2: a record that exhausts its attempts is logged and skipped', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const { app, eventStore, store } = newApp({
    clock,
    telemetry,
    settings: { consumerMaxAttempts: 2, deadLetterMode: 'log' },
  });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
    throw new Error('the handler failed');
  });
  try {
    await app.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { key: 'k-1' }));
    await waitFor(() => calls === 1, 'the first attempt');
    clock.advance(1000);
    await waitFor(() => calls === 2, 'both attempts');
    await waitFor(() => telemetry.consumed.length === 1, 'the record to be given up');
    await flush();

    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'orders.OrderPlaced', outcome: 'failed' }]);
    assert.equal((await store.deadLetters.list('default')).length, 0);

    // The malformed records follow the mode too: logged and skipped, nothing parked.
    await eventStore.publish(
      event(OrderPlaced.type, { orderId: 'o-2', quantity: 1 }, { headers: { [EVENT_HEADERS.type]: undefined } }),
    );
    await waitFor(() => telemetry.consumed.length === 2, 'the typeless record to be skipped');
    assert.deepEqual(telemetry.consumed[1], { processor: 'default', type: 'other', outcome: 'failed' });
    assert.equal((await store.deadLetters.list('default')).length, 0);
  } finally {
    await app.shutdown();
  }
});

/** An event store that records every publish and declares what its capabilities say. */
function recordingEventStore(capabilities = new Set(), inner = new MemoryEventStore()) {
  const published = [];
  return {
    published,
    name: 'dlt-capable',
    capabilities,
    supports: (capability) => capabilities.has(capability),
    publish: async (value) => {
      published.push(value);
      return inner.publish(value);
    },
    admin: (spec) => inner.admin(spec),
    compare: (a, b) => inner.compare(a, b),
    subscribe: (spec) => inner.subscribe(spec),
  };
}

consumerTest('mode event-store publishes to the dead-letter source with the six snodra-dlt-* headers', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const eventStore = recordingEventStore(new Set(['native-dead-letter']));
  const { app, store } = newApp({
    clock,
    telemetry,
    eventStore,
    settings: { consumerMaxAttempts: 1, deadLetterMode: 'event-store' },
  });
  app.eventHandler(OrderPlaced, () => {
    throw new Error('the handler failed');
  });
  try {
    await app.start();
    const id = randomUUID();
    const failure = event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id, key: 'k-1' });
    await eventStore.publish(failure);
    await waitFor(() => telemetry.consumed.length === 1, 'the record to be published');

    // Acknowledged only after the publish accepted, and nothing is parked in the store.
    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'orders.OrderPlaced', outcome: 'parked' }]);
    assert.equal((await store.deadLetters.list('default')).length, 0);
    assert.equal(eventStore.published.length, 2);
    const letter = eventStore.published[1];
    assert.equal(letter.source, 'snodra.events.dlt');
    assert.equal(letter.id, id);
    assert.equal(letter.key, 'k-1');
    assert.equal(letter.headers['snodra-dlt-processor'], 'default');
    assert.equal(letter.headers['snodra-dlt-reason'], 'HANDLER_FAILED');
    assert.match(letter.headers['snodra-dlt-error'], /^Error: the handler failed$/);
    assert.equal(letter.headers['snodra-dlt-original-topic'], 'snodra.events');
    assert.ok(letter.headers['snodra-dlt-original-partition'] !== undefined);
    assert.ok(letter.headers['snodra-dlt-original-offset'] !== undefined);
    // The record's own headers ride along.
    assert.equal(letter.headers[EVENT_HEADERS.type], 'orders.OrderPlaced');
    assert.equal(letter.headers[EVENT_HEADERS.userId], 'user-1');
    assert.deepEqual(JSON.parse(new TextDecoder().decode(letter.payload)), { orderId: 'o-1', quantity: 1 });
  } finally {
    await app.shutdown();
  }
});

consumerTest(
  'mode event-store falls back to <source>-<segment>-<position> and cuts the error at 2000 code points',
  async () => {
    const clock = fakeClock(0);
    const telemetry = new RecordingTelemetry();
    const eventStore = recordingEventStore(new Set(['native-dead-letter']));
    const { app } = newApp({ clock, telemetry, eventStore, settings: { deadLetterMode: 'event-store' } });
    app.eventHandler(OrderPlaced, () => {});
    try {
      await app.start();
      // A record with no id header and no type: published with the fallback id and reason INVALID.
      const typeless = event(
        OrderPlaced.type,
        { orderId: 'o-1', quantity: 1 },
        { headers: { [EVENT_HEADERS.type]: undefined, [EVENT_HEADERS.id]: undefined } },
      );
      await eventStore.publish(typeless);
      await waitFor(() => telemetry.consumed.length === 1, 'the typeless record to be published');
      const letter = eventStore.published[1];
      assert.match(letter.id, /^snodra\.events-\d+-\d+$/);
      assert.equal(letter.headers['snodra-dlt-reason'], 'INVALID');
      assert.match(letter.headers['snodra-dlt-error'], /^InvalidMessage: record without type header$/);
      assert.equal(letter.headers[EVENT_HEADERS.id], undefined);
    } finally {
      await app.shutdown();
    }
  },
);

consumerTest(
  'mode event-store with a failing publish is one failed attempt and the record is redelivered',
  async () => {
    const clock = fakeClock(0);
    const telemetry = new RecordingTelemetry();
    let failures = 1;
    const inner = new MemoryEventStore();
    const eventStore = {
      name: 'failing-dlt',
      capabilities: new Set(['native-dead-letter']),
      supports: (capability) => capability === 'native-dead-letter',
      publishes: 0,
      async publish(value) {
        if (value.source === 'snodra.events.dlt') {
          this.publishes += 1;
          if (failures > 0) {
            failures -= 1;
            throw new Error('the event store is down');
          }
        }
        return inner.publish(value);
      },
      admin: (spec) => inner.admin(spec),
      compare: (a, b) => inner.compare(a, b),
      subscribe: (spec) => inner.subscribe(spec),
    };
    const { app, store } = newApp({
      clock,
      telemetry,
      eventStore,
      settings: { consumerMaxAttempts: 1, deadLetterMode: 'event-store' },
    });
    let calls = 0;
    app.eventHandler(OrderPlaced, () => {
      calls += 1;
      throw new Error('the handler failed');
    });
    const warnings = [];
    const original = process.emitWarning;
    process.emitWarning = (warning, _options) => {
      warnings.push(String(warning));
    };
    try {
      await app.start();
      await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { key: 'k-1' }));
      await waitFor(() => calls === 1, 'the first attempt');
      await waitFor(() => eventStore.publishes === 1, 'the failed publish');

      // The publish failed: the record is not acknowledged and redelivered after the backoff.
      await waitFor(
        () => warnings.some((entry) => /not acknowledging it/.test(entry)),
        'the unacknowledged record to be reported',
      );
      assert.equal(telemetry.consumed.length, 0);
      assert.equal((await store.deadLetters.list('default')).length, 0);

      // After 1 s backoff, the redelivery arrives and its publish succeeds.
      clock.advance(1000);
      await waitFor(() => calls === 2, 'the redelivered attempt');
      await waitFor(() => telemetry.consumed.length === 1, 'the second publish to succeed');
      assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'orders.OrderPlaced', outcome: 'parked' }]);
      assert.equal((await store.deadLetters.list('default')).length, 0);
    } finally {
      process.emitWarning = original;
      await app.shutdown();
    }
    assert.equal(clock.pendingTimers(), 0);
  },
);

consumerTest('mode event-store on a store without native-dead-letter fails the app startup', async () => {
  const clock = fakeClock(0);
  const { app } = newApp({
    clock,
    eventStore: recordingEventStore(new Set()),
    settings: { deadLetterMode: 'event-store' },
  });
  app.eventHandler(OrderPlaced, () => {});
  await assert.rejects(
    app.start(),
    (error) =>
      error instanceof ConfigurationError &&
      /native-dead-letter/.test(error.message) &&
      /dlt-capable/.test(error.message),
  );
});

consumerTest(
  'a keyed record arriving while parkedKeys() is in-flight (gate held) confirms head from the store',
  async () => {
    // Proves the race-window fix.  The consumer now awaits assignment() in the read loop, so it
    // cannot process a delivery until parkedKeys() resolves.  Additionally, new segments are added
    // to keysUnknown *before* the await, ensuring any sub-await concurrency is also covered.
    //
    // We verify the entire sequencing path with a delayed parkedKeys (real-time 10 ms):
    //   – parkedKeys() is intercepted; it resolves after a small delay
    //   – the first delivery (key 'live-key') is not processed until assignment finishes
    //   – after the load, the key added by the HANDLER_FAILED park ends up in parkedKeys
    //   – the second delivery calls head() (via the parkedKeys table) and is parked SEQUENCED
    //
    // The concrete proof: head() is called for the second record, and it is SEQUENCED.

    // This test uses real-time setTimeout delays so it cannot use fakeClock (which controls
    // only timers registered with the library clock, not underlying Promise schedulers).
    const baseStore = new MemoryStore({ clock: () => 0 });
    const inner = baseStore.deadLetters;
    const headCalls = [];

    const interceptedDeadLetters = {
      park: (letter) => inner.park(letter),
      head: (processor, key) => {
        headCalls.push({ processor, key });
        return inner.head(processor, key);
      },
      earlier: (processor, key, position) => inner.earlier(processor, key, position),
      // parkedKeys resolves after a small delay so the in-flight window is exercised.
      parkedKeys: (processor, source, segments) =>
        new Promise((resolve) => setTimeout(() => resolve(inner.parkedKeys(processor, source, segments)), 10)),
      get: (id) => inner.get(id),
      list: (processor, limit) => inner.list(processor, limit),
      summaries: (processor) => inner.summaries(processor),
      count: (processor) => inner.count(processor),
      delete: (id) => inner.delete(id),
      deleteIn: (id, tx) => inner.deleteIn(id, tx),
      recordFailure: (id, error, nowMs) => inner.recordFailure(id, error, nowMs),
    };
    const store = {
      name: baseStore.name,
      deadLetters: interceptedDeadLetters,
      get outbox() {
        return baseStore.outbox;
      },
      get processed() {
        return baseStore.processed;
      },
      get control() {
        return baseStore.control;
      },
      get external() {
        return baseStore.external;
      },
      get sagas() {
        return baseStore.sagas;
      },
      transaction: (body) => baseStore.transaction(body),
      begin: () => baseStore.begin(),
      commit: (tx) => baseStore.commit(tx),
      rollback: (tx) => baseStore.rollback(tx),
      plain: () => baseStore.plain(),
      useClock: (c) => baseStore.useClock(c),
      initSchema: () => baseStore.initSchema(),
      checkSchema: () => baseStore.checkSchema(),
      background: (signal) => baseStore.background(signal),
    };

    // Use a 1-segment event store so there is exactly one Assigned covering all deliveries.
    const eventStore = new MemoryEventStore({ segments: 1 });
    const telemetry = new RecordingTelemetry();
    const app = new App(
      {
        serviceName: 'orders-service',
        instanceId: 'instance-1',
        hubEnabled: false,
        outboxEnabled: false,
        consumerMaxAttempts: 1,
      },
      { store, eventStore, telemetry },
    );
    let calls = 0;
    app.eventHandler(OrderPlaced, () => {
      calls += 1;
      throw new Error('handler failed');
    });

    try {
      await app.start();

      // First delivery of 'live-key': no prior letter, head() returns undefined, handlers run
      // and exhaust their one attempt → parked HANDLER_FAILED.
      const firstId = randomUUID();
      await eventStore.publish(
        event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id: firstId, key: 'live-key' }),
      );
      await waitFor(() => inner.list('default').then((ls) => ls.length === 1), 'first letter parked');

      // Second delivery of 'live-key': a live letter now exists for this key.
      // After parkedKeys resolved and the first record's park ran, the key 'live-key' is in the
      // parkedKeys table.  head() is called, the record is parked SEQUENCED.
      const headsBefore = headCalls.length;
      const secondId = randomUUID();
      await eventStore.publish(
        event(OrderPlaced.type, { orderId: 'o-2', quantity: 1 }, { id: secondId, key: 'live-key' }),
      );
      await waitFor(() => inner.list('default').then((ls) => ls.length === 2), 'second letter parked');

      // head() was called — the sequencing check ran via the parkedKeys table.
      assert.ok(headCalls.length > headsBefore, 'head() was called — sequencing ran for the second record');

      const letters = await inner.list('default');
      const second = letters.find((l) => l.eventId === secondId);
      assert.ok(second, 'second record is parked');
      assert.equal(second.reason, 'SEQUENCED');
      // handlers ran only once (for the first record, not the SEQUENCED second).
      assert.equal(calls, 1);
    } finally {
      await app.shutdown();
    }
  },
);

consumerTest('stopWithin cancels the handler at 5s after arrival, capped by its bound', async () => {
  const clock = fakeClock(0);
  const registry = new EventRegistry();
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  let signal;
  let abortedAt;
  registry.add(OrderPlaced, async (_value, context) => {
    signal = context.signal;
    context.signal.addEventListener(
      'abort',
      () => {
        abortedAt = clock.now();
      },
      { once: true },
    );
    entered.resolve();
    await release.promise;
  });
  const { consumer, eventStore } = consumerHarness({ clock, registry });
  try {
    await consumer.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id: 'stop-cap', key: 'o-1' }));
    await entered.promise;
    // Arrived 2s ago with a 4s bound: cancel at min(arrived + 5s, arrived + 4s) = now + 2s.
    const stopping = consumer.stopWithin(4_000, clock.now() - 2_000);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(signal.aborted, false, 'not aborted at the stop request');
    clock.advance(1_999);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(signal.aborted, false, 'not aborted before the bound');
    clock.advance(1);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(signal.aborted, true, 'aborted when the bound is reached');
    assert.equal(abortedAt, 2_000, 'the cancel is capped at the bound');
    assert.equal(await stopping, false, 'the handler is still running at the bound');
  } finally {
    release.resolve();
    await new Promise((resolve) => setImmediate(resolve));
    await consumer.stop();
  }
});

consumerTest('stopWithin aborts at once when its arrival stamp is already past the bound', async () => {
  const clock = fakeClock(0);
  const registry = new EventRegistry();
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  let signal;
  registry.add(OrderPlaced, async (_value, context) => {
    signal = context.signal;
    entered.resolve();
    await release.promise;
  });
  const { consumer, eventStore } = consumerHarness({ clock, registry });
  try {
    await consumer.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id: 'stop-late', key: 'o-1' }));
    await entered.promise;
    const stopping = consumer.stopWithin(8_000, clock.now() - 9_000);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(signal.aborted, true, 'the cancel time is already past for an old arrival stamp');
    clock.advance(0);
    assert.equal(await stopping, false, 'the bound passed with the handler still running');
  } finally {
    release.resolve();
    await new Promise((resolve) => setImmediate(resolve));
    await consumer.stop();
  }
});

/** One consumer over the in-memory stores, driven directly (the level-3 status and replay tests). */
function consumerHarness({
  clock = fakeClock(0),
  store = new MemoryStore({ clock: () => clock.now() }),
  eventStore = new MemoryEventStore({ segments: 1 }),
  registry = new EventRegistry(),
  processor = 'default',
  maxAttempts = 1,
  deadLetterMode = 'collection',
  telemetry = new RecordingTelemetry(),
  sagaStage,
} = {}) {
  const consumer = new EventConsumer({
    processor,
    prefix: 'orders-service',
    source: 'snodra.events',
    store,
    events: eventStore,
    registry,
    sagaStage,
    maxAttempts,
    deadLetterMode,
    deadLetterRetentionMs: 30 * 24 * 60 * 60 * 1000,
    backoff: DEFAULT_EVENT_BACKOFF,
    clock,
    telemetry,
    decode: decodeMessageValue,
  });
  return { consumer, store, eventStore, registry, clock, telemetry };
}

/** A subscription whose events a test pushes by hand: `next()` waits until one is pushed. */
class ScriptedSubscription {
  events = [];
  waiters = [];
  segmentStatuses = [];
  paused = false;

  /** Hands `event` to the waiting read, or queues it for the next one. */
  push(event) {
    const waiter = this.waiters.shift();
    if (waiter !== undefined) {
      waiter(event);
      return;
    }
    this.events.push(event);
  }

  next() {
    const event = this.events.shift();
    if (event !== undefined) {
      return Promise.resolve(event);
    }
    return new Promise((resolve) => this.waiters.push(resolve));
  }

  ack() {
    return Promise.resolve();
  }

  redeliver() {
    return Promise.resolve();
  }

  pause() {
    this.paused = true;
  }

  resume() {
    this.paused = false;
  }

  segments() {
    return this.segmentStatuses;
  }

  takeError() {
    return undefined;
  }

  close() {
    return Promise.resolve();
  }
}

/** An event store whose one subscription a test drives with `ScriptedSubscription`. */
function scriptedEventStore(subscription) {
  return {
    name: 'scripted',
    capabilities: new Set(['lag']),
    supports: (capability) => capability === 'lag',
    publish: async () => {},
    admin() {
      throw new Error('the scripted event store has no admin');
    },
    compare: (a, b) => (a === b ? 0 : a < b ? -1 : 1),
    subscribe: async () => subscription,
  };
}

consumerTest('pause stops delivery in place and resume delivers from where it stopped', async () => {
  const clock = fakeClock(0);
  const registry = new EventRegistry();
  const ran = [];
  registry.add(OrderPlaced, (payload) => {
    ran.push(payload.orderId);
  });
  const { consumer, eventStore } = consumerHarness({ clock, registry });
  try {
    assert.equal(consumer.wasStarted, false);
    await consumer.start();
    assert.equal(consumer.wasStarted, true);
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { key: 'o-1' }));
    await waitFor(() => ran.length === 1, 'the first record');

    consumer.pause();
    const paused = consumer.status();
    assert.equal(paused.state, ProcessorState.PROCESSOR_PAUSED);
    assert.equal(paused.segments.length, 1, 'the pause keeps the assignment');

    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-2', quantity: 1 }, { key: 'o-2' }));
    await flush();
    await flush();
    assert.deepEqual(ran, ['o-1']);

    consumer.resume();
    await waitFor(() => ran.length === 2, 'the second record after the resume');
    assert.deepEqual(ran, ['o-1', 'o-2']);
    assert.equal(consumer.status().state, ProcessorState.PROCESSOR_RUNNING);
  } finally {
    await consumer.stop();
  }
});

consumerTest('a pause written to the processor control before the start pauses the consumer', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  await store.control.setPaused('default', true, 'local', 0);
  const registry = new EventRegistry();
  const ran = [];
  registry.add(OrderPlaced, () => {
    ran.push('handled');
  });
  const { consumer, eventStore } = consumerHarness({ clock, store, registry });
  try {
    await consumer.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { key: 'o-1' }));
    await flush();
    await flush();
    assert.deepEqual(ran, []);
    assert.equal(consumer.status().state, ProcessorState.PROCESSOR_PAUSED);

    consumer.resume();
    await waitFor(() => ran.length === 1, 'the record after the resume');
  } finally {
    await consumer.stop();
  }
});

consumerTest('an open replay range runs only the replaying handlers, records the marker and acknowledges', async () => {
  const clock = fakeClock(0);
  const state = { acks: [] };
  const inner = new MemoryEventStore({ segments: 1 });
  const eventStore = watchingEventStore(inner, state);
  const store = new MemoryStore({ clock: () => clock.now() });
  const registry = new EventRegistry();
  const ran = [];
  registry.add(OrderPlaced, () => {
    ran.push('replaying');
  });
  registry.add(
    OrderPlaced,
    () => {
      ran.push('not-replaying');
    },
    { replay: false },
  );
  const range = { source: 'snodra.events', segment: '0', start: '0', until: '1' };
  const other = { source: 'another.events', segment: '0', start: '0', until: '1' };
  await store.control.setReplay('default', [other, range], 0);
  const { consumer } = consumerHarness({ clock, store, eventStore, registry });
  const id = randomUUID();
  await inner.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id, key: 'o-1' }));
  try {
    consumer.pause();
    await consumer.start();
    await waitFor(() => consumer.status().segments.length === 1, 'the segment assignment');
    const paused = consumer.status();
    assert.equal(paused.state, ProcessorState.PROCESSOR_PAUSED);
    assert.equal(paused.replaying, true);
    assert.equal(paused.segments[0].replayUntil, '1');
    assert.deepEqual(consumer.replayRanges(), [range], 'only this processor source keeps its ranges');

    consumer.resume();
    await waitFor(() => state.acks.length === 1, 'the replayed record to be acknowledged');
    assert.deepEqual(ran, ['replaying']);
    assert.equal(await store.processed.exists(`processor:default:${id}`), true);
    const done = consumer.status();
    assert.deepEqual(consumer.passedRanges(), [range]);
    assert.equal(done.replaying, false);
    assert.equal(done.segments[0].replayUntil, '');
    assert.equal(done.processedTotal, 1n);

    // A range whose end the committed position has not reached is not passed.
    consumer.replay([{ ...range, until: '5' }]);
    assert.deepEqual(consumer.passedRanges(), []);
  } finally {
    await consumer.stop();
  }
});

consumerTest('a record outside the open range runs every handler', async () => {
  const clock = fakeClock(0);
  const eventStore = new MemoryEventStore({ segments: 1 });
  const registry = new EventRegistry();
  const ran = [];
  registry.add(OrderPlaced, () => {
    ran.push('replaying');
  });
  registry.add(
    OrderPlaced,
    () => {
      ran.push('not-replaying');
    },
    { replay: false },
  );
  const { consumer } = consumerHarness({ clock, eventStore, registry });
  const range = { source: 'snodra.events', segment: '0', start: '1', until: '2' };
  try {
    consumer.replay([range]);
    await consumer.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { key: 'o-1' }));
    await waitFor(() => ran.length === 2, 'both handlers of the record outside the range');
    assert.deepEqual(ran.sort(), ['not-replaying', 'replaying']);
    assert.deepEqual(consumer.passedRanges(), []);
  } finally {
    await consumer.stop();
  }
});

consumerTest('status() reports the processor from memory, and FAILING lasts its window', async () => {
  const clock = fakeClock(1000);
  const registry = new EventRegistry();
  registry.add(OrderPlaced, () => {
    throw new Error('the handler failed');
  });
  const { consumer, eventStore } = consumerHarness({ clock, registry, deadLetterMode: 'log' });
  try {
    await consumer.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { key: 'o-1' }));
    await waitFor(() => consumer.status().failedTotal === 1n, 'the record to exhaust its attempt');

    const status = consumer.status();
    assert.equal(status.name, 'default');
    assert.equal(status.subscription, 'orders-service.default');
    assert.equal(status.source, 'snodra.events');
    assert.equal(status.state, ProcessorState.PROCESSOR_FAILING);
    assert.equal(status.processedTotal, 0n);
    assert.equal(status.failedTotal, 1n);
    assert.equal(status.deadLetters, 0n, 'no letters outside the collection mode');
    assert.equal(status.lastError, 'Error: the handler failed');
    assert.equal(status.lastErrorAtMs, 1000n);
    assert.deepEqual(status.eventTypes, ['orders.OrderPlaced']);
    assert.equal(status.deadLetterMode, 'log');
    assert.equal(status.replaying, false);
    assert.equal(status.operationId, '');
    assert.equal(status.eventStore, 'memory');
    assert.deepEqual(status.capabilities, ['browse', 'lag', 'replay']);
    assert.equal(status.segments.length, 1);
    assert.equal(status.segments[0].segment, '0');
    assert.equal(status.segments[0].committed, '1');
    assert.equal(status.segments[0].replayUntil, '');
    consumer.sampleDeadLetters(2);
    assert.equal(consumer.status().deadLetters, 0n, 'a sample never shows outside the collection mode');

    clock.advance(FAILING_WINDOW_MS - 1);
    assert.equal(consumer.status().state, ProcessorState.PROCESSOR_FAILING);
    clock.advance(1);
    assert.equal(consumer.status().state, ProcessorState.PROCESSOR_RUNNING);

    consumer.operationId = 'op-7';
    const underReset = consumer.status();
    assert.equal(underReset.state, ProcessorState.PROCESSOR_STOPPED);
    assert.equal(underReset.operationId, 'op-7');
    consumer.operationId = undefined;
    assert.equal(consumer.status().state, ProcessorState.PROCESSOR_RUNNING);
  } finally {
    await consumer.stop();
  }
  const stopped = consumer.status();
  assert.equal(stopped.state, ProcessorState.PROCESSOR_STOPPED);
  assert.deepEqual(stopped.segments, []);
});

consumerTest('status() reports a sample of the dead letters in the collection mode', async () => {
  const clock = fakeClock(0);
  const registry = new EventRegistry();
  registry.add(OrderPlaced, () => {
    throw new Error('the handler failed');
  });
  const { consumer, store, eventStore } = consumerHarness({ clock, registry });
  try {
    await consumer.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { key: 'o-1' }));
    await waitFor(() => store.deadLetters.list('default').then((letters) => letters.length === 1), 'the letter');
    consumer.sampleDeadLetters(await store.deadLetters.count('default'));
    const status = consumer.status();
    assert.equal(status.deadLetterMode, 'collection');
    assert.equal(status.deadLetters, 1n);
    assert.equal(status.failedTotal, 1n);
    assert.equal(status.lastError, 'Error: the handler failed');
    assert.equal(status.lastErrorAtMs, 0n);
    assert.equal(status.state, ProcessorState.PROCESSOR_FAILING);
  } finally {
    await consumer.stop();
  }
});

consumerTest(
  'status() is STARTING before the first assignment and mid-reassignment, RUNNING once assigned',
  async () => {
    const clock = fakeClock(0);
    const subscription = new ScriptedSubscription();
    const registry = new EventRegistry();
    registry.add(OrderPlaced, () => {});
    const consumer = new EventConsumer({
      processor: 'default',
      prefix: 'orders-service',
      source: 'snodra.events',
      store: new MemoryStore({ clock: () => clock.now() }),
      events: scriptedEventStore(subscription),
      registry,
      maxAttempts: 1,
      deadLetterMode: 'collection',
      deadLetterRetentionMs: 1000,
      backoff: DEFAULT_EVENT_BACKOFF,
      clock,
      telemetry: new RecordingTelemetry(),
      decode: decodeMessageValue,
    });
    try {
      await consumer.start();
      await flush();
      assert.equal(consumer.status().state, ProcessorState.PROCESSOR_STARTING);

      subscription.push({ kind: 'assigned', segments: ['0'] });
      subscription.segmentStatuses = [
        { segment: 'x'.repeat(129), position: '0', head: '2', lag: 2 },
        { segment: '0', position: 'p'.repeat(129), committed: undefined, head: '1', lag: undefined },
      ];
      await waitFor(() => consumer.status().state === ProcessorState.PROCESSOR_RUNNING, 'the first assignment');
      const assigned = consumer.status();
      assert.equal(assigned.segments.length, 1, 'a segment named in more than 128 bytes is dropped');
      assert.equal(assigned.segments[0].segment, '0');
      assert.equal(assigned.segments[0].position, '', 'a position over 128 bytes reads as unknown');
      assert.equal(assigned.segments[0].lag, -1n, 'an unknown lag reads as -1');

      subscription.push({ kind: 'revoked', segments: ['0'] });
      await waitFor(() => consumer.status().state === ProcessorState.PROCESSOR_STARTING, 'the revocation');
      subscription.push({ kind: 'assigned', segments: [] });
      await waitFor(
        () => consumer.status().state === ProcessorState.PROCESSOR_RUNNING,
        'the assignment ending the change',
      );
    } finally {
      await consumer.stop();
    }
  },
);

consumerTest('two processors of one type are independent: one failing does not stop the other', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new MemoryEventStore({ segments: 1 });
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubEnabled: false,
      outboxEnabled: false,
      consumerMaxAttempts: 1,
    },
    { clock, store, eventStore },
  );
  let otherRan = 0;
  app.eventHandler(
    OrderPlaced,
    () => {
      throw new Error('processor a failed');
    },
    { processingGroup: 'a' },
  );
  app.eventHandler(
    OrderPlaced,
    () => {
      otherRan += 1;
    },
    { processingGroup: 'b' },
  );
  try {
    await app.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { key: 'o-1' }));
    await waitFor(() => otherRan === 1, 'the second processor to handle the record');
    await waitFor(
      () => store.deadLetters.list('a').then((letters) => letters.length === 1),
      'the first processor to park its dead letter',
    );
    assert.deepEqual(await store.deadLetters.list('b'), []);
  } finally {
    await app.shutdown();
  }
});

consumerTest(
  'the processor gauges carry the state, the assigned segments and the letters, at once when one is parked',
  async () => {
    const clock = fakeClock(0);
    const telemetry = new RecordingTelemetry();
    const eventStore = new MemoryEventStore({ segments: 2 });
    const { app } = newApp({ clock, telemetry, eventStore, settings: { consumerMaxAttempts: 1 } });
    app.eventHandler(OrderPlaced, () => {
      throw new Error('the handler failed');
    });
    try {
      await app.start();
      await waitFor(() => telemetry.readGauges !== undefined, 'the gauges to be registered');
      await waitFor(() => telemetry.gauges().processors[0]?.state === 'running', 'the processor to run');
      let gauges = telemetry.gauges();
      assert.equal(gauges.processors.length, 1);
      assert.equal(gauges.processors[0].processor, 'default');
      assert.deepEqual(
        [...gauges.processors[0].lag],
        [
          ['0', 0],
          ['1', 0],
        ],
      );
      assert.equal(gauges.processors[0].deadLetters, 0);

      // The clock does not move: only the at-once resample can count the parked letter.
      await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { key: 'k-1' }));
      await waitFor(() => telemetry.gauges().processors[0].deadLetters === 1, 'the letter to be sampled at once');
      gauges = telemetry.gauges();
      assert.equal(gauges.processors[0].state, 'failing', 'the failure is inside its window');
      assert.equal(clock.now(), 0);
    } finally {
      await app.shutdown();
    }
  },
);

consumerTest('the letter count is sampled every 30 s', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const { app, store, eventStore } = newApp({ clock, telemetry, settings: { consumerMaxAttempts: 1 } });
  app.eventHandler(OrderPlaced, () => {
    throw new Error('the handler failed');
  });
  try {
    await app.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { key: 'k-1' }));
    await waitFor(() => telemetry.readGauges !== undefined, 'the gauges to be registered');
    await waitFor(() => telemetry.gauges().processors[0]?.deadLetters === 1, 'the letter to be sampled at once');

    const [letter] = await lettersOf(store);
    await store.deadLetters.delete(letter.id);
    assert.equal(telemetry.gauges().processors[0].deadLetters, 1, 'not sampled before its tick');
    clock.advance(DEAD_LETTER_SAMPLE_MS);
    await waitFor(() => telemetry.gauges().processors[0].deadLetters === 0, 'the 30 s sample');
  } finally {
    await app.shutdown();
  }
});

import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { Request, RequestKind, ServerMessage } from '../dist/hubpb/hub.js';
import { App, EVENT_HEADERS, MemoryEventStore, MemoryStore, message, t } from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';
import { RecordingTelemetry } from './recorder-telemetry.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const consumerTest = (name, fn) => test(name, { timeout: 15_000 }, fn);

const encoder = new TextEncoder();

const OrderPlaced = message('orders.OrderPlaced', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});
const OrderShipped = message('orders.OrderShipped', { shape: t.object({ orderId: t.string() }) });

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
      service: 'orders-service',
      instance: 'instance-1',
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

async function flush() {
  for (let index = 0; index < 6; index += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

/** Waits for `done` over the microtask queue, failing after `ms` real time. */
async function waitFor(done, what, ms = 3000) {
  const deadline = Date.now() + ms;
  while (!done()) {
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
    await app.stop();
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
    await app.stop();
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
    await app.stop();
  }
});

consumerTest('another version of a type is skipped and acknowledged, a malformed one fails', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const state = { acks: [] };
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const { app } = newApp({ clock, telemetry, eventStore });
  app.eventHandler(OrderPlaced, () => {});
  try {
    await app.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { version: 2 }));
    await waitFor(() => telemetry.consumed.length === 1, 'the other version to be skipped');
    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'orders.OrderPlaced', outcome: 'skipped' }]);

    await eventStore.publish(
      event(OrderPlaced.type, { orderId: 'o-2', quantity: 1 }, { headers: { 'snodra-schema-version': 'x' } }),
    );
    await waitFor(() => telemetry.consumed.length === 2, 'the malformed version to fail');
    assert.deepEqual(telemetry.consumed[1], {
      processor: 'default',
      type: 'orders.OrderPlaced',
      outcome: 'failed',
    });
    assert.equal(telemetry.handled.length, 0);
    assert.equal(state.acks.length, 2);
  } finally {
    await app.stop();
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
    await app.stop();
  }
});

consumerTest('a payload that does not decode, and one above 2^53, are counted failed and acknowledged', async () => {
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
    await waitFor(() => telemetry.consumed.length === 1, 'the undecodable payload to fail');

    const second = randomUUID();
    await eventStore.publish(
      event(OrderPlaced.type, null, {
        id: second,
        key: 'o-2',
        raw: '{"orderId":"o-2","quantity":9007199254740993}',
      }),
    );
    await waitFor(() => telemetry.consumed.length === 2, 'the unsafe integer to fail');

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
    assert.deepEqual(
      telemetry.consumed.map((record) => record.outcome),
      ['failed', 'failed'],
    );
    assert.equal(await store.processed.exists(`processor:default:${first}`), false);
    assert.equal(await store.processed.exists(`processor:default:${second}`), false);
    // Both were acknowledged: a payload no handler can read never redelivers.
    assert.equal(state.acks.length, 2);
  } finally {
    await app.stop();
  }
});

consumerTest('a failing handler is retried once a second, not sooner, and then acknowledged as failed', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const { app, eventStore } = newApp({ clock, telemetry, settings: { consumerMaxAttempts: 3 } });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
    throw new Error('the handler failed');
  });
  try {
    await app.start();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }));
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
    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'orders.OrderPlaced', outcome: 'failed' }]);
    assert.equal(telemetry.handled.length, 3);
  } finally {
    await app.stop();
  }
});

consumerTest('a handler that publishes joins the same transaction, so a rollback leaves no event', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const { app, eventStore } = newApp({ clock, store, settings: { consumerMaxAttempts: 2 } });
  let calls = 0;
  app.eventHandler(OrderPlaced, async (payload) => {
    calls += 1;
    await app.publish(OrderShipped({ orderId: payload.orderId }));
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
    await app.stop();
  }
});

consumerTest('a handler that publishes commits its event with the marker', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const { app, eventStore } = newApp({ clock, store });
  let handled = false;
  app.eventHandler(OrderPlaced, async (payload) => {
    await app.publish(OrderShipped({ orderId: payload.orderId }), { key: payload.orderId });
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
    await app.stop();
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
  const announced = (ms) => warnings.filter((entry) => entry.warning.includes(`subscribing again in ${ms} ms`)).length;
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
    await app.stop();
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
  await app.stop();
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
    await app.stop();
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
    { processor: 'billing' },
  );
  try {
    await app.start();
    const id = randomUUID();
    await eventStore.publish(event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { id }));
    await waitFor(() => billingCalls === 1, 'the billing handler');
    clock.advance(1000);
    await waitFor(
      () => telemetry.consumed.filter((record) => record.outcome === 'failed').length === 1,
      'the default processor to give up',
    );

    assert.equal(await store.processed.exists(`processor:billing:${id}`), true);
    assert.equal(await store.processed.exists(`processor:default:${id}`), false);
    assert.deepEqual(telemetry.consumed.map((record) => [record.processor, record.outcome]).sort(), [
      ['billing', 'handled'],
      ['default', 'failed'],
    ]);
  } finally {
    await app.stop();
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
    await app.stop();
  }
});

consumerTest('a handler that blocks the event loop warns once and the healthy stream stays', async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 100 });
  const store = new MemoryStore({ clock: () => clock.now() });
  const app = new App(
    {
      service: 'orders-service',
      instance: 'instance-1',
      address: 'static://hub:7000',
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
    assert.match(delayWarnings[0].warning, /the event loop was blocked for \d+ ms/);
    assert.match(delayWarnings[0].warning, /100 ms heartbeat interval/);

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
    const stopping = app.stop();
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
  const announced = (ms) => warnings.filter((entry) => entry.warning.includes(`subscribing again in ${ms} ms`)).length;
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
    await app.stop();
  }
});

consumerTest('a record without a type header is counted failed and acknowledged', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const state = { acks: [] };
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const { app } = newApp({ clock, telemetry, eventStore });
  let calls = 0;
  app.eventHandler(OrderPlaced, () => {
    calls += 1;
  });
  try {
    await app.start();
    await eventStore.publish(
      event(OrderPlaced.type, { orderId: 'o-1', quantity: 1 }, { headers: { [EVENT_HEADERS.type]: undefined } }),
    );
    await waitFor(() => telemetry.consumed.length === 1, 'the typeless record to fail');

    assert.equal(calls, 0);
    assert.equal(telemetry.handled.length, 0);
    assert.deepEqual(telemetry.consumed, [{ processor: 'default', type: 'other', outcome: 'failed' }]);
    assert.equal(state.acks.length, 1);
  } finally {
    await app.stop();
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
  prefixed.app.eventHandler(OrderPlaced, () => {}, { processor: 'billing' });
  try {
    await prefixed.app.start();
    await waitFor(() => specs.length === 2, 'both processors to subscribe');
    assert.deepEqual(specs.map((spec) => spec.name).sort(), ['orders.billing', 'orders.default']);
    for (const spec of specs) {
      assert.equal(spec.source, 'snodra.events');
    }
  } finally {
    await prefixed.app.stop();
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
    await unprefixed.app.stop();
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
    await app.stop();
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
    await app.stop();
  }
  assert.equal(clock.pendingTimers(), 0);
});

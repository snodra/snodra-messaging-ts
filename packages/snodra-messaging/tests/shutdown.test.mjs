import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { App, EVENT_HEADERS, MemoryEventStore, MemoryStore, NeverSentError, message, t } from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';
import { RecordingTelemetry } from './recorder-telemetry.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const shutdownTest = (name, fn) => test(name, { timeout: 15_000 }, fn);

const encoder = new TextEncoder();

const OrderPlaced = message('orders.OrderPlaced', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});

/** An event store that hands every subscription to `inner` and records its close. */
function watchingEventStore(inner, state) {
  return {
    name: inner.name,
    capabilities: inner.capabilities,
    supports: (capability) => inner.supports(capability),
    publish: (event) => inner.publish(event),
    admin: (spec) => inner.admin(spec),
    compare: (a, b) => inner.compare(a, b),
    async subscribe(spec) {
      state.subscribes += 1;
      const subscription = await inner.subscribe(spec);
      return {
        next: () => subscription.next(),
        ack: async (segment, position) => {
          state.acks.push({ segment, position });
          return subscription.ack(segment, position);
        },
        redeliver: (segment, position) => subscription.redeliver(segment, position),
        pause: () => subscription.pause(),
        resume: () => subscription.resume(),
        segments: () => subscription.segments(),
        takeError: () => subscription.takeError(),
        close: async () => {
          state.closes += 1;
          state.closed = true;
          if (state.beforeClose !== undefined) {
            await state.beforeClose();
          }
          return subscription.close();
        },
      };
    },
  };
}

function event(payload, id = randomUUID()) {
  return {
    source: 'snodra.events',
    id,
    type: 'orders.OrderPlaced',
    key: 'o-1',
    headers: {
      [EVENT_HEADERS.type]: 'orders.OrderPlaced',
      [EVENT_HEADERS.id]: id,
      [EVENT_HEADERS.correlationId]: `correlation-${id}`,
      [EVENT_HEADERS.schemaVersion]: '1',
    },
    payload: encoder.encode(JSON.stringify(payload)),
  };
}

async function flush() {
  for (let index = 0; index < 6; index += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

async function waitFor(done, what, ms = 3000) {
  const deadline = Date.now() + ms;
  while (!done()) {
    if (Date.now() > deadline) {
      assert.fail(`timed out waiting for ${what}`);
    }
    await flush();
  }
}

function hubApp({ clock, store, eventStore, telemetry, settings = {} }) {
  const hub = scriptedHub();
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'static://hub:7000',
      ...settings,
    },
    { dial: () => hub.client, clock, store, eventStore, ...(telemetry === undefined ? {} : { telemetry }) },
  );
  return { app, hub };
}

async function stopApp(app, hub) {
  const stopping = app.shutdown();
  await hub.halfClosed;
  hub.end();
  await stopping;
}

shutdownTest('after the hub leave the consumer closes and the relay stops, leaving no timer', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const state = { subscribes: 0, closes: 0, closed: false, acks: [] };
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const { app, hub } = hubApp({ clock, store, eventStore, settings: { outboxPollInterval: 20 } });
  let handled = 0;
  app.eventHandler(OrderPlaced, () => {
    handled += 1;
  });
  try {
    await app.start();
    await flush();
    assert.equal(hub.acks.length, 1);
    await eventStore.publish(event({ orderId: 'o-1', quantity: 1 }));
    await waitFor(() => handled === 1, 'the event to be handled');
    assert.equal(state.closed, false);

    // The consumer's close is held open: the connection must not close before it returns.
    let releaseClose;
    const closeGate = new Promise((resolve) => {
      releaseClose = resolve;
    });
    state.beforeClose = () => closeGate;
    const stopping = app.shutdown();
    await waitFor(() => state.closed, 'the consumer to reach its close');
    let connectionClosed = false;
    void hub.halfClosed.then(() => {
      connectionClosed = true;
    });
    await flush();
    assert.equal(connectionClosed, false);
    releaseClose();
    await hub.halfClosed;
    // The empty Register reached the hub: the leave comes before the connection close.
    assert.equal(hub.registers.length, 2);
    assert.deepEqual(hub.registers[1].commandTypes, []);
    hub.end();
    await stopping;

    assert.ok(state.closes >= 1);
    assert.equal(state.closed, true);
    assert.equal(clock.pendingTimers(), 0);
  } finally {
    if (hub.registers.length < 2) {
      await stopApp(app, hub);
    }
  }
});

shutdownTest('a handler mid-transaction at shutdown rolls back and its record is not acknowledged', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const state = { subscribes: 0, closes: 0, closed: false, acks: [] };
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const telemetry = new RecordingTelemetry();
  const { app, hub } = hubApp({ clock, store, eventStore, telemetry });
  let started = false;
  app.eventHandler(OrderPlaced, async (_payload, context) => {
    started = true;
    await new Promise((_resolve, reject) => {
      context.signal.addEventListener('abort', () => reject(new Error('the app stopped')), { once: true });
    });
  });
  try {
    await app.start();
    await flush();
    const id = randomUUID();
    await eventStore.publish(event({ orderId: 'o-1', quantity: 1 }, id));
    await waitFor(() => started, 'the handler to start');

    const stopping = app.shutdown();
    await hub.halfClosed;
    hub.end();
    await stopping;

    assert.equal(await store.processed.exists(`processor:default:${id}`), false);
    assert.equal(state.acks.length, 0);
    // A record cut by the stop counts nothing; its stage-1 attempt was still timed.
    assert.equal(telemetry.consumed.length, 0);
    assert.equal(telemetry.handled.length, 1);
  } finally {
    if (hub.registers.length < 2) {
      await stopApp(app, hub);
    }
  }
});

shutdownTest('a handler that ignores the abort is left behind with one warning', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const state = { subscribes: 0, closes: 0, closed: false, acks: [] };
  const eventStore = watchingEventStore(new MemoryEventStore(), state);
  const { app, hub } = hubApp({ clock, store, eventStore });
  let started = false;
  app.eventHandler(OrderPlaced, async () => {
    started = true;
    await new Promise(() => {});
  });
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, options) => {
    warnings.push({ warning: String(warning), code: typeof options === 'object' ? options.code : undefined });
  };
  try {
    await app.start();
    await flush();
    await eventStore.publish(event({ orderId: 'o-1', quantity: 1 }));
    await waitFor(() => started, 'the handler to start');

    const stopping = app.shutdown();
    await flush();
    clock.advance(5000);
    await hub.halfClosed;
    hub.end();
    await stopping;

    const abandoned = warnings.filter((entry) => entry.code === 'SNODRA_EVENTS');
    assert.equal(abandoned.length, 1);
    assert.match(abandoned[0].warning, /stopped with a record still in hand/);
    assert.equal(state.acks.length, 0);
    assert.equal(state.closed, true);
  } finally {
    process.emitWarning = original;
    if (hub.registers.length < 2) {
      await stopApp(app, hub);
    }
  }
});

shutdownTest('a call waiting for a hub or made once shutdown began is never sent with the shutdown text', async () => {
  const hub = scriptedHub();
  hub.holdRegisters();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'hub:7000' },
    { dial: () => hub.client },
  );
  const want = "'orders.PlaceOrder' not sent: the app is shutting down";
  const Order = message('orders.PlaceOrder', { shape: t.object({ orderId: t.string() }) });
  const Receipt = message('orders.OrderReceipt', { shape: t.object({ orderId: t.string() }) });
  await app.start();
  const waiting = app.commands.send(Order({ orderId: 'o-1' }), Receipt);
  const refused = assert.rejects(waiting, (error) => error instanceof NeverSentError && error.message === want);
  await new Promise((resolve) => setImmediate(resolve));
  const stopping = app.shutdown();
  await refused;
  await stopping;
  await assert.rejects(
    app.commands.send(Order({ orderId: 'o-1' }), Receipt),
    (error) => error instanceof NeverSentError && error.message === want,
  );
});

shutdownTest('a second stop returns the same promise', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new MemoryEventStore();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false, outboxEnabled: false },
    { clock, store, eventStore },
  );
  app.eventHandler(OrderPlaced, () => {});
  await app.start();
  const first = app.shutdown();
  const second = app.shutdown();
  assert.equal(first, second);
  await first;
  await app.shutdown();
  assert.equal(clock.pendingTimers(), 0);
});

import assert from 'node:assert/strict';
import test from 'node:test';
import {
  App,
  ConfigurationError,
  MemoryEventStore,
  MemoryStore,
  message,
  RegistrationClosedError,
  t,
} from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';

const startupTest = (name, fn) => test(name, { timeout: 10_000 }, fn);

const OrderPlaced = message('orders.OrderPlaced', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});
const PlaceOrder = message('orders.PlaceOrder', { shape: t.object({ orderId: t.string() }) });
const Receipt = message('orders.Receipt', { shape: t.object({ orderId: t.string() }) });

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

async function nextDelivery(subscription) {
  for (;;) {
    const event = await subscription.next();
    if (event.kind === 'delivery') {
      return event;
    }
  }
}

function hubless(overrides = {}, options = {}) {
  return new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false, ...overrides },
    {
      dial: () => {
        throw new Error('a hubless app must not dial');
      },
      ...options,
    },
  );
}

/** A message store that records what the app asks of its lifecycle. */
class LifecycleStore extends MemoryStore {
  constructor(options = {}) {
    super(options);
    this.calls = [];
    this.backgroundSignal = undefined;
    this.clock = undefined;
  }

  useClock(clock) {
    this.calls.push('useClock');
    this.clock = clock;
  }

  async initSchema() {
    this.calls.push('initSchema');
  }

  async checkSchema() {
    this.calls.push('checkSchema');
  }

  async background(signal) {
    this.calls.push('background');
    this.backgroundSignal = signal;
    if (signal.aborted) {
      return;
    }
    await new Promise((resolve) => {
      signal.addEventListener('abort', () => resolve(), { once: true });
    });
  }
}

startupTest('an event handler without a message store fails start naming store', async () => {
  const app = hubless({}, { eventStore: new MemoryEventStore() });
  app.eventHandler(OrderPlaced, () => {});
  await assert.rejects(app.start(), (error) => {
    assert.ok(error instanceof ConfigurationError);
    assert.match(error.message, /orders\.OrderPlaced/);
    assert.match(error.message, /message store/);
    assert.match(error.message, /pass store in AppOptions/);
    return true;
  });
  await app.shutdown();
});

startupTest('an event handler without an event store fails start naming eventStore', async () => {
  const app = hubless({}, { store: new MemoryStore() });
  app.eventHandler(OrderPlaced, () => {});
  await assert.rejects(app.start(), (error) => {
    assert.ok(error instanceof ConfigurationError);
    assert.match(error.message, /orders\.OrderPlaced/);
    assert.match(error.message, /event store/);
    assert.match(error.message, /pass eventStore in AppOptions/);
    return true;
  });
  await app.shutdown();
});

startupTest('a first publish without the stores fails naming the missing one', async () => {
  const clock = fakeClock(0);
  const withoutStore = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false },
    { clock, eventStore: new MemoryEventStore() },
  );
  await assert.rejects(withoutStore.events.publish(OrderPlaced({ orderId: 'o-1', quantity: 1 })), /message store/);

  const withoutEventStore = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false },
    { clock, store: new MemoryStore({ clock: () => clock.now() }) },
  );
  await assert.rejects(withoutEventStore.events.publish(OrderPlaced({ orderId: 'o-1', quantity: 1 })), /event store/);
});

startupTest('a command, query and subscription service starts with neither store', async () => {
  const app = hubless();
  app.commandHandler(PlaceOrder, Receipt, (payload) => ({ orderId: payload.orderId }));
  try {
    await app.start();
    assert.deepEqual(await app.commands.send(PlaceOrder({ orderId: 'o-1' }), Receipt), { orderId: 'o-1' });
  } finally {
    await app.shutdown();
  }
});

startupTest('a hubless app with event handlers starts, consumes and relays', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new MemoryEventStore();
  const app = hubless({ outboxPollInterval: 20 }, { clock, store, eventStore });
  let handled = 0;
  app.eventHandler(OrderPlaced, () => {
    handled += 1;
  });
  try {
    await app.start();
    assert.equal(app.hubIds().length, 0);
    await app.events.publish(OrderPlaced({ orderId: 'o-1', quantity: 1 }), { key: 'o-1' });
    await waitFor(() => handled === 1, 'the relayed event to be consumed');

    assert.equal(await store.outbox.pending(), 0);
    assert.equal(handled, 1);
  } finally {
    await app.shutdown();
  }
});

startupTest('ready() stays refused on a hubless app (SG-6)', async () => {
  const app = hubless({}, { store: new MemoryStore(), eventStore: new MemoryEventStore() });
  app.eventHandler(OrderPlaced, () => {});
  try {
    await app.start();
    await assert.rejects(app.ready(), (error) => {
      assert.ok(error instanceof RegistrationClosedError);
      assert.match(error.message, /no hub/);
      return true;
    });
  } finally {
    await app.shutdown();
  }
});

startupTest('consumerEnabled=false relays but reads nothing and records no marker', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new MemoryEventStore();
  const app = hubless({ consumerEnabled: false, outboxPollInterval: 20 }, { clock, store, eventStore });
  let handled = 0;
  app.eventHandler(OrderPlaced, () => {
    handled += 1;
  });
  const reader = await eventStore.subscribe({ name: 'startup-reader', source: 'snodra.events' });
  try {
    await app.start();
    await app.events.publish(OrderPlaced({ orderId: 'o-1', quantity: 1 }), { key: 'o-1' });
    // The relay publishes it, and the reader sees it: nothing consumed it.
    const delivery = await nextDelivery(reader);
    const deadline = Date.now() + 3000;
    while (Date.now() < deadline && (await store.outbox.pending()) > 0) {
      clock.advance(20);
      await flush();
    }
    assert.equal(await store.outbox.pending(), 0);
    await flush();
    assert.equal(handled, 0);
    assert.equal(await store.processed.exists(`processor:default:${delivery.headers.id}`), false);
  } finally {
    await app.shutdown();
    await reader.close();
  }
});

startupTest('the store gets the clock and initSchema when storeInitSchema is on', async () => {
  const clock = fakeClock(1000);
  const store = new LifecycleStore({ clock: () => clock.now() });
  const app = hubless({}, { clock, store, eventStore: new MemoryEventStore() });
  try {
    await app.start();
    assert.deepEqual(store.calls.slice(0, 2), ['useClock', 'initSchema']);
    clock.advance(7);
    assert.equal(store.clock?.(), 1007);
  } finally {
    await app.shutdown();
  }
});

startupTest('storeInitSchema=false checks the schema instead of preparing it', async () => {
  const clock = fakeClock(0);
  const store = new LifecycleStore({ clock: () => clock.now() });
  const app = hubless({ storeInitSchema: false }, { clock, store, eventStore: new MemoryEventStore() });
  try {
    await app.start();
    assert.deepEqual(store.calls.slice(0, 2), ['useClock', 'checkSchema']);
  } finally {
    await app.shutdown();
  }
});

startupTest('the store background work runs with the app and is aborted on stop', async () => {
  const clock = fakeClock(0);
  const store = new LifecycleStore({ clock: () => clock.now() });
  const app = hubless({}, { clock, store, eventStore: new MemoryEventStore() });
  await app.start();
  assert.ok(store.calls.includes('background'));
  assert.equal(store.backgroundSignal?.aborted, false);
  await app.shutdown();
  assert.equal(store.backgroundSignal?.aborted, true);
});

startupTest('the store check runs before the contract check, so the store is named first', async () => {
  const first = message('orders.Placed', { shape: t.object({ id: t.string() }) });
  const second = message('orders.Placed', { shape: t.object({ id: t.string(), note: t.string() }) });
  const app = hubless();
  app.eventHandler(first, function firstHandler() {});
  app.eventHandler(second, function secondHandler() {}, { processingGroup: 'billing' });
  await assert.rejects(app.start(), (error) => {
    assert.ok(error instanceof ConfigurationError);
    assert.match(error.message, /message store/);
    assert.doesNotMatch(error.message, /different schemas/);
    return true;
  });
  await app.shutdown();
});

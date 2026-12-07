import assert from 'node:assert/strict';
import test from 'node:test';
import {
  App,
  EventStoreFailedError,
  EventStoreRejectedError,
  MemoryStore,
  message,
  NoTelemetry,
  t,
} from '../dist/index.js';
import { OUTBOX_SEND_TIMEOUT_MS, OutboxRelay } from '../dist/internal/outbox.js';
import { fakeClock } from './fake-clock.mjs';
import { RecordingTelemetry } from './recorder-telemetry.mjs';

const outboxTest = (name, fn) => test(name, { timeout: 10_000 }, fn);

const encoder = new TextEncoder();

const SETTINGS = {
  source: 'orders.events',
  service: 'orders-service',
  pollIntervalMs: 200,
  batchSize: 100,
  maxAttempts: 10,
  leaseMs: 120_000,
};

const OrderPlaced = message('orders.OrderPlaced', { shape: t.object({ orderId: t.string() }) });

function entry(n, overrides = {}) {
  return {
    id: `e-${n}`,
    type: 'orders.OrderPlaced',
    key: undefined,
    headers: {},
    payload: encoder.encode('{}'),
    createdAtMs: n,
    seq: n,
    attempts: 0,
    ...overrides,
  };
}

function stubEventStore(publish) {
  return {
    name: 'stub',
    capabilities: new Set(),
    supports: () => false,
    publish,
    async subscribe() {
      throw new Error('the stub does not subscribe');
    },
    admin() {
      throw new Error('the stub has no admin');
    },
    compare: () => 0,
  };
}

function newRelay({ clock, publish, telemetry = new NoTelemetry(), settings = {}, deps = {}, outbox }) {
  const store = new MemoryStore({ clock: () => clock.now() });
  const relay = new OutboxRelay(
    outbox ?? store.outbox,
    stubEventStore(publish),
    { ...SETTINGS, ...settings },
    { clock, telemetry, ...deps },
  );
  return { store, relay };
}

async function flush() {
  for (let index = 0; index < 6; index += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

outboxTest('claims in (createdAtMs, seq) order and publishes in it', async () => {
  const clock = fakeClock(1_000);
  const published = [];
  const { store, relay } = newRelay({ clock, publish: async (event) => published.push(event.id) });

  await store.outbox.appendNow(entry(3, { createdAtMs: 30, seq: 3 }));
  await store.outbox.appendNow(entry(1, { createdAtMs: 10, seq: 1 }));
  await store.outbox.appendNow(entry(2, { createdAtMs: 10, seq: 2 }));

  assert.equal(await relay.relayOnce(), 3);
  assert.deepEqual(published, ['e-1', 'e-2', 'e-3']);
  assert.equal(await store.outbox.pending(), 0);
});

outboxTest('a rejected entry is given up after one attempt and the batch continues', async () => {
  const clock = fakeClock(0);
  const published = [];
  const telemetry = new RecordingTelemetry();
  const { store, relay } = newRelay({
    clock,
    telemetry,
    publish: async (event) => {
      if (event.id === 'e-1') {
        throw new EventStoreRejectedError('the record is too large');
      }
      published.push(event.id);
    },
  });
  await store.outbox.appendNow(entry(1));
  await store.outbox.appendNow(entry(2));

  assert.equal(await relay.relayOnce(), 1);
  assert.deepEqual(published, ['e-2']);
  assert.equal(await store.outbox.pending(), 0);
  assert.deepEqual(telemetry.outbox, ['failed', 'ok']);
});

outboxTest('a failed attempt counts and ends the batch, retried first at the next claim', async () => {
  const clock = fakeClock(0);
  const published = [];
  const telemetry = new RecordingTelemetry();
  let failing = true;
  const { store, relay } = newRelay({
    clock,
    telemetry,
    publish: async (event) => {
      if (event.id === 'e-1' && failing) {
        throw new EventStoreFailedError('the broker is unreachable');
      }
      published.push(event.id);
    },
  });
  await store.outbox.appendNow(entry(1));
  await store.outbox.appendNow(entry(2));

  assert.equal(await relay.relayOnce(), 0);
  assert.deepEqual(published, []);
  assert.equal(await store.outbox.pending(), 2);

  failing = false;
  assert.equal(await relay.relayOnce(), 2);
  assert.deepEqual(published, ['e-1', 'e-2']);
  assert.deepEqual(telemetry.outbox, ['failed', 'ok', 'ok']);
});

outboxTest('an entry failing maxAttempts is given up and never claimed again', async () => {
  const clock = fakeClock(0);
  const telemetry = new RecordingTelemetry();
  const { store, relay } = newRelay({
    clock,
    telemetry,
    settings: { maxAttempts: 2 },
    publish: async () => {
      throw new EventStoreFailedError('still down');
    },
  });
  await store.outbox.appendNow(entry(1));

  assert.equal(await relay.relayOnce(), 0);
  assert.equal(await relay.relayOnce(), 0);
  assert.equal(await relay.relayOnce(), 0);
  assert.equal(await store.outbox.pending(), 0);
  assert.deepEqual(telemetry.outbox, ['failed', 'failed']);
});

outboxTest('the batch stops before its lease could run out under a send', async () => {
  const clock = fakeClock(1_000);
  const published = [];
  const { store, relay } = newRelay({
    clock,
    settings: { batchSize: 3, leaseMs: 120_000 },
    deps: { sendTimeoutMs: 45_000 },
    publish: async (event) => {
      published.push(event.id);
      clock.jump(40_000);
    },
  });
  await store.outbox.appendNow(entry(1));
  await store.outbox.appendNow(entry(2));
  await store.outbox.appendNow(entry(3));

  // claimed at 1000: a send may start until 1000 + (120000 - 45000) = 76000; the third would start at 81000.
  assert.equal(await relay.relayOnce(), 2);
  assert.deepEqual(published, ['e-1', 'e-2']);
  assert.equal(await store.outbox.pending(), 1);
});

outboxTest('publish then mark: a crash between them leaves the entry pending and it is published again', async () => {
  const clock = fakeClock(0);
  const published = [];
  const store = new MemoryStore({ clock: () => clock.now() });
  const publish = async (event) => published.push(event.id);
  const broken = {
    append: (value, tx) => store.outbox.append(value, tx),
    appendNow: (value) => store.outbox.appendNow(value),
    claim: (owner, leaseMs, limit) => store.outbox.claim(owner, leaseMs, limit),
    markSent: async () => {
      throw new Error('the process crashed before the mark');
    },
    markAttemptFailed: (id, error) => store.outbox.markAttemptFailed(id, error),
    markFailed: (id, error) => store.outbox.markFailed(id, error),
    purge: (sentBeforeMs) => store.outbox.purge(sentBeforeMs),
    pending: () => store.outbox.pending(),
    oldestPending: () => store.outbox.oldestPending(),
    onAppend: (wake) => store.outbox.onAppend(wake),
  };
  const first = new OutboxRelay(broken, stubEventStore(publish), SETTINGS, { clock, telemetry: new NoTelemetry() });
  const second = new OutboxRelay(store.outbox, stubEventStore(publish), SETTINGS, {
    clock,
    telemetry: new NoTelemetry(),
  });
  await store.outbox.appendNow(entry(1));

  await assert.rejects(first.relayOnce(), /crashed before the mark/);
  assert.equal(await store.outbox.pending(), 1);
  // The crashed relay's lease must pass before another instance may claim the entry.
  clock.advance(SETTINGS.leaseMs + 1);
  assert.equal(await second.relayOnce(), 1);
  assert.deepEqual(published, ['e-1', 'e-1']);
  assert.equal(await store.outbox.pending(), 0);
});

outboxTest(
  'a publish that never answers counts one failed attempt after 45 s and the relay keeps running',
  async () => {
    const clock = fakeClock(0);
    const published = [];
    const telemetry = new RecordingTelemetry();
    let hang = true;
    const { store, relay } = newRelay({
      clock,
      telemetry,
      publish: (event) => (hang ? new Promise(() => {}) : Promise.resolve(published.push(event.id))),
    });
    await store.outbox.appendNow(entry(1));

    const pending = relay.relayOnce();
    await flush();
    clock.advance(OUTBOX_SEND_TIMEOUT_MS);
    assert.equal(await pending, 0);
    assert.equal(await store.outbox.pending(), 1);
    assert.deepEqual(telemetry.outbox, ['failed']);

    hang = false;
    assert.equal(await relay.relayOnce(), 1);
    assert.deepEqual(published, ['e-1']);
  },
);

outboxTest('a hanging publish does not stop the relay for good', async () => {
  const clock = fakeClock(0);
  const published = [];
  let hang = true;
  const { store, relay } = newRelay({
    clock,
    publish: (event) => (hang ? new Promise(() => {}) : Promise.resolve(published.push(event.id))),
  });
  const controller = new AbortController();
  const running = relay.run(controller.signal);
  try {
    await flush();
    await store.outbox.appendNow(entry(1));
    await flush();
    clock.advance(OUTBOX_SEND_TIMEOUT_MS);
    await flush();
    assert.equal(await store.outbox.pending(), 1);

    hang = false;
    clock.advance(SETTINGS.pollIntervalMs);
    await flush();
    assert.deepEqual(published, ['e-1']);
  } finally {
    controller.abort();
    await running;
  }
});

outboxTest('a committed append wakes the relay at once', async () => {
  const clock = fakeClock(0);
  const published = [];
  const { store, relay } = newRelay({
    clock,
    settings: { pollIntervalMs: 60_000 },
    publish: async (event) => published.push(event.id),
  });
  const controller = new AbortController();
  const running = relay.run(controller.signal);
  try {
    await flush();
    await store.outbox.appendNow(entry(1));
    await flush();
    assert.deepEqual(published, ['e-1']);
  } finally {
    controller.abort();
    await running;
  }
});

outboxTest('a full batch is followed by the next poll at once', async () => {
  const clock = fakeClock(0);
  const published = [];
  const { store, relay } = newRelay({
    clock,
    settings: { batchSize: 2, pollIntervalMs: 60_000 },
    publish: async (event) => published.push(event.id),
  });
  await store.outbox.appendNow(entry(1));
  await store.outbox.appendNow(entry(2));
  await store.outbox.appendNow(entry(3));
  const controller = new AbortController();
  const running = relay.run(controller.signal);
  try {
    await flush();
    assert.deepEqual(published, ['e-1', 'e-2', 'e-3']);
  } finally {
    controller.abort();
    await running;
  }
});

outboxTest('the outbox gauges are counted only when the telemetry asks for them', async () => {
  const countingClock = fakeClock(1_000);
  const counting = new RecordingTelemetry();
  counting.countsOutbox = true;
  const countingStore = new MemoryStore({ clock: () => countingClock.now() });
  const countingApp = new App(
    { service: 'orders-service', instance: 'instance-1', address: '', outboxPollIntervalMs: 60_000 },
    {
      clock: countingClock,
      store: countingStore,
      eventStore: stubEventStore(async () => {
        throw new EventStoreFailedError('down');
      }),
      telemetry: counting,
    },
  );
  try {
    await countingApp.start();
    await countingApp.publish(OrderPlaced({ orderId: 'o-1' }));
    await flush();
    countingClock.jump(5_000);
    const counted = counting.gauges();
    assert.equal(counted.outboxCounted, true);
    assert.equal(counted.outboxPending, 1);
    assert.equal(counted.outboxOldestAgeSeconds, 5);
  } finally {
    await countingApp.stop();
  }

  const plainClock = fakeClock(1_000);
  const plain = new RecordingTelemetry();
  const plainStore = new MemoryStore({ clock: () => plainClock.now() });
  const plainApp = new App(
    { service: 'orders-service', instance: 'instance-1', address: '', outboxPollIntervalMs: 60_000 },
    {
      clock: plainClock,
      store: plainStore,
      eventStore: stubEventStore(async () => {
        throw new EventStoreFailedError('down');
      }),
      telemetry: plain,
    },
  );
  try {
    await plainApp.start();
    await plainApp.publish(OrderPlaced({ orderId: 'o-1' }));
    await flush();
    const uncounted = plain.gauges();
    assert.equal(uncounted.outboxCounted, false);
    assert.equal(uncounted.outboxPending, 0);
    assert.equal(uncounted.outboxOldestAgeSeconds, 0);
  } finally {
    await plainApp.stop();
  }
});

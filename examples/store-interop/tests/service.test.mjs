/**
 * The probe's settings, the App it registers per family, and the four level-2 commands, on the
 * in-memory stores: no Docker, no broker, no hub.
 */

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

import { MemoryEventStore, MemoryStore } from 'snodra-messaging';
import {
  Publish,
  PublishRaw,
  PublishRawReply,
  PublishReply,
  State,
  StateReply,
  Who,
  WhoReply,
} from '../dist/messages.js';
import { buildProbes, instanceName, settingsFromEnvironment, subscriptionName } from '../dist/service.js';

const probeTest = (name, fn) => test(name, { timeout: 15_000 }, fn);

const SETTINGS = {
  INTEROP_RUN: 'run1',
  INTEROP_LANGUAGE: 'typescript',
  INTEROP_FAMILIES: 'kafka',
  INTEROP_KAFKA_BOOTSTRAP: 'kafka:9092',
};

/** The environment of one run, with `overrides` applied. */
function env(overrides = {}) {
  return { ...SETTINGS, ...overrides };
}

/** A memory event store named like the family's add-on, recording what the probe does with it. */
function recordingEventStore(name) {
  const state = { subscriptions: [], publishes: [] };
  const inner = new MemoryEventStore();
  const store = new Proxy(inner, {
    get(target, property) {
      if (property === 'name') {
        return name;
      }
      if (property === 'subscribe') {
        return async (spec) => {
          state.subscriptions.push(spec);
          return target.subscribe(spec);
        };
      }
      if (property === 'publish') {
        return async (event) => {
          state.publishes.push(event);
          return target.publish(event);
        };
      }
      const value = Reflect.get(target, property, target);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  return { store, state };
}

/** The memory message store named like the family's add-on. */
function recordingMessageStore(name) {
  const inner = new MemoryStore();
  return new Proxy(inner, {
    get(target, property) {
      if (property === 'name') {
        return name;
      }
      const value = Reflect.get(target, property, target);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

/** One probe on the in-memory pair, hubless, with the event store it runs on. */
function probeOnMemory(family, storeName, eventStoreName) {
  const settings = settingsFromEnvironment(env());
  const eventStore = recordingEventStore(eventStoreName);
  const [probe] = buildProbes(settings, {
    hubEnabled: false,
    stores: () => ({
      store: recordingMessageStore(storeName),
      eventStore: eventStore.store,
      database: null,
    }),
  });
  assert.equal(probe.family.name, family);
  return { probe, state: eventStore.state, settings };
}

async function waitFor(done, what, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (!done()) {
    if (Date.now() > deadline) {
      assert.fail(`timed out waiting for ${what}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

test('the settings read the run, the language, the families and the endpoints', () => {
  const settings = settingsFromEnvironment(
    env({
      INTEROP_FAMILIES: 'kafka,postgres',
      INTEROP_POSTGRES_URL: 'postgresql://snodra:snodra@postgres:5432/snodra_interop_run1',
    }),
  );
  assert.equal(settings.language, 'typescript');
  assert.equal(settings.run, 'run1');
  assert.deepEqual(settings.families, ['kafka', 'postgres']);
  assert.equal(settings.hub, 'hub:7000');
  assert.equal(settings.kafkaBootstrap, 'kafka:9092');
  assert.equal(settings.sqlDatabase, 'snodra_interop_run1');
  assert.equal(settings.mongoDatabase, 'snodra_interop_run1');
  assert.equal(settings.rabbitmqPort, 5552);
  assert.equal(settings.statusIntervalMs, 5000);
});

test('a blank or malformed setting is refused, naming itself', () => {
  assert.throws(() => settingsFromEnvironment(env({ INTEROP_RUN: '' })), /INTEROP_RUN is required/);
  assert.throws(() => settingsFromEnvironment(env({ INTEROP_RUN: 'Run-1' })), /INTEROP_RUN .* lowercase/);
  assert.throws(() => settingsFromEnvironment(env({ INTEROP_LANGUAGE: '' })), /INTEROP_LANGUAGE is required/);
  assert.throws(
    () => settingsFromEnvironment(env({ INTEROP_LANGUAGE: '1ts' })),
    /INTEROP_LANGUAGE .* starting with a letter/,
  );
  assert.throws(() => settingsFromEnvironment(env({ INTEROP_FAMILIES: ',' })), /names no family/);
  assert.throws(() => settingsFromEnvironment(env({ INTEROP_FAMILIES: 'kafka,nope' })), /unknown family/);
  assert.throws(
    () => settingsFromEnvironment(env({ INTEROP_FAMILIES: 'postgres' })),
    /INTEROP_POSTGRES_URL is required/,
  );
  assert.throws(
    () =>
      settingsFromEnvironment(
        env({
          INTEROP_FAMILIES: 'postgres',
          INTEROP_POSTGRES_URL: 'postgresql://snodra:snodra@postgres:5432/another',
        }),
      ),
    /not the run's database/,
  );
  assert.throws(() => settingsFromEnvironment(env({ INTEROP_FAMILIES: 'mongo' })), /INTEROP_MONGO_URI is required/);
  assert.throws(() => settingsFromEnvironment(env({ INTEROP_RABBITMQ_PORT: '70000' })), /is not a port/);
  assert.throws(
    () => settingsFromEnvironment(env({ SNODRA_SERVER_STATUS_INTERVAL_MS: '0' })),
    /positive number of milliseconds/,
  );
});

test("the commands declare the profile's shared schema documents byte for byte", () => {
  const settings = settingsFromEnvironment(env());
  const [probe] = buildProbes(settings, {
    hubEnabled: false,
    stores: () => ({
      store: recordingMessageStore('memory'),
      eventStore: recordingEventStore('kafka').store,
      database: null,
    }),
  });
  const contracts = probe.app.contracts();
  assert.deepEqual(
    contracts.messages.map((contract) => contract.type),
    ['orders.interop.Publish', 'orders.interop.PublishRaw', 'orders.interop.State', 'orders.interop.Who'],
  );
  for (const contract of contracts.messages) {
    assert.equal(contract.schemaOverride, true, `${contract.type} declares an override`);
    assert.equal(contract.payloadVersion, 1);
    assert.equal(contract.responseVersion, 1);
    const name = contract.type;
    const file = new URL(`../schemas/${name}.v1.schema.json`, import.meta.url);
    assert.deepEqual(Buffer.from(contract.payloadSchema), readFileSync(file), `${contract.type}'s payload document`);
    const response = new URL(`../schemas/${name}.Response.v1.schema.json`, import.meta.url);
    assert.deepEqual(
      Buffer.from(contract.responseSchema),
      readFileSync(response),
      `${contract.type}'s response document`,
    );
  }
});

probeTest('the probe registers its instance and subscription and answers Who', async () => {
  const { probe, state, settings } = probeOnMemory('kafka', 'memory', 'kafka');
  await probe.start();
  try {
    assert.deepEqual(await probe.app.send(Who({}), WhoReply), {
      instance: instanceName('typescript', 'kafka'),
      language: 'typescript',
      family: 'kafka',
    });
    assert.deepEqual(
      state.subscriptions.map((spec) => spec.name),
      [subscriptionName('kafka')],
    );
    assert.equal(instanceName('typescript', 'kafka'), 'typescript-kafka');
    assert.equal(subscriptionName('kafka'), 'store-interop.interop-kafka');
    const reply = await probe.app.send(State({ markers: [] }), StateReply);
    assert.equal(reply.instance, 'typescript-kafka');
    assert.equal(reply.language, 'typescript');
    assert.equal(reply.family, 'kafka');
    assert.equal(reply.run, settings.run);
    assert.equal(reply.store, 'memory');
    assert.equal(reply.eventStore, 'kafka');
    assert.equal(reply.source, 'snodra.interop.run1.kafka');
    assert.equal(reply.subscription, 'store-interop.interop-kafka');
    assert.equal(reply.database, null);
    assert.equal(reply.outboxPending, 0);
    assert.deepEqual(reply.deliveries, []);
    assert.deepEqual(reply.markers, {});
  } finally {
    await probe.stop();
  }
});

probeTest('Publish appends to the outbox and the consumer records the delivery', async () => {
  const { probe } = probeOnMemory('kafka', 'memory', 'kafka');
  await probe.start();
  try {
    const reply = await probe.app.send(
      Publish({ family: 'kafka', publisher: 'typescript', run: 'run1', count: 2, keys: ['a', 'b'] }),
      PublishReply,
    );
    assert.equal(reply.instance, 'typescript-kafka');
    assert.equal(reply.ids.length, 2);
    await waitFor(
      () => probe.ledger.snapshot().handled === 2,
      'the relay to publish both events and the consumer to handle them',
    );
    const state = await probe.app.send(State({ markers: reply.ids }), StateReply);
    assert.equal(state.outboxPending, 0);
    assert.equal(state.handled, 2);
    assert.equal(state.duplicates, 0);
    assert.equal(state.deliveries.length, 2);
    for (const delivery of state.deliveries) {
      assert.equal(delivery.outcome, 'handled');
      assert.equal(delivery.publisher, 'typescript');
      assert.ok(delivery.segment !== '');
      assert.ok(delivery.position !== '');
    }
    assert.deepEqual(state.markers, { [reply.ids[0]]: true, [reply.ids[1]]: true });
  } finally {
    await probe.stop();
  }
});

probeTest('PublishRaw publishes through the event store and the consumer records the delivery', async () => {
  const { probe, state } = probeOnMemory('kafka', 'memory', 'kafka');
  await probe.start();
  try {
    const reply = await probe.app.send(
      PublishRaw({ family: 'kafka', publisher: 'go', run: 'run1', ids: ['raw-1'], keys: ['a'] }),
      PublishRawReply,
    );
    assert.deepEqual(reply, { instance: 'typescript-kafka', published: ['raw-1'] });
    assert.equal(state.publishes.length, 1);
    assert.equal(state.publishes[0].id, 'raw-1');
    assert.equal(state.publishes[0].type, 'orders.OrderPlaced');
    assert.equal(state.publishes[0].source, 'snodra.interop.run1.kafka');
    await waitFor(() => probe.ledger.snapshot().handled === 1, 'the consumer to handle the raw event');
    const delivery = probe.ledger.snapshot().deliveries[0];
    assert.equal(delivery.id, 'raw-1');
    assert.equal(delivery.publisher, 'go');
  } finally {
    await probe.stop();
  }
});

probeTest('a command of another family or run is refused', async () => {
  const { probe } = probeOnMemory('kafka', 'memory', 'kafka');
  await probe.start();
  try {
    await assert.rejects(
      probe.app.send(
        Publish({ family: 'mongo', publisher: 'typescript', run: 'run1', count: 1, keys: ['a'] }),
        PublishReply,
      ),
      /this instance is the kafka family, not mongo/,
    );
    await assert.rejects(
      probe.app.send(
        Publish({ family: 'kafka', publisher: 'typescript', run: 'run2', count: 1, keys: ['a'] }),
        PublishReply,
      ),
      /belongs to run run1, not run2/,
    );
  } finally {
    await probe.stop();
  }
});

probeTest('the database family reports the run database and the add-on names', async () => {
  const settings = settingsFromEnvironment(
    env({
      INTEROP_FAMILIES: 'postgres',
      INTEROP_POSTGRES_URL: 'postgresql://snodra:snodra@postgres:5432/snodra_interop_run1',
    }),
  );
  const [probe] = buildProbes(settings, {
    hubEnabled: false,
    stores: () => ({
      store: recordingMessageStore('postgres'),
      eventStore: recordingEventStore('kafka').store,
      database: settings.sqlDatabase,
    }),
  });
  await probe.start();
  try {
    const state = await probe.app.send(State({}), StateReply);
    assert.equal(state.store, 'postgres');
    assert.equal(state.eventStore, 'kafka');
    assert.equal(state.database, 'snodra_interop_run1');
    assert.equal(state.source, 'snodra.interop.run1.postgres');
    assert.equal(state.subscription, 'store-interop.interop-postgres');
  } finally {
    await probe.stop();
  }
});

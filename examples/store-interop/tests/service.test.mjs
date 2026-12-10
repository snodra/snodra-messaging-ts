/**
 * The probe's settings, the App it registers per family, the four level-2 commands and the level-3
 * processor-control surface, on the in-memory stores: no Docker, no broker, no hub.
 */

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

import { MemoryEventStore, MemoryStore } from 'snodra-messaging';
import { ControlRequest } from '../../../packages/snodra-messaging/dist/hubpb/hub.js';
import {
  Allow,
  AllowReply,
  ControlSet,
  ControlSetReply,
  Poison,
  PoisonReply,
  Publish,
  PublishRaw,
  PublishRawReply,
  PublishReply,
  State,
  StateReply,
  Who,
  WhoReply,
} from '../dist/messages.js';
import {
  buildProbes,
  deadLetterModeOf,
  instanceName,
  processorName,
  settingsFromEnvironment,
  subscriptionName,
} from '../dist/service.js';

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
function recordingEventStore(name, options = {}) {
  const state = { subscriptions: [], publishes: [] };
  const inner = new MemoryEventStore();
  const capabilities = options.nativeDeadLetter
    ? new Set([...inner.capabilities, 'native-dead-letter'])
    : inner.capabilities;
  const store = new Proxy(inner, {
    get(target, property) {
      if (property === 'name') {
        return name;
      }
      if (property === 'capabilities') {
        return capabilities;
      }
      if (property === 'supports') {
        return (capability) => capabilities.has(capability);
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

/** Waits for the asynchronous `done`, failing after `timeoutMs`. */
async function waitUntil(done, what, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  while (!(await done())) {
    if (Date.now() > deadline) {
      assert.fail(`timed out waiting for ${what}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

/** A sink connection for the App's control plane: what it answers is pushed into `sent`. */
function controlSink() {
  return {
    sent: [],
    send(frame) {
      this.sent.push(frame);
    },
  };
}

/** Waits for the reply to `controlId` the App's control plane sent on `connection`. */
async function controlReply(connection, controlId) {
  await waitFor(
    () => connection.sent.some((frame) => frame.message?.controlReply?.controlId === controlId),
    `the reply to ${controlId}`,
  );
  return connection.sent.find((frame) => frame.message?.controlReply?.controlId === controlId).message.controlReply;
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
    [
      'orders.interop.Allow',
      'orders.interop.ControlSet',
      'orders.interop.Poison',
      'orders.interop.Publish',
      'orders.interop.PublishRaw',
      'orders.interop.State',
      'orders.interop.Who',
    ],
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

// --- the level-3 processor-control surface ---

probeTest('ControlSet pauses the processor through the store and State reports the live control', async () => {
  const { probe } = probeOnMemory('kafka', 'memory', 'kafka');
  await probe.start();
  try {
    const reply = await probe.app.send(
      ControlSet({ family: 'kafka', run: 'run1', paused: true, by: 'probe' }),
      ControlSetReply,
    );
    assert.deepEqual(reply, { instance: 'typescript-kafka', paused: true, pausedBy: 'probe' });
    const paused = await probe.store.control.get(processorName('kafka'));
    assert.equal(paused.paused, true);
    assert.equal(paused.pausedBy, 'probe');

    let state = await probe.app.send(State({}), StateReply);
    assert.equal(state.paused, true);
    assert.equal(state.pausedBy, 'probe');
    assert.equal(state.operationId, null);
    assert.deepEqual(state.replay, []);
    assert.deepEqual(state.deadLetters, []);
    assert.equal(state.deadLetterTotal, 0);

    const resumed = await probe.app.send(
      ControlSet({ family: 'kafka', run: 'run1', paused: false, by: 'probe' }),
      ControlSetReply,
    );
    assert.deepEqual(resumed, { instance: 'typescript-kafka', paused: false, pausedBy: null });
    state = await probe.app.send(State({}), StateReply);
    assert.equal(state.paused, false);
    assert.equal(state.pausedBy, null);

    await assert.rejects(
      probe.app.send(ControlSet({ family: 'kafka', run: 'run1', paused: true, by: '' }), ControlSetReply),
      /by is required/,
    );
  } finally {
    await probe.stop();
  }
});

probeTest('a Poison event is rejected until Allow and parks a letter in collection mode', async () => {
  const { probe } = probeOnMemory('kafka', 'memory', 'kafka');
  const processor = processorName('kafka');
  await probe.start();
  try {
    const published = await probe.app.send(
      Poison({ family: 'kafka', publisher: 'typescript', run: 'run1', id: 'poison-1', key: 'a' }),
      PoisonReply,
    );
    assert.deepEqual(published, { instance: 'typescript-kafka', published: 'poison-1' });

    await waitUntil(
      async () => (await probe.store.deadLetters.count(processor)) === 1,
      'the poison event to exhaust its attempts and park a letter',
    );
    assert.equal(probe.ledger.snapshot().handled, 0, 'the poison handler never committed');

    let state = await probe.app.send(State({}), StateReply);
    assert.equal(state.deadLetterTotal, 1);
    assert.equal(state.deadLetters.length, 1);
    assert.equal(state.deadLetters[0].eventId, 'poison-1');
    assert.equal(state.deadLetters[0].reason, 'HANDLER_FAILED');
    assert.ok(state.deadLetters[0].attempts >= 1);
    assert.deepEqual(state.dlt, []);
    assert.equal(state.dltTotal, 0);

    const [letter] = await probe.store.deadLetters.list(processor);
    const allowed = await probe.app.send(Allow({ family: 'kafka', run: 'run1', ids: ['poison-1'] }), AllowReply);
    assert.deepEqual(allowed, { instance: 'typescript-kafka', allowed: 1 });

    const connection = controlSink();
    const plane = probe.app.controlPlaneForTest();
    plane.handle(
      ControlRequest.create({
        controlId: 'retry',
        processor,
        action: { $case: 'deadLetterRetry', deadLetterRetry: { letterId: letter.id } },
      }),
      connection,
    );
    const retried = await controlReply(connection, 'retry');
    assert.equal(retried.result.$case, 'retry');
    assert.equal(retried.result.retry.result, 'Retried');
    assert.equal(probe.ledger.snapshot().handled, 1);
    state = await probe.app.send(State({}), StateReply);
    assert.equal(state.deadLetterTotal, 0);
  } finally {
    await probe.stop();
  }
});

probeTest('a reset runs the family reset handler, replays, and skips the opt-out handler', async () => {
  const { probe } = probeOnMemory('kafka', 'memory', 'kafka');
  const processor = processorName('kafka');
  await probe.start();
  try {
    await probe.app.send(
      Publish({ family: 'kafka', publisher: 'typescript', run: 'run1', count: 1, keys: ['a'] }),
      PublishReply,
    );
    await waitUntil(() => probe.ledger.snapshot().handled === 1, 'the delivery to be handled');
    let state = await probe.app.send(State({}), StateReply);
    assert.equal(state.optedOut, 1, 'the opt-out handler counts a live delivery');

    const connection = controlSink();
    const plane = probe.app.controlPlaneForTest();
    plane.handle(
      ControlRequest.create({
        controlId: 'prepare',
        processor,
        action: { $case: 'resetPrepare', resetPrepare: { operationId: 'op-1', leaseMs: 6_000n } },
      }),
      connection,
    );
    assert.equal((await controlReply(connection, 'prepare')).result.$case, 'ok');
    plane.handle(
      ControlRequest.create({
        controlId: 'execute',
        processor,
        action: {
          $case: 'resetExecute',
          resetExecute: { operationId: 'op-1', target: { to: { $case: 'earliest', earliest: true } } },
        },
      }),
      connection,
    );
    const executed = await controlReply(connection, 'execute');
    assert.equal(executed.result.$case, 'reset');
    assert.ok(executed.result.reset.resetHandlers >= 1, 'the reset report names the handler');
    assert.equal(probe.resets.length, 1);
    assert.equal(probe.resets[0].processor, processor);
    assert.equal(probe.resets[0].operationId, 'op-1');
    assert.ok(probe.resets[0].ranges.length > 0, 'the reset replays a range');

    state = await probe.app.send(State({}), StateReply);
    assert.equal(state.operationId, 'op-1');
    assert.equal(state.replay.length, probe.resets[0].ranges.length);
    assert.equal(state.replay[0].segment, probe.resets[0].ranges[0].segment);
    assert.equal(state.replay[0].from, probe.resets[0].ranges[0].start);
    assert.equal(state.replay[0].until, probe.resets[0].ranges[0].until);

    plane.handle(
      ControlRequest.create({
        controlId: 'finish',
        processor,
        action: { $case: 'resetFinish', resetFinish: { operationId: 'op-1', aborted: false } },
      }),
      connection,
    );
    assert.equal((await controlReply(connection, 'finish')).result.$case, 'ok');
    await waitUntil(() => probe.ledger.snapshot().handled === 2, 'the replay to deliver the event again');
    await waitUntil(async () => {
      const now = await probe.app.send(State({}), StateReply);
      return now.replay.length === 0;
    }, 'the replay range to close once the replay is caught up');
    state = await probe.app.send(State({}), StateReply);
    assert.equal(state.optedOut, 1, 'a replay does not run the opt-out handler again');
    assert.equal(state.operationId, null);
    assert.deepEqual(state.replay, []);
  } finally {
    await probe.stop();
  }
});

probeTest('the rabbitmq family dead-letters to the event store and the probe records the dlt event', async () => {
  assert.equal(deadLetterModeOf('rabbitmq'), 'event-store');
  assert.equal(deadLetterModeOf('kafka'), 'collection');
  const settings = settingsFromEnvironment(env({ INTEROP_FAMILIES: 'rabbitmq' }));
  const eventStore = recordingEventStore('rabbitmq-streams', { nativeDeadLetter: true });
  const [probe] = buildProbes(settings, {
    hubEnabled: false,
    stores: () => ({
      store: recordingMessageStore('memory'),
      eventStore: eventStore.store,
      database: null,
    }),
  });
  await probe.start();
  try {
    assert.deepEqual(
      eventStore.state.subscriptions.map((spec) => spec.name),
      [subscriptionName('rabbitmq'), 'store-interop.interop-rabbitmq-dlt-typescript'],
    );
    assert.equal(eventStore.state.subscriptions[1].source, 'snodra.interop.run1.rabbitmq.dlt');

    const published = await probe.app.send(
      Poison({ family: 'rabbitmq', publisher: 'typescript', run: 'run1', id: 'poison-dlt', key: 'a' }),
      PoisonReply,
    );
    assert.deepEqual(published, { instance: 'typescript-rabbitmq', published: 'poison-dlt' });
    await waitUntil(async () => {
      const state = await probe.app.send(State({}), StateReply);
      return state.dltTotal === 1;
    }, 'the consumer to publish the record to the dead-letter source');

    const state = await probe.app.send(State({}), StateReply);
    assert.equal(state.deadLetterTotal, 0, 'the event-store mode parks no letter in the message store');
    assert.deepEqual(state.deadLetters, []);
    assert.equal(state.dlt.length, 1);
    const [event] = state.dlt;
    assert.equal(event.id, 'poison-dlt');
    assert.equal(event.type, 'orders.OrderPlaced');
    assert.equal(event.key, 'a');
    assert.ok(event.segment !== '');
    assert.ok(event.position !== '');
    assert.equal(event.headers['snodra-dlt-processor'], processorName('rabbitmq'));
    assert.equal(event.headers['snodra-dlt-reason'], 'HANDLER_FAILED');
    assert.equal(event.headers['snodra-dlt-original-topic'], 'snodra.interop.run1.rabbitmq');
    assert.equal(event.payload.id, 'poison-dlt');
    assert.equal(event.payload.poison, true);
  } finally {
    await probe.stop();
  }
});

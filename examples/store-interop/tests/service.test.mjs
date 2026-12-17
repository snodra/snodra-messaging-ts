/**
 * The probe's settings, the App it registers per family, the four level-2 commands, the level-3
 * processor-control surface and the level-4 saga surface, on the in-memory stores: no Docker, no
 * broker, no hub.
 */

import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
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
  SagaDispatch,
  SagaDispatchReply,
  SagaFail,
  SagaFailReply,
  SagaLease,
  SagaLeaseReply,
  SagaNotice,
  SagaNoticeReply,
  SagaPublish,
  SagaPublishReply,
  SagaRelease,
  SagaReleaseReply,
  SagaSlowStarted,
  SagaSlowStartedReply,
  SagaState,
  SagaStateReply,
  State,
  StateReply,
  Who,
  WhoReply,
} from '../dist/messages.js';
import {
  buildProbes,
  deadLetterModeOf,
  instanceName,
  noticeWatchName,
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
function probeOnMemory(family, storeName, eventStoreName, options = {}) {
  const settings = settingsFromEnvironment(env());
  const eventStore = recordingEventStore(eventStoreName);
  const [probe] = buildProbes(settings, {
    hubEnabled: false,
    stores: () => ({
      store: recordingMessageStore(storeName),
      eventStore: eventStore.store,
      database: null,
    }),
    ...options,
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
      'orders.interop.SagaDispatch',
      'orders.interop.SagaFail',
      'orders.interop.SagaLease',
      'orders.interop.SagaNotice',
      'orders.interop.SagaPublish',
      'orders.interop.SagaRelease',
      'orders.interop.SagaSlow',
      'orders.interop.SagaState',
      'orders.interop.State',
      'orders.interop.Who',
    ],
  );
  const files = readdirSync(new URL('../schemas/', import.meta.url)).filter((name) => name.endsWith('.schema.json'));
  assert.equal(files.length, 30, 'the 30 shared files of interop/stores/schemas');
  const used = new Set();
  for (const contract of contracts.messages) {
    assert.equal(contract.schemaOverride, true, `${contract.type} declares an override`);
    assert.equal(contract.payloadVersion, 1);
    assert.equal(contract.responseVersion, 1);
    const name = contract.type;
    const payloadFile = `${name}.v1.schema.json`;
    const responseFile = `${name}.Response.v1.schema.json`;
    const file = new URL(`../schemas/${payloadFile}`, import.meta.url);
    assert.deepEqual(Buffer.from(contract.payloadSchema), readFileSync(file), `${contract.type}'s payload document`);
    const response = new URL(`../schemas/${responseFile}`, import.meta.url);
    assert.deepEqual(
      Buffer.from(contract.responseSchema),
      readFileSync(response),
      `${contract.type}'s response document`,
    );
    used.add(payloadFile);
    used.add(responseFile);
  }
  assert.deepEqual([...used].sort(), [...files].sort(), 'every shared file is declared by a contract');
});

// The generated event documents of the Go and Python probes, as their Registers declare them (the
// saga events have no shared file). Captured on 2026-12-12 from snodra-messaging-go commit c229368
// (examples/store-interop), by a throwaway test in a copy of that directory whose go.mod replaces
// the five snodra modules with the local checkout: `newProbe(settings, familyKafka, ...)` then
// `p.app.Contracts()` printing each `Events[i].Schema`, run with
// `GOWORK=off GOFLAGS=-mod=mod go test -run TestCaptureEventContracts -count=1 -v .` (Go 1.27).
// snodra-messaging-python d656cf8 generates the same documents (`Probe(...).app.contracts().events`,
// serialized with sorted keys and no whitespace). TypeScript writes an absent optional field as
// JSON null, so its OrderPlaced `poison` document allows null (`anyOf`); the probes' Go omitempty
// bool and Python default bool stay non-nullable.
const EVENT_DOCUMENTS = {
  'orders.OrderPlaced':
    '{"$schema":"https://json-schema.org/draft/2020-12/schema","properties":{"family":{"type":"string"},"id":{"type":"string"},"key":{"type":"string"},"poison":{"anyOf":[{"type":"boolean"},{"type":"null"}]},"publisher":{"type":"string"},"run":{"type":"string"},"seq":{"type":"integer"}},"required":["family","id","key","publisher","run","seq"],"title":"orders.OrderPlaced","type":"object"}',
  'orders.interop.SagaAdvanced':
    '{"$schema":"https://json-schema.org/draft/2020-12/schema","properties":{"family":{"type":"string"},"mode":{"type":"string"},"orderId":{"type":"string"},"run":{"type":"string"}},"required":["family","mode","orderId","run"],"title":"orders.interop.SagaAdvanced","type":"object"}',
  'orders.interop.SagaStarted':
    '{"$schema":"https://json-schema.org/draft/2020-12/schema","properties":{"deadlineDelayMs":{"anyOf":[{"type":"integer"},{"type":"null"}]},"family":{"type":"string"},"mode":{"type":"string"},"orderId":{"type":"string"},"run":{"type":"string"}},"required":["family","mode","orderId","run"],"title":"orders.interop.SagaStarted","type":"object"}',
};

test("the consumed events' generated documents follow the probes' rules and allow null optional poison", () => {
  const settings = settingsFromEnvironment(env());
  const [probe] = buildProbes(settings, {
    hubEnabled: false,
    stores: () => ({
      store: recordingMessageStore('memory'),
      eventStore: recordingEventStore('kafka').store,
      database: null,
    }),
  });
  const events = probe.app.contracts().events;
  assert.deepEqual(
    events.map((contract) => contract.type),
    Object.keys(EVENT_DOCUMENTS),
    'the saga events and OrderPlaced; the local SagaCommandFailed notice has no contract',
  );
  for (const contract of events) {
    assert.equal(contract.version, 1, contract.type);
    assert.equal(contract.schemaOverride, false, `${contract.type} is generated, not overridden`);
    assert.equal(Buffer.from(contract.schema).toString('utf8'), EVENT_DOCUMENTS[contract.type], contract.type);
  }
});

probeTest('the probe registers its instance and subscription and answers Who', async () => {
  const { probe, state, settings } = probeOnMemory('kafka', 'memory', 'kafka');
  await probe.start();
  try {
    assert.deepEqual(await probe.app.commands.send(Who({}), WhoReply), {
      instance: instanceName('typescript', 'kafka'),
      language: 'typescript',
      family: 'kafka',
    });
    assert.deepEqual(state.subscriptions.map((spec) => spec.name).sort(), [
      'store-interop.default',
      subscriptionName('kafka'),
      noticeWatchName('kafka', 'typescript'),
    ]);
    assert.equal(noticeWatchName('kafka', 'typescript'), 'store-interop.interop-kafka-notice-typescript');
    for (const spec of state.subscriptions) {
      assert.equal(spec.source, 'snodra.interop.run1.kafka', `${spec.name} reads the family source`);
    }
    assert.equal(instanceName('typescript', 'kafka'), 'typescript-kafka');
    assert.equal(subscriptionName('kafka'), 'store-interop.interop-kafka');
    const reply = await probe.app.commands.send(State({ markers: [] }), StateReply);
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
    const reply = await probe.app.commands.send(
      Publish({ family: 'kafka', publisher: 'typescript', run: 'run1', count: 2, keys: ['a', 'b'] }),
      PublishReply,
    );
    assert.equal(reply.instance, 'typescript-kafka');
    assert.equal(reply.ids.length, 2);
    await waitFor(
      () => probe.ledger.snapshot().handled === 2,
      'the relay to publish both events and the consumer to handle them',
    );
    const state = await probe.app.commands.send(State({ markers: reply.ids }), StateReply);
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
    const reply = await probe.app.commands.send(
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
      probe.app.commands.send(
        Publish({ family: 'mongo', publisher: 'typescript', run: 'run1', count: 1, keys: ['a'] }),
        PublishReply,
      ),
      /this instance is the kafka family, not mongo/,
    );
    await assert.rejects(
      probe.app.commands.send(
        Publish({ family: 'kafka', publisher: 'typescript', run: 'run2', count: 1, keys: ['a'] }),
        PublishReply,
      ),
      /belongs to run run1, not run2/,
    );
  } finally {
    await probe.stop();
  }
});

probeTest('a refusal answers INVALID_REQUEST, as the Go and Python probes do', async () => {
  const { probe } = probeOnMemory('kafka', 'memory', 'kafka');
  await probe.start();
  try {
    await assert.rejects(
      probe.app.commands.send(
        Publish({ family: 'mongo', publisher: 'typescript', run: 'run1', count: 1, keys: ['a'] }),
        PublishReply,
      ),
      (error) => error.code === 'INVALID_REQUEST' && /not mongo/.test(error.message),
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
    const state = await probe.app.commands.send(State({}), StateReply);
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
    const reply = await probe.app.commands.send(
      ControlSet({ family: 'kafka', run: 'run1', paused: true, by: 'probe' }),
      ControlSetReply,
    );
    assert.deepEqual(reply, { instance: 'typescript-kafka', paused: true, pausedBy: 'probe' });
    const paused = await probe.store.control.get(processorName('kafka'));
    assert.equal(paused.paused, true);
    assert.equal(paused.pausedBy, 'probe');

    let state = await probe.app.commands.send(State({}), StateReply);
    assert.equal(state.paused, true);
    assert.equal(state.pausedBy, 'probe');
    assert.equal(state.operationId, null);
    assert.deepEqual(state.replay, []);
    assert.deepEqual(state.deadLetters, []);
    assert.equal(state.deadLetterTotal, 0);

    const resumed = await probe.app.commands.send(
      ControlSet({ family: 'kafka', run: 'run1', paused: false, by: 'probe' }),
      ControlSetReply,
    );
    assert.deepEqual(resumed, { instance: 'typescript-kafka', paused: false, pausedBy: null });
    state = await probe.app.commands.send(State({}), StateReply);
    assert.equal(state.paused, false);
    assert.equal(state.pausedBy, null);

    await assert.rejects(
      probe.app.commands.send(ControlSet({ family: 'kafka', run: 'run1', paused: true, by: '' }), ControlSetReply),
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
    const published = await probe.app.commands.send(
      Poison({ family: 'kafka', publisher: 'typescript', run: 'run1', id: 'poison-1', key: 'a' }),
      PoisonReply,
    );
    assert.deepEqual(published, { instance: 'typescript-kafka', published: 'poison-1' });

    await waitUntil(
      async () => (await probe.store.deadLetters.count(processor)) === 1,
      'the poison event to exhaust its attempts and park a letter',
    );
    assert.equal(probe.ledger.snapshot().handled, 0, 'the poison handler never committed');

    let state = await probe.app.commands.send(State({}), StateReply);
    assert.equal(state.deadLetterTotal, 1);
    assert.equal(state.deadLetters.length, 1);
    assert.equal(state.deadLetters[0].eventId, 'poison-1');
    assert.equal(state.deadLetters[0].reason, 'HANDLER_FAILED');
    assert.ok(state.deadLetters[0].attempts >= 1);
    assert.deepEqual(state.dlt, []);
    assert.equal(state.dltTotal, 0);

    const [letter] = await probe.store.deadLetters.list(processor);
    const allowed = await probe.app.commands.send(
      Allow({ family: 'kafka', run: 'run1', ids: ['poison-1'] }),
      AllowReply,
    );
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
    state = await probe.app.commands.send(State({}), StateReply);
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
    await probe.app.commands.send(
      Publish({ family: 'kafka', publisher: 'typescript', run: 'run1', count: 1, keys: ['a'] }),
      PublishReply,
    );
    await waitUntil(() => probe.ledger.snapshot().handled === 1, 'the delivery to be handled');
    let state = await probe.app.commands.send(State({}), StateReply);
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

    state = await probe.app.commands.send(State({}), StateReply);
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
      const now = await probe.app.commands.send(State({}), StateReply);
      return now.replay.length === 0;
    }, 'the replay range to close once the replay is caught up');
    state = await probe.app.commands.send(State({}), StateReply);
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
    assert.deepEqual(eventStore.state.subscriptions.map((spec) => spec.name).sort(), [
      'store-interop.default',
      subscriptionName('rabbitmq'),
      'store-interop.interop-rabbitmq-dlt-typescript',
      'store-interop.interop-rabbitmq-notice-typescript',
    ]);
    const dltSpec = eventStore.state.subscriptions.find((spec) => spec.name.endsWith('-dlt-typescript'));
    assert.equal(dltSpec.source, 'snodra.interop.run1.rabbitmq.dlt');

    const published = await probe.app.commands.send(
      Poison({ family: 'rabbitmq', publisher: 'typescript', run: 'run1', id: 'poison-dlt', key: 'a' }),
      PoisonReply,
    );
    assert.deepEqual(published, { instance: 'typescript-rabbitmq', published: 'poison-dlt' });
    await waitUntil(async () => {
      const state = await probe.app.commands.send(State({}), StateReply);
      return state.dltTotal === 1;
    }, 'the consumer to publish the record to the dead-letter source');

    const state = await probe.app.commands.send(State({}), StateReply);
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

// --- the level-4 saga surface ---

/** Short saga timings, so the relay and the deadline scheduler run within a test. */
const FAST_SAGAS = { sagaSettings: { sagasRelayPollInterval: 20, deadlinesPollInterval: 20 } };

/** The 17 fields of the shared saga state, as the Go probe's `InteropSagaState` names them. */
const STATE_FIELDS = [
  'advancedBy',
  'advances',
  'deadlineFired',
  'deadlineFiredBy',
  'deadlineScheduledBy',
  'family',
  'mode',
  'noticeBy',
  'noticeCommandType',
  'noticeKey',
  'noticeMessage',
  'noticeReason',
  'notices',
  'orderId',
  'run',
  'slowRecordedBy',
  'startedBy',
];

/** Publishes one saga event through the probe's `SagaPublish`. */
async function sagaPublish(probe, fields) {
  return probe.app.commands.send(
    SagaPublish({ family: 'kafka', run: 'run1', mode: 'continue', ...fields }),
    SagaPublishReply,
  );
}

/** The live saga of `order`, read by its association as the driver reads it. */
function sagaByOrder(probe, order) {
  return probe.app.commands.send(
    SagaState({ family: 'kafka', run: 'run1', type: 'interop-saga', key: 'orderId', value: order, sagaId: '' }),
    SagaStateReply,
  );
}

/** Waits until the saga of `order` exists and `ok(state)` holds; returns the reply. */
async function waitSaga(probe, order, ok, what) {
  let reply;
  await waitUntil(async () => {
    reply = await sagaByOrder(probe, order);
    return reply.found && ok(reply.state);
  }, what);
  return reply;
}

probeTest('a saga started and advanced through SagaPublish keeps the shared state shape', async () => {
  const { probe, state: recorded } = probeOnMemory('kafka', 'memory', 'kafka', FAST_SAGAS);
  await probe.start();
  try {
    const published = await sagaPublish(probe, { id: 'start-1', key: 'k-1', kind: 'started', orderId: 'order-1' });
    assert.deepEqual(published, { instance: 'typescript-kafka', published: 'start-1' });
    const event = recorded.publishes.find((sent) => sent.id === 'start-1');
    assert.equal(event.type, 'orders.interop.SagaStarted');
    assert.equal(event.key, 'k-1');
    assert.equal(event.source, 'snodra.interop.run1.kafka');
    assert.equal(event.headers.type, 'orders.interop.SagaStarted');
    assert.equal(event.headers.id, 'start-1');
    assert.equal(event.headers.correlationId, 'start-1');
    assert.equal(event.headers.source, 'store-interop');
    assert.equal(event.headers.userId, '');
    assert.deepEqual(JSON.parse(Buffer.from(event.payload).toString('utf8')), {
      orderId: 'order-1',
      run: 'run1',
      family: 'kafka',
      mode: 'continue',
    });

    const started = await waitSaga(probe, 'order-1', (state) => state.startedBy === 'typescript', 'the start');
    assert.equal(started.instance, 'typescript-kafka');
    assert.equal(started.type, 'interop-saga');
    assert.equal(started.version, 0);
    assert.equal(started.live, 1);
    assert.equal(started.ended, false);
    assert.deepEqual(started.associations, [{ key: 'orderId', value: 'order-1' }]);
    assert.deepEqual(Object.keys(started.state).sort(), STATE_FIELDS);
    assert.deepEqual(started.state, {
      orderId: 'order-1',
      run: 'run1',
      family: 'kafka',
      mode: 'continue',
      startedBy: 'typescript',
      advancedBy: '',
      advances: 0,
      deadlineScheduledBy: 'typescript',
      deadlineFired: false,
      deadlineFiredBy: '',
      slowRecordedBy: '',
      noticeBy: '',
      noticeReason: '',
      noticeCommandType: '',
      noticeKey: '',
      noticeMessage: '',
      notices: 0,
    });

    await sagaPublish(probe, { id: 'advance-1', key: 'k-2', kind: 'advanced', orderId: 'order-1' });
    const advanced = await waitSaga(probe, 'order-1', (state) => state.advances >= 1, 'the advance');
    assert.equal(advanced.state.advancedBy, 'typescript');
    assert.equal(advanced.state.advances, 1);
    assert.equal(advanced.version, 1);
    assert.equal(advanced.live, 1);
    assert.equal(advanced.sagaId, started.sagaId);

    // By id: the same instance, and the live count of its first association.
    const byId = await probe.app.commands.send(
      SagaState({ family: 'kafka', run: 'run1', type: 'interop-saga', sagaId: started.sagaId }),
      SagaStateReply,
    );
    assert.deepEqual(byId, advanced);

    // An advance for an order with no live saga starts nothing.
    await sagaPublish(probe, { id: 'advance-2', key: 'k-3', kind: 'advanced', orderId: 'order-none' });
    await sagaPublish(probe, { id: 'start-2', key: 'k-3', kind: 'started', orderId: 'order-2' });
    await waitSaga(probe, 'order-2', () => true, 'the second start, after the orphan advance');
    const missing = await sagaByOrder(probe, 'order-none');
    assert.deepEqual(missing, {
      instance: 'typescript-kafka',
      found: false,
      sagaId: null,
      type: null,
      state: null,
      version: 0,
      live: 0,
      ended: false,
      associations: [],
    });

    // A start that carries a delay sends it; one that does not leaves the field out, as Go does.
    await sagaPublish(probe, {
      id: 'start-3',
      key: 'k-4',
      kind: 'started',
      orderId: 'order-3',
      deadlineDelayMs: 60_000,
    });
    const delayed = recorded.publishes.find((sent) => sent.id === 'start-3');
    assert.equal(JSON.parse(Buffer.from(delayed.payload).toString('utf8')).deadlineDelayMs, 60_000);
  } finally {
    await probe.stop();
  }
});

probeTest('the saga commands refuse what Go and Python refuse', async () => {
  const { probe } = probeOnMemory('kafka', 'memory', 'kafka', FAST_SAGAS);
  await probe.start();
  try {
    await assert.rejects(
      sagaPublish(probe, { id: 'x', key: 'k', kind: 'other', orderId: 'o' }),
      /kind is started or advanced/,
    );
    await assert.rejects(
      sagaPublish(probe, { id: '', key: 'k', kind: 'started', orderId: 'o' }),
      /id, key and orderId are required/,
    );
    await assert.rejects(
      sagaPublish(probe, { id: 'x', key: 'k', kind: 'started', orderId: 'o', family: 'mongo' }),
      /this instance is the kafka family, not mongo/,
    );
    await assert.rejects(
      probe.app.commands.send(SagaState({ family: 'kafka', run: 'run1', type: '' }), SagaStateReply),
      /type is required/,
    );
    await assert.rejects(
      probe.app.commands.send(SagaDispatch({ family: 'kafka', run: 'run1', sagaId: '' }), SagaDispatchReply),
      /sagaId is required/,
    );
    await assert.rejects(
      probe.app.commands.send(
        SagaLease({ family: 'kafka', run: 'run1', sagaId: 's', owner: 'o', untilMs: 0 }),
        SagaLeaseReply,
      ),
      /sagaId, owner and untilMs are required/,
    );
    await assert.rejects(
      probe.app.commands.send(SagaRelease({ family: 'kafka', run: 'run1', sagaId: 's', owner: '' }), SagaReleaseReply),
      /sagaId and owner are required/,
    );
    await assert.rejects(
      probe.app.commands.send(SagaNotice({ family: 'kafka', run: 'run2', sagaId: 's' }), SagaNoticeReply),
      /belongs to run run1, not run2/,
    );
    await assert.rejects(
      probe.app.commands.send(SagaFail({ sagaId: 's', orderId: 'o' }), SagaFailReply),
      (error) => error.code === 'INVALID_REQUEST' && /fails on purpose/.test(error.message),
    );
  } finally {
    await probe.stop();
  }
});

probeTest('a notice-mode advance records SagaFail, whose INVALID notice stays local', async () => {
  const { probe } = probeOnMemory('kafka', 'memory', 'kafka', FAST_SAGAS);
  await probe.start();
  try {
    await sagaPublish(probe, { id: 'n-start', key: 'k-1', kind: 'started', orderId: 'order-n', mode: 'notice' });
    const started = await waitSaga(probe, 'order-n', () => true, 'the start');
    await sagaPublish(probe, { id: 'n-advance', key: 'k-2', kind: 'advanced', orderId: 'order-n', mode: 'notice' });
    const noticed = await waitSaga(probe, 'order-n', (state) => state.notices >= 1, 'the failure notice');
    const sagaId = started.sagaId;
    assert.equal(noticed.state.notices, 1);
    assert.equal(noticed.state.noticeBy, 'typescript');
    assert.equal(noticed.state.noticeReason, 'INVALID');
    assert.equal(noticed.state.noticeCommandType, 'orders.interop.SagaFail');
    assert.ok(noticed.state.noticeKey.startsWith(`${sagaId}:`), noticed.state.noticeKey);
    assert.match(noticed.state.noticeMessage, /fails on purpose/);
    assert.equal(noticed.state.advancedBy, 'typescript');

    const dispatch = await probe.app.commands.send(
      SagaDispatch({ family: 'kafka', run: 'run1', sagaId }),
      SagaDispatchReply,
    );
    assert.deepEqual(dispatch, {
      instance: 'typescript-kafka',
      pending: false,
      pendingCount: 0,
      entryId: null,
      seq: 0,
      kind: null,
      type: null,
      attempts: 0,
    });

    await waitUntil(async () => {
      const notice = await probe.app.commands.send(
        SagaNotice({ family: 'kafka', run: 'run1', sagaId }),
        SagaNoticeReply,
      );
      return notice.ordinary === 1;
    }, 'the ordinary notice handler');
    const notice = await probe.app.commands.send(SagaNotice({ family: 'kafka', run: 'run1', sagaId }), SagaNoticeReply);
    assert.deepEqual(notice, { instance: 'typescript-kafka', language: 'typescript', ordinary: 1, published: 0 });
    const other = await probe.app.commands.send(
      SagaNotice({ family: 'kafka', run: 'run1', sagaId: 'another-saga' }),
      SagaNoticeReply,
    );
    assert.deepEqual(other, { instance: 'typescript-kafka', language: 'typescript', ordinary: 0, published: 0 });
  } finally {
    await probe.stop();
  }
});

probeTest('the notice watch counts a snodra.SagaCommandFailed record published on the family source', async () => {
  const { probe } = probeOnMemory('kafka', 'memory', 'kafka', FAST_SAGAS);
  await probe.start();
  try {
    await probe.eventStore.publish({
      source: 'snodra.interop.run1.kafka',
      id: 'failed:saga-x:1000',
      type: 'snodra.SagaCommandFailed',
      key: 'saga-x',
      headers: { type: 'snodra.SagaCommandFailed', id: 'failed:saga-x:1000', correlationId: 'c' },
      payload: Buffer.from(
        JSON.stringify({
          sagaId: 'saga-x',
          commandType: 'orders.interop.SagaFail',
          idempotencyKey: 'saga-x:1000',
          reason: 'INVALID',
          message: 'published by mistake',
        }),
        'utf8',
      ),
    });
    await waitUntil(async () => {
      const notice = await probe.app.commands.send(
        SagaNotice({ family: 'kafka', run: 'run1', sagaId: 'saga-x' }),
        SagaNoticeReply,
      );
      return notice.published === 1;
    }, 'the watch to count the published notice');
  } finally {
    await probe.stop();
  }
});

probeTest('a lease-mode advance holds the dispatch lease until SlowStarted is answered', async () => {
  let answer;
  const answered = new Promise((resolve) => {
    answer = resolve;
  });
  const slowStarted = [];
  const { probe } = probeOnMemory('kafka', 'memory', 'kafka', {
    ...FAST_SAGAS,
    register: (app) => {
      // The driver's side: it answers SlowStarted only after probing the lease.
      app.commandHandler(SagaSlowStarted, SagaSlowStartedReply, async (command) => {
        slowStarted.push(command);
        await answered;
        return SagaSlowStartedReply({});
      });
    },
  });
  await probe.start();
  try {
    await sagaPublish(probe, { id: 'l-start', key: 'k-1', kind: 'started', orderId: 'order-l', mode: 'lease' });
    const started = await waitSaga(probe, 'order-l', () => true, 'the start');
    const sagaId = started.sagaId;
    await sagaPublish(probe, { id: 'l-advance', key: 'k-2', kind: 'advanced', orderId: 'order-l', mode: 'lease' });
    const recorded = await waitSaga(probe, 'order-l', (state) => state.advances >= 1, 'the advance');
    assert.equal(recorded.state.slowRecordedBy, 'typescript');
    await waitFor(() => slowStarted.length === 1, 'the slow handler to tell the driver');
    assert.deepEqual(slowStarted[0], { sagaId, orderId: 'order-l', language: 'typescript' });

    const dispatch = await probe.app.commands.send(
      SagaDispatch({ family: 'kafka', run: 'run1', sagaId }),
      SagaDispatchReply,
    );
    assert.equal(dispatch.instance, 'typescript-kafka');
    assert.equal(dispatch.pending, true);
    assert.equal(dispatch.pendingCount, 1);
    assert.equal(dispatch.entryId, `${sagaId}:${dispatch.seq}`);
    assert.equal(dispatch.seq, 1000);
    assert.equal(dispatch.kind, 'COMMAND');
    assert.equal(dispatch.type, 'orders.interop.SagaSlow');
    assert.equal(dispatch.attempts, 0);

    const owner = `interop-probe-run1-${sagaId}`;
    const lease = await probe.app.commands.send(
      SagaLease({ family: 'kafka', run: 'run1', sagaId, owner, untilMs: Date.now() + 10_000 }),
      SagaLeaseReply,
    );
    assert.deepEqual(lease, { instance: 'typescript-kafka', taken: false });

    answer();
    await waitUntil(async () => {
      const now = await probe.app.commands.send(
        SagaDispatch({ family: 'kafka', run: 'run1', sagaId }),
        SagaDispatchReply,
      );
      return !now.pending;
    }, 'the slow entry to be sent');
    let released;
    await waitUntil(async () => {
      released = await probe.app.commands.send(
        SagaRelease({ family: 'kafka', run: 'run1', sagaId, owner }),
        SagaReleaseReply,
      );
      return released.released;
    }, 'the relay to let go of the lease');
    assert.deepEqual(released, { instance: 'typescript-kafka', released: true });

    // The probe's own claim and release, as the driver's lease probe does after the entry was sent.
    const taken = await probe.app.commands.send(
      SagaLease({ family: 'kafka', run: 'run1', sagaId, owner, untilMs: Date.now() + 10_000 }),
      SagaLeaseReply,
    );
    assert.equal(taken.taken, true);
    const freed = await probe.app.commands.send(
      SagaRelease({ family: 'kafka', run: 'run1', sagaId, owner }),
      SagaReleaseReply,
    );
    assert.equal(freed.released, true);
    assert.equal(slowStarted.length, 1, 'the slow handler ran once');
  } finally {
    answer();
    await probe.stop();
  }
});

probeTest('a deadline-mode start schedules saga-timeout and the scheduler fires it', async () => {
  const { probe } = probeOnMemory('kafka', 'memory', 'kafka', FAST_SAGAS);
  await probe.start();
  try {
    await sagaPublish(probe, {
      id: 'd-start',
      key: 'k-1',
      kind: 'started',
      orderId: 'order-d',
      mode: 'deadline',
      deadlineDelayMs: 100,
    });
    const started = await waitSaga(probe, 'order-d', () => true, 'the start');
    assert.equal(started.state.deadlineScheduledBy, 'typescript');
    const fired = await waitSaga(probe, 'order-d', (state) => state.deadlineFired, 'the deadline to fire');
    assert.equal(fired.state.deadlineFiredBy, 'typescript');
    assert.equal(fired.state.startedBy, 'typescript');
    assert.equal(fired.live, 1, 'the deadline does not end the saga');

    // The other modes schedule nothing.
    await sagaPublish(probe, { id: 'c-start', key: 'k-2', kind: 'started', orderId: 'order-c' });
    await waitSaga(probe, 'order-c', () => true, 'the continue start');
    const deadlines = await probe.store.sagas.deadlines.countOverdueByName(Date.now() + 3_600_000);
    assert.deepEqual(deadlines, {});
  } finally {
    await probe.stop();
  }
});

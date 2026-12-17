import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { inspect } from 'node:util';
import kafkaClient from '@confluentinc/kafka-javascript';
import {
  App,
  EventStoreFailedError,
  EventStoreInvalidError,
  MemoryEventStore,
  MemoryStore,
  message,
  t,
} from 'snodra-messaging';
import { freePort, skipOrFail, startContainer } from '../../../tests/support/containers.mjs';
import { FIXED_OPTIONS, KafkaEventStore, kafka, kafkaExternalSource } from '../dist/index.js';

// The client options (`options` on `KafkaConfig` and `KafkaExternalSourceConfig`): librdkafka's own
// settings for a cluster that needs TLS or SASL, given to every client the store or the source
// builds. The keys the add-on sets itself are refused, naming the key and what controls it, and an
// option's value never shows in an error, a log or `inspect()`. The live test starts the pinned
// broker with a SASL/PLAIN listener and stops only the container it started.

const { Kafka } = kafkaClient.KafkaJS;
const KAFKA_IMAGE = 'apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b';
const SECRET = 'pw-7c1f0e93-never-shown';
const Order = message('orders.OrderPlaced', { shape: t.object({ id: t.string() }) });
const decoder = new TextDecoder();

/** The SASL/PLAIN options of the user `orders` with `password`. */
function sasl(password) {
  return {
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanism': 'PLAIN',
    'sasl.username': 'orders',
    'sasl.password': password,
  };
}

/** The error `call` throws; fails when it throws none. */
function thrown(call) {
  try {
    call();
  } catch (error) {
    return error;
  }
  assert.fail('expected an error');
}

test('the store gives its options to the one client every producer, consumer and admin comes from', () => {
  const options = { ...sasl(SECRET), 'socket.keepalive.enable': true, 'metadata.max.age.ms': 60_000 };
  const store = kafka({ bootstrapServers: '127.0.0.1:1', clientId: 'orders', options });
  const config = store.clientConfig();
  for (const [key, value] of Object.entries(options)) {
    assert.equal(config[key], value, key);
  }
  assert.equal(config['bootstrap.servers'], '127.0.0.1:1');
  assert.equal(config['client.id'], 'orders');
  assert.deepEqual(Object.keys(kafka({ bootstrapServers: '127.0.0.1:1' }).clientConfig()).sort(), [
    'bootstrap.servers',
    'client.id',
  ]);
  // The store keeps its own copy: a later change of the caller's object reaches no client.
  const mutable = { 'sasl.username': 'orders' };
  const copied = kafka({ options: mutable });
  mutable['sasl.username'] = 'someone-else';
  assert.equal(copied.clientConfig()['sasl.username'], 'orders');
  // A callback is the client's own form too (OAUTHBEARER's token refresh).
  const refresh = () => undefined;
  assert.equal(
    kafka({ options: { oauthbearer_token_refresh_cb: refresh } }).clientConfig().oauthbearer_token_refresh_cb,
    refresh,
  );
});

test('a key the add-on sets itself is refused, naming the key and the field that controls it', () => {
  const cases = [
    ['bootstrap.servers', 'bootstrapServers'],
    ['metadata.broker.list', 'bootstrapServers'],
    ['client.id', 'clientId'],
    ['group.id', 'subscription'],
    ['enable.auto.commit', 'acknowledg'],
    ['auto.commit.enable', 'acknowledg'],
    ['topic.auto.commit.enable', 'acknowledg'],
    ['topic.enable.auto.commit', 'acknowledg'],
    ['enable.auto.offset.store', 'client'],
    ['allow.auto.create.topics', 'topic'],
    ['auto.offset.reset', 'earliest'],
    ['topic.auto.offset.reset', 'earliest'],
    ['session.timeout.ms', 'sessionTimeoutMs'],
    ['request.timeout.ms', 'requestTimeoutMs'],
    ['topic.request.timeout.ms', 'requestTimeoutMs'],
    ['partitioner', 'murmur2_random'],
    ['topic.partitioner', 'murmur2_random'],
    ['enable.idempotence', 'idempotent'],
    ['acks', 'acks=all'],
    ['request.required.acks', 'acks=all'],
    ['topic.acks', 'acks=all'],
    ['partition.assignment.strategy', 'range'],
    ['group.protocol', 'classic'],
    ['group.instance.id', 'member'],
    ['transactional.id', 'not transactional'],
    ['js.value.deserializer.builder', 'bytes'],
    ['js.key.serializer.builder', 'bytes'],
    ['rebalance_cb', 'client'],
    ['offset_commit_cb', 'client'],
    ['event_cb', 'client'],
    ['dr_cb', 'client'],
    ['dr_msg_cb', 'client'],
  ];
  for (const key of FIXED_OPTIONS.keys()) {
    assert.throws(() => kafka({ options: { [key]: 'x' } }), EventStoreInvalidError, key);
  }
  for (const [key, field] of cases) {
    const error = thrown(() => kafka({ options: { [key]: SECRET } }));
    assert.ok(error instanceof EventStoreInvalidError, `${key}: ${error}`);
    assert.ok(error.message.includes(`"${key}"`), `${key} is named: ${error.message}`);
    assert.ok(error.message.includes(field), `${key} names ${field}: ${error.message}`);
    assert.equal(error.message.includes(SECRET), false, `${key}: the value is not shown`);
  }
});

test('the KafkaJS form, an unknown key and a value the client refuses are refused without the value', () => {
  for (const [options, hint] of [
    [{ sasl: { mechanism: 'plain', username: 'orders', password: SECRET } }, 'librdkafka'],
    [{ ssl: true, brokers: [SECRET] }, 'librdkafka'],
    [{ kafkaJS: { clientId: SECRET } }, 'librdkafka'],
    [{ 'sasl.pasword': SECRET }, 'not an option'],
    [{ 'Security.Protocol': SECRET }, 'not an option'],
    [{ 'security.protocol': SECRET }, 'value'],
    [{ 'socket.keepalive.enable': SECRET }, 'value'],
    [{ 'sasl.password': { nested: SECRET } }, 'a string, a number, a boolean or a function'],
    [{ 'sasl.password': undefined }, 'a string, a number, a boolean or a function'],
    [{ 'metadata.max.age.ms': Number.NaN }, 'a string, a number, a boolean or a function'],
  ]) {
    const error = thrown(() => kafka({ options }));
    assert.ok(error instanceof EventStoreInvalidError, `${inspect(Object.keys(options))}: ${error}`);
    assert.ok(error.message.includes(`"${Object.keys(options)[0]}"`), `the key is named: ${error.message}`);
    assert.ok(error.message.includes(hint), `${hint}: ${error.message}`);
    assert.equal(error.message.includes(SECRET), false, `the value is not shown: ${error.message}`);
  }
  for (const options of [null, [], 'security.protocol=SSL']) {
    assert.throws(() => kafka({ options }), EventStoreInvalidError, inspect(options));
  }
});

test("the partner source's options are its own and name the source's fields when refused", async (tc) => {
  const options = sasl(SECRET);
  const source = kafkaExternalSource('partner', 'orders-service', {
    topic: 'partner.orders',
    bootstrapServers: '127.0.0.1:1',
    options,
  });
  // The service's event store has options of its own; the source does not take them over.
  const own = kafka({
    bootstrapServers: '127.0.0.1:2',
    options: { 'sasl.username': 'service', 'socket.nagle.disable': true },
  });
  assert.equal(own.clientConfig()['sasl.username'], 'service');
  const configs = [];
  tc.mock.method(KafkaEventStore.prototype, 'join', async function () {
    configs.push(this.clientConfig());
    return {};
  });
  await source.subscribe();
  await source.close();
  assert.equal(configs.length, 1);
  const [config] = configs;
  for (const [key, value] of Object.entries(options)) {
    assert.equal(config[key], value, key);
  }
  assert.equal(config['bootstrap.servers'], '127.0.0.1:1');
  assert.equal('socket.nagle.disable' in config, false, "the event store's options are not taken over");

  for (const [key, field] of [
    ['bootstrap.servers', 'bootstrapServers'],
    ['group.id', 'groupId'],
    ['auto.offset.reset', 'startAt'],
    ['topic.auto.offset.reset', 'startAt'],
    ['allow.auto.create.topics', 'partner'],
    ['enable.auto.commit', 'acknowledg'],
    ['client.id', 'group'],
    ['transactional.id', 'not transactional'],
  ]) {
    const error = thrown(() =>
      kafkaExternalSource('partner', 'orders-service', { topic: 'partner.orders', options: { [key]: SECRET } }),
    );
    assert.ok(error instanceof EventStoreInvalidError, `${key}: ${error}`);
    assert.ok(error.message.includes("external Kafka source 'partner'"), error.message);
    assert.ok(error.message.includes(`"${key}"`), `${key} is named: ${error.message}`);
    assert.ok(error.message.includes(field), `${key} names ${field}: ${error.message}`);
    assert.equal(error.message.includes(SECRET), false, `${key}: the value is not shown`);
  }
});

test('inspect() and toString() of a store and a source show no option value', () => {
  const store = kafka({ options: sasl(SECRET) });
  const source = kafkaExternalSource('partner', 'orders-service', { topic: 'partner.orders', options: sasl(SECRET) });
  for (const text of [
    inspect(store, { depth: 10, showHidden: true }),
    inspect(source, { depth: 10, showHidden: true }),
    String(source),
  ]) {
    assert.equal(text.includes(SECRET), false, text);
  }
  assert.ok(String(source).includes('sasl.password'), 'the names are shown');
});

/** The broker of one test run: its client listener on a fixed host port takes SASL/PLAIN only. */
async function startSaslBroker() {
  const hostPort = await freePort();
  const container = await startContainer({
    image: KAFKA_IMAGE,
    ports: { kafka: { container: 9092, host: hostPort } },
    env: {
      KAFKA_NODE_ID: '1',
      KAFKA_PROCESS_ROLES: 'broker,controller',
      // The broker talks to itself in plain text on 19092; a client reaches it only through the
      // SASL/PLAIN listener on 9092, whose one user is `orders`.
      KAFKA_LISTENERS: 'BROKER://:19092,CLIENT://:9092,CONTROLLER://:9093',
      KAFKA_ADVERTISED_LISTENERS: `BROKER://localhost:19092,CLIENT://127.0.0.1:${hostPort}`,
      KAFKA_INTER_BROKER_LISTENER_NAME: 'BROKER',
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER',
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,BROKER:PLAINTEXT,CLIENT:SASL_PLAINTEXT',
      KAFKA_LISTENER_NAME_CLIENT_SASL_ENABLED_MECHANISMS: 'PLAIN',
      KAFKA_LISTENER_NAME_CLIENT_PLAIN_SASL_JAAS_CONFIG:
        'org.apache.kafka.common.security.plain.PlainLoginModule required user_orders="orders-password";',
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@localhost:9093',
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: '1',
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: '1',
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: '1',
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: '0',
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'false',
      CLUSTER_ID: '4L6g3nShT-eMCtK--X86sw',
    },
    waitFor: { log: /Kafka Server started/, times: 1 },
  });
  return { container, bootstrap: `127.0.0.1:${container.port('kafka')}` };
}

async function eventually(read, accept, what, timeoutMs = 60_000) {
  const deadline = performance.now() + timeoutMs;
  let last;
  while (performance.now() < deadline) {
    last = await read();
    if (accept(last)) return last;
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
  assert.fail(`${what}: last ${inspect(last)}`);
}

/** The next delivery of `subscription`. */
async function delivery(subscription) {
  for (;;) {
    const event = await subscription.next();
    if (event.kind === 'delivery') return event;
  }
}

/** Everything the console prints while `run` runs (the client logs through it), and its outcome. */
async function console$(run) {
  const printed = [];
  const methods = ['log', 'info', 'warn', 'error', 'debug'];
  const saved = methods.map((name) => console[name]);
  for (const name of methods) {
    console[name] = (...args) =>
      printed.push(args.map((arg) => (typeof arg === 'string' ? arg : inspect(arg, { depth: 10 }))).join(' '));
  }
  try {
    return { printed, outcome: await run() };
  } finally {
    methods.forEach((name, index) => {
      console[name] = saved[index];
    });
  }
}

function event(source, id) {
  return {
    source,
    id,
    type: 'orders.Placed',
    key: 'order-1',
    headers: { type: 'orders.Placed', id, timestamp: new Date().toISOString(), source: 'orders-service' },
    payload: new TextEncoder().encode(JSON.stringify({ id })),
  };
}

test('the options reach every client: a SASL/PLAIN listener is read and written through them', {
  timeout: 600_000,
}, async (tc) => {
  if (!skipOrFail(tc)) return;
  const { container, bootstrap } = await startSaslBroker();
  const options = sasl('orders-password');
  const admin = new Kafka({ 'bootstrap.servers': bootstrap, 'client.id': 'snodra-options-test', ...options }).admin();
  const topic = `orders.sasl.${randomUUID().replaceAll('-', '')}`;
  const partner = `partner.sasl.${randomUUID().replaceAll('-', '')}`;
  const stores = [];
  const apps = [];
  try {
    await admin.connect();
    await admin.createTopics({
      topics: [
        { topic, numPartitions: 1, replicationFactor: 1 },
        { topic: partner, numPartitions: 1, replicationFactor: 1 },
      ],
    });

    await tc.test('without the options, or with a wrong password, the store cannot publish', async () => {
      const plain = kafka({ bootstrapServers: bootstrap, requestTimeoutMs: 15_000 });
      const wrong = kafka({ bootstrapServers: bootstrap, requestTimeoutMs: 15_000, options: sasl(SECRET) });
      stores.push(plain, wrong);
      const { printed, outcome } = await console$(() =>
        Promise.all(
          [plain, wrong].map((store) =>
            store.publish(event(topic, randomUUID())).then(
              () => undefined,
              (error) => error,
            ),
          ),
        ),
      );
      for (const error of outcome) {
        assert.ok(error instanceof EventStoreFailedError, `refused: ${error}`);
        assert.equal(error.message.includes(SECRET), false, error.message);
        assert.equal(inspect(error, { depth: 10 }).includes(SECRET), false, 'nor in the cause');
      }
      assert.ok(printed.length > 0, 'the client logged its failed connections');
      assert.equal(printed.join('\n').includes(SECRET), false, 'the client logged no password');
    });

    await tc.test('with them, the producer, a subscription and the admin side work', async () => {
      const store = kafka({ bootstrapServers: bootstrap, adminTimeoutMs: 15_000, options });
      stores.push(store);
      const id = randomUUID();
      await store.publish(event(topic, id));
      const spec = { name: `orders.sasl.${id}`, source: topic };
      const subscription = await store.subscribe(spec);
      try {
        const got = await delivery(subscription);
        assert.equal(got.headers.id, id);
        await subscription.ack(got.segment, got.position);
        // segments() refreshes through the admin client.
        await eventually(
          () => subscription.segments(),
          (segments) => segments.length === 1 && segments[0].committed === '1' && segments[0].head === '1',
          'the committed offset and the head, read through the admin client',
        );
      } finally {
        await subscription.close();
      }
      // The reset side: the members and the plan through the admin client, the apply through a
      // one-off consumer of the group.
      const reset = store.admin(spec);
      await eventually(
        () => reset.members(),
        (members) => members.length === 0,
        'the group empty',
      );
      const ranges = await reset.plan({ kind: 'earliest' });
      assert.deepEqual(
        ranges.map((range) => [range.segment, range.start, range.until]),
        [['0', '0', '1']],
      );
      await reset.apply(ranges);
      const offsets = await admin.fetchOffsets({ groupId: spec.name, topics: [topic] });
      assert.equal(offsets[0].partitions[0].offset, '0', 'the reset consumer committed the move');
    });

    await tc.test("a partner source reads the partner's topic through its own options", async () => {
      const producer = new Kafka({ 'bootstrap.servers': bootstrap, ...options }).producer();
      await producer.connect();
      await producer.send({ topic: partner, messages: [{ key: 'a', value: JSON.stringify({ id: 'p-0' }) }] });
      await producer.disconnect();
      const app = new App(
        { serviceName: 'orders-service', hubEnabled: false, outboxEnabled: false, consumerEnabled: false },
        { store: new MemoryStore(), eventStore: new MemoryEventStore() },
      );
      apps.push(app);
      const seen = [];
      app.eventHandler(Order, async (order) => {
        seen.push(order.id);
      });
      app.externalSource(
        'partner',
        kafkaExternalSource('partner', 'orders-service', { topic: partner, bootstrapServers: bootstrap, options }),
        (record) => ({ event: Order(JSON.parse(decoder.decode(record.payload))) }),
      );
      await app.start();
      await eventually(
        async () => seen,
        (ids) => ids.includes('p-0'),
        'the partner record dispatched',
      );
      await app.shutdown();
      assert.deepEqual(app.stoppedSources(), []);
    });
  } finally {
    await Promise.allSettled(apps.map((app) => app.shutdown()));
    await Promise.allSettled(stores.map((store) => store.close()));
    await admin.deleteTopics({ topics: [topic, partner] }).catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
    await container.stop();
  }
});

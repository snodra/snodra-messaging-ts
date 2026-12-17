import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import kafkaClient from '@confluentinc/kafka-javascript';
import { App, EventStoreInvalidError, MemoryEventStore, MemoryStore, message, t } from 'snodra-messaging';
import { freePort, skipOrFail, startContainer } from '../../../tests/support/containers.mjs';
import * as addOn from '../dist/index.js';

// The Kafka partner source against a real broker: a partner's topic read in the service's own
// consumer group, partition as segment and offset as position, committed only after the core
// acknowledged, and never created by the source. The run creates the partner topic itself (as the
// partner would), deletes it, and stops only the container it started.

const { Kafka } = kafkaClient.KafkaJS;
const KAFKA_IMAGE = 'apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b';
const Order = message('orders.OrderPlaced', { shape: t.object({ id: t.string() }) });
const decoder = new TextDecoder();

test('kafkaExternalSource validates its configuration without a broker', () => {
  const { kafkaExternalSource } = addOn;
  assert.equal(typeof kafkaExternalSource, 'function', 'kafkaExternalSource is exported');
  const source = kafkaExternalSource('partner', 'orders-service', {
    topic: 'partner.orders',
    bootstrapServers: '127.0.0.1:1',
  });
  assert.equal(source.name, 'partner');
  assert.equal(source.source, 'partner.orders');
  assert.equal(source.subscription, 'orders-service.external.partner');
  assert.equal(
    kafkaExternalSource('partner', 'orders-service', { topic: 'partner.orders', groupId: 'own-group' }).subscription,
    'own-group',
  );
  for (const [name, service, config] of [
    ['', 'orders-service', { topic: 'partner.orders' }],
    ['partner', 'orders-service', { topic: ' ' }],
    ['partner', 'orders-service', { topic: 'no spaces allowed' }],
    ['partner', '', { topic: 'partner.orders' }],
    ['partner', 'orders-service', { topic: 'partner.orders', groupId: ' ' }],
    ['partner', 'orders-service', { topic: 'partner.orders', bootstrapServers: ' ' }],
    ['partner', 'orders-service', { topic: 'partner.orders', startAt: 'middle' }],
  ]) {
    assert.throws(() => kafkaExternalSource(name, service, config), EventStoreInvalidError);
  }
});

test('the partner consumer never allows topic creation and starts where startAt says', async (tc) => {
  const { kafkaExternalSource, KafkaEventStore } = addOn;
  const joins = [];
  tc.mock.method(KafkaEventStore.prototype, 'join', async (spec, options) => {
    joins.push([spec, options]);
    return {};
  });
  for (const startAt of [undefined, 'earliest', 'latest']) {
    const source = kafkaExternalSource('partner', 'orders-service', {
      topic: 'partner.orders',
      bootstrapServers: '127.0.0.1:1',
      ...(startAt === undefined ? {} : { startAt }),
    });
    await source.subscribe();
    await source.close();
  }
  assert.deepEqual(joins, [
    [
      { name: 'orders-service.external.partner', source: 'partner.orders' },
      { fromBeginning: true, allowAutoTopicCreation: false },
    ],
    [
      { name: 'orders-service.external.partner', source: 'partner.orders' },
      { fromBeginning: true, allowAutoTopicCreation: false },
    ],
    [
      { name: 'orders-service.external.partner', source: 'partner.orders' },
      { fromBeginning: false, allowAutoTopicCreation: false },
    ],
  ]);
});

/** The broker of one test run: a single KRaft node whose client listener is on a fixed host port. */
async function startBroker() {
  const hostPort = await freePort();
  const container = await startContainer({
    image: KAFKA_IMAGE,
    ports: { kafka: { container: 9092, host: hostPort } },
    env: {
      KAFKA_NODE_ID: '1',
      KAFKA_PROCESS_ROLES: 'broker,controller',
      KAFKA_LISTENERS: 'PLAINTEXT://:9092,CONTROLLER://:9093',
      KAFKA_ADVERTISED_LISTENERS: `PLAINTEXT://127.0.0.1:${hostPort}`,
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER',
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT',
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@localhost:9093',
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: '1',
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: '1',
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: '1',
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: '0',
      // The broker would create a topic a client asks for: the source must not ask.
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true',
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
  assert.fail(`${what}: last ${JSON.stringify(last, (_, v) => (typeof v === 'bigint' ? String(v) : v))}`);
}

/** The group's committed offsets on `topic`, by partition (negative ones left out). */
async function committed(admin, group, topic) {
  const offsets = {};
  for (const entry of await admin.fetchOffsets({ groupId: group, topics: [topic] })) {
    for (const partition of entry.partitions) {
      if (Number(partition.offset) >= 0) offsets[partition.partition] = Number(partition.offset);
    }
  }
  return offsets;
}

test('a partner topic is read in the service group and committed only after the core acknowledged', {
  timeout: 600_000,
}, async (t) => {
  if (!skipOrFail(t)) return;
  const { container, bootstrap } = await startBroker();
  const client = new Kafka({ 'bootstrap.servers': bootstrap, 'client.id': 'snodra-partner-test' });
  const admin = client.admin();
  const producer = client.producer();
  const topic = `partner.orders.${randomUUID().replaceAll('-', '')}`;
  const missing = `partner.missing.${randomUUID().replaceAll('-', '')}`;
  const apps = [];
  try {
    await admin.connect();
    await producer.connect();

    await t.test('the source never creates the partner topic', async () => {
      const { kafkaExternalSource } = addOn;
      const source = kafkaExternalSource('partner', 'orders-service', { topic: missing, bootstrapServers: bootstrap });
      const subscription = await source.subscribe();
      try {
        // The first event of a subscription is its (here empty) assignment, within the contract's 10 s.
        const first = await subscription.next();
        assert.deepEqual(first, { kind: 'assigned', segments: [] });
        await new Promise((resolve) => setTimeout(resolve, 3_000));
        assert.equal((await admin.listTopics()).includes(missing), false);
      } finally {
        await subscription.close();
        await source.close();
      }
    });

    await admin.createTopics({ topics: [{ topic, numPartitions: 2, replicationFactor: 1 }] });
    await producer.send({
      topic,
      messages: [
        { partition: 0, key: 'a', value: JSON.stringify({ id: 'p0-0' }), headers: { correlationId: 'upstream' } },
        { partition: 1, key: 'b', value: JSON.stringify({ id: 'p1-0' }) },
      ],
    });

    await t.test('records dispatch as <name>:<partition>:<offset> and are committed after the dispatch', async () => {
      const { kafkaExternalSource } = addOn;
      const store = new MemoryStore();
      const app = new App(
        { serviceName: 'orders-service', hubEnabled: false, outboxEnabled: false, consumerEnabled: false },
        { store, eventStore: new MemoryEventStore() },
      );
      apps.push(app);
      const seen = [];
      const gate = Promise.withResolvers();
      app.eventHandler(Order, async (order, context) => {
        seen.push([order.id, context.headers.id, context.headers.correlationId]);
        if (order.id === 'p1-1') await gate.promise;
      });
      const records = [];
      app.externalSource(
        'partner',
        kafkaExternalSource('partner', 'orders-service', { topic, bootstrapServers: bootstrap }),
        (record) => {
          records.push(record);
          return { event: Order(JSON.parse(decoder.decode(record.payload))) };
        },
      );
      await app.start();
      const group = 'orders-service.external.partner';

      await eventually(
        () => committed(admin, group, topic),
        (offsets) => offsets[0] === 1 && offsets[1] === 1,
        'both partitions committed after their first record',
      );
      // p1-1 is held in its handler: partition 1 stays committed after p1-0, never after p1-1.
      await producer.send({ topic, messages: [{ partition: 1, key: 'b', value: JSON.stringify({ id: 'p1-1' }) }] });
      await eventually(
        async () => seen.length,
        (count) => count === 3,
        'p1-1 in its handler',
      );
      await new Promise((resolve) => setTimeout(resolve, 1_500));
      assert.equal((await committed(admin, group, topic))[1], 1, 'nothing commits while the core holds p1-1');
      gate.resolve();
      await eventually(
        () => committed(admin, group, topic),
        (offsets) => offsets[1] === 2,
        'p1-1 committed once the core acknowledged it',
      );

      assert.deepEqual(seen.map(([id, eventId]) => [id, eventId]).sort(), [
        ['p0-0', 'partner:0:0'],
        ['p1-0', 'partner:1:0'],
        ['p1-1', 'partner:1:1'],
      ]);
      assert.equal(seen.find(([id]) => id === 'p0-0')[2], 'upstream');
      const first = records.find((record) => record.segment === '0');
      assert.equal(first.source, topic);
      assert.equal(first.key, 'a');
      assert.equal(first.position, '0');
      assert.equal(first.headers.correlationId, 'upstream');
      for (const id of ['partner:0:0', 'partner:1:0', 'partner:1:1']) {
        assert.equal(await store.processed.exists(`processor:default:${id}`), true);
      }
      await app.shutdown();
      assert.equal((await admin.listTopics()).includes(missing), false);
    });
  } finally {
    await Promise.allSettled(apps.map((app) => app.shutdown()));
    await producer.disconnect().catch(() => undefined);
    await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
    await container.stop();
  }
});

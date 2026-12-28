import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import kafkaClient from '@confluentinc/kafka-javascript';
import { brokerFlavour, FLAVOUR_IMAGES, skipOrFailBroker, startKafka } from './broker.mjs';

// The broker the Kafka tests start: the flavour SNODRA_KAFKA_TEST_FLAVOUR names, a round trip on it,
// and the broker's own refusal of an offset commit from outside a group that has a member.

const { Kafka, ErrorCodes } = kafkaClient.KafkaJS;

/** `call`, or a failure naming `what` when it does not answer within `ms`. */
function within(call, ms, what) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${what}: no answer within ${Math.round(ms)} ms`)), ms);
  });
  return Promise.race([call, timeout]).finally(() => clearTimeout(timer));
}

/** A teardown step that may fail or hang: at most ten seconds, and its failure ignored. */
function settle(call) {
  return within(call, 10_000, 'the teardown').catch(() => undefined);
}

/** The value `read` gives once `accept` holds, at most `timeoutMs`; a failure naming `what` otherwise. */
async function eventually(read, accept, what, timeoutMs = 30_000) {
  const deadline = performance.now() + timeoutMs;
  let last;
  while (performance.now() < deadline) {
    // A coordinator still loading answers with an error: the read is retried until the deadline.
    try {
      last = await within(read(), Math.max(deadline - performance.now(), 1), what);
      if (accept(last)) return last;
    } catch (error) {
      last = String(error);
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  assert.fail(`${what}: not within ${timeoutMs} ms, last ${JSON.stringify(last)}`);
}

test('the flavour variable names the broker and the image variable replaces its image', () => {
  assert.deepEqual(brokerFlavour({}), { flavour: 'apache', image: FLAVOUR_IMAGES.apache, explicit: false });
  assert.deepEqual(brokerFlavour({ SNODRA_KAFKA_TEST_FLAVOUR: ' ' }).explicit, false, 'blank is unset');
  assert.deepEqual(brokerFlavour({ SNODRA_KAFKA_TEST_FLAVOUR: 'redpanda' }), {
    flavour: 'redpanda',
    image: FLAVOUR_IMAGES.redpanda,
    explicit: true,
  });
  assert.equal(
    brokerFlavour({ SNODRA_KAFKA_TEST_FLAVOUR: 'apache', SNODRA_KAFKA_TEST_IMAGE: 'apache/kafka:4.4.0' }).image,
    'apache/kafka:4.4.0',
  );
  assert.throws(
    () => brokerFlavour({ SNODRA_KAFKA_TEST_FLAVOUR: 'zookeeper' }),
    /SNODRA_KAFKA_TEST_FLAVOUR="zookeeper" is not a Kafka test broker: use one of apache, redpanda/,
  );
  assert.match(FLAVOUR_IMAGES.apache, /^apache\/kafka@sha256:[0-9a-f]{64}$/);
  assert.match(FLAVOUR_IMAGES.redpanda, /^redpandadata\/redpanda:v26\.3\.2@sha256:[0-9a-f]{64}$/);
});

test('without Docker a broker test skips locally, and fails in CI or with the flavour named', () => {
  let skipped = '';
  const t = {
    skip(message) {
      skipped = message;
    },
  };
  assert.equal(skipOrFailBroker(t, true, { SNODRA_KAFKA_TEST_FLAVOUR: 'redpanda' }), true);
  assert.equal(skipOrFailBroker(t, false, {}), false);
  assert.match(skipped, /Docker/);
  assert.throws(() => skipOrFailBroker(t, false, { CI: 'true' }), /Docker is required in CI/);
  assert.throws(
    () => skipOrFailBroker(t, false, { SNODRA_KAFKA_TEST_FLAVOUR: 'apache' }),
    /Docker is required with SNODRA_KAFKA_TEST_FLAVOUR set/,
  );
});

test('the broker started is the flavour named, and an idempotent produce comes back', {
  timeout: 300_000,
}, async (t) => {
  if (!skipOrFailBroker(t)) return;
  const { flavour, image } = brokerFlavour();
  const broker = await startKafka();
  const client = new Kafka({ 'bootstrap.servers': broker.bootstrap, 'client.id': 'snodra-broker-test' });
  const admin = client.admin();
  const producer = client.producer({ kafkaJS: { idempotent: true, acks: -1 } });
  const consumer = client.consumer({
    kafkaJS: { groupId: `orders.round-trip.${randomUUID()}`, fromBeginning: true, autoCommit: false },
  });
  const topic = `orders.round-trip.${randomUUID().replaceAll('-', '')}`;
  try {
    assert.equal(broker.flavour, flavour);
    assert.equal(broker.image, image);
    await admin.connect();
    const clusterId = await admin.clusterId({ timeout: 10_000 });
    if (flavour === 'redpanda') {
      assert.match(clusterId, /^redpanda\./, `a Redpanda cluster: ${clusterId}`);
    } else {
      assert.equal(clusterId, '4L6g3nShT-eMCtK--X86sw', 'the Apache cluster the container was given');
    }
    await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
    await producer.connect();
    await producer.send({
      topic,
      messages: [{ key: 'order-1', value: 'placed', headers: { type: 'orders.Placed' } }],
    });
    const got = Promise.withResolvers();
    await consumer.connect();
    await consumer.subscribe({ topics: [topic] });
    await consumer.run({
      eachMessage: async ({ message }) => {
        got.resolve(message);
      },
    });
    const message = await within(got.promise, 30_000, 'the record back');
    assert.equal(message.offset, '0');
    assert.equal(String(message.key), 'order-1');
    assert.equal(String(message.value), 'placed');
    assert.equal(String(message.headers.type), 'orders.Placed');
    assert.ok(Number(message.timestamp) > 0, `a timestamp: ${message.timestamp}`);
  } finally {
    await consumer.disconnect().catch(() => undefined);
    await producer.disconnect().catch(() => undefined);
    await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
    await broker.container.stop();
  }
});

/**
 * A consumer of `group` that never joins it: it assigns itself `topic`'s partition 0 and commits
 * there with no member id or generation. `commitCb` only queues the commit; the broker's answer
 * comes through `offset_commit_cb`, which the client delivers while the consumer is polled.
 */
function assignOnly(bootstrap, group, topic) {
  const consumer = new kafkaClient.KafkaConsumer(
    {
      'bootstrap.servers': bootstrap,
      'group.id': group,
      'enable.auto.commit': false,
      'client.id': 'snodra-outside',
      offset_commit_cb: true,
    },
    {},
  );
  return {
    connect: () =>
      new Promise((resolve, reject) => {
        consumer.connect({ timeout: 10_000 }, (error) => (error ? reject(error) : resolve()));
      }).then(() => consumer.assign([{ topic, partition: 0 }])),
    /** The broker's answer to the commit: its error, or null when it accepted it. */
    commit: (offset) => {
      const answered = new Promise((resolve) => {
        consumer.once('offset.commit', (error, offsets) => resolve(error ?? offsets?.[0]?.error ?? null));
        consumer.commitCb([{ topic, partition: 0, offset }], (error) => {
          if (error) resolve(error);
        });
      });
      const poll = setInterval(() => consumer.consume(1, () => undefined), 100);
      return answered.finally(() => clearInterval(poll));
    },
    disconnect: () => new Promise((resolve) => consumer.disconnect(() => resolve())),
  };
}

// The add-on's apply refuses from its own members() check before it commits, so the kit and the
// admin test never reach the broker's refusal. Here the broker is asked directly: while a member
// reads, a commit from a consumer of the group that is not a member of it must be refused with one
// of the errors apply maps to EventStoreSubscribersActiveError, and the committed offset must hold.
// The committer here is assign-only (no member id, no generation): the path the Rust and Python
// add-ons commit a reset through, and any outside tool's. This add-on's own apply commits through a
// subscribed one-off member instead, which the kit's reset checks and admin.test.mjs cover.
test('the broker itself refuses an outside commit while the group has a member', {
  timeout: 300_000,
}, async (t) => {
  if (!skipOrFailBroker(t)) return;
  const broker = await startKafka();
  const client = new Kafka({ 'bootstrap.servers': broker.bootstrap, 'client.id': 'snodra-refusal-test' });
  const admin = client.admin();
  const producer = client.producer({ kafkaJS: { idempotent: true } });
  const group = `orders.refusal.${randomUUID()}`;
  const topic = `orders.refusal.${randomUUID().replaceAll('-', '')}`;
  const member = client.consumer({
    kafkaJS: {
      groupId: group,
      fromBeginning: true,
      autoCommit: false,
      partitionAssignors: [kafkaClient.KafkaJS.PartitionAssignors.range],
    },
  });
  const outside = assignOnly(broker.bootstrap, group, topic);
  // The group's committed offset, read through the member's own coordinator connection: an admin
  // OffsetFetch here timed out on both brokers while the member was in the group.
  const committed = async () =>
    (await member.committed([{ topic, partition: 0 }], 5_000)).find((entry) => entry.partition === 0)?.offset;
  try {
    await admin.connect();
    await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
    await producer.connect();
    await producer.send({
      topic,
      messages: [
        { key: 'order-1', value: 'a' },
        { key: 'order-1', value: 'b' },
      ],
    });

    let read = 0;
    await member.connect();
    await member.subscribe({ topics: [topic] });
    await member.run({
      eachMessage: async ({ message }) => {
        read += 1;
        await member.commitOffsets([{ topic, partition: 0, offset: String(Number(message.offset) + 1) }]);
      },
    });
    await eventually(committed, (offset) => offset === '2', 'the member committed both records');
    assert.equal(read, 2);
    const described = await eventually(
      () => admin.describeGroups([group]),
      (result) => (result.groups.find((entry) => entry.groupId === group)?.members.length ?? 0) === 1,
      'one member in the group',
    );
    assert.equal(described.groups[0].state, kafkaClient.ConsumerGroupStates.STABLE, 'a stable group');

    await within(outside.connect(), 15_000, 'the outside consumer');
    const refused = await within(outside.commit(0), 15_000, 'the outside commit');
    assert.ok(refused, 'the broker refused the outside commit');
    const codes = {
      ERR_UNKNOWN_MEMBER_ID: ErrorCodes.ERR_UNKNOWN_MEMBER_ID,
      ERR_ILLEGAL_GENERATION: ErrorCodes.ERR_ILLEGAL_GENERATION,
      ERR_REBALANCE_IN_PROGRESS: ErrorCodes.ERR_REBALANCE_IN_PROGRESS,
      ERR_NON_EMPTY_GROUP: ErrorCodes.ERR_NON_EMPTY_GROUP,
    };
    for (const [name, code] of Object.entries(codes)) {
      assert.equal(typeof code, 'number', `the client defines ${name}`);
    }
    assert.ok(
      Object.values(codes).includes(refused.code),
      `a refusal apply maps to subscribers active, got ${refused.code} ${refused.message}`,
    );
    t.diagnostic(`${broker.flavour} refused the outside commit: ${refused.code} ${refused.message}`);
    assert.equal(await committed(), '2', 'the committed offset did not move');
  } finally {
    await settle(outside.disconnect());
    await settle(member.disconnect());
    await settle(producer.disconnect());
    await settle(admin.deleteTopics({ topics: [topic] }));
    await settle(admin.disconnect());
    await broker.container.stop();
  }
});

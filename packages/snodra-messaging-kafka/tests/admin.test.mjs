import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import kafkaClient from '@confluentinc/kafka-javascript';
import { EVENT_HEADERS, EventStoreInvalidError, EventStoreSubscribersActiveError } from 'snodra-messaging';
import { freePort, skipOrFail, startContainer } from '../../../tests/support/containers.mjs';
import { kafka } from '../dist/index.js';
import { partitionFor } from '../dist/offsets.js';

// The Kafka event store's reset side against a real broker: the group's members, the plan of the
// four targets and the apply that commits the reset offsets through a one-off member of the group
// (D-32c). The container is the one every other library pins; a run creates its own topics with a
// fresh suffix and deletes them, and stops only the container it started.

const { Kafka } = kafkaClient.KafkaJS;
const KAFKA_IMAGE = 'apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b';
const PARTITIONS = 6;
const CLIENT_ID = 'snodra-reset-test';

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
      CLUSTER_ID: '4L6g3nShT-eMCtK--X86sw',
    },
    waitFor: { log: /Kafka Server started/, times: 1 },
  });
  return { container, bootstrap: `127.0.0.1:${container.port('kafka')}` };
}

/** The next delivery `subscription` gives, at most `timeoutMs`. */
async function delivery(subscription, timeoutMs = 30_000) {
  const deadline = performance.now() + timeoutMs;
  for (;;) {
    const left = deadline - performance.now();
    assert.ok(left > 0, 'a delivery within the bound');
    const event = await within(subscription.next(), left, 'next');
    if (event.kind === 'delivery') {
      return event;
    }
  }
}

/** `call`, or a failure naming `what` when it does not answer within `ms`. */
function within(call, ms, what) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${what}: no answer within ${Math.round(ms)} ms`)), ms);
  });
  return Promise.race([call, timeout]).finally(() => clearTimeout(timer));
}

/** The value `read` gives once `accept` holds, at most `timeoutMs`; the last value otherwise. */
async function eventually(read, accept, timeoutMs = 10_000) {
  const deadline = performance.now() + timeoutMs;
  let last;
  while (performance.now() < deadline) {
    last = await read();
    if (accept(last)) {
      return last;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  return last;
}

/** One key per partition, chosen so the producer's murmur2 rule places them there. */
function keysFor(partitions) {
  const keys = new Map();
  for (let index = 0; keys.size < partitions; index += 1) {
    const key = `reset-${index}`;
    const partition = partitionFor(key, partitions);
    if (partition !== undefined && !keys.has(partition)) {
      keys.set(partition, key);
    }
  }
  return keys;
}

test('the Kafka reset side works against a real broker', {
  timeout: 900_000,
}, async (t) => {
  if (!skipOrFail(t)) return;
  const { container, bootstrap } = await startBroker();
  const raw = new Kafka({ 'bootstrap.servers': bootstrap, 'client.id': 'snodra-reset-test-admin' }).admin();
  await raw.connect();
  const topics = [];
  const stores = [];
  const store = () => {
    const opened = kafka({
      bootstrapServers: bootstrap,
      clientId: CLIENT_ID,
      statusRefreshMs: 1_000,
      adminTimeoutMs: 10_000,
    });
    stores.push(opened);
    return opened;
  };
  const topic = async (partitions = PARTITIONS) => {
    const name = `snodra.reset.${randomUUID().replaceAll('-', '')}`;
    await raw.createTopics({ topics: [{ topic: name, numPartitions: partitions, replicationFactor: 1 }] });
    topics.push(name);
    return name;
  };
  const event = (source, key, id) => ({
    source,
    id,
    type: 'orders.Placed',
    key,
    headers: {
      [EVENT_HEADERS.type]: 'orders.Placed',
      [EVENT_HEADERS.id]: id,
      [EVENT_HEADERS.timestamp]: new Date().toISOString(),
      [EVENT_HEADERS.source]: 'orders-service',
    },
    payload: new TextEncoder().encode(JSON.stringify({ id })),
  });
  const groupName = (what) => `orders.${what}.${randomUUID().replaceAll('-', '')}`;
  const heads = async (source) =>
    new Map(
      (await raw.fetchTopicOffsets(source)).map((entry) => [entry.partition, String(Math.max(Number(entry.high), 0))]),
    );
  try {
    console.error('MARK members');
    await t.test('members() is empty for a group that never subscribed and lists two live instances', async () => {
      const source = await topic();
      const group = groupName('members');
      const events = store();
      const reset = events.admin({ name: group, source });
      assert.deepEqual(await reset.members(), [], 'no member of a group that never subscribed');

      const first = await events.subscribe({ name: group, source });
      const second = await events.subscribe({ name: group, source });
      try {
        const live = await eventually(
          () => reset.members(),
          (members) => members.length === 2,
        );
        assert.deepEqual(
          live,
          [`${CLIENT_ID}-${group}-1`, `${CLIENT_ID}-${group}-2`].sort(),
          'the two subscriptions, by client id',
        );
      } finally {
        await first.close();
        await second.close();
      }
      const gone = await eventually(
        () => reset.members(),
        (members) => members.length === 0,
      );
      assert.deepEqual(gone, [], 'no member once both left');
    });

    console.error('MARK plan');
    await t.test('plan maps every partition to each target, until the committed position', async () => {
      const source = await topic();
      const group = groupName('plan');
      const events = store();
      const reset = events.admin({ name: group, source });
      const segments = Array.from({ length: PARTITIONS }, (_, index) => String(index));

      const earliest = await reset.plan({ kind: 'earliest' });
      assert.equal(earliest.length, PARTITIONS, 'every partition');
      assert.deepEqual(
        earliest.map((range) => range.segment),
        segments,
        'in segment order',
      );
      for (const range of earliest) {
        assert.equal(range.source, source);
        assert.equal(range.start, '0', 'the earliest offset');
        assert.equal(range.until, '', 'no committed position yet');
      }
      const latest = await reset.plan({ kind: 'latest' });
      for (const range of latest) {
        assert.equal(range.start, '0', 'the head of an empty topic');
        assert.equal(range.until, '');
      }
      const positions = await reset.plan({ kind: 'positions', positions: [{ segment: '3', position: '0' }] });
      assert.deepEqual(positions, [{ source, segment: '3', start: '0', until: '' }], 'the listed partition only');

      // One record on every partition, so each head and each committed position is one.
      for (const [, key] of keysFor(PARTITIONS)) {
        await events.publish(event(source, key, randomUUID()));
      }
      const subscription = await events.subscribe({ name: group, source });
      const seen = [];
      try {
        while (seen.length < PARTITIONS) {
          const got = await delivery(subscription);
          if (!seen.some((one) => one.segment === got.segment && one.position === got.position)) {
            seen.push(got);
          }
          await subscription.ack(got.segment, got.position);
        }
      } finally {
        await subscription.close();
      }

      const after = await reset.plan({ kind: 'earliest' });
      for (const range of after) {
        assert.equal(range.start, '0');
        assert.equal(range.until, '1', 'the acknowledged record plus one');
      }
      const atHead = await reset.plan({ kind: 'latest' });
      for (const range of atHead) {
        assert.equal(range.start, '1', 'the head');
        assert.equal(range.until, '1');
      }

      // The first record published is the earliest; a timestamp at its own time moves its
      // partition to it.
      const oldest = seen.reduce((left, right) => (left.timestampMs <= right.timestampMs ? left : right));
      const at = await reset.plan({ kind: 'timestamp', timestampMs: oldest.timestampMs });
      const moved = at.find((range) => range.segment === oldest.segment);
      assert.equal(moved?.start, oldest.position, 'a timestamp at a record moves its partition to it');

      // A time after every record moves every partition to its head.
      const newest = Math.max(...seen.map((one) => one.timestampMs));
      const past = await reset.plan({ kind: 'timestamp', timestampMs: newest + 1 });
      const currentHeads = await heads(source);
      for (const range of past) {
        assert.equal(range.start, currentHeads.get(Number(range.segment)), 'the head');
      }
    });

    console.error('MARK invalid');
    await t.test(
      'plan refuses an unknown segment, a non-offset, a partition twice and a position past the head',
      async () => {
        const source = await topic();
        const group = groupName('invalid');
        const events = store();
        const reset = events.admin({ name: group, source });
        const head = (await heads(source)).get(0);
        assert.equal(head, '0', 'an empty partition');
        for (const target of [
          { kind: 'positions', positions: [{ segment: '99', position: '0' }] },
          { kind: 'positions', positions: [{ segment: '0', position: 'not-an-offset' }] },
          {
            kind: 'positions',
            positions: [
              { segment: '0', position: '0' },
              { segment: '00', position: '0' },
            ],
          },
          { kind: 'positions', positions: [{ segment: '0', position: '1' }] },
          { kind: 'positions', positions: [] },
        ]) {
          await assert.rejects(reset.plan(target), EventStoreInvalidError, JSON.stringify(target));
        }
        await assert.rejects(
          events.admin({ name: group, source: `snodra.missing.${randomUUID().replaceAll('-', '')}` }).plan({
            kind: 'earliest',
          }),
          EventStoreInvalidError,
          'a topic that does not exist',
        );
      },
    );

    console.error('MARK apply');
    await t.test('apply refuses while an instance reads, and a reset replays what it acknowledged', async () => {
      const source = await topic();
      const group = groupName('apply');
      const events = store();
      const reset = events.admin({ name: group, source });
      const key = keysFor(PARTITIONS).get(3);
      const sent = Array.from({ length: 3 }, () => event(source, key, randomUUID()));
      for (const outgoing of sent) {
        await events.publish(outgoing);
      }
      const subscription = await events.subscribe({ name: group, source });
      const seen = [];
      try {
        while (seen.length < sent.length) {
          const got = await delivery(subscription);
          if (!seen.some((one) => one.position === got.position)) {
            seen.push(got);
          }
        }
        for (const got of seen) {
          await subscription.ack(got.segment, got.position);
        }
        const earliest = await reset.plan({ kind: 'earliest' });
        await assert.rejects(reset.apply(earliest), (error) => {
          assert.ok(
            error instanceof EventStoreSubscribersActiveError,
            `subscribers active, got ${error?.constructor?.name}`,
          );
          assert.ok(error.members.length > 0, 'the refusal names the members');
          assert.ok(
            error.members.includes(`${CLIENT_ID}-${group}-1`),
            `the live instance: ${JSON.stringify(error.members)}`,
          );
          return true;
        });
      } finally {
        await subscription.close();
      }
      await eventually(
        () => reset.members(),
        (members) => members.length === 0,
      );

      const earliest = await reset.plan({ kind: 'earliest' });
      await reset.apply(earliest);
      const committed = await events.committedOffsets(group, source);
      assert.equal(committed.size, PARTITIONS, 'every partition moved');
      for (const [partition, offset] of committed) {
        assert.equal(offset, 0n, `partition ${partition} moved to the earliest offset`);
      }

      const again = await events.subscribe({ name: group, source });
      const replayed = [];
      try {
        while (replayed.length < sent.length) {
          const got = await delivery(again);
          if (!replayed.some((one) => one.position === got.position)) {
            replayed.push(got);
          }
        }
      } finally {
        await again.close();
      }
      assert.deepEqual(
        replayed.map((got) => got.headers[EVENT_HEADERS.id]).sort(),
        sent.map((outgoing) => outgoing.id).sort(),
        'the acknowledged history replays',
      );
    });
  } finally {
    for (const opened of stores) {
      await opened.close().catch(() => undefined);
    }
    for (const name of topics) {
      await raw.deleteTopics({ topics: [name] }).catch(() => undefined);
    }
    await raw.disconnect().catch(() => undefined);
    await container.stop();
  }
});

import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import kafkaClient from '@confluentinc/kafka-javascript';
import { EVENT_HEADERS, EventStoreInvalidError, EventStoreRejectedError, MemoryStore } from 'snodra-messaging';
import { EVENT_STORE_CHECKS, EVENT_STORE_L3_CHECKS, runEventStoreConformance } from 'snodra-messaging/testing';
import { freePort, skipOrFail, startContainer } from '../../../tests/support/containers.mjs';
import { kafka } from '../dist/index.js';

// The Kafka event store against a real broker: the event-store conformance kit, and the wire
// rules the public page pins (https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules).
// The container is the one every other library pins; a run creates its own topics with a fresh
// suffix and deletes them, and stops only the container it started.

const { Kafka } = kafkaClient.KafkaJS;
const KAFKA_IMAGE = 'apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b';
const PARTITIONS = 6;

/** The broker of one test run: a single KRaft node whose client listener is on a fixed host port. */
async function startBroker() {
  const hostPort = await freePort();
  const container = await startContainer({
    image: KAFKA_IMAGE,
    // The advertised listener has to name the port the client dials before the broker starts, so
    // the container's 9092 is bound to this exact host port.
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

test('the Kafka event store passes the kit and the pinned wire rules against a real broker', {
  timeout: 900_000,
}, async (t) => {
  if (!skipOrFail(t)) return;
  const { container, bootstrap } = await startBroker();
  const admin = new Kafka({ 'bootstrap.servers': bootstrap, 'client.id': 'snodra-kafka-test-admin' }).admin();
  await admin.connect();
  const topics = [];
  const stores = [];
  const store = (config = {}) => {
    const opened = kafka({ bootstrapServers: bootstrap, statusRefreshMs: 1_000, adminTimeoutMs: 10_000, ...config });
    stores.push(opened);
    return opened;
  };
  const topic = async (partitions = PARTITIONS) => {
    const name = `snodra.kit.${randomUUID().replaceAll('-', '')}`;
    // `createTopics` in this client rejects `waitForLeaders`; the producer waits for metadata.
    await admin.createTopics({ topics: [{ topic: name, numPartitions: partitions, replicationFactor: 1 }] });
    topics.push(name);
    return name;
  };
  const event = (source, key, id, headers = {}, payload = undefined) => {
    const type = 'orders.Placed';
    const standard = {
      [EVENT_HEADERS.type]: type,
      [EVENT_HEADERS.id]: id,
      [EVENT_HEADERS.correlationId]: `correlation-${id}`,
      [EVENT_HEADERS.timestamp]: new Date().toISOString(),
      [EVENT_HEADERS.source]: 'orders-service',
      [EVENT_HEADERS.userId]: '',
      [EVENT_HEADERS.traceparent]: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
      ...headers,
    };
    return {
      source,
      id,
      type,
      key,
      headers: standard,
      payload: payload ?? new TextEncoder().encode(JSON.stringify({ id, amount: 42 })),
    };
  };
  try {
    await t.test('the event-store kit passes all twelve checks at level 3', async () => {
      const source = await topic();
      // The store declares replay, browse, lag and the native dead-letter source: the nine, then
      // the replay, lag and dead-letter forms, twelve in all; browse skips the no-browser check.
      assert.deepEqual([...store().capabilities].sort(), ['browse', 'lag', 'native-dead-letter', 'replay']);
      assert.equal(EVENT_STORE_CHECKS.length, 9, 'the kit’s nine level-2 checks');
      const picked = ['replay_from_earliest_redelivers_history', 'lag_counts_unacked', 'dead_letter_source_receives'];
      for (const id of picked) {
        assert.ok(
          EVENT_STORE_L3_CHECKS.some((check) => check.id === id),
          `the level-3 run picks ${id}`,
        );
      }
      await runEventStoreConformance(
        {
          source,
          open: () => store(),
          markers: new MemoryStore().processed,
        },
        { level: 3 },
      );
    });

    await t.test('headers are read by name, the schema version and an extra header included', async () => {
      const source = await topic(1);
      const events = store();
      const id = randomUUID();
      const extra = { 'x-first': 'a', 'x-last': 'z', [EVENT_HEADERS.schemaVersion]: '3' };
      const published = event(source, 'order-1', id, extra);
      await events.publish(published);
      const subscription = await events.subscribe({ name: `orders.headers.${id}`, source });
      try {
        const got = await delivery(subscription);
        for (const [name, value] of Object.entries(published.headers)) {
          assert.equal(got.headers[name], value, `header ${name}`);
        }
        assert.equal(got.key, 'order-1');
        assert.deepEqual(got.payload, published.payload);
        assert.ok(got.timestampMs > 0, `an append time: ${got.timestampMs}`);
        await subscription.ack(got.segment, got.position);
      } finally {
        await subscription.close();
      }
    });

    await t.test('the group is the subscription name, and the committed offset is the next one', async () => {
      const source = await topic(1);
      const events = store();
      const id = randomUUID();
      const group = `orders.projector.${id}`;
      const first = event(source, 'order-42', randomUUID());
      const second = event(source, 'order-42', randomUUID());
      await events.publish(first);
      await events.publish(second);
      const subscription = await events.subscribe({ name: group, source });
      try {
        const got = await delivery(subscription);
        assert.equal(got.headers[EVENT_HEADERS.id], first.id, 'the first record, in order');
        await subscription.ack(got.segment, got.position);

        const next = (BigInt(got.position) + 1n).toString();
        const offsets = await eventually(
          () => admin.fetchOffsets({ groupId: group, topics: [source] }),
          (read) =>
            read
              .find((entry) => entry.topic === source)
              ?.partitions.some((part) => String(part.partition) === got.segment && part.offset === next) ?? false,
        );
        const partition = offsets
          .find((entry) => entry.topic === source)
          ?.partitions.find((part) => String(part.partition) === got.segment);
        assert.equal(partition?.offset, next, 'the committed offset is the acknowledged one plus one');

        // The spike's admin read: the group is the subscription name, its member's assignment
        // is `member.assignment.topicPartitions` and `memberAssignment` is null. The group
        // protocol is the client's classic one and the assignor is `range`, the one every
        // official add-on offers (the wire rules' shared assignor).
        const described = await eventually(
          () => admin.describeGroups([group]),
          (read) => (read.groups?.find((entry) => entry.groupId === group)?.members?.length ?? 0) > 0,
        );
        const description = described.groups.find((entry) => entry.groupId === group);
        assert.equal(description?.protocolType, 'consumer');
        assert.equal(description?.protocol, 'range');
        const member = description?.members[0];
        assert.ok(
          member?.assignment.topicPartitions.some(
            (entry) => entry.topic === source && String(entry.partition) === got.segment,
          ),
          'the member holds the partition',
        );
        assert.equal(member?.memberAssignment, null);
      } finally {
        await subscription.close();
      }
    });

    await t.test('the producer places a keyed record on the pinned partition', async () => {
      const source = await topic(PARTITIONS);
      const events = store();
      // The pinned placement: murmur2 with seed 0x9747b28c, masked positive, modulo 6, so `order-1` → 4
      // and `order-42` → 0 (offsets.test.mjs pins the math). librdkafka's default, `consistent_random`,
      // is CRC32 and would place them elsewhere, while the kit's "one segment per key, in publish order"
      // would still pass. The client's KafkaJS producer sets `partitioner=murmur2_random` itself, so
      // deleting the add-on's line cannot be seen here; this ties the murmur2 vectors to a live broker
      // and catches losing the `kafkaJS` block, a client that stops forcing the value, or an override.
      const subscription = await events.subscribe({ name: `orders.placement.${randomUUID()}`, source });
      try {
        await events.publish(event(source, 'order-1', randomUUID()));
        await events.publish(event(source, 'order-42', randomUUID()));
        const seen = [];
        while (seen.length < 2) {
          const got = await delivery(subscription);
          if (!seen.some((prior) => prior.key === got.key)) {
            seen.push(got);
          }
          await subscription.ack(got.segment, got.position);
        }
        const segmentOfKey = new Map(seen.map((got) => [got.key, got.segment]));
        assert.equal(segmentOfKey.get('order-1'), '4', 'order-1 lands on partition 4');
        assert.equal(segmentOfKey.get('order-42'), '0', 'order-42 lands on partition 0');
      } finally {
        await subscription.close();
      }
    });

    await t.test('segments() reports the position, the committed offset, the head and the lag', async () => {
      const source = await topic(1);
      const events = store();
      const subscription = await events.subscribe({ name: `orders.lag.${randomUUID()}`, source });
      try {
        await events.publish(event(source, 'order-1', randomUUID()));
        await events.publish(event(source, 'order-1', randomUUID()));
        const got = await delivery(subscription);
        await subscription.ack(got.segment, got.position);
        // `position` is the next offset to read; `committed` is the acknowledged one; `head` is
        // the end offset the status poll reads. Two records, one read: the lag is one.
        const status = await eventually(
          () => Promise.resolve(subscription.segments()[0]),
          (read) => read !== undefined && read.head === '2' && read.lag === 1,
        );
        assert.equal(status?.segment, got.segment);
        assert.equal(status?.position, '1', 'the next position to read');
        assert.equal(status?.committed, '1', 'the acknowledged position plus one');
        assert.equal(status?.head, '2', 'the end offset');
        assert.equal(status?.lag, 1, 'one record not yet read');
      } finally {
        await subscription.close();
      }
    });

    await t.test('a crash before the ack redelivers exactly the unacknowledged records', async () => {
      const source = await topic(1);
      const events = store();
      const group = `orders.crash.${randomUUID()}`;
      const sent = [
        event(source, 'order-7', randomUUID()),
        event(source, 'order-7', randomUUID()),
        event(source, 'order-7', randomUUID()),
      ];
      for (const outgoing of sent) {
        await events.publish(outgoing);
      }
      const first = await events.subscribe({ name: group, source });
      const seen = [];
      try {
        while (seen.length < sent.length) {
          const got = await delivery(first);
          if (!seen.some((delivery) => delivery.position === got.position)) {
            seen.push(got);
          }
        }
        await first.ack(seen[0].segment, seen[0].position);
      } finally {
        await first.close(); // the crash: one acknowledged, two not
      }

      const second = await events.subscribe({ name: group, source });
      const again = [];
      try {
        while (again.length < 2) {
          const got = await delivery(second);
          if (!again.some((delivery) => delivery.position === got.position)) {
            again.push(got);
          }
        }
      } finally {
        await second.close();
      }
      assert.deepEqual(
        again.map((got) => got.headers[EVENT_HEADERS.id]),
        sent.slice(1).map((outgoing) => outgoing.id),
        'exactly the unacknowledged records, in order',
      );
    });

    await t.test('an oversized record is rejected at once', async () => {
      const source = await topic(1);
      const events = store();
      const payload = new Uint8Array(2 * 1024 * 1024);
      await assert.rejects(events.publish(event(source, 'order-1', randomUUID(), {}, payload)), (error) => {
        assert.ok(error instanceof EventStoreRejectedError, `a rejection, got ${error?.constructor?.name}`);
        assert.equal(error.code, 'EVENT_STORE_REJECTED');
        assert.match(error.message, /rejected by the event store/);
        return true;
      });
    });

    await t.test(
      'an empty source is invalid and a source that cannot be a topic is rejected before the broker',
      async () => {
        const events = store();
        const outgoing = event('', 'order-1', randomUUID());
        await assert.rejects(events.publish(outgoing), (error) => {
          assert.ok(error instanceof EventStoreInvalidError, `an invalid source, got ${error?.constructor?.name}`);
          assert.equal(error.message, 'invalid: the event has no source');
          return true;
        });
        const invalid = event('not a topic', 'order-1', randomUUID());
        await assert.rejects(events.publish(invalid), EventStoreRejectedError);
      },
    );
  } finally {
    for (const opened of stores) {
      await opened.close().catch(() => undefined);
    }
    for (const name of topics) {
      await admin.deleteTopics({ topics: [name] }).catch(() => undefined);
    }
    await admin.disconnect().catch(() => undefined);
    await container.stop();
  }
});

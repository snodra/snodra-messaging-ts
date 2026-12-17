/**
 * The RabbitMQ Streams event store against a real broker: the event-store conformance kit's nine
 * level-2 checks and the four level-3 capability checks this store's set picks, and the wire rules
 * the public page pins that the kit cannot see — one AMQP 1.0 `data` section per event with the
 * event id, the content type, the `x-routing-key` annotation and every header an application
 * property, the pinned partitions, the four subscribe properties of a consumer as the management API
 * lists them, the stored offset as the next one to read (written every 5 s and at close, answered on
 * activation), and the level-2 capabilities.
 *
 * Each check reads a source of its own: a new subscription name starts at the earliest position of
 * every segment, so a source shared with an earlier check would hand it that check's events too.
 *
 * https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules
 */

import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { connect, Offset } from 'rabbitmq-stream-js-client';
import {
  EVENT_HEADERS,
  EventStoreInvalidError,
  EventStoreRejectedError,
  EventStoreUnsupportedError,
  MemoryStore,
} from 'snodra-messaging';
import { EVENT_STORE_CHECKS, EVENT_STORE_L3_CHECKS, runEventStoreConformance } from 'snodra-messaging/testing';
import { freePort, skipOrFail, startContainer } from '../../../tests/support/containers.mjs';
import { partitionFor, rabbitmq } from '../dist/index.js';

// The broker every other library pins: RabbitMQ 4.4.0 with the stream, stream-management and
// management plugins. A run creates its own super streams with a fresh suffix, deletes them, and
// stops only the container it started.
const RABBITMQ_IMAGE = 'rabbitmq@sha256:753099a19b577c322117f793f864b3129cbba96d40317221a69d73976e3c843c';
const PARTITIONS = 6;

/** The pinned partitions the wire rules give for six partitions. */
const PINNED_PARTITIONS = new Map([
  ['order-1', 0],
  ['order-2', 2],
  ['customer-123', 5],
  ['order-7', 3],
  ['', 4],
]);

/** The broker of one test run, its host address and its management API. */
async function startBroker() {
  const hostPort = await freePort();
  const container = await startContainer({
    image: RABBITMQ_IMAGE,
    // The node advertises the address a client dials before it starts, so the container's 5552 is
    // bound to this exact host port and the metadata points back at it.
    ports: { stream: { container: 5552, host: hostPort }, management: 15672 },
    env: {
      RABBITMQ_DEFAULT_USER: 'guest',
      RABBITMQ_DEFAULT_PASS: 'guest',
      RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS: `-rabbitmq_stream advertised_host "127.0.0.1" -rabbitmq_stream advertised_port ${hostPort}`,
    },
    command: [
      'sh',
      '-c',
      'rabbitmq-plugins enable --offline rabbitmq_management rabbitmq_stream rabbitmq_stream_management && docker-entrypoint.sh rabbitmq-server',
    ],
    waitFor: { log: /Server startup complete/, times: 1 },
    startupTimeoutMs: 300_000,
  });
  return {
    container,
    address: `127.0.0.1:${hostPort}`,
    port: hostPort,
    management: `http://127.0.0.1:${container.port('management')}`,
  };
}

/** The broker's stream consumers, from the management API. */
async function consumersOf(management, name) {
  const authorization = `Basic ${Buffer.from('guest:guest').toString('base64')}`;
  const response = await fetch(`${management}/api/stream/consumers/%2F`, {
    headers: { authorization, accept: 'application/json' },
  });
  assert.equal(response.status, 200, 'the management API answers');
  const consumers = await response.json();
  return consumers.filter((consumer) => consumer.properties?.name === name);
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

/** An event of `source`: the seven standard headers, `key`, an id and a JSON object payload. */
function event(source, key, id = randomUUID(), headers = {}, payload = undefined) {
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
}

test('the RabbitMQ Streams event store passes the kit and the pinned wire rules against a real broker', {
  timeout: 1_800_000,
}, async (t) => {
  if (!skipOrFail(t)) return;
  const broker = await startBroker();
  const suffix = randomUUID().replaceAll('-', '');
  const stores = [];
  const clients = [];
  const sources = [];
  let created = 0;
  const store = (config = {}) => {
    const opened = rabbitmq({ hosts: [broker.address], ...config });
    stores.push(opened);
    return opened;
  };
  const client = async () => {
    const opened = await connect({
      hostname: '127.0.0.1',
      port: broker.port,
      username: 'guest',
      password: 'guest',
      vhost: '/',
    });
    clients.push(opened);
    return opened;
  };
  const admin = await client();
  const create = async (partitions = 1) => {
    created += 1;
    const name = `snodra.events.${suffix}.${created}`;
    const bindingKeys = Array.from({ length: partitions }, (_, index) => `${index}`);
    await admin.createSuperStream({ streamName: name }, bindingKeys, partitions);
    await admin.createStream({ stream: `${name}.dlt` });
    sources.push(name);
    return name;
  };
  try {
    await t.test('the event-store kit passes all nine checks', async () => {
      assert.equal(EVENT_STORE_CHECKS.length, 9, 'the kit’s nine checks');
      await runEventStoreConformance({
        source: await create(PARTITIONS),
        open: () => store(),
        markers: new MemoryStore().processed,
      });
    });

    await t.test('the level-3 kit runs the three capability checks this store picks, and passes them', async () => {
      const events = store();
      // The store declares browse, lag and native-dead-letter and not replay, so the kit picks
      // admin_without_replay_is_unsupported, lag_counts_unacked and dead_letter_source_receives
      // (the .dlt stream exists); browse skips the no-browser check.
      assert.deepEqual([...events.capabilities].sort(), ['browse', 'lag', 'native-dead-letter']);
      assert.equal(events.supports('replay'), false);
      assert.equal(events.supports('browse'), true);
      assert.equal(EVENT_STORE_L3_CHECKS.length, 6, 'the kit’s six level-3 checks');
      // Nine level-2 checks plus the three the capabilities pick (not replay_…, lag_unknown_… or no_browser_…).
      assert.equal(EVENT_STORE_CHECKS.length + 3, 12, 'the level-3 run is twelve checks');
      await runEventStoreConformance(
        { source: await create(PARTITIONS), open: () => store(), markers: new MemoryStore().processed },
        { level: 3 },
      );
    });

    await t.test('the message is one data section with the id, the type, the key and the headers', async () => {
      const source = await create(1);
      const id = randomUUID();
      const published = event(source, 'order-1', id, { 'x-first': 'a', [EVENT_HEADERS.schemaVersion]: '3' });
      const reader = await client();
      let seen;
      const consumer = await reader.declareConsumer(
        { stream: `${source}-0`, offset: Offset.next(), consumerRef: `wire.${suffix}` },
        (message) => {
          seen = message;
        },
      );
      try {
        await store().publish(published);
        await eventually(
          () => Promise.resolve(seen),
          (message) => message !== undefined,
        );
        assert.ok(seen !== undefined, 'the message arrives');
        assert.deepEqual(new Uint8Array(seen.content), published.payload, 'one data section, the payload');
        assert.ok(!seen.amqpValue, 'no amqp-value section');
        assert.equal(seen.messageProperties?.messageId, published.id, 'properties.message-id');
        assert.equal(seen.messageProperties?.contentType, 'application/json', 'properties.content-type');
        assert.equal(seen.messageAnnotations?.['x-routing-key'], 'order-1', 'the x-routing-key annotation');
        for (const [name, value] of Object.entries(published.headers)) {
          assert.equal(seen.applicationProperties?.[name], value, `application property ${name}`);
        }
        // An empty header value travels as an empty AMQP string, never a null.
        assert.equal(seen.applicationProperties?.[EVENT_HEADERS.userId], '', 'an empty header value');
      } finally {
        await consumer.close();
      }
    });

    await t.test('an unkeyed event carries no annotation and routes by its id', async () => {
      const source = await create(PARTITIONS);
      const published = event(source, undefined);
      // The routing math is pinned by routing.test.mjs; here the store must route by the id.
      const expected = partitionFor(published.id, PARTITIONS);
      const reader = await client();
      let seen;
      const consumer = await reader.declareConsumer(
        { stream: `${source}-${expected}`, offset: Offset.next(), consumerRef: `wire.unkeyed.${suffix}` },
        (message) => {
          seen = message;
        },
      );
      try {
        await store().publish(published);
        await eventually(
          () => Promise.resolve(seen),
          (message) => message !== undefined,
        );
        assert.ok(seen !== undefined, 'the message arrives on the partition of its id');
        assert.deepEqual(Object.keys(seen.messageAnnotations ?? {}), [], 'no x-routing-key annotation');
        assert.equal(seen.messageProperties?.messageId, published.id);
      } finally {
        await consumer.close();
      }
    });

    await t.test('the four subscribe properties are on every partition, as the management API lists them', async () => {
      const source = await create(PARTITIONS);
      const name = `orders.projector.${suffix}`;
      const subscription = await store().subscribe({ name, source });
      try {
        const consumers = await eventually(
          () => consumersOf(broker.management, name),
          (listed) => listed.length === PARTITIONS,
        );
        assert.equal(consumers.length, PARTITIONS, 'the consumer name on every partition');
        assert.deepEqual(
          consumers.map((consumer) => consumer.queue?.name).sort(),
          Array.from({ length: PARTITIONS }, (_, index) => `${source}-${index}`).sort(),
          'one consumer per partition stream',
        );
        const members = new Set();
        for (const consumer of consumers) {
          assert.equal(consumer.properties['single-active-consumer'], 'true', 'single-active-consumer');
          assert.equal(consumer.properties.name, name, 'name');
          assert.equal(consumer.properties['super-stream'], source, 'super-stream');
          assert.match(consumer.properties['snodra-member'], /^[0-9a-f-]{36}$/, 'snodra-member');
          members.add(consumer.properties['snodra-member']);
        }
        assert.equal(members.size, 1, 'one snodra-member id per subscription instance');
      } finally {
        await subscription.close();
      }
    });

    await t.test('the stored offset is the next one to read, written at close and answered on activation', async () => {
      const source = await create(1);
      const name = `orders.offsets.${suffix}`;
      const events = store();
      const sent = [event(source, 'order-2'), event(source, 'order-2'), event(source, 'order-2')];
      for (const outgoing of sent) {
        await events.publish(outgoing);
      }
      const first = await events.subscribe({ name, source });
      let position;
      try {
        const got = await delivery(first);
        assert.equal(got.headers[EVENT_HEADERS.id], sent[0].id, 'the first record, in order');
        position = got.position;
        await first.ack(got.segment, got.position);
      } finally {
        await first.close(); // the close stores the acknowledged offset
      }
      const reader = await client();
      const stored = await eventually(
        () => reader.queryOffset({ reference: name, stream: `${source}-0` }).catch(() => undefined),
        (value) => value !== undefined,
      );
      assert.equal(stored, BigInt(position) + 1n, 'the stored value is the acknowledged offset plus one');

      const second = await events.subscribe({ name, source });
      try {
        const again = await delivery(second);
        assert.equal(
          again.position,
          String(BigInt(position) + 1n),
          'a subscription answers the broker with the stored offset on activation',
        );
        assert.equal(again.headers[EVENT_HEADERS.id], sent[1].id, 'the record after the stored offset');
      } finally {
        await second.close();
      }
    });

    await t.test('a position is stored every 5 s, without a close', async () => {
      const source = await create(1);
      const name = `orders.interval.${suffix}`;
      const events = store({ offsetStoreInterval: 5_000 });
      await events.publish(event(source, 'order-7'));
      const subscription = await events.subscribe({ name, source });
      try {
        const got = await delivery(subscription);
        await subscription.ack(got.segment, got.position);
        const reader = await client();
        const stored = await eventually(
          () => reader.queryOffset({ reference: name, stream: `${source}-0` }).catch(() => undefined),
          (value) => value !== undefined,
          15_000,
        );
        assert.equal(stored, BigInt(got.position) + 1n, 'the offset store interval writes the position');
      } finally {
        await subscription.close();
      }
    });

    await t.test('a position is stored every offset-store-messages acknowledgements', async () => {
      const source = await create(1);
      const name = `orders.count.${suffix}`;
      // The interval is ten minutes away, so only the acknowledgement count can write the offset.
      const events = store({ offsetStoreMessages: 2, offsetStoreInterval: 600_000 });
      const sent = [event(source, 'order-1'), event(source, 'order-1'), event(source, 'order-1')];
      for (const outgoing of sent) {
        await events.publish(outgoing);
      }
      const subscription = await events.subscribe({ name, source });
      const reader = await client();
      try {
        const first = await delivery(subscription);
        await subscription.ack(first.segment, first.position);
        assert.equal(
          await reader.queryOffset({ reference: name, stream: `${source}-0` }).catch(() => undefined),
          undefined,
          'one acknowledgement of two stores nothing yet',
        );
        const second = await delivery(subscription);
        await subscription.ack(second.segment, second.position);
        const stored = await eventually(
          () => reader.queryOffset({ reference: name, stream: `${source}-0` }).catch(() => undefined),
          (value) => value !== undefined,
          5_000,
        );
        assert.equal(stored, BigInt(second.position) + 1n, 'the second acknowledgement writes the position');
      } finally {
        await subscription.close();
      }
    });

    await t.test('the pinned partitions hold against the broker', async () => {
      const source = await create(PARTITIONS);
      const events = store();
      const keyed = [...PINNED_PARTITIONS.keys()].filter((key) => key !== '');
      const subscription = await events.subscribe({ name: `orders.routing.${suffix}`, source });
      try {
        for (const key of keyed) {
          await events.publish(event(source, key));
        }
        const segmentOfKey = new Map();
        const deadline = performance.now() + 30_000;
        while (segmentOfKey.size < keyed.length && performance.now() < deadline) {
          const got = await delivery(subscription);
          if (got.key !== undefined && keyed.includes(got.key) && !segmentOfKey.has(got.key)) {
            segmentOfKey.set(got.key, got.segment);
          }
          await subscription.ack(got.segment, got.position);
        }
        for (const key of keyed) {
          assert.equal(
            segmentOfKey.get(key),
            String(PINNED_PARTITIONS.get(key)),
            `${JSON.stringify(key)} lands on its partition`,
          );
        }
      } finally {
        await subscription.close();
      }

      // An empty key is a key: it routes to the partition of the empty string and travels as an
      // empty-string x-routing-key annotation (the encoder writes an empty AMQP string).
      const empty = event(source, '');
      const reader = await client();
      let seen;
      const consumer = await reader.declareConsumer(
        { stream: `${source}-4`, offset: Offset.next(), consumerRef: `wire.empty.${suffix}` },
        (message) => {
          seen = message;
        },
      );
      try {
        await events.publish(empty);
        await eventually(
          () => Promise.resolve(seen),
          (message) => message !== undefined,
        );
        assert.ok(seen !== undefined, 'an empty key routes to partition 4');
        assert.equal(seen.messageProperties?.messageId, empty.id);
        assert.equal(seen.messageAnnotations?.['x-routing-key'], '', 'the annotation holds the empty key as a string');
      } finally {
        await consumer.close();
      }
    });

    await t.test('segments() reports the position, the committed offset, the head and the lag', async () => {
      const source = await create(1);
      const events = store();
      const subscription = await events.subscribe({ name: `orders.lag.${suffix}`, source });
      try {
        await events.publish(event(source, 'customer-123'));
        await events.publish(event(source, 'customer-123'));
        const got = await delivery(subscription);
        await subscription.ack(got.segment, got.position);
        const next = String(BigInt(got.position) + 1n);
        const status = await eventually(
          () => Promise.resolve(subscription.segments().find((entry) => entry.segment === got.segment)),
          (read) => read !== undefined && read.head === String(BigInt(next) + 1n) && read.lag === 1,
        );
        assert.equal(status?.position, next, 'the next position to read');
        assert.equal(status?.committed, next, 'the acknowledged position plus one');
        assert.equal(status?.head, String(BigInt(next) + 1n), 'the position after the last record seen');
        assert.equal(status?.lag, 1, 'one record not read yet');
      } finally {
        await subscription.close();
      }
    });

    await t.test('a crash before the ack redelivers exactly the unacknowledged records', async () => {
      const source = await create(1);
      const name = `orders.crash.${suffix}`;
      const events = store();
      const sent = [event(source, 'order-42'), event(source, 'order-42'), event(source, 'order-42')];
      for (const outgoing of sent) {
        await events.publish(outgoing);
      }
      const wanted = new Set(sent.map((outgoing) => outgoing.id));
      const first = await events.subscribe({ name, source });
      const seen = [];
      try {
        while (seen.length < sent.length) {
          const got = await delivery(first);
          if (wanted.has(got.headers[EVENT_HEADERS.id]) && !seen.some((prior) => prior.position === got.position)) {
            seen.push(got);
          }
        }
        await first.ack(seen[0].segment, seen[0].position);
      } finally {
        await first.close(); // the crash: one acknowledged, two not
      }
      const second = await events.subscribe({ name, source });
      const again = [];
      try {
        while (again.length < 2) {
          const got = await delivery(second);
          if (wanted.has(got.headers[EVENT_HEADERS.id]) && !again.some((prior) => prior.position === got.position)) {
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

    await t.test('an event over the frame is rejected at once', async () => {
      const source = await create(1);
      const events = store({ frameMax: 1_048_576 });
      const payload = new Uint8Array(2 * 1024 * 1024);
      await assert.rejects(events.publish(event(source, 'order-1', randomUUID(), {}, payload)), (error) => {
        assert.ok(error instanceof EventStoreRejectedError, `a rejection, got ${error?.constructor?.name}`);
        assert.equal(error.code, 'EVENT_STORE_REJECTED');
        return true;
      });
    });

    await t.test(
      'redeliver moves only back: a buffered delivery is the next one and a later one is ahead',
      async () => {
        const source = await create(1);
        const events = store();
        const name = `orders.redeliver.${suffix}`;
        for (let index = 0; index < 3; index += 1) {
          await events.publish(event(source, 'order-1'));
        }
        const subscription = await events.subscribe({ name, source });
        try {
          const assigned = await within(subscription.next(), 30_000, 'the assignment');
          assert.equal(assigned.kind, 'assigned', 'the subscription joined');
          const status = await eventually(
            () => Promise.resolve(subscription.segments()[0]),
            (segment) => segment?.head === '3',
            30_000,
          );
          assert.equal(status?.position, '0', 'all three events wait to be delivered');
          assert.equal(status?.head, '3', 'the broker sent all three');
          await assert.rejects(subscription.redeliver('0', '1'), (error) => {
            assert.ok(
              error instanceof EventStoreInvalidError,
              `an invalid redelivery, got ${error?.constructor?.name}`,
            );
            assert.equal(
              error.message,
              'invalid: position 1 is ahead of the next position 0 of segment 0: a redelivery only moves back',
            );
            return true;
          });
          await subscription.redeliver('0', '0');
          const positions = [];
          for (let index = 0; index < 3; index += 1) {
            positions.push((await delivery(subscription)).position);
          }
          assert.deepEqual(positions, ['0', '1', '2'], 'the no-op redelivery changed nothing');
        } finally {
          await subscription.close();
        }
      },
    );

    await t.test('the store declares lag and native-dead-letter, and admin is unsupported without replay', () => {
      const events = store();
      assert.deepEqual([...events.capabilities].sort(), ['browse', 'lag', 'native-dead-letter']);
      assert.equal(events.supports('browse'), true);
      assert.equal(events.supports('replay'), false);
      assert.throws(
        () => events.admin({ name: `orders.admin.${suffix}`, source: `snodra.events.${suffix}.1` }),
        (error) => {
          assert.ok(error instanceof EventStoreUnsupportedError);
          assert.equal(error.feature, 'replay');
          return true;
        },
      );
    });

    await t.test('compare orders decimal offsets by value', () => {
      const events = store();
      assert.ok(events.compare('9', '10') < 0);
      assert.equal(events.compare('10', '10'), 0);
      assert.ok(events.compare('10', '9') > 0);
    });
  } finally {
    for (const opened of stores) {
      await opened.close().catch(() => undefined);
    }
    for (const opened of clients) {
      await opened.close().catch(() => undefined);
    }
    for (const name of sources) {
      await admin.deleteSuperStream({ streamName: name }).catch(() => undefined);
      await admin.deleteStream({ stream: `${name}.dlt` }).catch(() => undefined);
    }
    await admin.close().catch(() => undefined);
    await broker.container.stop();
  }
});

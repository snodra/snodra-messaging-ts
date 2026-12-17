import assert from 'node:assert/strict';
import test from 'node:test';
import {
  DEFAULT_SEGMENTS,
  deadLetterSource,
  EVENT_HEADERS,
  EventStoreError,
  EventStoreFailedError,
  EventStoreInvalidError,
  EventStoreRejectedError,
  EventStoreSubscribersActiveError,
  EventStoreUnsupportedError,
  MAX_POSITION_BYTES,
  MAX_SEGMENT_BYTES,
  MAX_SEGMENTS,
  MemoryEventStore,
  STANDARD_EVENT_HEADERS,
  segmentOrder,
} from '../dist/index.js';
import { fnv1a64, segmentOf } from '../dist/internal/log-segments.js';

// The in-memory event store: the segment rule, the positions, the assignment of segments to the
// instances of one subscription name, and the acknowledgement that makes a delivery at-least-once.

const SPEC = { name: 'orders.projector', source: 'orders.events' };
const WITHIN_MS = 10_000;

const encoder = new TextEncoder();

/** Fails the test instead of hanging when the store never answers. */
function within(promise, what = 'the event store to answer') {
  let timer;
  const timeout = new Promise((_resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`${what} did not answer within ${WITHIN_MS} ms`)), WITHIN_MS);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

/** Resolves as `'quiet'` when `promise` has not settled after `ms`. */
function quiet(ms) {
  let timer;
  const elapsed = new Promise((resolve) => {
    timer = setTimeout(() => resolve('quiet'), ms);
  });
  return { elapsed, done: () => clearTimeout(timer) };
}

function outgoing(
  id,
  { key, source = 'orders.events', type = 'orders.Placed', payload = '{"amount":42}', headers = {} } = {},
) {
  return {
    source,
    id,
    type,
    key,
    headers: {
      [EVENT_HEADERS.type]: type,
      [EVENT_HEADERS.id]: id,
      [EVENT_HEADERS.correlationId]: `correlation-${id}`,
      [EVENT_HEADERS.timestamp]: '2026-11-26T00:00:00.000Z',
      [EVENT_HEADERS.source]: 'orders-service',
      [EVENT_HEADERS.userId]: 'user-1',
      [EVENT_HEADERS.traceparent]: `00-${'a'.repeat(32)}-${'b'.repeat(16)}-01`,
      ...headers,
    },
    payload: encoder.encode(payload),
  };
}

async function nextDelivery(subscription) {
  for (;;) {
    const event = await within(subscription.next());
    if (event.kind === 'delivery') {
      return event;
    }
  }
}

/** Reads `count` deliveries, acknowledging each one unless told not to. */
async function drain(store, spec, count, { ack = true } = {}) {
  const subscription = await store.subscribe(spec);
  const deliveries = [];
  try {
    while (deliveries.length < count) {
      const delivery = await nextDelivery(subscription);
      deliveries.push(delivery);
      if (ack) {
        await subscription.ack(delivery.segment, delivery.position);
      }
    }
  } finally {
    await subscription.close();
  }
  return deliveries;
}

/** Every delivery of `count` events, skipping the assignment changes. */
async function deliveries(subscription, count) {
  const found = [];
  while (found.length < count) {
    const event = await within(subscription.next());
    if (event.kind === 'delivery') {
      found.push(event);
    }
  }
  return found;
}

const storeTest = (name, fn) => test(name, { timeout: 15_000 }, fn);

storeTest('the in-memory store warns once at construction that it is not durable', async () => {
  // The warnings of the stores the earlier tests built are emitted on the next tick; let them land
  // before listening, so only this construction is counted.
  await new Promise((resolve) => setImmediate(resolve));
  const warnings = [];
  const listener = (warning) => {
    if (warning.code === 'SNODRA_MEMORY_EVENT_STORE') {
      warnings.push(warning);
    }
  };
  process.on('warning', listener);
  try {
    new MemoryEventStore();
    await new Promise((resolve) => setImmediate(resolve));
  } finally {
    process.off('warning', listener);
  }
  assert.equal(warnings.length, 1);
  assert.match(warnings[0].message, /not durable/);
});

test('a key goes to FNV-1a 64 of its UTF-8 bytes modulo the segment count', () => {
  assert.equal(fnv1a64(encoder.encode('')), 0xcbf29ce484222325n);
  assert.equal(fnv1a64(encoder.encode('a')), 0xaf63dc4c8601ec8cn);
  for (const key of ['', 'a', 'k', 'order-1', 'order-2', 'é']) {
    assert.equal(segmentOf(key, 4), Number(fnv1a64(encoder.encode(key)) % 4n));
  }
  // The reference vectors of the in-memory event store, at two segment counts.
  assert.deepEqual(
    ['k', 'order-1', 'order-2', 'é', ''].map((key) => segmentOf(key, 4)),
    [2, 1, 0, 1, 1],
  );
  assert.deepEqual(
    ['k', 'order-1', 'order-2', 'é', ''].map((key) => segmentOf(key, 6)),
    [2, 3, 0, 1, 5],
  );
});

test('segments order as the hub lists them: decimal names by value, then every other by its bytes', () => {
  const names = [
    'b',
    '+5',
    '7',
    '99999999999999999999999',
    '007',
    '18446744073709551616',
    '10',
    'a',
    '0',
    '',
    '00',
    '5',
  ];
  assert.deepEqual([...names].sort(segmentOrder), [
    '0',
    '00',
    '5',
    '007',
    '7',
    '10',
    '18446744073709551616',
    '99999999999999999999999',
    '',
    '+5',
    'a',
    'b',
  ]);
  assert.ok(segmentOrder('9', '10') < 0);
  assert.ok(segmentOrder('10', '9') > 0);
  assert.ok(segmentOrder('007', '7') < 0);
  assert.equal(segmentOrder('7', '7'), 0);
});

test('the seven standard headers, the schema version and the dead-letter source', () => {
  assert.deepEqual(EVENT_HEADERS, {
    type: 'type',
    id: 'id',
    correlationId: 'correlationId',
    timestamp: 'timestamp',
    source: 'source',
    userId: 'userId',
    traceparent: 'traceparent',
    schemaVersion: 'snodra-schema-version',
  });
  assert.deepEqual(
    [...STANDARD_EVENT_HEADERS],
    ['type', 'id', 'correlationId', 'timestamp', 'source', 'userId', 'traceparent'],
  );
  assert.equal(STANDARD_EVENT_HEADERS.includes('snodra-schema-version'), false);
  assert.equal(deadLetterSource('orders.events'), 'orders.events.dlt');
  assert.equal(MAX_SEGMENT_BYTES, 128);
  assert.equal(MAX_POSITION_BYTES, 128);
});

test('the event-store errors carry their stable codes and messages', () => {
  const rejected = new EventStoreRejectedError('too large');
  assert.equal(rejected.code, 'EVENT_STORE_REJECTED');
  assert.equal(rejected.message, 'rejected by the event store: too large');

  const failed = new EventStoreFailedError('unreachable', { cause: new Error('boom') });
  assert.equal(failed.code, 'EVENT_STORE_FAILED');
  assert.equal(failed.message, 'event store: unreachable');
  assert.equal(failed.cause?.message, 'boom');

  const invalid = new EventStoreInvalidError('a bad argument');
  assert.equal(invalid.code, 'EVENT_STORE_INVALID');
  assert.equal(invalid.message, 'invalid: a bad argument');

  const unsupported = new EventStoreUnsupportedError('replay');
  assert.equal(unsupported.code, 'EVENT_STORE_UNSUPPORTED');
  assert.equal(unsupported.feature, 'replay');
  assert.equal(unsupported.message, 'unsupported: replay');

  const active = new EventStoreSubscribersActiveError(['memory-1', 'memory-2']);
  assert.equal(active.code, 'EVENT_STORE_SUBSCRIBERS_ACTIVE');
  assert.deepEqual(active.members, ['memory-1', 'memory-2']);
  assert.equal(active.message, 'subscribers are active: memory-1, memory-2');

  for (const error of [rejected, failed, invalid, unsupported, active]) {
    assert.ok(error instanceof EventStoreError);
    assert.ok(error instanceof Error);
  }
});

test('the memory store declares replay, browse and lag, and refuses an admin without a name or source', () => {
  const store = new MemoryEventStore();
  assert.equal(store.name, 'memory');
  assert.deepEqual([...store.capabilities].sort(), ['browse', 'lag', 'replay']);
  assert.equal(store.supports('lag'), true);
  assert.equal(store.supports('replay'), true);
  assert.equal(store.supports('browse'), true);
  assert.equal(store.supports('native-dead-letter'), false);
  const admin = store.admin(SPEC);
  assert.equal(typeof admin.members, 'function');
  assert.equal(typeof admin.plan, 'function');
  assert.equal(typeof admin.apply, 'function');
  for (const spec of [
    { name: '', source: 'orders.events' },
    { name: 'orders.projector', source: '' },
  ]) {
    assert.throws(() => store.admin(spec), {
      name: 'EventStoreInvalidError',
      code: 'EVENT_STORE_INVALID',
      message: 'invalid: a subscription needs a name and a source',
    });
  }
});

test('the store takes 1 to 1024 segments, four by default', () => {
  assert.equal(DEFAULT_SEGMENTS, 4);
  assert.equal(MAX_SEGMENTS, 1024);
  for (const segments of [0, -1, MAX_SEGMENTS + 1, 2.5]) {
    assert.throws(() => new MemoryEventStore({ segments }), {
      name: 'EventStoreInvalidError',
      code: 'EVENT_STORE_INVALID',
      message: `invalid: the in-memory event store takes 1 to ${MAX_SEGMENTS} segments, not ${segments}`,
    });
  }
  assert.equal(new MemoryEventStore({ segments: 1 }).name, 'memory');
  assert.equal(new MemoryEventStore({ segments: MAX_SEGMENTS }).name, 'memory');
});

test('positions are canonical offsets up to 2^63-1 and compare refuses others', () => {
  const store = new MemoryEventStore();
  assert.ok(store.compare('9', '10') < 0);
  assert.ok(store.compare('10', '9') > 0);
  assert.equal(store.compare('10', '10'), 0);
  assert.ok(store.compare('9223372036854775806', '9223372036854775807') < 0);
  for (const bad of ['007', '+5', '-1', '', 'x', '9223372036854775808', '18446744073709551615']) {
    assert.throws(() => store.compare(bad, '7'), EventStoreInvalidError, bad);
    assert.throws(() => store.compare('7', bad), EventStoreInvalidError, bad);
  }
});

storeTest('a keyed event always lands on its key segment and an unkeyed one takes the next in turn', async () => {
  const store = new MemoryEventStore({ segments: 4 });
  const keyed = [0, 1, 2, 3, 4].map((index) => outgoing(`keyed-${index}`, { key: 'order-1' }));
  const unkeyed = [0, 1, 2, 3].map((index) => outgoing(`unkeyed-${index}`));
  for (const event of [...keyed, ...unkeyed]) {
    await store.publish(event);
  }

  const found = await drain(store, SPEC, 9);
  const byId = new Map(found.map((delivery) => [delivery.headers[EVENT_HEADERS.id], delivery]));
  const keyedSegment = String(segmentOf('order-1', 4));
  assert.deepEqual(new Set(keyed.map((event) => byId.get(event.id).segment)), new Set([keyedSegment]));
  assert.deepEqual(
    keyed.map((event) => byId.get(event.id).position),
    ['0', '1', '2', '3', '4'],
  );
  assert.deepEqual(
    unkeyed.map((event) => byId.get(event.id).segment),
    ['0', '1', '2', '3'],
  );
  assert.deepEqual(
    unkeyed.map((event) => byId.get(event.id).position),
    ['0', '5', '0', '0'],
  );
});

storeTest('a delivery carries the key, headers, payload and append time of its event', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  const event = outgoing('event-1', { key: 'order-1' });
  await store.publish(event);
  const [delivery] = await drain(store, SPEC, 1);
  assert.deepEqual([delivery.segment, delivery.position], ['0', '0']);
  assert.equal(delivery.key, 'order-1');
  assert.deepEqual(delivery.headers, event.headers);
  assert.deepEqual(delivery.payload, event.payload);
  assert.equal(Number.isInteger(delivery.timestampMs), true);
  assert.ok(delivery.timestampMs > 0);

  // The store keeps its own copies on both sides: mutating what was published, or what was
  // delivered, changes nothing for the next reader. 0x5b is '[', which the payload does not start
  // with, so an aliased array is caught.
  const published = encoder.encode('{"amount":42}');
  assert.deepEqual(delivery.payload, published);
  event.headers[EVENT_HEADERS.userId] = 'someone-else';
  event.payload[0] = 0x5b;
  delivery.headers[EVENT_HEADERS.userId] = 'someone-else';
  delivery.payload[0] = 0x5b;
  const [again] = await drain(store, { name: 'orders.other-projector', source: 'orders.events' }, 1);
  assert.equal(again.headers[EVENT_HEADERS.userId], 'user-1');
  assert.deepEqual(again.payload, published);
});

storeTest('a new subscription starts at the earliest position, and its first event is assigned', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  for (let index = 0; index < 3; index += 1) {
    await store.publish(outgoing(`event-${index}`));
  }
  const subscription = await store.subscribe(SPEC);
  try {
    assert.deepEqual(await within(subscription.next()), { kind: 'assigned', segments: ['0'] });
    assert.equal((await nextDelivery(subscription)).position, '0');
  } finally {
    await subscription.close();
  }
});

storeTest('a subscription that holds nothing announces an empty first assignment', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  const holder = await store.subscribe(SPEC);
  const idle = await store.subscribe(SPEC);
  try {
    assert.deepEqual(await within(holder.next()), { kind: 'assigned', segments: ['0'] });
    assert.deepEqual(await within(idle.next()), { kind: 'assigned', segments: [] });
  } finally {
    await idle.close();
    await holder.close();
  }
});

storeTest('two subscription names each receive every event', async () => {
  const store = new MemoryEventStore({ segments: 2 });
  for (let index = 0; index < 4; index += 1) {
    await store.publish(outgoing(`event-${index}`, { key: index % 2 === 0 ? 'order-1' : 'order-2' }));
  }
  const projector = await store.subscribe({ name: 'orders.projector', source: 'orders.events' });
  const audit = await store.subscribe({ name: 'orders.audit', source: 'orders.events' });
  try {
    const first = await deliveries(projector, 4);
    const second = await deliveries(audit, 4);
    const ids = (found) => found.map((delivery) => delivery.headers[EVENT_HEADERS.id]).sort();
    assert.deepEqual(ids(first), ['event-0', 'event-1', 'event-2', 'event-3']);
    assert.deepEqual(ids(second), ids(first));
  } finally {
    await audit.close();
    await projector.close();
  }
});

storeTest("one key's events arrive in publish order, each once", async () => {
  const store = new MemoryEventStore({ segments: 4 });
  for (let index = 0; index < 5; index += 1) {
    await store.publish(outgoing(`keyed-${index}`, { key: 'order-1' }));
  }
  const subscription = await store.subscribe(SPEC);
  try {
    const found = await deliveries(subscription, 5);
    assert.deepEqual(
      found.map((delivery) => delivery.headers[EVENT_HEADERS.id]),
      ['keyed-0', 'keyed-1', 'keyed-2', 'keyed-3', 'keyed-4'],
    );
    assert.deepEqual(
      found.map((delivery) => delivery.position),
      ['0', '1', '2', '3', '4'],
    );
    assert.equal(new Set(found.map((delivery) => delivery.position)).size, 5);
  } finally {
    await subscription.close();
  }
});

storeTest('ack, close and a new subscription of the name resumes after the last acknowledged position', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  for (let index = 0; index < 3; index += 1) {
    await store.publish(outgoing(`event-${index}`));
  }

  const subscription = await store.subscribe(SPEC);
  try {
    assert.equal((await nextDelivery(subscription)).position, '0');
    const second = await nextDelivery(subscription);
    assert.equal(second.position, '1');
    await subscription.ack(second.segment, second.position);
  } finally {
    await subscription.close();
  }

  const restarted = await drain(store, SPEC, 1);
  assert.deepEqual(
    restarted.map((delivery) => [delivery.segment, delivery.position]),
    [['0', '2']],
  );
});

storeTest('an unacknowledged delivery comes again to the next subscription of the name', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  for (let index = 0; index < 3; index += 1) {
    await store.publish(outgoing(`event-${index}`));
  }

  const first = await store.subscribe(SPEC);
  try {
    assert.equal((await nextDelivery(first)).position, '0');
  } finally {
    await first.close();
  }

  const second = await store.subscribe(SPEC);
  try {
    const redelivered = await nextDelivery(second);
    assert.deepEqual([redelivered.segment, redelivered.position], ['0', '0']);
  } finally {
    await second.close();
  }
});

storeTest("redeliver hands the record and the segment's later events out again", async () => {
  const store = new MemoryEventStore({ segments: 1 });
  for (let index = 0; index < 3; index += 1) {
    await store.publish(outgoing(`event-${index}`));
  }

  const subscription = await store.subscribe(SPEC);
  try {
    const first = await nextDelivery(subscription);
    await subscription.ack(first.segment, first.position);
    const second = await nextDelivery(subscription);
    await subscription.ack(second.segment, second.position);
    await subscription.redeliver(first.segment, first.position);
    const replayed = [];
    for (let index = 0; index < 3; index += 1) {
      replayed.push((await nextDelivery(subscription)).position);
    }
    assert.deepEqual(replayed, ['0', '1', '2']);
  } finally {
    await subscription.close();
  }
});

storeTest('a redelivery only moves back: ahead of the next position is invalid, the next itself a no-op', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  for (let index = 0; index < 3; index += 1) {
    await store.publish(outgoing(`event-${index}`));
  }

  const subscription = await store.subscribe(SPEC);
  try {
    assert.equal((await nextDelivery(subscription)).position, '0');
    await assert.rejects(subscription.redeliver('0', '2'), (error) => {
      assert.ok(error instanceof EventStoreInvalidError);
      assert.match(error.message, /ahead of the next position 1/);
      return true;
    });
    await subscription.redeliver('0', '1');
    assert.equal((await nextDelivery(subscription)).position, '1');
    await subscription.redeliver('0', '0');
    assert.equal((await nextDelivery(subscription)).position, '0');
  } finally {
    await subscription.close();
  }
});

storeTest('pause before the first next delivers nothing and resume delivers from the start', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  for (let index = 0; index < 3; index += 1) {
    await store.publish(outgoing(`event-${index}`));
  }

  const subscription = await store.subscribe(SPEC);
  try {
    subscription.pause();
    assert.deepEqual(await within(subscription.next()), { kind: 'assigned', segments: ['0'] });

    const pending = subscription.next();
    const pause = quiet(50);
    try {
      assert.equal(await Promise.race([pending.then(() => 'delivered'), pause.elapsed]), 'quiet');
    } finally {
      pause.done();
    }

    subscription.resume();
    const delivery = await within(pending);
    assert.equal(delivery.kind, 'delivery');
    assert.equal(delivery.position, '0');
  } finally {
    await subscription.close();
  }
});

storeTest('segments reports the read position, the committed position, the head and the lag', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  for (let index = 0; index < 3; index += 1) {
    await store.publish(outgoing(`event-${index}`));
  }

  const subscription = await store.subscribe(SPEC);
  try {
    const first = await nextDelivery(subscription);
    await subscription.ack(first.segment, first.position);
    assert.deepEqual(subscription.segments(), [{ segment: '0', position: '1', committed: '1', head: '3', lag: 2 }]);
    assert.equal(subscription.takeError(), undefined);
  } finally {
    await subscription.close();
  }
});

storeTest('two instances of one name share the segments and never hold one twice', async () => {
  const store = new MemoryEventStore({ segments: 2 });
  const first = await store.subscribe(SPEC);
  const second = await store.subscribe(SPEC);
  try {
    const firstAssignment = await within(first.next());
    const secondAssignment = await within(second.next());
    assert.deepEqual(firstAssignment, { kind: 'assigned', segments: ['0'] });
    assert.deepEqual(secondAssignment, { kind: 'assigned', segments: ['1'] });

    await store.publish(outgoing('event-0'));
    await store.publish(outgoing('event-1'));
    const one = await nextDelivery(first);
    const other = await nextDelivery(second);
    assert.deepEqual([one.segment, one.position], ['0', '0']);
    assert.deepEqual([other.segment, other.position], ['1', '0']);
    assert.notEqual(one.headers[EVENT_HEADERS.id], other.headers[EVENT_HEADERS.id]);
  } finally {
    await second.close();
    await first.close();
  }
});

storeTest('a joining instance takes its share only after the holder saw the revocation', async () => {
  const store = new MemoryEventStore({ segments: 2 });
  const first = await store.subscribe(SPEC);
  try {
    assert.deepEqual(await within(first.next()), { kind: 'assigned', segments: ['0', '1'] });
    const second = await store.subscribe(SPEC);
    try {
      // The segment still has a holder, so the joining instance holds nothing yet.
      assert.deepEqual(await within(second.next()), { kind: 'assigned', segments: [] });
      assert.deepEqual(await within(first.next()), { kind: 'revoked', segments: ['1'] });
      assert.deepEqual(await within(first.next()), { kind: 'assigned', segments: [] });
      assert.deepEqual(await within(second.next()), { kind: 'assigned', segments: ['1'] });
    } finally {
      await second.close();
    }
  } finally {
    await first.close();
  }
});

storeTest('a closed subscription refuses to read and to move its positions, and never throws on state', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  await store.publish(outgoing('event-0'));
  const subscription = await store.subscribe(SPEC);
  assert.deepEqual(await within(subscription.next()), { kind: 'assigned', segments: ['0'] });
  await nextDelivery(subscription);
  // It holds a segment, so closing it must clear what it reports as well as give the segment up.
  assert.deepEqual(
    subscription.segments().map((status) => status.segment),
    ['0'],
  );
  await subscription.close();
  await subscription.close();

  const closed = {
    name: 'EventStoreInvalidError',
    code: 'EVENT_STORE_INVALID',
    message: 'invalid: the subscription is closed',
  };
  await assert.rejects(subscription.next(), closed);
  await assert.rejects(subscription.ack('0', '0'), closed);
  await assert.rejects(subscription.redeliver('0', '0'), closed);
  assert.deepEqual(subscription.segments(), []);
  assert.equal(subscription.takeError(), undefined);
  subscription.pause();
  subscription.resume();
});

storeTest('ack and redeliver refuse a position at the head, an unknown segment and a bad position', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  for (let index = 0; index < 3; index += 1) {
    await store.publish(outgoing(`event-${index}`));
  }

  const subscription = await store.subscribe(SPEC);
  try {
    assert.deepEqual(await within(subscription.next()), { kind: 'assigned', segments: ['0'] });
    for (const call of [subscription.ack.bind(subscription), subscription.redeliver.bind(subscription)]) {
      await assert.rejects(call('0', '3'), { message: 'invalid: segment 0 holds no event at 3 (head 3)' });
      await assert.rejects(call('9', '0'), { message: /no segment "9"/ });
      await assert.rejects(call('0', '07'), { message: /not an offset/ });
    }
    assert.equal((await nextDelivery(subscription)).position, '0');
  } finally {
    await subscription.close();
  }
});

storeTest('a redelivery of a segment this subscription no longer holds is a no-op', async () => {
  const store = new MemoryEventStore({ segments: 2 });
  await store.publish(outgoing('event-0', { key: 'order-1' })); // segment 1
  const first = await store.subscribe(SPEC);
  try {
    const delivery = await nextDelivery(first);
    assert.deepEqual([delivery.segment, delivery.position], ['1', '0']);
    const second = await store.subscribe(SPEC);
    try {
      for (;;) {
        const event = await within(first.next());
        if (event.kind === 'revoked' && event.segments.includes('1')) {
          break;
        }
      }
      await first.redeliver('1', '0');
      const replayed = await nextDelivery(second);
      assert.deepEqual([replayed.segment, replayed.position], ['1', '0']);
    } finally {
      await second.close();
    }
  } finally {
    await first.close();
  }
});

storeTest('publish refuses an event without a source and subscribe a spec without a name or source', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  await assert.rejects(store.publish(outgoing('event-0', { source: '' })), {
    name: 'EventStoreInvalidError',
    code: 'EVENT_STORE_INVALID',
    message: 'invalid: the event has no source',
  });
  for (const spec of [
    { name: '', source: 'orders.events' },
    { name: 'orders.projector', source: '' },
  ]) {
    await assert.rejects(store.subscribe(spec), {
      name: 'EventStoreInvalidError',
      code: 'EVENT_STORE_INVALID',
      message: 'invalid: a subscription needs a name and a source',
    });
  }
});

storeTest('the admin lists the members, empty once none reads', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  const admin = store.admin(SPEC);
  assert.deepEqual(await within(admin.members()), []);

  const first = await store.subscribe(SPEC);
  try {
    assert.deepEqual(await within(first.next()), { kind: 'assigned', segments: ['0'] });
    const second = await store.subscribe(SPEC);
    try {
      assert.deepEqual(await within(second.next()), { kind: 'assigned', segments: [] });
      const members = await within(admin.members());
      assert.equal(members.length, 2, `two members: ${members.join(', ')}`);
      assert.ok(
        members.every((member) => /^memory-[1-9][0-9]*$/.test(member)),
        'member ids',
      );
    } finally {
      await second.close();
    }
  } finally {
    await first.close();
  }
  assert.deepEqual(await within(admin.members()), [], 'empty once none reads');
});

storeTest('the plan of every target maps the segments with the committed position as until', async () => {
  const store = new MemoryEventStore({ segments: 2 });
  // A keyed event to segment 1 and two unkeyed ones to segments 0 and 1: the log's order is not the
  // plan's segment order.
  await store.publish(outgoing('event-0', { key: 'order-1' })); // segment 1
  await store.publish(outgoing('event-1')); // segment 0
  await store.publish(outgoing('event-2')); // segment 1
  const deliveries = await drain(store, SPEC, 3);
  const committed = new Map(deliveries.map((delivery) => [delivery.segment, Number(delivery.position) + 1]));
  const admin = store.admin(SPEC);

  const earliest = await within(admin.plan({ kind: 'earliest' }));
  assert.deepEqual(
    earliest,
    [
      { source: 'orders.events', segment: '0', start: '0', until: String(committed.get('0')) },
      { source: 'orders.events', segment: '1', start: '0', until: String(committed.get('1')) },
    ],
    'earliest moves every segment to its first position',
  );

  const latest = await within(admin.plan({ kind: 'latest' }));
  assert.deepEqual(
    latest,
    [
      { source: 'orders.events', segment: '0', start: '1', until: String(committed.get('0')) },
      { source: 'orders.events', segment: '1', start: '2', until: String(committed.get('1')) },
    ],
    'latest moves every segment to its head',
  );
  for (const replay of latest) {
    assert.ok(
      replay.until === '' || store.compare(replay.start, replay.until) >= 0,
      `latest replays nothing: ${JSON.stringify(replay)}`,
    );
  }

  // A time at the oldest delivery moves its segment to it; a time after every event moves past them.
  const oldest = deliveries[0];
  const at = await within(admin.plan({ kind: 'timestamp', timestampMs: oldest.timestampMs }));
  const oldestRange = at.find((replay) => replay.segment === oldest.segment);
  assert.ok(oldestRange, `the oldest delivery's segment is listed: ${JSON.stringify(at)}`);
  assert.ok(store.compare(oldest.position, oldestRange.start) >= 0, 'a time moves to it or before it');
  const newest = Math.max(...deliveries.map((delivery) => delivery.timestampMs));
  const past = await within(admin.plan({ kind: 'timestamp', timestampMs: newest + 1 }));
  for (const delivery of deliveries) {
    const range = past.find((replay) => replay.segment === delivery.segment);
    assert.ok(range, `segment ${delivery.segment} is listed: ${JSON.stringify(past)}`);
    assert.ok(
      store.compare(delivery.position, range.start) < 0,
      `a time after every event moves past ${delivery.position}: ${JSON.stringify(range)}`,
    );
  }

  const positions = await within(
    admin.plan({
      kind: 'positions',
      positions: [{ segment: '1', position: deliveries[0].position }],
    }),
  );
  assert.deepEqual(
    positions,
    [{ source: 'orders.events', segment: '1', start: deliveries[0].position, until: String(committed.get('1')) }],
    'positions move the listed segments only',
  );

  // A group that never subscribed: until is empty everywhere.
  const fresh = { name: 'orders.fresh', source: 'orders.events' };
  assert.deepEqual(
    (await within(store.admin(fresh).plan({ kind: 'earliest' }))).map((replay) => replay.until),
    ['', ''],
    'until is empty when the group never committed',
  );
});

storeTest(
  'the plan of a bad target is invalid: an unknown segment, a position past the head, a segment twice',
  async () => {
    const store = new MemoryEventStore({ segments: 2 });
    await store.publish(outgoing('event-0'));
    await drain(store, SPEC, 1);
    const admin = store.admin(SPEC);
    for (const target of [
      { kind: 'positions', positions: [{ segment: '9', position: '0' }] },
      { kind: 'positions', positions: [{ segment: 'nope', position: '0' }] },
      { kind: 'positions', positions: [{ segment: '0', position: '9223372036854775807' }] },
      { kind: 'positions', positions: [{ segment: '0', position: '07' }] },
      {
        kind: 'positions',
        positions: [
          { segment: '0', position: '0' },
          { segment: '0', position: '0' },
        ],
      },
    ]) {
      await assert.rejects(within(admin.plan(target)), {
        name: 'EventStoreInvalidError',
        code: 'EVENT_STORE_INVALID',
      });
    }
  },
);

storeTest('apply refuses while a member reads, then moves the committed positions and replays', async () => {
  const store = new MemoryEventStore({ segments: 1 });
  for (let index = 0; index < 3; index += 1) {
    await store.publish(outgoing(`event-${index}`));
  }
  const admin = store.admin(SPEC);

  // A live reader: the apply is refused, naming it.
  const reader = await store.subscribe(SPEC);
  try {
    await nextDelivery(reader);
    const earliest = await within(admin.plan({ kind: 'earliest' }));
    await assert.rejects(within(admin.apply(earliest)), (error) => {
      assert.ok(error instanceof EventStoreSubscribersActiveError, `the refusal: ${error?.message}`);
      assert.equal(error.code, 'EVENT_STORE_SUBSCRIBERS_ACTIVE');
      assert.match(error.message, /subscribers are active: memory-[0-9]/);
      assert.equal(error.members.length, 1, 'the reading member is named');
      return true;
    });
  } finally {
    await reader.close();
  }

  // With none reading, the apply moves the committed position and a new subscription replays.
  await drain(store, SPEC, 3); // acknowledged at 3
  const earliest = await within(admin.plan({ kind: 'earliest' }));
  await within(admin.apply(earliest));
  const replayed = await drain(store, { name: 'orders.replayer', source: 'orders.events' }, 3);
  assert.deepEqual(
    replayed.map((delivery) => delivery.position),
    ['0', '1', '2'],
    'a new subscription replays from the reset position',
  );

  // A range of another source, an unknown segment and a position past the head are invalid.
  for (const ranges of [
    [{ source: 'other.events', segment: '0', start: '0', until: '' }],
    [{ source: 'orders.events', segment: '9', start: '0', until: '' }],
    [{ source: 'orders.events', segment: '0', start: '9223372036854775807', until: '' }],
    [{ source: 'orders.events', segment: '0', start: '07', until: '' }],
  ]) {
    await assert.rejects(within(admin.apply(ranges)), {
      name: 'EventStoreInvalidError',
      code: 'EVENT_STORE_INVALID',
    });
  }
});

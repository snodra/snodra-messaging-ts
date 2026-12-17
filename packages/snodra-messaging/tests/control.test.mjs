import assert from 'node:assert/strict';
import test from 'node:test';
import { ControlRefusal, ControlReply, ControlRequest, ProcessorState, ServerMessage } from '../dist/hubpb/hub.js';
import { App, MemoryEventStore, MemoryStore, message, t } from '../dist/index.js';
import { DEFAULT_EVENT_BACKOFF, EventConsumer } from '../dist/internal/consumer.js';
import { CONTROL_POLL_MS, LEASE_EXTENSION_MS, MIN_RESET_LEASE_MS, ProcessorControl } from '../dist/internal/control.js';
import { EventRegistry } from '../dist/internal/event-registry.js';
import { merged, replaying } from '../dist/internal/reset-ranges.js';
import { ResetRegistry } from '../dist/internal/reset-registry.js';
import { decodeMessageValue } from '../dist/message.js';
import { fakeClock } from './fake-clock.mjs';
import { RecordingTelemetry } from './recorder-telemetry.mjs';

const controlTest = (name, fn) => test(name, { timeout: 20_000 }, fn);

const encoder = new TextEncoder();

const OrderPlaced = message('orders.OrderPlaced', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});

const SOURCE = 'snodra.events';
const PREFIX = 'orders-service';
const SUBSCRIPTION = `${PREFIX}.default`;

/** A control request, as the hub would build it. */
function request(action, { controlId = `control-${Math.floor(Math.random() * 1e9)}`, processor = 'default' } = {}) {
  return ControlRequest.create({ controlId, processor, action });
}

function pause() {
  return { $case: 'pause', pause: {} };
}

function resume() {
  return { $case: 'resume', resume: {} };
}

function prepare(operationId, leaseMs) {
  return {
    $case: 'resetPrepare',
    resetPrepare: { operationId, leaseMs: BigInt(leaseMs) },
  };
}

function execute(operationId, to) {
  return { $case: 'resetExecute', resetExecute: { operationId, target: { to } } };
}

function finish(operationId, aborted = false) {
  return { $case: 'resetFinish', resetFinish: { operationId, aborted } };
}

function deadLetterList(limit = 10) {
  return { $case: 'deadLetterList', deadLetterList: { limit } };
}

function deadLetterRetry(letterId) {
  return { $case: 'deadLetterRetry', deadLetterRetry: { letterId } };
}

function deadLetterRetryAll() {
  return { $case: 'deadLetterRetryAll', deadLetterRetryAll: {} };
}

function deadLetterDiscard(letterId) {
  return { $case: 'deadLetterDiscard', deadLetterDiscard: { letterId } };
}

/** Parks a letter of `default` straight into the store, as the consumer would have. */
async function parkLetter(
  harness,
  {
    id,
    key,
    type = OrderPlaced.type,
    version = 1,
    payload,
    reason = 'HANDLER_FAILED',
    error,
    blockedBy,
    attempts = 1,
    eventId = id,
    at = 0,
  },
) {
  const body = payload ?? encoder.encode(JSON.stringify({ orderId: key ?? 'o-1', quantity: 1 }));
  const headers = { type, 'snodra-schema-version': String(version) };
  if (eventId !== undefined) {
    headers.id = eventId;
  }
  const letter = {
    id,
    processor: 'default',
    source: SOURCE,
    segment: '0',
    position: id.slice(id.lastIndexOf(':') + 1),
    key,
    eventId: eventId === '' ? undefined : eventId,
    eventType: type,
    headers,
    payload: body,
    reason,
    error: error ?? { type: 'Error', message: 'boom' },
    blockedBy,
    attempts,
    parkedAtMs: at,
    lastAttemptAtMs: at,
    expireAtMs: at + 30 * 24 * 60 * 60 * 1000,
    replay: false,
  };
  await harness.store.deadLetters.park(letter);
  return letter;
}

/** The dedupe id of a letter: its event id, or its source-segment-position. */
function dedupeId(letter) {
  return letter.eventId ?? `${letter.source}-${letter.segment}-${letter.position}`;
}

function earliest() {
  return { $case: 'earliest', earliest: true };
}

/** A fake hub connection that records every frame it is sent. */
function sink() {
  return {
    sent: [],
    send(message) {
      this.sent.push(message);
    },
  };
}

/** Waits for `done` over the microtask queue, failing after `ms` real time. */
async function waitFor(done, what, ms = 3000) {
  const deadline = Date.now() + ms;
  while (!(await done())) {
    if (Date.now() > deadline) {
      assert.fail(`timed out waiting for ${what}`);
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
}

/** The reply the connection was sent for `controlId`, waiting for it to arrive. */
async function replyOf(connection, controlId) {
  await waitFor(
    () => connection.sent.some((frame) => frame.message?.controlReply?.controlId === controlId),
    `the reply to ${controlId}`,
  );
  const frame = connection.sent.find((item) => item.message?.controlReply?.controlId === controlId);
  return frame.message.controlReply;
}

/** One event published to the event store, with its marker recorded by the consumer. */
function outgoing(id, key) {
  return {
    source: SOURCE,
    id,
    type: OrderPlaced.type,
    key,
    headers: {
      type: OrderPlaced.type,
      id,
      correlationId: `correlation-${id}`,
      timestamp: '2026-12-07T10:00:00.000Z',
      source: 'orders-service',
      'snodra-schema-version': '1',
    },
    payload: encoder.encode(JSON.stringify({ orderId: key ?? 'o-1', quantity: 1 })),
  };
}

/** An event store wrapper that drops the replay capability (the UNSUPPORTED tests). */
function withoutReplay(inner) {
  return {
    name: inner.name,
    capabilities: new Set([...inner.capabilities].filter((capability) => capability !== 'replay')),
    supports: (capability) => capability !== 'replay' && inner.supports(capability),
    publish: (event) => inner.publish(event),
    subscribe: (spec) => inner.subscribe(spec),
    admin: (spec) => inner.admin(spec),
    compare: (a, b) => inner.compare(a, b),
  };
}

/** An event store wrapper that records admin calls. */
function watchingAdmin(inner, state) {
  return {
    name: inner.name,
    capabilities: inner.capabilities,
    supports: (capability) => inner.supports(capability),
    publish: (event) => inner.publish(event),
    subscribe: (spec) => inner.subscribe(spec),
    admin(spec) {
      const admin = inner.admin(spec);
      state.members = () => admin.members();
      state.plan = (target) => admin.plan(target);
      state.applyCalls = (state.applyCalls ?? 0) + 0;
      return {
        members: () => admin.members(),
        plan: (target) => admin.plan(target),
        apply: async (ranges) => {
          state.applyCalls = (state.applyCalls ?? 0) + 1;
          return admin.apply(ranges);
        },
      };
    },
    compare: (a, b) => inner.compare(a, b),
  };
}

/** The store's control port with `overrides` replacing some methods (to gate or fail a call). */
function controlWith(control, overrides = {}) {
  return {
    get: (processor) => control.get(processor),
    setPaused: (processor, paused, by, now) => control.setPaused(processor, paused, by, now),
    lock: (processor, operation, lease, now) => control.lock(processor, operation, lease, now),
    extend: (processor, operation, lease, now) => control.extend(processor, operation, lease, now),
    release: (processor, operation, now) => control.release(processor, operation, now),
    expire: (processor, operation, now) => control.expire(processor, operation, now),
    setReplay: (processor, ranges, now) => control.setReplay(processor, ranges, now),
    removeRange: (processor, range, now) => control.removeRange(processor, range, now),
    ...overrides,
  };
}

/** One control plane over the in-memory stores, driven directly. */
function planeHarness({
  clock = fakeClock(0),
  store = undefined,
  eventStore = undefined,
  resets = undefined,
  registry = undefined,
  processors = ['default'],
  deadLetterMode = 'collection',
} = {}) {
  const memory = store ?? new MemoryStore({ clock: () => clock.now() });
  const events = eventStore ?? new MemoryEventStore({ segments: 1 });
  const handlers = registry ?? new EventRegistry();
  if (registry === undefined) {
    handlers.add(OrderPlaced, () => {}, { processingGroup: 'default' });
  }
  const resetRegistry = resets ?? new ResetRegistry(handlers);
  const built = [];
  const harness = { clock, store: memory, eventStore: events, registry: handlers, resets: resetRegistry, built };
  const buildConsumer = (processor) => {
    const consumer = new EventConsumer({
      processor,
      prefix: PREFIX,
      source: SOURCE,
      store: memory,
      events,
      registry: handlers,
      maxAttempts: 1,
      deadLetterMode,
      deadLetterRetentionMs: 30 * 24 * 60 * 60 * 1000,
      backoff: DEFAULT_EVENT_BACKOFF,
      clock,
      telemetry: new RecordingTelemetry(),
      decode: decodeMessageValue,
    });
    built.push(consumer);
    return consumer;
  };
  const plane = new ProcessorControl({
    store: memory,
    events,
    resets: resetRegistry,
    clock,
    buildConsumer,
    deadLetterMode,
    registry: handlers,
    decode: decodeMessageValue,
  });
  harness.plane = plane;
  harness.start = async () => {
    await plane.attach(processors.map((processor) => buildConsumer(processor)));
  };
  return harness;
}

controlTest('a pause persists and the consumer pauses; a resume clears both', async () => {
  const harness = planeHarness();
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    const before = harness.built[0].status();
    plane.handle(request(pause(), { controlId: 'c1' }), connection);
    const reply = await replyOf(connection, 'c1');
    assert.equal(reply.result.$case, 'ok');
    const state = await store.control.get('default');
    assert.equal(state.paused, true);
    assert.equal(state.pausedBy, 'c1');
    await waitFor(() => harness.built[0].status().state === ProcessorState.PROCESSOR_PAUSED, 'the pause');

    plane.handle(request(resume(), { controlId: 'c2' }), connection);
    const second = await replyOf(connection, 'c2');
    assert.equal(second.result.$case, 'ok');
    const after = await store.control.get('default');
    assert.equal(after.paused, false);
    assert.equal(after.pausedBy, undefined);
    await waitFor(() => harness.built[0].status().state !== ProcessorState.PROCESSOR_PAUSED, 'the resume');
    assert.ok(before.state !== undefined);
  } finally {
    plane.detach();
  }
});

controlTest('a prepare with a lease under 1s is refused with the Kotlin message', async () => {
  const harness = planeHarness();
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    plane.handle(request(prepare('op-1', MIN_RESET_LEASE_MS - 1), { controlId: 'c1' }), connection);
    const reply = await replyOf(connection, 'c1');
    assert.equal(reply.result.$case, 'refused');
    assert.equal(reply.result.refused.code, ControlRefusal.CONTROL_REFUSAL_INVALID);
    assert.equal(reply.result.refused.message, 'a prepare needs an operation id and a lease of at least 1s');

    plane.handle(request(prepare('   ', 30_000), { controlId: 'c2' }), connection);
    const blank = await replyOf(connection, 'c2');
    assert.equal(blank.result.$case, 'refused');
    assert.equal(blank.result.refused.code, ControlRefusal.CONTROL_REFUSAL_INVALID);
    assert.equal(blank.result.refused.message, 'a prepare needs an operation id and a lease of at least 1s');
    const state = await harness.store.control.get('default');
    assert.equal(state.operation, undefined, 'a refused prepare takes no lock');
  } finally {
    plane.detach();
  }
});

controlTest('a good prepare takes the lock, stops the consumer and answers ok', async () => {
  const harness = planeHarness();
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  const first = harness.built[0];
  try {
    assert.equal(first.wasStarted, true);
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'c1' }), connection);
    const reply = await replyOf(connection, 'c1');
    assert.equal(reply.result.$case, 'ok');
    assert.equal(reply.result.ok.detail, `stopped, left the subscription ${SUBSCRIPTION}`);
    const state = await store.control.get('default');
    assert.equal(state.operation?.id, 'op-1');
    assert.equal(state.operation?.preparedAtMs, 0, 'the lease is counted from now');
    await waitFor(() => first.status().state === ProcessorState.PROCESSOR_STOPPED, 'the stop');
    assert.equal(first.operationId, 'op-1');

    // A second operation's prepare is LOCKED naming the holder.
    plane.handle(request(prepare('op-2', 30_000), { controlId: 'c2' }), connection);
    const locked = await replyOf(connection, 'c2');
    assert.equal(locked.result.$case, 'refused');
    assert.equal(locked.result.refused.code, ControlRefusal.CONTROL_REFUSAL_LOCKED);
    assert.match(locked.result.refused.message, /operation op-1 holds the lock of processor default/);

    // The holder's own re-prepare renews: preparedAtMs stays the first's.
    harness.clock.advance(10_000);
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'c3' }), connection);
    const renewed = await replyOf(connection, 'c3');
    assert.equal(renewed.result.$case, 'ok');
    assert.equal(renewed.result.ok.detail, 'lease renewed');
    const after = await store.control.get('default');
    assert.equal(after.operation?.preparedAtMs, 0, 'a renewal keeps the first prepare time');
    assert.equal(after.operation?.leaseUntilMs, 40_000);
  } finally {
    plane.detach();
  }
});

controlTest('a prepare waits at most 8s for a handler ignoring its abort and keeps the lock refusing', async () => {
  const clock = fakeClock(0);
  const registry = new EventRegistry();
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  registry.add(OrderPlaced, async () => {
    entered.resolve();
    await release.promise;
  });
  const harness = planeHarness({ clock, registry });
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    await harness.eventStore.publish(outgoing('slow-1', 'o-1'));
    await entered.promise;
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p' }), connection);
    await new Promise((resolve) => setImmediate(resolve));
    clock.advance(5_000);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(connection.sent.length, 0, 'a cancelled handler still running is waited for, never ok at 5s');
    clock.advance(2_999);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(connection.sent.length, 0, 'still inside the 8s bound');
    clock.advance(1);
    const reply = await replyOf(connection, 'p');
    assert.equal(reply.result.$case, 'refused');
    assert.equal(reply.result.refused.code, ControlRefusal.CONTROL_REFUSAL_FAILED);
    assert.match(reply.result.refused.message, /^the subscription did not stop within 8s: /);
    assert.match(reply.result.refused.message, /operation op-1 keeps the lock/i);
    const state = await store.control.get('default');
    assert.equal(state.operation?.id, 'op-1', 'the lock stays taken after the failed prepare');
    assert.equal(harness.built[0].stopped, false, 'the handler is left behind, still running');

    // A renewal of the same operation is a prepare too: it never answers ok while the handler runs.
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p2' }), connection);
    await new Promise((resolve) => setImmediate(resolve));
    clock.advance(7_999);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(connection.sent.length, 1, 'the renewal waits within its own 8s bound');
    clock.advance(1);
    const renewed = await replyOf(connection, 'p2');
    assert.equal(renewed.result.$case, 'refused');
    assert.equal(renewed.result.refused.code, ControlRefusal.CONTROL_REFUSAL_FAILED);
    const kept = await store.control.get('default');
    assert.equal(kept.operation?.leaseUntilMs, 38_000, 'the lease was extended and the lock stays taken');
  } finally {
    release.resolve();
    await new Promise((resolve) => setImmediate(resolve));
    plane.detach();
  }
});

controlTest('a prepare stops reading at once but cancels the handler signal at 5s from arrival', async () => {
  const clock = fakeClock(0);
  const registry = new EventRegistry();
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  let signal;
  let abortedAt;
  registry.add(OrderPlaced, async (_value, context) => {
    signal = context.signal;
    context.signal.addEventListener(
      'abort',
      () => {
        abortedAt = clock.now();
      },
      { once: true },
    );
    entered.resolve();
    await release.promise;
  });
  const harness = planeHarness({ clock, registry });
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    await harness.eventStore.publish(outgoing('signal-1', 'o-1'));
    await entered.promise;
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p' }), connection);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(signal.aborted, false, 'the handler signal is not aborted when the stop begins');
    clock.advance(4_999);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(signal.aborted, false, 'the handler signal is not aborted before 5s');
    assert.equal(connection.sent.length, 0, 'the prepare waits while the handler runs');
    clock.advance(1);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(signal.aborted, true, 'the handler signal is aborted at 5s from arrival');
    assert.equal(abortedAt, 5_000);
    release.resolve();
    const reply = await replyOf(connection, 'p');
    assert.equal(reply.result.$case, 'ok');
  } finally {
    release.resolve();
    plane.detach();
  }
});

controlTest('a poll stop cancels the handler signal at 5s from the stop request', async () => {
  const clock = fakeClock(0);
  const registry = new EventRegistry();
  const entered = Promise.withResolvers();
  let signal;
  let abortedAt;
  registry.add(OrderPlaced, async (_value, context) => {
    signal = context.signal;
    context.signal.addEventListener(
      'abort',
      () => {
        abortedAt = clock.now();
      },
      { once: true },
    );
    entered.resolve();
    await new Promise((resolve) => context.signal.addEventListener('abort', resolve, { once: true }));
  });
  const harness = planeHarness({ clock, registry });
  const { plane, store } = harness;
  await harness.start();
  try {
    await harness.eventStore.publish(outgoing('poll-signal-1', 'o-1'));
    await entered.promise;
    await store.control.lock('default', 'foreign-op', 1_000_000, 0);
    let polled = false;
    const polling = plane.pollOnce().then(() => {
      polled = true;
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(signal.aborted, false, 'the poll stop does not abort the handler signal at once');
    clock.advance(4_999);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(signal.aborted, false, 'the poll stop waits 5s before cancelling');
    assert.equal(polled, false);
    clock.advance(1);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(signal.aborted, true, 'the poll stop cancels the handler at 5s');
    assert.equal(abortedAt, 5_000);
    await polling;
    assert.equal(polled, true);
  } finally {
    plane.detach();
  }
});

controlTest('a cancelled handler that returns inside the bound still lets the prepare answer ok', async () => {
  const clock = fakeClock(0);
  const registry = new EventRegistry();
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  registry.add(OrderPlaced, async () => {
    entered.resolve();
    await release.promise;
  });
  const harness = planeHarness({ clock, registry });
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    await harness.eventStore.publish(outgoing('slow-2', 'o-1'));
    await entered.promise;
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p' }), connection);
    await new Promise((resolve) => setImmediate(resolve));
    clock.advance(7_000);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(connection.sent.length, 0, 'the handler still runs inside the bound');
    release.resolve();
    const reply = await replyOf(connection, 'p');
    assert.equal(reply.result.$case, 'ok');
    assert.equal(reply.result.ok.detail, `stopped, left the subscription ${SUBSCRIPTION}`);
  } finally {
    release.resolve();
    plane.detach();
  }
});

controlTest(
  'a poll stop waits at most 8s, leaves a stuck reader behind and starts again only once it ended',
  async () => {
    const clock = fakeClock(0);
    const registry = new EventRegistry();
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    registry.add(OrderPlaced, async () => {
      entered.resolve();
      await release.promise;
    });
    const harness = planeHarness({ clock, registry });
    const { plane, store } = harness;
    await harness.start();
    try {
      await harness.eventStore.publish(outgoing('slow-3', 'o-1'));
      await entered.promise;
      await store.control.lock('default', 'foreign-op', 1_000_000, 0);
      let polled = false;
      const polling = plane.pollOnce().then(() => {
        polled = true;
      });
      await new Promise((resolve) => setImmediate(resolve));
      clock.advance(7_999);
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(polled, false, 'the poll stop is still bounded by 8s');
      clock.advance(1);
      await polling;
      assert.equal(polled, true);
      assert.equal(harness.built.length, 1, 'no new reader starts beside the left-behind one');
      assert.equal(harness.built[0].stopped, false);

      // The lock gone but the old reader still stuck: a poll must not start a second consumer.
      await store.control.release('default', 'foreign-op', 9_000);
      await plane.pollOnce();
      assert.equal(harness.built.length, 1, 'a reader still running is never joined by another');

      release.resolve();
      await new Promise((resolve) => setImmediate(resolve));
      await new Promise((resolve) => setImmediate(resolve));
      await plane.pollOnce();
      await waitFor(() => harness.built.length === 2, 'a fresh consumer after the old reader ended');
    } finally {
      release.resolve();
      plane.detach();
    }
  },
);

controlTest('a renewal whose lock is gone answers NOT_PREPARED and never takes the lock', async () => {
  const harness = planeHarness();
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p' }), connection);
    const taken = await replyOf(connection, 'p');
    assert.equal(taken.result.$case, 'ok');
    // The lock is gone (released elsewhere, its lease passed): the slot still thinks it holds it.
    await store.control.release('default', 'op-1', 1_000);
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'r' }), connection);
    const reply = await replyOf(connection, 'r');
    assert.equal(reply.result.$case, 'refused');
    assert.equal(reply.result.refused.code, ControlRefusal.CONTROL_REFUSAL_NOT_PREPARED);
    assert.match(
      reply.result.refused.message,
      /lock lost: operation op-1 no longer holds the lock of processor default/,
    );
    const state = await store.control.get('default');
    assert.equal(state.operation, undefined, 'a late renewal never takes the free lock');
    // And it is remembered as ended: a later prepare of it is refused too.
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p2' }), connection);
    const late = await replyOf(connection, 'p2');
    assert.equal(late.result.$case, 'refused');
    assert.equal(late.result.refused.code, ControlRefusal.CONTROL_REFUSAL_NOT_PREPARED);
    assert.equal(late.result.refused.message, 'operation op-1 already finished on this instance');
  } finally {
    plane.detach();
  }
});

controlTest('an execute runs the steps and answers reset; its lease is extended while it runs', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const inner = new MemoryEventStore({ segments: 1 });
  const state = {};
  const eventStore = watchingAdmin(inner, state);
  const handlers = new EventRegistry();
  handlers.add(OrderPlaced, () => {}, { processingGroup: 'default' });
  const resets = new ResetRegistry(handlers);
  const resetCalls = [];
  resets.add('default', (context) => {
    resetCalls.push(context);
  });
  const harness = planeHarness({ clock, store, eventStore, registry: handlers, resets });
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    // Publish and consume two events: committed position 2, one marker to delete.
    await inner.publish(outgoing('id-1', 'o-1'));
    await inner.publish(outgoing('id-2', 'o-2'));
    await waitFor(async () => await store.processed.exists('processor:default:id-2'), 'both records handled');
    const consumed = harness.built[0];

    plane.handle(request(prepare('op-1', 6_000), { controlId: 'p' }), connection);
    await replyOf(connection, 'p');
    await waitFor(() => consumed.status().state === ProcessorState.PROCESSOR_STOPPED, 'the stop');
    assert.equal((await store.control.get('default')).replay.length, 0);

    plane.handle(request(execute('op-1', earliest()), { controlId: 'e' }), connection);
    const reply = await replyOf(connection, 'e');
    assert.equal(reply.result.$case, 'reset');
    const outcome = reply.result.reset;
    assert.deepEqual(outcome.ranges, [{ segment: '0', from: '0', until: '2' }]);
    assert.equal(outcome.markersDeleted, 2n);
    assert.equal(outcome.resetHandlers, 1);
    assert.equal(state.applyCalls, 1);
    assert.equal(resetCalls.length, 1);
    assert.equal(resetCalls[0].operationId, 'op-1');
    assert.equal(resetCalls[0].target.kind, 'earliest');
    const control = await store.control.get('default');
    assert.deepEqual(
      control.replay.map(({ source, segment, start, until }) => ({ source, segment, start, until })),
      [{ source: SOURCE, segment: '0', start: '0', until: '2' }],
    );
    assert.equal(await store.processed.exists('processor:default:id-1'), false);
    // A whole lease is left for the finish after the execute.
    const lease = (await store.control.get('default')).operation;
    assert.ok(lease !== undefined && lease.leaseUntilMs > clock.now(), 'the lease was extended past the execute');
  } finally {
    plane.detach();
  }
});

controlTest('the lease is extended during a slow reset handler', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const inner = new MemoryEventStore({ segments: 1 });
  const handlers = new EventRegistry();
  handlers.add(OrderPlaced, () => {}, { processingGroup: 'default' });
  const resets = new ResetRegistry(handlers);
  let release;
  resets.add('default', async () => {
    await new Promise((resolve) => {
      release = resolve;
    });
  });
  const harness = planeHarness({ clock, store, eventStore: inner, registry: handlers, resets });
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    await inner.publish(outgoing('id-1', 'o-1'));
    await waitFor(async () => await store.processed.exists('processor:default:id-1'), 'the record handled');
    plane.handle(request(prepare('op-1', 6_000), { controlId: 'p' }), connection);
    await replyOf(connection, 'p');

    const period = Math.min(LEASE_EXTENSION_MS, Math.floor(6_000 / 3));
    plane.handle(request(execute('op-1', earliest()), { controlId: 'e' }), connection);
    await waitFor(() => release !== undefined, 'the reset handler to run');
    // Parked mid-handler: the extension timer must fire and renew.
    clock.advance(period * 2);
    const lease = (await store.control.get('default')).operation;
    assert.ok(lease !== undefined && lease.leaseUntilMs > clock.now(), 'the lease was renewed mid-execute');
    release();
    const reply = await replyOf(connection, 'e');
    assert.equal(reply.result.$case, 'reset');
  } finally {
    plane.detach();
  }
});

controlTest('a renewal is answered at once while an execute runs', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const inner = new MemoryEventStore({ segments: 1 });
  const handlers = new EventRegistry();
  handlers.add(OrderPlaced, () => {}, { processingGroup: 'default' });
  const resets = new ResetRegistry(handlers);
  let release;
  resets.add('default', async () => {
    await new Promise((resolve) => {
      release = resolve;
    });
  });
  const harness = planeHarness({ clock, store, eventStore: inner, registry: handlers, resets });
  const { plane } = harness;
  await harness.start();
  const renewSink = sink();
  try {
    await inner.publish(outgoing('id-1', 'o-1'));
    await waitFor(async () => await store.processed.exists('processor:default:id-1'), 'the record handled');
    plane.handle(request(prepare('op-1', 6_000), { controlId: 'p' }), renewSink);
    await replyOf(renewSink, 'p');

    plane.handle(request(execute('op-1', earliest()), { controlId: 'e' }), renewSink);
    await waitFor(() => release !== undefined, 'the reset handler to run');

    // A renewal of the held operation: answered at once, never behind the execute.
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'r' }), renewSink);
    const renewed = await replyOf(renewSink, 'r');
    assert.equal(renewed.result.$case, 'ok');
    assert.equal(renewed.result.ok.detail, 'lease renewed');
    // An unrelated dead-letter list is answered beside the execute (Task 8's answer is not needed).
    plane.handle(request(deadLetterList(), { controlId: 'd' }), renewSink);
    const letters = await replyOf(renewSink, 'd');
    assert.ok(letters.result.$case === 'refused' || letters.result.$case === 'deadLetters');
    // A letter change is refused LOCKED while the execute runs.
    plane.handle(request(deadLetterRetry('some-letter'), { controlId: 't' }), renewSink);
    const refused = await replyOf(renewSink, 't');
    assert.equal(refused.result.$case, 'refused');
    assert.equal(refused.result.refused.code, ControlRefusal.CONTROL_REFUSAL_LOCKED);
    assert.match(refused.result.refused.message, /executing reset operation op-1/);

    release();
    const done = await replyOf(renewSink, 'e');
    assert.equal(done.result.$case, 'reset');
  } finally {
    plane.detach();
  }
});

controlTest('a finish releases and the consumer consumes again, still paused if it was', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const inner = new MemoryEventStore({ segments: 1 });
  const harness = planeHarness({ clock, store, eventStore: inner });
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    // A pause first: the fresh consumer after the finish must still be paused.
    plane.handle(request(pause(), { controlId: 'c-pause' }), connection);
    await replyOf(connection, 'c-pause');
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p' }), connection);
    await replyOf(connection, 'p');
    const first = harness.built[0];
    await waitFor(() => first.status().state === ProcessorState.PROCESSOR_STOPPED, 'the stop');

    plane.handle(request(finish('op-1'), { controlId: 'f' }), connection);
    const reply = await replyOf(connection, 'f');
    assert.equal(reply.result.$case, 'ok');
    assert.equal(reply.result.ok.detail, 'released, consuming again');
    const state = await store.control.get('default');
    assert.equal(state.operation, undefined);
    assert.equal(state.paused, true, 'the pause stays');

    // A stopped consumer is terminal: the plane built a fresh one, paused as the document says.
    await waitFor(() => harness.built.length > 1, 'the fresh consumer');
    const fresh = harness.built[harness.built.length - 1];
    assert.notEqual(fresh, first);
    await waitFor(() => fresh.status().state === ProcessorState.PROCESSOR_PAUSED, 'the fresh consumer to be paused');
    assert.equal(fresh.wasStarted, true);
    assert.equal(first.wasStarted, true);
  } finally {
    plane.detach();
  }
});

controlTest('a finish does not claim consumption resumed while the left-behind reader still runs', async () => {
  const clock = fakeClock(0);
  const registry = new EventRegistry();
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  registry.add(OrderPlaced, async () => {
    entered.resolve();
    await release.promise;
  });
  const harness = planeHarness({ clock, registry });
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    await harness.eventStore.publish(outgoing('left-behind-1', 'o-1'));
    await entered.promise;
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p' }), connection);
    await new Promise((resolve) => setImmediate(resolve));
    clock.advance(8_000);
    const refused = await replyOf(connection, 'p');
    assert.equal(refused.result.$case, 'refused');
    plane.handle(request(finish('op-1'), { controlId: 'f' }), connection);
    const finishReply = await replyOf(connection, 'f');
    assert.equal(finishReply.result.$case, 'ok');
    assert.notEqual(
      finishReply.result.ok.detail,
      'released, consuming again',
      'not consuming again while the old reader is still running',
    );
    assert.match(finishReply.result.ok.detail, /left-behind reader/);
    assert.equal(harness.built.length, 1, 'no fresh consumer starts beside the left-behind one');
    release.resolve();
    await new Promise((resolve) => setImmediate(resolve));
    await new Promise((resolve) => setImmediate(resolve));
    await plane.pollOnce();
    await waitFor(() => harness.built.length === 2, 'the fresh consumer once the old reader ended');
  } finally {
    release.resolve();
    plane.detach();
  }
});

controlTest('a finish of another operation is NOT_PREPARED; with nothing held it is ok', async () => {
  const harness = planeHarness();
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p' }), connection);
    await replyOf(connection, 'p');
    plane.handle(request(finish('op-2'), { controlId: 'f' }), connection);
    const refused = await replyOf(connection, 'f');
    assert.equal(refused.result.$case, 'refused');
    assert.equal(refused.result.refused.code, ControlRefusal.CONTROL_REFUSAL_NOT_PREPARED);
    assert.match(refused.result.refused.message, /operation op-1 holds the lock of processor default, not op-2/);
    assert.ok((await store.control.get('default')).operation !== undefined, 'the lock is kept');

    // Finish the held one, then a finish with nothing held answers ok.
    plane.handle(request(finish('op-1'), { controlId: 'f2' }), connection);
    await replyOf(connection, 'f2');
    plane.handle(request(finish('op-9'), { controlId: 'f3' }), connection);
    const none = await replyOf(connection, 'f3');
    assert.equal(none.result.$case, 'ok');
    assert.equal(none.result.ok.detail, 'no operation holds the lock');
  } finally {
    plane.detach();
  }
});

controlTest("an ended operation's late prepare is refused without taking the lock", async () => {
  const harness = planeHarness();
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p' }), connection);
    await replyOf(connection, 'p');
    plane.handle(request(finish('op-1'), { controlId: 'f' }), connection);
    await replyOf(connection, 'f');
    assert.equal((await store.control.get('default')).operation, undefined);

    // Remembered max(2 x lease, 60 s): the fake clock stays well inside it.
    harness.clock.advance(59_000);
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p2' }), connection);
    const reply = await replyOf(connection, 'p2');
    assert.equal(reply.result.$case, 'refused');
    assert.equal(reply.result.refused.code, ControlRefusal.CONTROL_REFUSAL_NOT_PREPARED);
    assert.equal(reply.result.refused.message, 'operation op-1 already finished on this instance');
    assert.equal((await store.control.get('default')).operation, undefined, 'no lock taken');
    // A different operation can still take it.
    plane.handle(request(prepare('op-2', 30_000), { controlId: 'p3' }), connection);
    const other = await replyOf(connection, 'p3');
    assert.equal(other.result.$case, 'ok');
  } finally {
    plane.detach();
  }
});

controlTest('an expired lease clears the operation and the consumer resumes by itself', async () => {
  const harness = planeHarness();
  const { plane, store, clock } = harness;
  await harness.start();
  const connection = sink();
  const first = harness.built[0];
  try {
    plane.handle(request(prepare('op-1', 5_000), { controlId: 'p' }), connection);
    await replyOf(connection, 'p');
    await waitFor(() => first.status().state === ProcessorState.PROCESSOR_STOPPED, 'the stop');

    clock.advance(5_001);
    clock.advance(CONTROL_POLL_MS);
    await waitFor(
      async () =>
        (await store.control.get('default')).operation === undefined &&
        harness.built.length > 1 &&
        harness.built[harness.built.length - 1].status().state !== ProcessorState.PROCESSOR_STOPPED,
      'the lease to pass and the consumer to resume',
    );
    const late = await replyOf(connection, 'p');
    void late;
    // A late renewal of it is refused: it is remembered as ended.
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'r' }), connection);
    const renewal = await replyOf(connection, 'r');
    assert.equal(renewal.result.$case, 'refused');
    assert.equal(renewal.result.refused.code, ControlRefusal.CONTROL_REFUSAL_NOT_PREPARED);
  } finally {
    plane.detach();
  }
});

controlTest('a store without replay: a prepare and an execute answer UNSUPPORTED', async () => {
  const inner = new MemoryEventStore({ segments: 1 });
  const harness = planeHarness({ eventStore: withoutReplay(inner) });
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  const consumer = harness.built[0];
  try {
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p' }), connection);
    const prepareReply = await replyOf(connection, 'p');
    assert.equal(prepareReply.result.$case, 'refused');
    assert.equal(prepareReply.result.refused.code, ControlRefusal.CONTROL_REFUSAL_UNSUPPORTED);
    assert.match(prepareReply.result.refused.message, /lacks the capability replay/);
    assert.equal(consumer.status().state !== ProcessorState.PROCESSOR_STOPPED, true, 'the subscription is kept');

    // An execute of an operation nothing prepared (it cannot be held without replay).
    plane.handle(request(execute('op-1', earliest()), { controlId: 'e' }), connection);
    const executeReply = await replyOf(connection, 'e');
    assert.equal(executeReply.result.$case, 'refused');
    assert.equal(executeReply.result.refused.code, ControlRefusal.CONTROL_REFUSAL_UNSUPPORTED);
    assert.match(executeReply.result.refused.message, /lacks the capability replay/);
    assert.equal(consumer.status().state !== ProcessorState.PROCESSOR_STOPPED, true, 'still subscribed');
  } finally {
    plane.detach();
  }
});

controlTest('a pause written by another instance converges within one poll', async () => {
  const harness = planeHarness();
  const { plane, store, clock } = harness;
  await harness.start();
  try {
    await store.control.setPaused('default', true, 'control-9', 100);
    clock.advance(CONTROL_POLL_MS);
    await waitFor(() => harness.built[0].status().state === ProcessorState.PROCESSOR_PAUSED, 'the pause to converge');
    // A resume written likewise.
    await store.control.setPaused('default', false, 'control-9', 200);
    clock.advance(CONTROL_POLL_MS);
    await waitFor(() => harness.built[0].status().state !== ProcessorState.PROCESSOR_PAUSED, 'the resume to converge');
  } finally {
    plane.detach();
  }
});

controlTest('a lock taken by another instance stops the consumer', async () => {
  const harness = planeHarness();
  const { plane, store, clock } = harness;
  await harness.start();
  try {
    await store.control.lock('default', 'foreign-op', 1_000_000, 500);
    clock.advance(CONTROL_POLL_MS);
    await waitFor(
      () => harness.built[0].status().state === ProcessorState.PROCESSOR_STOPPED,
      'the consumer to stop under the foreign lock',
    );
    assert.equal(harness.built[0].operationId, 'foreign-op');

    // The lock gone (released elsewhere): the consumer consumes again.
    await store.control.release('default', 'foreign-op', 1_000);
    clock.advance(CONTROL_POLL_MS);
    await waitFor(
      () =>
        harness.built.length > 1 &&
        harness.built[harness.built.length - 1].status().state !== ProcessorState.PROCESSOR_STOPPED,
      'the consumer to consume again',
    );
  } finally {
    plane.detach();
  }
});

controlTest('the ranges the consumer passed are removed on a poll', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const inner = new MemoryEventStore({ segments: 1 });
  const harness = planeHarness({ clock, store, eventStore: inner });
  const { plane } = harness;
  await harness.start();
  try {
    await inner.publish(outgoing('id-1', 'o-1'));
    await waitFor(async () => await store.processed.exists('processor:default:id-1'), 'the record handled');
    const range = { source: SOURCE, segment: '0', start: '0', until: '1' };
    await store.control.setReplay('default', [range], 100);
    // The consumer reads the range on the next poll, replays it, and its passing removes it.
    clock.advance(CONTROL_POLL_MS);
    await waitFor(
      async () => (await store.control.get('default')).replay.length === 0,
      'the passed range to be removed',
    );
  } finally {
    plane.detach();
  }
});

controlTest('a document read before a local change is not applied', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const inner = new MemoryEventStore({ segments: 1 });
  const harness = planeHarness({ clock, store, eventStore: inner });
  const { plane } = harness;
  await harness.start();
  const consumer = harness.built[0];
  const control = store.control;
  // Another instance's pause, committed before the poll reads the document.
  await control.setPaused('default', true, 'control-9', 100);
  // The first read the poll makes is held after it captured the stale (paused) document, so the
  // test can make a local change while that document is in flight.
  let readStarted;
  let releaseRead;
  const started = new Promise((resolve) => {
    readStarted = resolve;
  });
  const held = new Promise((resolve) => {
    releaseRead = resolve;
  });
  let gated = false;
  store.control = controlWith(control, {
    get: async (processor) => {
      const state = await control.get(processor);
      if (!gated) {
        gated = true;
        readStarted();
        await held;
      }
      return state;
    },
  });
  const connection = sink();
  try {
    // The poll captures its change count, then blocks inside its read of control-9's pause.
    const poll = plane.pollOnce();
    await started;
    // The local resume increments the slot's change count while the read is still in flight.
    plane.handle(request(resume(), { controlId: 'local' }), connection);
    const reply = await replyOf(connection, 'local');
    assert.equal(reply.result.$case, 'ok');
    assert.equal(consumer.status().state !== ProcessorState.PROCESSOR_PAUSED, true, 'the resume runs the consumer');
    // The read now resolves with the document captured before the resume: it must be skipped.
    releaseRead();
    await poll;
    assert.equal(
      consumer.status().state !== ProcessorState.PROCESSOR_PAUSED,
      true,
      'the stale pause is not applied over the local resume',
    );
    assert.equal((await control.get('default')).paused, false, 'the local resume stands in the document');

    // A later poll, with no local change in between, does apply the pause another instance writes.
    await control.setPaused('default', true, 'control-9', 200);
    await plane.pollOnce();
    assert.equal(
      consumer.status().state,
      ProcessorState.PROCESSOR_PAUSED,
      'the guard skipped the stale document, not a broken poll',
    );
  } finally {
    plane.detach();
  }
});

controlTest('an action that throws answers exactly one FAILED reply, and the queue moves on', async () => {
  const harness = planeHarness();
  const { plane, store } = harness;
  await harness.start();
  const control = store.control;
  const connection = sink();
  let calls = 0;
  store.control = controlWith(control, {
    setPaused: (processor, paused, by, now) => {
      calls += 1;
      if (calls === 1) {
        throw 'the store is gone'; // a non-Error: still one FAILED reply, no stack or payload
      }
      return control.setPaused(processor, paused, by, now);
    },
  });
  try {
    plane.handle(request(pause(), { controlId: 'c1' }), connection);
    const failed = await replyOf(connection, 'c1');
    assert.equal(failed.result.$case, 'refused');
    assert.equal(failed.result.refused.code, ControlRefusal.CONTROL_REFUSAL_FAILED);
    assert.equal(failed.result.refused.message, 'the store is gone');
    assert.equal(connection.sent.length, 1, 'exactly one reply to a throwing action');

    // The queue released: the next request reaches the store and is answered once too.
    plane.handle(request(pause(), { controlId: 'c2' }), connection);
    const ok = await replyOf(connection, 'c2');
    assert.equal(ok.result.$case, 'ok');
    assert.equal(connection.sent.length, 2, 'one reply per request, never two');
    assert.equal((await control.get('default')).paused, true);
  } finally {
    plane.detach();
  }
});

controlTest('route dispatches a control frame to the plane', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new MemoryEventStore({ segments: 1 });
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false, outboxEnabled: false },
    { clock, store, eventStore },
  );
  app.eventHandler(OrderPlaced, () => {});
  let handled = 0;
  let seenProcessor = '';
  const plane = {
    handle(actual, connection) {
      handled += 1;
      seenProcessor = actual.processor;
      assert.equal(actual.action?.$case, 'pause');
      connection.send({
        message: { $case: 'controlReply', controlReply: ControlReply.create({ controlId: actual.controlId }) },
      });
    },
  };
  try {
    await app.start();
    app.controlPlane = plane;
    const connection = sink();
    const frame = ServerMessage.create({
      message: {
        $case: 'control',
        control: ControlRequest.create({ controlId: 'c1', processor: 'default', action: pause() }),
      },
    });
    app.routeForTest(frame, connection);
    assert.equal(handled, 1);
    assert.equal(seenProcessor, 'default');
    assert.equal(connection.sent.length, 1);
  } finally {
    app.controlPlane = undefined;
    await app.shutdown();
  }
});

controlTest('the plane answers UNKNOWN_PROCESSOR for a processor this instance does not run', async () => {
  const harness = planeHarness();
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    plane.handle(request(pause(), { processor: 'nope', controlId: 'c1' }), connection);
    const reply = await replyOf(connection, 'c1');
    assert.equal(reply.result.$case, 'refused');
    assert.equal(reply.result.refused.code, ControlRefusal.CONTROL_REFUSAL_UNKNOWN_PROCESSOR);
    assert.equal(reply.result.refused.message, 'processor nope does not run on this instance');
  } finally {
    plane.detach();
  }
});

controlTest('a queued action after detach is refused with the stopping message', async () => {
  const harness = planeHarness();
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    plane.handle(request(pause(), { controlId: 'c1' }), connection);
    const reply = await replyOf(connection, 'c1');
    assert.equal(reply.result.$case, 'ok');
    plane.detach();
    plane.handle(request(pause(), { controlId: 'c2' }), connection);
    const refused = await replyOf(connection, 'c2');
    assert.equal(refused.result.$case, 'refused');
    assert.equal(refused.result.refused.code, ControlRefusal.CONTROL_REFUSAL_FAILED);
    assert.equal(refused.result.refused.message, 'the event processors are stopping');
  } finally {
    plane.detach();
  }
});

controlTest('reset ranges: replaying keeps, extends and orders; merged replaces and sorts', () => {
  const compare = (a, b) => (a === b ? 0 : a < b ? -1 : 1);
  const range = (segment, start, until, source = SOURCE) => ({ source, segment, start, until });

  // latest replays nothing.
  assert.deepEqual(replaying([range('0', '0', '9')], { kind: 'latest' }, [], compare), []);
  // A move without an until, or one at or past it, replays nothing.
  assert.deepEqual(replaying([range('0', '0', ''), range('1', '5', '5')], { kind: 'earliest' }, [], compare), []);
  // An open range of another source does not extend the move's until.
  assert.deepEqual(replaying([range('0', '0', '2')], { kind: 'earliest' }, [range('0', '4', '7', 'other')], compare), [
    range('0', '0', '2'),
  ]);
  assert.deepEqual(replaying([range('0', '0', '2')], { kind: 'earliest' }, [range('0', '4', '7')], compare), [
    range('0', '0', '7'),
  ]);
  assert.deepEqual(
    replaying([range('0', '0', '9')], { kind: 'earliest' }, [range('0', '4', '7')], compare),
    [range('0', '0', '9')],
    'the open until never shortens the move',
  );
  // Segment order.
  assert.deepEqual(replaying([range('10', '0', '2'), range('2', '0', '2')], { kind: 'earliest' }, [], compare), [
    range('2', '0', '2'),
    range('10', '0', '2'),
  ]);

  // merged: the open ranges without the segments that gained one, then the added ones.
  assert.deepEqual(merged([range('0', '0', '1'), range('1', '0', '1')], [range('0', '0', '9')], compare), [
    range('0', '0', '9'),
    range('1', '0', '1'),
  ]);
  assert.deepEqual(
    merged([], [range('b', '0', '1'), range('a', '0', '1')], compare),
    [range('a', '0', '1'), range('b', '0', '1')],
    'sorted by source',
  );
  assert.deepEqual(
    merged([], [range('10', '1', '2'), range('2', '1', '2'), range('2', '0', '2')], compare),
    [range('2', '0', '2'), range('2', '1', '2'), range('10', '1', '2')],
    'segment order, then start',
  );
});

controlTest('a failing reset handler answers RESET_HANDLER_FAILED and says what changed', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const inner = new MemoryEventStore({ segments: 1 });
  const handlers = new EventRegistry();
  handlers.add(OrderPlaced, () => {}, { processingGroup: 'default' });
  const resets = new ResetRegistry(handlers);
  resets.add('default', () => {});
  resets.add('default', async function clearProjection() {
    throw new Error('the projection is locked');
  });
  const harness = planeHarness({ clock, store, eventStore: inner, registry: handlers, resets });
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    await inner.publish(outgoing('id-1', 'o-1'));
    await waitFor(async () => await store.processed.exists('processor:default:id-1'), 'the record handled');
    plane.handle(request(prepare('op-1', 6_000), { controlId: 'p' }), connection);
    await replyOf(connection, 'p');
    plane.handle(request(execute('op-1', earliest()), { controlId: 'e' }), connection);
    const reply = await replyOf(connection, 'e');
    assert.equal(reply.result.$case, 'refused');
    assert.equal(reply.result.refused.code, ControlRefusal.CONTROL_REFUSAL_RESET_HANDLER_FAILED);
    assert.match(reply.result.refused.message, /clearProjection failed/);
    assert.match(
      reply.result.refused.message,
      /reset handlers ran \(2\), no markers deleted, positions not moved: retry the reset/,
    );
    assert.equal(await store.processed.exists('processor:default:id-1'), true, 'no marker was deleted');
    const control = await store.control.get('default');
    assert.equal(control.replay.length, 0, 'no ranges were written');
  } finally {
    plane.detach();
  }
});

controlTest('a bad target is INVALID, without touching anything', async () => {
  const harness = planeHarness();
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    plane.handle(request(prepare('op-1', 30_000), { controlId: 'p' }), connection);
    await replyOf(connection, 'p');
    // A positions list naming no segment.
    plane.handle(
      request(execute('op-1', { $case: 'positions', positions: { positions: [] } }), { controlId: 'e1' }),
      connection,
    );
    const empty = await replyOf(connection, 'e1');
    assert.equal(empty.result.$case, 'refused');
    assert.equal(empty.result.refused.code, ControlRefusal.CONTROL_REFUSAL_INVALID);
    assert.equal(empty.result.refused.message, 'the positions target lists no segment');

    // A positions list naming a segment twice.
    plane.handle(
      request(
        execute('op-1', {
          $case: 'positions',
          positions: {
            positions: [
              { segment: '0', position: '1' },
              { segment: '0', position: '2' },
            ],
          },
        }),
        { controlId: 'e2' },
      ),
      connection,
    );
    const twice = await replyOf(connection, 'e2');
    assert.equal(twice.result.refused.code, ControlRefusal.CONTROL_REFUSAL_INVALID);
    assert.equal(twice.result.refused.message, 'the positions target names a segment twice');

    // No target at all.
    plane.handle(request(execute('op-1', undefined), { controlId: 'e3' }), connection);
    const none = await replyOf(connection, 'e3');
    assert.equal(none.result.refused.code, ControlRefusal.CONTROL_REFUSAL_INVALID);
    assert.equal(none.result.refused.message, 'the reset has no target');
    assert.deepEqual((await store.control.get('default')).replay, []);
  } finally {
    plane.detach();
  }
});

controlTest('the app wires the plane: start builds it, stop detaches it before the consumers stop', async () => {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new MemoryEventStore({ segments: 1 });
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false, outboxEnabled: false },
    { clock, store, eventStore },
  );
  app.eventHandler(OrderPlaced, () => {});
  try {
    await app.start();
    const connection = sink();
    const plane = app.controlPlaneForTest();
    assert.ok(plane !== undefined, 'the app built a control plane');
    // A pause through the app's route reaches the plane and the document.
    const frame = ServerMessage.create({
      message: {
        $case: 'control',
        control: ControlRequest.create({ controlId: 'c1', processor: 'default', action: pause() }),
      },
    });
    app.routeForTest(frame, connection);
    const reply = await replyOf(connection, 'c1');
    assert.equal(reply.result.$case, 'ok');
    assert.equal((await store.control.get('default')).paused, true);
    assert.ok(clock.pendingTimers() > 0, 'the plane scheduled its poll');
  } finally {
    await app.shutdown();
    assert.equal(clock.pendingTimers(), 0, 'the stop aborted the poll timer');
  }
});

// --- the dead-letter control requests (Task 8) ---

controlTest('a list answers the oldest letters with the total, and clamps the limit', async () => {
  const harness = planeHarness();
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    await parkLetter(harness, { id: 'default:snodra.events:0:1', key: 'k-1', at: 1_000 });
    await parkLetter(harness, { id: 'default:snodra.events:0:2', key: 'k-2', at: 2_000 });
    await parkLetter(harness, { id: 'default:snodra.events:0:3', key: 'k-3', at: 3_000 });

    plane.handle(request(deadLetterList(2), { controlId: 'l' }), connection);
    const page = await replyOf(connection, 'l');
    assert.equal(page.result.$case, 'deadLetters');
    assert.deepEqual(
      page.result.deadLetters.letters.map((letter) => letter.id),
      ['default:snodra.events:0:1', 'default:snodra.events:0:2'],
      'the oldest first, at most the limit',
    );
    assert.equal(page.result.deadLetters.total, 3n);
    const first = page.result.deadLetters.letters[0];
    assert.equal(first.processor, 'default');
    assert.equal(first.source, SOURCE);
    assert.equal(first.segment, '0');
    assert.equal(first.position, '1');
    assert.equal(first.key, 'k-1');
    assert.equal(first.eventType, OrderPlaced.type);
    assert.equal(first.reason, 'HANDLER_FAILED');
    assert.equal(first.errorType, 'Error');
    assert.equal(first.errorMessage, 'boom');
    assert.equal(first.attempts, 1);
    assert.equal(first.parkedAtMs, 1000n);

    // The clamp: a limit outside 1..100 is refused INVALID naming the range.
    for (const bad of [0, 101]) {
      plane.handle(request(deadLetterList(bad), { controlId: `bad-${bad}` }), connection);
      const refused = await replyOf(connection, `bad-${bad}`);
      assert.equal(refused.result.$case, 'refused');
      assert.equal(refused.result.refused.code, ControlRefusal.CONTROL_REFUSAL_INVALID);
      assert.equal(refused.result.refused.message, `the limit must be 1 to 100, got ${bad}`);
    }
  } finally {
    plane.detach();
  }
});

controlTest('a retried letter is handled and deleted in one transaction', async () => {
  const handled = [];
  const registry = new EventRegistry();
  registry.add(OrderPlaced, (payload) => handled.push(payload), { processingGroup: 'default' });
  const harness = planeHarness({ registry });
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    const letter = await parkLetter(harness, { id: 'default:snodra.events:0:5', key: 'k-1', eventId: 'e-5' });
    plane.handle(request(deadLetterRetry(letter.id), { controlId: 'r' }), connection);
    const reply = await replyOf(connection, 'r');
    assert.equal(reply.result.$case, 'retry');
    assert.equal(reply.result.retry.result, 'Retried');
    assert.equal(reply.result.retry.detail, '');
    // The marker records with the letter's record coordinates, and the letter is gone.
    const marker = await store.processed.exists(`processor:default:${dedupeId(letter)}`);
    assert.equal(marker, true);
    assert.equal(await store.deadLetters.get(letter.id), undefined);
    assert.deepEqual(handled, [{ orderId: 'k-1', quantity: 1 }]);
  } finally {
    plane.detach();
  }
});

controlTest('a retry whose handler fails again keeps the letter and answers Failed', async () => {
  const registry = new EventRegistry();
  registry.add(
    OrderPlaced,
    () => {
      throw new Error('still broken');
    },
    { processingGroup: 'default' },
  );
  const harness = planeHarness({ registry });
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    const letter = await parkLetter(harness, {
      id: 'default:snodra.events:0:7',
      key: 'k-1',
      eventId: 'e-7',
      attempts: 3,
    });
    plane.handle(request(deadLetterRetry(letter.id), { controlId: 'r' }), connection);
    const reply = await replyOf(connection, 'r');
    assert.equal(reply.result.$case, 'retry');
    assert.equal(reply.result.retry.result, 'Failed');
    assert.equal(reply.result.retry.detail, 'still broken');
    const kept = await store.deadLetters.get(letter.id);
    assert.notEqual(kept, undefined, 'the letter stays');
    assert.equal(kept.attempts, 4, 'attempts + 1');
    assert.equal(kept.reason, 'HANDLER_FAILED');
    assert.equal(kept.error.message, 'still broken');
    assert.equal(await store.processed.exists(`processor:default:${dedupeId(letter)}`), false, 'no marker');
  } finally {
    plane.detach();
  }
});

controlTest('a retry whose transaction rolls back keeps the letter', async () => {
  const registry = new EventRegistry();
  registry.add(
    OrderPlaced,
    () => {
      throw new Error('rollback me');
    },
    { processingGroup: 'default' },
  );
  const harness = planeHarness({ registry });
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    // A handler that throws makes the transaction roll back: the letter keeps its attempts.
    const letter = await parkLetter(harness, {
      id: 'default:snodra.events:0:9',
      key: 'k-1',
      eventId: 'e-9',
      attempts: 1,
    });
    plane.handle(request(deadLetterRetry(letter.id), { controlId: 'r' }), connection);
    const reply = await replyOf(connection, 'r');
    assert.equal(reply.result.retry.result, 'Failed');
    const kept = await store.deadLetters.get(letter.id);
    assert.notEqual(kept, undefined);
    assert.equal(kept.attempts, 2, 'recordFailure ran outside the rolled-back transaction');
  } finally {
    plane.detach();
  }
});

controlTest('a letter whose marker exists answers Duplicate and is deleted', async () => {
  const handled = [];
  const registry = new EventRegistry();
  registry.add(OrderPlaced, (payload) => handled.push(payload), { processingGroup: 'default' });
  const harness = planeHarness({ registry });
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    const letter = await parkLetter(harness, { id: 'default:snodra.events:0:11', key: 'k-1', eventId: 'e-11' });
    await store.processed.record({
      id: `processor:default:${dedupeId(letter)}`,
      type: OrderPlaced.type,
      processedAtMs: 0,
    });
    plane.handle(request(deadLetterRetry(letter.id), { controlId: 'r' }), connection);
    const reply = await replyOf(connection, 'r');
    assert.equal(reply.result.retry.result, 'Duplicate');
    assert.deepEqual(handled, [], 'the handlers never ran');
    assert.equal(await store.deadLetters.get(letter.id), undefined, 'the letter is deleted');
  } finally {
    plane.detach();
  }
});

controlTest('a letter behind an earlier one of its key answers Blocked naming the head', async () => {
  const handled = [];
  const registry = new EventRegistry();
  registry.add(OrderPlaced, (payload) => handled.push(payload), { processingGroup: 'default' });
  const harness = planeHarness({ registry });
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    await parkLetter(harness, { id: 'default:snodra.events:0:13', key: 'k-1', eventId: 'e-13', at: 1_000 });
    const later = await parkLetter(harness, {
      id: 'default:snodra.events:0:14',
      key: 'k-1',
      eventId: 'e-14',
      at: 2_000,
    });
    plane.handle(request(deadLetterRetry(later.id), { controlId: 'r' }), connection);
    const reply = await replyOf(connection, 'r');
    assert.equal(reply.result.retry.result, 'Blocked');
    assert.equal(reply.result.retry.detail, 'default:snodra.events:0:13');
    assert.deepEqual(handled, [], 'nothing ran');
    assert.notEqual(await store.deadLetters.get(later.id), undefined, 'the letter stays');
  } finally {
    plane.detach();
  }
});

controlTest('a letter of another schema version is deleted unhandled and answers Skipped', async () => {
  const handled = [];
  const registry = new EventRegistry();
  registry.add(OrderPlaced, (payload) => handled.push(payload), { processingGroup: 'default' });
  const harness = planeHarness({ registry });
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    const letter = await parkLetter(harness, {
      id: 'default:snodra.events:0:16',
      key: 'k-1',
      eventId: 'e-16',
      version: 9,
    });
    plane.handle(request(deadLetterRetry(letter.id), { controlId: 'r' }), connection);
    const reply = await replyOf(connection, 'r');
    assert.equal(reply.result.retry.result, 'Skipped');
    assert.equal(reply.result.retry.detail, 'letter is version 9, the processor consumes version 1');
    assert.deepEqual(handled, [], 'no handler ran');
    assert.equal(await store.deadLetters.get(letter.id), undefined, 'the letter is deleted');
  } finally {
    plane.detach();
  }
});

controlTest('an INVALID letter answers NotRetriable and stays until discarded', async () => {
  const harness = planeHarness();
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    const letter = await parkLetter(harness, {
      id: 'default:snodra.events:0:18',
      key: 'k-1',
      type: '',
      eventId: '',
      reason: 'INVALID',
      attempts: 0,
    });
    plane.handle(request(deadLetterRetry(letter.id), { controlId: 'r' }), connection);
    const reply = await replyOf(connection, 'r');
    assert.equal(reply.result.retry.result, 'NotRetriable');
    assert.notEqual(await store.deadLetters.get(letter.id), undefined, 'the letter stays');
  } finally {
    plane.detach();
  }
});

controlTest('an unknown letter id answers NotFound; a discard answers ok or NOT_FOUND', async () => {
  const harness = planeHarness();
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    plane.handle(request(deadLetterRetry('default:snodra.events:0:99'), { controlId: 'r' }), connection);
    const missing = await replyOf(connection, 'r');
    assert.equal(missing.result.retry.result, 'NotFound');

    plane.handle(request(deadLetterRetry(''), { controlId: 'blank' }), connection);
    const blank = await replyOf(connection, 'blank');
    assert.equal(blank.result.$case, 'refused');
    assert.equal(blank.result.refused.code, ControlRefusal.CONTROL_REFUSAL_INVALID);

    const letter = await parkLetter(harness, { id: 'default:snodra.events:0:20', key: 'k-1', eventId: 'e-20' });
    plane.handle(request(deadLetterDiscard(letter.id), { controlId: 'd' }), connection);
    const discarded = await replyOf(connection, 'd');
    assert.equal(discarded.result.$case, 'ok');
    assert.equal(await store.deadLetters.get(letter.id), undefined);

    plane.handle(request(deadLetterDiscard(letter.id), { controlId: 'd2' }), connection);
    const gone = await replyOf(connection, 'd2');
    assert.equal(gone.result.$case, 'refused');
    assert.equal(gone.result.refused.code, ControlRefusal.CONTROL_REFUSAL_NOT_FOUND);
  } finally {
    plane.detach();
  }
});

controlTest('a retry-all retried one key, fails the other and blocks its later letters', async () => {
  const registry = new EventRegistry();
  const failKey = 'k-bad';
  registry.add(
    OrderPlaced,
    (payload) => {
      if (payload.orderId === failKey) {
        throw new Error('nope');
      }
    },
    { processingGroup: 'default' },
  );
  const harness = planeHarness({ registry });
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    // One key whose first letter retries well and one that fails, with a letter behind it.
    await parkLetter(harness, { id: 'default:snodra.events:0:30', key: 'k-ok', eventId: 'e-30', at: 1_000 });
    await parkLetter(harness, { id: 'default:snodra.events:0:31', key: 'k-bad', eventId: 'e-31', at: 2_000 });
    await parkLetter(harness, { id: 'default:snodra.events:0:32', key: 'k-bad', eventId: 'e-32', at: 3_000 });
    // An INVALID letter: skipped, never retried.
    await parkLetter(harness, {
      id: 'default:snodra.events:0:33',
      key: 'k-invalid',
      type: '',
      eventId: '',
      reason: 'INVALID',
      attempts: 0,
      at: 4_000,
    });

    plane.handle(request(deadLetterRetryAll(), { controlId: 'a' }), connection);
    const reply = await replyOf(connection, 'a');
    assert.equal(reply.result.$case, 'retryAll');
    assert.equal(reply.result.retryAll.retried, 1n);
    assert.equal(reply.result.retryAll.failed, 1n);
    assert.equal(reply.result.retryAll.blocked, 1n);
    assert.equal(reply.result.retryAll.skipped, 1n);

    assert.equal(await store.deadLetters.get('default:snodra.events:0:30'), undefined, 'the good key is drained');
    assert.notEqual(await store.deadLetters.get('default:snodra.events:0:31'), undefined, 'the failure stays');
    assert.notEqual(await store.deadLetters.get('default:snodra.events:0:32'), undefined, 'its later letter stays');
    assert.notEqual(await store.deadLetters.get('default:snodra.events:0:33'), undefined, 'the INVALID one stays');
  } finally {
    plane.detach();
  }
});

controlTest('a retry-all skips the letters of another schema version', async () => {
  const registry = new EventRegistry();
  registry.add(OrderPlaced, () => {}, { processingGroup: 'default' });
  const harness = planeHarness({ registry });
  const { plane, store } = harness;
  await harness.start();
  const connection = sink();
  try {
    const letter = await parkLetter(harness, {
      id: 'default:snodra.events:0:36',
      key: 'k-1',
      eventId: 'e-36',
      version: 7,
    });
    plane.handle(request(deadLetterRetryAll(), { controlId: 'a' }), connection);
    const reply = await replyOf(connection, 'a');
    assert.equal(reply.result.retryAll.retried, 0n);
    assert.equal(reply.result.retryAll.skipped, 1n);
    assert.equal(await store.deadLetters.get(letter.id), undefined, 'deleted unhandled');
  } finally {
    plane.detach();
  }
});

controlTest('a dead-letter request outside mode collection is refused INVALID naming the mode', async () => {
  const harness = planeHarness({ deadLetterMode: 'event-store' });
  const { plane } = harness;
  await harness.start();
  const connection = sink();
  try {
    plane.handle(request(deadLetterList(), { controlId: 'l' }), connection);
    const list = await replyOf(connection, 'l');
    assert.equal(list.result.$case, 'refused');
    assert.equal(list.result.refused.code, ControlRefusal.CONTROL_REFUSAL_INVALID);
    assert.equal(
      list.result.refused.message,
      'the dead-letter mode is event-store: there is nothing to list, retry or discard',
    );

    plane.handle(request(deadLetterRetry('default:snodra.events:0:1'), { controlId: 'r' }), connection);
    const retry = await replyOf(connection, 'r');
    assert.equal(retry.result.refused.code, ControlRefusal.CONTROL_REFUSAL_INVALID);
    assert.match(retry.result.refused.message, /the dead-letter mode is event-store/);

    plane.handle(request(deadLetterRetryAll(), { controlId: 'a' }), connection);
    const all = await replyOf(connection, 'a');
    assert.equal(all.result.refused.code, ControlRefusal.CONTROL_REFUSAL_INVALID);

    plane.handle(request(deadLetterDiscard('default:snodra.events:0:1'), { controlId: 'd' }), connection);
    const discard = await replyOf(connection, 'd');
    assert.equal(discard.result.refused.code, ControlRefusal.CONTROL_REFUSAL_INVALID);
  } finally {
    plane.detach();
  }
});

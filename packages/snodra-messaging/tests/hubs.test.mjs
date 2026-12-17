import assert from 'node:assert/strict';
import { X509Certificate } from 'node:crypto';
import { copyFileSync, mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { credentials as grpcCredentials } from '@grpc/grpc-js';
import {
  ErrorCode,
  ProcessorState,
  Register,
  Reply,
  Request,
  RequestKind,
  ServerMessage,
  Error as WireError,
} from '../dist/hubpb/hub.js';
import {
  App,
  MemoryEventStore,
  MemoryStore,
  message,
  NeverSentError,
  NoHandlerError,
  RegistrationClosedError,
  t,
} from '../dist/index.js';
import { MAX_UNWRITTEN_MOVES, shareOf } from '../dist/internal/pool.js';
import { rank, score } from '../dist/internal/rendezvous.js';
import { fakeClock } from './fake-clock.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const appTest = (name, fn) => test(name, { timeout: 5000 }, fn);

const PlaceOrder = message('orders.PlaceOrder', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});
const OrderReceipt = message('orders.OrderReceipt', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});

const encoder = new TextEncoder();

function placeOrder(orderId = 'o-1') {
  return PlaceOrder({ orderId, quantity: 1 });
}

function receipt(orderId = 'o-1') {
  return { orderId, total: 1 };
}

/** A scripted hub farm: a new scripted hub per dial of a target, all of a target's hubs kept. */
function farm({ hubId = (target) => target, overrides = () => ({}) } = {}) {
  const perTarget = new Map();
  const dialled = [];
  const dial = (target) => {
    const hub = scriptedHub({ hubId: hubId(target), ...overrides(target) });
    const list = perTarget.get(target) ?? [];
    list.push(hub);
    perTarget.set(target, list);
    dialled.push({ target, hub });
    return hub.client;
  };
  return {
    perTarget,
    dial,
    dialled,
    answered: new Set(),
    hubs: (target) => perTarget.get(target) ?? [],
    hub: (target) => perTarget.get(target)?.[0],
    all: () => [...perTarget.values()].flat(),
  };
}

function newApp(address, hubs, overrides = {}, options = {}) {
  return new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: address, ...overrides },
    { dial: hubs.dial, ...options },
  );
}

async function flush() {
  for (let i = 0; i < 4; i += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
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

async function stopApp(app, hubs, clock) {
  const stopping = app.shutdown();
  for (const hub of hubs.all()) {
    void hub.halfClosed.then(() => hub.end());
  }
  if (clock !== undefined) {
    clock.advance(10_000);
  }
  await flush();
  await stopping;
}

function requests(hub) {
  return hub.received.filter((entry) => entry.message?.$case === 'request').map((entry) => entry.message.request);
}

function permits(hub) {
  return hub.received.filter((entry) => entry.message?.$case === 'permits').map((entry) => entry.message.permits);
}

function statuses(hub) {
  return hub.received.filter((entry) => entry.message?.$case === 'status').map((entry) => entry.message.status);
}

function replyPayload(hub, id, payload) {
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'reply',
        reply: Reply.create({
          requestId: id,
          result: { $case: 'payload', payload: encoder.encode(JSON.stringify(payload)) },
        }),
      },
    }),
  );
}

function replyError(hub, id, code) {
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'error',
        error: WireError.create({ requestId: id, code, message: 'no handler' }),
      },
    }),
  );
}

/** One forwarded unary command, as a hub would route it to this instance. */
function incoming(type, payload, id) {
  return ServerMessage.create({
    message: {
      $case: 'request',
      request: {
        id,
        kind: RequestKind.COMMAND,
        type,
        payload: encoder.encode(JSON.stringify(payload)),
        headers: {},
      },
    },
  });
}

/** Answers the one request any hub of the farm holds unanswered, and resolves the call. */
async function ask(app, hubs, value, options = {}, payload = receipt()) {
  const call = app.commands.send(value, OrderReceipt, options);
  for (let attempt = 0; attempt < 20; attempt += 1) {
    await flush();
    for (const hub of hubs.all()) {
      for (const request of requests(hub)) {
        if (!hubs.answered.has(request.id)) {
          hubs.answered.add(request.id);
          replyPayload(hub, request.id, payload);
          return await call;
        }
      }
    }
  }
  throw new Error('no hub received the request');
}

// ---- rendezvous ------------------------------------------------------------------------------

test('the rendezvous score matches the shared test vectors', () => {
  assert.equal(score('', ''), 0xb9034ad37056f5fbn);
  assert.equal(score('hub-1', 'order-42'), 0x5c855509f5ad7c8dn);
  assert.equal(score('hub-2', 'order-42'), 0xd109ca177e04ae14n);
  assert.deepEqual(rank(['hub-1', 'hub-2'], 'order-42'), ['hub-2', 'hub-1']);
  assert.deepEqual(rank(['hub-2', 'hub-1'], 'order-42'), ['hub-2', 'hub-1']);
});

test('a hub share is ceil(max / n), at least one', () => {
  assert.equal(shareOf(5, 2), 3);
  assert.equal(shareOf(5, 1), 5);
  assert.equal(shareOf(4, 3), 2);
  assert.equal(shareOf(1, 2), 1);
});

// ---- routing ---------------------------------------------------------------------------------

appTest('unkeyed requests go round-robin over the acknowledged hubs', async () => {
  const hubs = farm();
  const app = newApp('hub-a:7000,hub-b:7000', hubs, { maxConcurrentHandlers: 4 });
  await app.start();
  await flush();

  const seen = [];
  for (let i = 0; i < 4; i += 1) {
    const call = app.commands.send(placeOrder(`o-${i}`), OrderReceipt);
    await flush();
    for (const list of hubs.perTarget.values()) {
      const request = requests(list[0]).find((entry) => !seen.includes(entry.id));
      if (request !== undefined) {
        seen.push(request.id);
        replyPayload(list[0], request.id, receipt(`o-${i}`));
        break;
      }
    }
    await call;
  }
  assert.equal(requests(hubs.hub('hub-a:7000')).length, 2);
  assert.equal(requests(hubs.hub('hub-b:7000')).length, 2);
  await stopApp(app, hubs);
});

appTest('a keyed request goes to the rendezvous winner on every call', async () => {
  // The published vectors: hub-2 wins 'order-42' over hub-1, so hub-b must take every call.
  const hubs = farm({ hubId: (target) => (target === 'hub-a:7000' ? 'hub-1' : 'hub-2') });
  const app = newApp('hub-a:7000,hub-b:7000', hubs);
  await app.start();
  await flush();

  for (let i = 0; i < 3; i += 1) {
    await ask(app, hubs, placeOrder(), { routingKey: 'order-42' });
  }
  assert.equal(requests(hubs.hub('hub-b:7000')).length, 3);
  assert.equal(requests(hubs.hub('hub-a:7000')).length, 0);
  await stopApp(app, hubs);
});

appTest('a request the hub routes before its ack is served before the ack', async () => {
  const made = new Map();
  const dial = (target) => {
    const hub = scriptedHub({ hubId: target });
    hub.holdRegisters();
    made.set(target, hub);
    return hub.client;
  };
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'hub-a:7000,hub-b:7000' },
    { dial },
  );
  let served = 0;
  app.commandHandler(PlaceOrder, OrderReceipt, () => {
    served += 1;
    return receipt();
  });
  await app.start();
  await flush();

  const a = made.get('hub-a:7000');
  const b = made.get('hub-b:7000');
  a.send(
    ServerMessage.create({
      message: {
        $case: 'request',
        request: {
          id: 'early-1',
          kind: RequestKind.COMMAND,
          type: 'orders.PlaceOrder',
          payload: encoder.encode(JSON.stringify({ orderId: 'o-1', quantity: 1 })),
          headers: {},
        },
      },
    }),
  );
  await flush();
  // L1-EARLY-REQUESTS: served on the stream it arrived on, before any ack.
  assert.equal(served, 1);
  const reply = a.received.find((entry) => entry.message?.$case === 'reply');
  assert.equal(reply?.message.reply.requestId, 'early-1');
  a.releaseRegisters();
  b.releaseRegisters();
  await flush();
  assert.equal(served, 1);
  const stopping = app.shutdown();
  for (const hub of made.values()) {
    void hub.halfClosed.then(() => hub.end());
  }
  await flush();
  await stopping;
});

appTest('a target that answers a hub id another target keeps is closed and parked', async () => {
  const hubs = farm({ hubId: () => 'hub-x' });
  const app = newApp('hub-a:7000,hub-b:7000', hubs);
  await app.start();
  await flush();

  // The first target to acknowledge owns the id; the second stream was closed.
  assert.equal(hubs.hub('hub-a:7000').registers.length, 1);
  assert.equal(hubs.hub('hub-b:7000').registers.length, 1);
  assert.equal(hubs.hub('hub-b:7000').client.destroyed, true);
  const owner = hubs.hub('hub-a:7000');
  const report = statuses(owner).at(-1);
  assert.deepEqual(report.connectedHubIds, ['hub-x']);

  await ask(app, hubs, placeOrder());
  assert.equal(requests(owner).length, 1);
  assert.equal(requests(hubs.hub('hub-b:7000')).length, 0);
  await stopApp(app, hubs);
});

appTest('a single hub address keeps the single-hub routing and permits', async () => {
  const hubs = farm();
  const app = newApp('hub-a:7000', hubs, { maxConcurrentHandlers: 5 });
  await app.start();
  await flush();

  assert.equal(hubs.hub('hub-a:7000').registers[0].initialPermits, 5);
  await ask(app, hubs, placeOrder(), { routingKey: 'order-42' });
  await ask(app, hubs, placeOrder('o-2'));
  assert.equal(requests(hubs.hub('hub-a:7000')).length, 2);
  assert.deepEqual(permits(hubs.hub('hub-a:7000')), []);
  await stopApp(app, hubs);
});

appTest('every hub receives the identical Register apart from the initial permits', async () => {
  const hubs = farm();
  const app = newApp('hub-a:7000,hub-b:7000', hubs, { maxConcurrentHandlers: 5 });
  app.commandHandler(PlaceOrder, OrderReceipt, () => receipt());
  await app.start();
  await flush();

  const a = hubs.hub('hub-a:7000').registers[0];
  const b = hubs.hub('hub-b:7000').registers[0];
  assert.equal(a.initialPermits, 3);
  assert.equal(b.initialPermits, 3);
  // A one-hub app of the same service offers the whole capacity; its Register is the same bytes
  // once the permits are normalised, so `initial_permits` is the only field that differs.
  const single = farm();
  const one = newApp('hub-a:7000', single, { maxConcurrentHandlers: 5 });
  one.commandHandler(PlaceOrder, OrderReceipt, () => receipt());
  await one.start();
  await flush();
  const whole = single.hub('hub-a:7000').registers[0];
  assert.equal(whole.initialPermits, 5);
  const bytes = (register) => Buffer.from(Register.encode({ ...register, initialPermits: 0 }).finish());
  assert.deepEqual(bytes(a), bytes(b));
  assert.deepEqual(bytes(a), bytes(whole));
  await stopApp(app, hubs);
  await stopApp(one, single);
});

// ---- permits and status ----------------------------------------------------------------------

appTest('permits are split over the hubs and topped up when one leaves', async () => {
  const clock = fakeClock(0);
  const hubs = farm();
  const app = newApp('hub-a:7000,hub-b:7000', hubs, { maxConcurrentHandlers: 5 }, { clock, random: () => 0.5 });
  await app.start();
  await flush();

  assert.equal(hubs.hub('hub-a:7000').registers[0].initialPermits, 3);
  assert.equal(hubs.hub('hub-b:7000').registers[0].initialPermits, 3);

  // hub-b gone: hub-a takes its share with one Permits{count, grant}.
  hubs.hub('hub-b:7000').end();
  await flush();
  assert.deepEqual(permits(hubs.hub('hub-a:7000')), [{ count: 2, grant: 5 }]);

  // hub-b back: its new stream offers ceil(5 / 2); nothing is revoked from hub-a.
  clock.advance(2000);
  await flush();
  const back = hubs.hubs('hub-b:7000')[1];
  assert.ok(back !== undefined);
  assert.equal(back.registers[0].initialPermits, 3);

  // hub-b gone again: hub-a offered 5 already, so it gets nothing more.
  back.end();
  await flush();
  assert.deepEqual(permits(hubs.hub('hub-a:7000')), [{ count: 2, grant: 5 }]);
  await stopApp(app, hubs, clock);
});

appTest('the local handler bound stays the maximum although the per-hub shares add up to more', async () => {
  // max 3 over two hubs: each stream offers 2, so the hub could forward 4 at once; the local slots
  // still hold at most 3 handlers (`Slots(maxConcurrentHandlers)`, unchanged by the split).
  const clock = fakeClock(0);
  const hubs = farm();
  const app = newApp('hub-a:7000,hub-b:7000', hubs, { maxConcurrentHandlers: 3 }, { clock, random: () => 0.5 });
  let started = 0;
  let running = 0;
  let peak = 0;
  const gates = [];
  app.commandHandler(PlaceOrder, OrderReceipt, async () => {
    started += 1;
    running += 1;
    peak = Math.max(peak, running);
    await new Promise((resolve) => gates.push(resolve));
    running -= 1;
    return receipt();
  });
  await app.start();
  await flush();
  assert.equal(hubs.hub('hub-a:7000').registers[0].initialPermits, 2);
  assert.equal(hubs.hub('hub-b:7000').registers[0].initialPermits, 2);

  const a = hubs.hub('hub-a:7000');
  const b = hubs.hub('hub-b:7000');
  a.send(incoming('orders.PlaceOrder', { orderId: 'o-1', quantity: 1 }, 'r-1'));
  a.send(incoming('orders.PlaceOrder', { orderId: 'o-2', quantity: 1 }, 'r-2'));
  b.send(incoming('orders.PlaceOrder', { orderId: 'o-3', quantity: 1 }, 'r-3'));
  b.send(incoming('orders.PlaceOrder', { orderId: 'o-4', quantity: 1 }, 'r-4'));
  await flush();
  assert.equal(started, 3);
  assert.equal(peak, 3);

  // One finished handler frees its slot for the fourth request, and the peak stays the bound.
  gates.shift()();
  await flush();
  assert.equal(started, 4);
  assert.equal(peak, 3);
  for (const release of gates.splice(0)) {
    release();
  }
  await flush();
  await stopApp(app, hubs, clock);
});

appTest('every live stream gets an InstanceStatus every status interval', async () => {
  const clock = fakeClock(0);
  const hubs = farm();
  const app = newApp(
    'hub-a:7000,hub-b:7000',
    hubs,
    { maxConcurrentHandlers: 5, statusInterval: 200 },
    { clock, random: () => 0.5 },
  );
  let release;
  const gate = new Promise((resolve) => {
    release = resolve;
  });
  app.commandHandler(PlaceOrder, OrderReceipt, async () => {
    await gate;
    return receipt();
  });
  await app.start();
  await flush();

  const a = hubs.hub('hub-a:7000');
  const b = hubs.hub('hub-b:7000');
  // One report at each change of the live set (its connect, then the other's).
  const atStart = statuses(a).length;
  assert.ok(atStart >= 1);
  assert.deepEqual(statuses(a).at(-1).connectedHubIds, ['hub-a:7000', 'hub-b:7000']);
  assert.equal(statuses(a).at(-1).handlersInFlight, 0);
  assert.deepEqual(statuses(a).at(-1).processors, []);
  assert.ok(statuses(b).length >= 1);

  clock.advance(200);
  await flush();
  assert.equal(statuses(a).length, atStart + 1);
  clock.advance(200);
  await flush();
  assert.equal(statuses(a).length, atStart + 2);

  // A handler in flight counts over all hubs.
  a.send(
    ServerMessage.create({
      message: {
        $case: 'request',
        request: {
          id: 'r-1',
          kind: RequestKind.COMMAND,
          type: 'orders.PlaceOrder',
          payload: encoder.encode(JSON.stringify({ orderId: 'o-1', quantity: 1 })),
          headers: {},
        },
      },
    }),
  );
  await flush();
  clock.advance(200);
  await flush();
  assert.equal(statuses(a).at(-1).handlersInFlight, 1);
  release();
  await flush();
  await stopApp(app, hubs, clock);
});

/** An event store without `lag`: its subscriptions report no lag, so the status reports -1. */
function withoutLag(inner) {
  return {
    name: inner.name,
    capabilities: new Set([...inner.capabilities].filter((capability) => capability !== 'lag')),
    supports: (capability) => capability !== 'lag' && inner.supports(capability),
    publish: (event) => inner.publish(event),
    admin: (spec) => inner.admin(spec),
    compare: (a, b) => inner.compare(a, b),
    async subscribe(spec) {
      const subscription = await inner.subscribe(spec);
      return {
        next: () => subscription.next(),
        ack: (segment, position) => subscription.ack(segment, position),
        redeliver: (segment, position) => subscription.redeliver(segment, position),
        pause: () => subscription.pause(),
        resume: () => subscription.resume(),
        segments: () => subscription.segments().map(({ lag: _lag, ...rest }) => rest),
        takeError: () => subscription.takeError(),
        close: () => subscription.close(),
      };
    },
  };
}

appTest('every status tick carries one ProcessorStatus per started processor, the whole list each time', async () => {
  const clock = fakeClock(0);
  const hubs = farm();
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = withoutLag(new MemoryEventStore({ segments: 2 }));
  const app = newApp(
    'hub-a:7000',
    hubs,
    { maxConcurrentHandlers: 5, statusInterval: 200, outboxEnabled: false },
    { clock, store, eventStore, random: () => 0.5 },
  );
  app.eventHandler(PlaceOrder, () => {});
  app.eventHandler(OrderReceipt, () => {}, { processingGroup: 'billing' });
  await app.start();
  await flush();

  const hub = hubs.hub('hub-a:7000');
  await waitFor(
    () =>
      statuses(hub).some(
        (status) =>
          status.processors.length === 2 &&
          status.processors.every((processor) => processor.state === ProcessorState.PROCESSOR_RUNNING),
      ),
    'both processors to run',
  );
  const last = statuses(hub).at(-1);
  assert.equal(last.processors.length, 2, 'the whole list each report');
  const [first, second] = last.processors;
  assert.equal(first.name, 'default');
  assert.equal(second.name, 'billing');
  assert.equal(first.subscription, 'orders-service.default');
  assert.equal(first.source, 'snodra.events');
  assert.equal(first.eventStore, 'memory');
  assert.deepEqual(first.capabilities, ['browse', 'replay'], 'the store offers browse and replay but not lag');
  assert.equal(first.deadLetterMode, 'collection');
  assert.equal(first.state, ProcessorState.PROCESSOR_RUNNING);
  assert.equal(first.operationId, '');
  assert.equal(first.replaying, false);
  assert.deepEqual(first.eventTypes, ['orders.PlaceOrder']);
  assert.deepEqual(
    first.segments.map((segment) => segment.segment),
    ['0', '1'],
    "the hub's segment order",
  );
  assert.deepEqual(
    first.segments.map((segment) => Number(segment.lag)),
    [-1, -1],
    'an unknown lag reads -1',
  );
  assert.equal(Number(first.processedTotal), 0);
  assert.equal(Number(first.deadLetters), 0);

  const ticks = statuses(hub).length;
  clock.advance(200);
  await flush();
  assert.ok(statuses(hub).length > ticks);
  assert.deepEqual(
    statuses(hub)
      .at(-1)
      .processors.map((processor) => processor.name),
    ['default', 'billing'],
    'each tick repeats the whole list',
  );
  await stopApp(app, hubs, clock);
});

appTest('the status after a reset reports the rebuilt consumer, not the stopped one', async () => {
  const clock = fakeClock(0);
  const hubs = farm();
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new MemoryEventStore({ segments: 2 });
  const app = newApp(
    'hub-a:7000',
    hubs,
    { maxConcurrentHandlers: 5, statusInterval: 200, outboxEnabled: false },
    { clock, store, eventStore, random: () => 0.5 },
  );
  app.eventHandler(PlaceOrder, () => {});
  await app.start();
  await flush();
  const hub = hubs.hub('hub-a:7000');
  await waitFor(
    () => statuses(hub).at(-1)?.processors[0]?.state === ProcessorState.PROCESSOR_RUNNING,
    'the processor to run',
  );
  const plane = app.controlPlaneForTest();
  assert.ok(plane !== undefined);
  const sent = [];
  const connection = {
    send(message) {
      sent.push(message);
    },
  };
  const control = (action, controlId) => ({ controlId, processor: 'default', action });
  const replyOf = async (controlId) => {
    await waitFor(
      () => sent.some((frame) => frame.message?.controlReply?.controlId === controlId),
      `the reply to ${controlId}`,
    );
    return sent.find((frame) => frame.message?.controlReply?.controlId === controlId).message.controlReply;
  };
  try {
    plane.handle(
      control({ $case: 'resetPrepare', resetPrepare: { operationId: 'op-1', leaseMs: 30_000n } }, 'c-prepare'),
      connection,
    );
    assert.equal((await replyOf('c-prepare')).result.$case, 'ok');
    clock.advance(200);
    await flush();
    const stopped = statuses(hub).at(-1).processors[0];
    assert.equal(stopped.state, ProcessorState.PROCESSOR_STOPPED);
    assert.equal(stopped.operationId, 'op-1');
    assert.deepEqual(stopped.segments, [], 'the old consumer left its subscription');

    plane.handle(
      control(
        {
          $case: 'resetExecute',
          resetExecute: { operationId: 'op-1', target: { to: { $case: 'earliest', earliest: true } } },
        },
        'c-execute',
      ),
      connection,
    );
    assert.equal((await replyOf('c-execute')).result.$case, 'reset');
    plane.handle(control({ $case: 'resetFinish', resetFinish: { operationId: 'op-1' } }, 'c-finish'), connection);
    assert.equal((await replyOf('c-finish')).result.$case, 'ok');

    await waitFor(() => plane.statuses()[0]?.state === ProcessorState.PROCESSOR_RUNNING, 'the rebuilt consumer to run');
    clock.advance(200);
    await flush();
    // Wait for a tick taken after the finish, then read the report the hub got.
    await waitFor(
      () => statuses(hub).at(-1)?.processors[0]?.state === ProcessorState.PROCESSOR_RUNNING,
      'the status of the rebuilt consumer',
    );
    const rebuilt = statuses(hub).at(-1).processors[0];
    assert.equal(rebuilt.operationId, '');
    assert.deepEqual(
      rebuilt.segments.map((segment) => segment.segment),
      ['0', '1'],
      'the rebuilt consumer holds its subscription again',
    );
  } finally {
    await stopApp(app, hubs, clock);
  }
});

appTest('the status cuts a long subscription name at a UTF-8 boundary', async () => {
  const clock = fakeClock(0);
  const hubs = farm();
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new MemoryEventStore();
  const prefix = 'é'.repeat(200);
  const app = newApp(
    'hub-a:7000',
    hubs,
    { maxConcurrentHandlers: 5, statusInterval: 200, outboxEnabled: false, subscriptionPrefix: prefix },
    { clock, store, eventStore, random: () => 0.5 },
  );
  app.eventHandler(PlaceOrder, () => {});
  await app.start();
  await flush();
  const hub = hubs.hub('hub-a:7000');
  await waitFor(
    () => statuses(hub).at(-1)?.processors[0]?.state === ProcessorState.PROCESSOR_RUNNING,
    'the processor to run',
  );
  const subscription = statuses(hub).at(-1).processors[0].subscription;
  assert.equal(subscription, 'é'.repeat(128), '200 é and .default cut at 256 UTF-8 bytes');
  assert.equal(new TextEncoder().encode(subscription).length, 256);
  await stopApp(app, hubs, clock);
});

// ---- failover --------------------------------------------------------------------------------

appTest('a request lost before it was written moves with the same id and its full timeout', async () => {
  const hubs = farm();
  const app = newApp('hub-a:7000,hub-b:7000', hubs);
  await app.start();
  await flush();

  // The first hub's transport refuses every write from now on: the request never left the library.
  const held = [];
  hubs.hub('hub-a:7000').client.write = (message) => {
    held.push(message);
    throw new Error('the stream is gone');
  };
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 4321 });
  await flush();
  const moved = requests(hubs.hub('hub-b:7000'))[0];
  assert.equal(held.length, 1);
  assert.equal(held[0].message.request.id, moved.id);
  // The moved request is the same one: its full timeout rides every hop, never what is left of it.
  assert.equal(held[0].message.request.timeoutMs, 4321);
  assert.equal(moved.timeoutMs, 4321);
  assert.equal(requests(hubs.hub('hub-a:7000')).length, 0);
  replyPayload(hubs.hub('hub-b:7000'), moved.id, receipt());
  assert.deepEqual(await call, receipt());
  await stopApp(app, hubs);
});

appTest('a ninth unwritten loss fails the call as never sent', async () => {
  const targets = Array.from({ length: MAX_UNWRITTEN_MOVES + 1 }, (_, index) => `hub-${index}:7000`);
  const hubs = farm();
  const app = newApp(targets.join(','), hubs, { maxConcurrentHandlers: 32 });
  await app.start();
  await flush();
  assert.equal(hubs.dialled.length, MAX_UNWRITTEN_MOVES + 1);
  for (const hub of hubs.all()) {
    hub.client.write = () => {
      throw new Error('the stream is gone');
    };
  }
  await assert.rejects(
    app.commands.send(placeOrder(), OrderReceipt),
    (error) => error instanceof NeverSentError && /not written: 9 hub streams lost before it was/.test(error.message),
  );
  await stopApp(app, hubs);
});

appTest('a NO_HANDLER answer is tried on the other hubs with the same id', async () => {
  const hubs = farm();
  const app = newApp('hub-a:7000,hub-b:7000', hubs);
  await app.start();
  await flush();

  const order = rank(['hub-a:7000', 'hub-b:7000'], 'order-42');
  const first = hubs.hub(order[0]);
  const second = hubs.hub(order[1]);
  const call = app.commands.send(placeOrder(), OrderReceipt, { routingKey: 'order-42' });
  await flush();
  const declined = requests(first)[0];
  replyError(first, declined.id, ErrorCode.NO_HANDLER);
  await flush();
  const retried = requests(second)[0];
  assert.equal(retried.id, declined.id);
  replyPayload(second, retried.id, receipt());
  assert.deepEqual(await call, receipt());
  await stopApp(app, hubs);
});

appTest('a NO_HANDLER walk that reaches the deadline is never sent, not NO_HANDLER', async () => {
  const clock = fakeClock(0);
  const hubs = farm();
  const app = newApp('hub-a:7000,hub-b:7000', hubs, {}, { clock, random: () => 0.5 });
  await app.start();
  await flush();

  const order = rank(['hub-a:7000', 'hub-b:7000'], 'order-42');
  const first = hubs.hub(order[0]);
  const call = app.commands.send(placeOrder(), OrderReceipt, { routingKey: 'order-42', timeoutMs: 1 });
  const rejected = assert.rejects(
    call,
    (error) => error instanceof NeverSentError && /within its deadline/.test(error.message),
  );
  await flush();
  const request = requests(first)[0];
  clock.advance(10); // past the call's 1 ms deadline, before its 1 s hop guard
  replyError(first, request.id, ErrorCode.NO_HANDLER);
  await rejected;
  assert.equal(requests(hubs.hub(order[1])).length, 0);
  await stopApp(app, hubs, clock);
});

appTest('when every hub declines, the last NO_HANDLER is the answer', async () => {
  const hubs = farm();
  const app = newApp('hub-a:7000,hub-b:7000', hubs);
  await app.start();
  await flush();

  const call = app.commands.send(placeOrder(), OrderReceipt, { routingKey: 'order-42' });
  const rejected = assert.rejects(call, (error) => error instanceof NoHandlerError);
  const answered = new Set();
  for (let attempt = 0; attempt < 20; attempt += 1) {
    await flush();
    for (const [target, list] of hubs.perTarget) {
      for (const hub of list) {
        for (const request of requests(hub)) {
          const key = `${target}:${request.id}`;
          if (!answered.has(key)) {
            answered.add(key);
            replyError(hub, request.id, ErrorCode.NO_HANDLER);
          }
        }
      }
    }
  }
  await rejected;
  assert.equal(answered.size, 2);
  await stopApp(app, hubs);
});

appTest('a hub that becomes live after the call started is a candidate on the next hop', async () => {
  const hubs = farm();
  const dialled = [];
  const dial = (target) => {
    dialled.push(target);
    const client = hubs.dial(target);
    if (target === 'hub-b:7000') {
      hubs.hub(target).holdRegisters();
    }
    return client;
  };
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'hub-a:7000,hub-b:7000' },
    { dial },
  );
  await app.start();
  await flush();
  const first = hubs.hub('hub-a:7000');
  const late = hubs.hub('hub-b:7000');
  const call = app.commands.send(placeOrder(), OrderReceipt);
  await flush();
  const request = requests(first)[0];
  assert.ok(request !== undefined);
  assert.equal(requests(late).length, 0, 'the late hub had not acknowledged yet');

  // The second hub acknowledges while the call waits for its NO_HANDLER answer.
  late.releaseRegisters();
  await flush();
  replyError(first, request.id, ErrorCode.NO_HANDLER);
  await flush();
  const retried = requests(late)[0];
  assert.ok(retried !== undefined, 'the hub that came up during the call is tried');
  assert.equal(retried.id, request.id, 'the moved request keeps its id');
  replyPayload(late, retried.id, receipt());
  assert.deepEqual(await call, receipt());
  await stopApp(app, hubs);
});

appTest('when no untried live hub is left, a reconnected hub lets the call start over', async () => {
  const clock = fakeClock(0);
  const hubs = farm();
  const app = newApp('hub-a:7000', hubs, {}, { clock, random: () => 0.5 });
  await app.start();
  await flush();
  const first = hubs.hub('hub-a:7000');
  first.client.write = () => {
    throw new Error('the stream is gone');
  };
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000 });
  await flush();
  assert.equal(requests(first).length, 0, 'the first hop was never written');

  // The hub reconnects; the live hubs changed, so the call starts over with the new stream.
  first.end();
  await flush();
  clock.advance(500);
  await flush();
  const second = hubs.hubs('hub-a:7000')[1];
  assert.ok(second !== undefined, 'the app reconnected');
  const request = requests(second)[0];
  assert.ok(request !== undefined, 'the call started over on the reconnected hub');
  replyPayload(second, request.id, receipt());
  assert.deepEqual(await call, receipt());
  await stopApp(app, hubs, clock);
});

appTest('an unkeyed walk picks over the untried live hubs with the shared round-robin turn', async () => {
  const hubs = farm();
  const app = newApp('hub-a:7000,hub-b:7000,hub-c:7000', hubs, { maxConcurrentHandlers: 8 });
  await app.start();
  await flush();
  const call = app.commands.send(placeOrder(), OrderReceipt);
  const rejected = assert.rejects(call, (error) => error instanceof NoHandlerError);
  const seen = [];
  for (let attempt = 0; attempt < 30 && seen.length < 3; attempt += 1) {
    await flush();
    for (const target of ['hub-a:7000', 'hub-b:7000', 'hub-c:7000']) {
      const request = requests(hubs.hub(target))[0];
      if (request !== undefined && !seen.includes(target)) {
        seen.push(target);
        replyError(hubs.hub(target), request.id, ErrorCode.NO_HANDLER);
      }
    }
  }
  await rejected;
  // turn 0 picks hub-a; the shared turn is 1, over the untried [hub-b, hub-c] it picks
  // index 1 (hub-c); then over [hub-b] index 0.
  assert.deepEqual(seen, ['hub-a:7000', 'hub-c:7000', 'hub-b:7000']);
  const ids = seen.map((target) => requests(hubs.hub(target))[0].id);
  assert.deepEqual(new Set(ids).size, 1, 'every hop reuses the call id');
  await stopApp(app, hubs);
});

appTest("a written call stays on its hub and ignores another stream's answer", async () => {
  const hubs = farm();
  const app = newApp('hub-a:7000,hub-b:7000', hubs);
  await app.start();
  await flush();

  const call = app.commands.send(placeOrder(), OrderReceipt);
  let settled = false;
  void call.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  await flush();
  const request = requests(hubs.hub('hub-a:7000'))[0];
  // A reply, and a NO_HANDLER Error, for the same id from the other stream: both ignored, because
  // the call is bound to the hub it was written to (`protocol.md`, Several hubs, L1-HUB-FAILOVER).
  replyPayload(hubs.hub('hub-b:7000'), request.id, receipt('wrong'));
  replyError(hubs.hub('hub-b:7000'), request.id, ErrorCode.NO_HANDLER);
  await flush();
  assert.equal(settled, false);
  assert.equal(requests(hubs.hub('hub-b:7000')).length, 0);
  replyPayload(hubs.hub('hub-a:7000'), request.id, receipt());
  assert.deepEqual(await call, receipt());
  await stopApp(app, hubs);
});

// ---- certificates ----------------------------------------------------------------------------

appTest('a renewed client certificate is presented at the next connection', async () => {
  const fixtures = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));
  const directory = mkdtempSync(join(tmpdir(), 'snodra-rollover-'));
  const liveCert = join(directory, 'client.pem');
  const liveKey = join(directory, 'client.key');
  copyFileSync(join(fixtures, 'client-cert.pem'), liveCert);
  copyFileSync(join(fixtures, 'client-key.pem'), liveKey);

  // Every connection records the pair it presents; the channel itself stays plain text, because
  // no hub listens on this test's port.
  const presented = [];
  const seams = {
    createSsl: (_ca, key, cert) => {
      presented.push({ key: key?.toString() ?? '', cert: cert?.toString() ?? '' });
      return grpcCredentials.createInsecure();
    },
    createInsecure: () => grpcCredentials.createInsecure(),
  };
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: '127.0.0.1:1',
      tls: true,
      clientCert: liveCert,
      clientKey: liveKey,
      reconnectBackoffMin: 1,
      reconnectBackoffMax: 1,
    },
    { tlsSeams: seams },
  );
  const firstPem = readFileSync(liveCert, 'utf8');
  const secondPem = readFileSync(join(fixtures, 'client-cert-2.pem'), 'utf8');
  const waitFor = async (predicate) => {
    for (let attempt = 0; attempt < 400; attempt += 1) {
      if (predicate()) {
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    throw new Error('the condition was not reached');
  };

  try {
    await app.start();
    await waitFor(() => presented.some((entry) => entry.cert === firstPem));
    assert.equal(app.authStatus().certificateRotations, 0);

    copyFileSync(join(fixtures, 'client-cert-2.pem'), liveCert);
    copyFileSync(join(fixtures, 'client-key-2.pem'), liveKey);
    await waitFor(() => presented.some((entry) => entry.cert === secondPem));
    assert.equal(app.authStatus().certificateRotations, 1);
    assert.equal(
      app.authStatus().certificateFingerprint,
      new X509Certificate(secondPem).fingerprint256.replaceAll(':', '').toLowerCase().slice(0, 8),
    );
  } finally {
    await app.shutdown();
  }
});

// ---- DNS -------------------------------------------------------------------------------------

appTest('a dns target is resolved again, connecting new addresses and draining vanished ones', async () => {
  const clock = fakeClock(0);
  const answers = [['10.0.0.1:7000'], ['10.0.0.1:7000', '10.0.0.2:7000'], ['10.0.0.1:7000']];
  let resolution = 0;
  const hubs = farm({
    hubId: (target) => `hub-${target}`,
    // The 30 s re-resolutions run on the fake clock: a real heartbeat cadence would make the
    // scripted hub look silent while time jumps.
    overrides: () => ({ heartbeatIntervalMs: 600_000, heartbeatTimeoutMs: 1_800_000 }),
  });
  const app = newApp(
    'dns:///hubs.test:7000',
    hubs,
    {},
    {
      clock,
      random: () => 0.5,
      resolve: async () => answers[Math.min(resolution++, answers.length - 1)],
    },
  );
  await app.start();
  await flush();
  assert.deepEqual(
    hubs.dialled.map((entry) => entry.target),
    ['10.0.0.1:7000'],
  );

  clock.advance(30_000);
  await flush();
  assert.deepEqual(
    hubs.dialled.map((entry) => entry.target),
    ['10.0.0.1:7000', '10.0.0.2:7000'],
  );

  // The second address leaves the answer: it gets the empty Register and is closed.
  clock.advance(30_000);
  await flush();
  const vanished = hubs.hub('10.0.0.2:7000');
  void vanished.halfClosed.then(() => vanished.end());
  for (let attempt = 0; attempt < 20 && !vanished.client.destroyed; attempt += 1) {
    await flush();
  }
  assert.equal(vanished.registers.length, 2);
  assert.deepEqual(vanished.registers[1].commandTypes, []);
  assert.equal(vanished.client.destroyed, true);
  await stopApp(app, hubs, clock);
});

appTest('a vanished address stays open while a call is in flight and closes once it answers', async () => {
  const clock = fakeClock(0);
  const answers = [['10.0.0.1:7000'], ['10.0.0.2:7000']];
  let resolution = 0;
  const hubs = farm({
    hubId: (target) => `hub-${target}`,
    overrides: () => ({ heartbeatIntervalMs: 600_000, heartbeatTimeoutMs: 1_800_000 }),
  });
  const app = newApp(
    'dns:///hubs.test:7000',
    hubs,
    {},
    {
      clock,
      random: () => 0.5,
      resolve: async () => answers[Math.min(resolution++, answers.length - 1)],
    },
  );
  await app.start();
  await flush();
  const vanished = hubs.hub('10.0.0.1:7000');
  let halfClosed = false;
  void vanished.halfClosed.then(() => {
    halfClosed = true;
  });
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 60_000 });
  await flush();
  const request = requests(vanished)[0];
  assert.ok(request !== undefined, 'the call is pending on the vanished address');

  clock.advance(30_000);
  await flush();
  assert.equal(vanished.registers.length, 2, 'the drained address gets the empty Register at once');
  assert.deepEqual(vanished.registers[1].commandTypes, []);
  assert.equal(halfClosed, false, 'the stream stays open while the call is in flight');
  let settled = false;
  void call.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  await flush();
  assert.equal(settled, false, 'the call is still waiting for its answer');

  replyPayload(vanished, request.id, receipt());
  assert.deepEqual(await call, receipt());
  await waitFor(() => halfClosed, 'the drained stream to half-close once the call answered');
  vanished.end();
  await flush();
  await stopApp(app, hubs, clock);
});

appTest('a vanished address never holds its stream past one DNS refresh interval', async () => {
  const clock = fakeClock(0);
  const answers = [['10.0.0.1:7000'], ['10.0.0.2:7000']];
  let resolution = 0;
  const hubs = farm({
    hubId: (target) => `hub-${target}`,
    overrides: () => ({ heartbeatIntervalMs: 600_000, heartbeatTimeoutMs: 1_800_000 }),
  });
  const app = newApp(
    'dns:///hubs.test:7000',
    hubs,
    {},
    {
      clock,
      random: () => 0.5,
      resolve: async () => answers[Math.min(resolution++, answers.length - 1)],
    },
  );
  await app.start();
  await flush();
  const vanished = hubs.hub('10.0.0.1:7000');
  let halfClosed = false;
  void vanished.halfClosed.then(() => {
    halfClosed = true;
  });
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 120_000 });
  const failed = assert.rejects(call, (error) => error instanceof Error && /stream ended/.test(error.message));
  await flush();
  const request = requests(vanished)[0];
  assert.ok(request !== undefined);
  void vanished.halfClosed.then(() => vanished.end());

  clock.advance(30_000); // the DNS answer leaves; the drain begins
  await flush();
  assert.equal(halfClosed, false);
  clock.advance(29_999);
  await flush();
  assert.equal(halfClosed, false, 'the drained stream is held within its 30 s bound');
  clock.advance(1);
  await waitFor(() => halfClosed, 'the drained stream to half-close at the 30 s bound');
  await failed;
  await stopApp(app, hubs, clock);
});

appTest('a vanished address waits for a served handler to reply before closing', async () => {
  const clock = fakeClock(0);
  const answers = [['10.0.0.1:7000'], ['10.0.0.2:7000']];
  let resolution = 0;
  const hubs = farm({
    hubId: (target) => `hub-${target}`,
    overrides: () => ({ heartbeatIntervalMs: 600_000, heartbeatTimeoutMs: 1_800_000 }),
  });
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'dns:///hubs.test:7000',
      outboxEnabled: false,
    },
    {
      dial: hubs.dial,
      clock,
      random: () => 0.5,
      resolve: async () => answers[Math.min(resolution++, answers.length - 1)],
    },
  );
  app.commandHandler(PlaceOrder, OrderReceipt, async () => {
    entered.resolve();
    await release.promise;
    return receipt();
  });
  await app.start();
  await flush();
  const vanished = hubs.hub('10.0.0.1:7000');
  let halfClosed = false;
  void vanished.halfClosed.then(() => {
    halfClosed = true;
  });
  vanished.send(
    ServerMessage.create({
      message: {
        $case: 'request',
        request: Request.create({
          id: 'r-1',
          kind: RequestKind.COMMAND,
          type: PlaceOrder.type,
          payload: encoder.encode(JSON.stringify(placeOrder())),
          headers: {},
        }),
      },
    }),
  );
  await entered.promise;
  clock.advance(30_000);
  await flush();
  assert.equal(halfClosed, false, 'the stream waits for the running handler');
  release.resolve();
  await waitFor(
    () => vanished.received.some((entry) => entry.message?.$case === 'reply'),
    'the handler reply to be written',
  );
  await waitFor(() => halfClosed, 'the drained stream to half-close once the handler answered');
  vanished.end();
  await flush();
  await stopApp(app, hubs, clock);
});

appTest('a parked address is connected again when the owner leaves the DNS answer', async () => {
  const clock = fakeClock(0);
  const answers = [['10.0.0.1:7000', '10.0.0.2:7000'], ['10.0.0.2:7000']];
  let resolution = 0;
  const hubs = farm({
    hubId: () => 'hub-x',
    overrides: () => ({ heartbeatIntervalMs: 600_000, heartbeatTimeoutMs: 1_800_000 }),
  });
  const app = newApp(
    'dns:///hubs.test:7000',
    hubs,
    {},
    {
      clock,
      random: () => 0.5,
      resolve: async () => answers[Math.min(resolution++, answers.length - 1)],
    },
  );
  await app.start();
  await flush();

  // Both addresses reach one hub; the second was closed and parked (L1-HUBS).
  const owner = hubs.hub('10.0.0.1:7000');
  const parked = hubs.hub('10.0.0.2:7000');
  assert.deepEqual(
    hubs.dialled.map((entry) => entry.target),
    ['10.0.0.1:7000', '10.0.0.2:7000'],
  );
  assert.equal(parked.client.destroyed, true);
  assert.deepEqual(statuses(owner).at(-1).connectedHubIds, ['hub-x']);

  // The owner's address leaves the answer. It drains, and the parked address is connected again at
  // once, so the instance keeps a stream to that hub (`protocol.md`, Several hubs, L1-HUBS).
  void owner.halfClosed.then(() => owner.end());
  clock.advance(30_000);
  for (let attempt = 0; attempt < 40 && hubs.hubs('10.0.0.2:7000').length < 2; attempt += 1) {
    await flush();
  }
  const revived = hubs.hubs('10.0.0.2:7000')[1];
  assert.ok(revived !== undefined);
  assert.equal(revived.registers.length, 1);
  assert.equal(revived.client.destroyed, false);
  for (let attempt = 0; attempt < 20 && statuses(revived).length === 0; attempt += 1) {
    await flush();
  }
  assert.deepEqual(statuses(revived).at(-1).connectedHubIds, ['hub-x']);
  await stopApp(app, hubs, clock);
});

appTest('a parked address is connected again when its owner re-acks another hub id', async () => {
  // The owner of hub-x reconnects and answers hub-y, which another target already keeps: it becomes
  // a parked duplicate itself, and the address parked behind hub-x is connected again
  // (`protocol.md`, Several hubs: "also when that makes the owner a parked duplicate itself").
  const clock = fakeClock(0);
  const ids = {
    'hub-a:7000': ['hub-x', 'hub-y'],
    'hub-b:7000': ['hub-x'],
    'hub-c:7000': ['hub-y'],
  };
  const dials = new Map();
  const hubs = farm({
    hubId: (target) => {
      const count = dials.get(target) ?? 0;
      dials.set(target, count + 1);
      const list = ids[target];
      return list[Math.min(count, list.length - 1)];
    },
    overrides: () => ({ heartbeatIntervalMs: 600_000, heartbeatTimeoutMs: 1_800_000 }),
  });
  const app = newApp(
    'hub-a:7000,hub-b:7000,hub-c:7000',
    hubs,
    { maxConcurrentHandlers: 3 },
    { clock, random: () => 0.5 },
  );
  await app.start();
  await flush();

  const owner = hubs.hub('hub-a:7000');
  assert.equal(owner.registers[0].initialPermits, 1);
  assert.equal(hubs.hub('hub-b:7000').client.destroyed, true); // parked behind hub-x
  assert.deepEqual([...statuses(owner).at(-1).connectedHubIds].sort(), ['hub-x', 'hub-y']);

  // The owner drops and re-acks hub-y: it is closed as a duplicate, hub-x is free, hub-b connects.
  owner.end();
  await flush(); // let the end reach the reconnect loop, which then schedules its backoff
  clock.advance(2000);
  for (let attempt = 0; attempt < 40 && hubs.hubs('hub-b:7000').length < 2; attempt += 1) {
    await flush();
  }
  const duplicate = hubs.hubs('hub-a:7000')[1];
  const revived = hubs.hubs('hub-b:7000')[1];
  assert.ok(duplicate !== undefined);
  assert.equal(duplicate.client.destroyed, true);
  assert.ok(revived !== undefined);
  assert.equal(revived.registers.length, 1);
  assert.equal(revived.client.destroyed, false);
  for (let attempt = 0; attempt < 20 && statuses(revived).length === 0; attempt += 1) {
    await flush();
  }
  assert.deepEqual([...statuses(revived).at(-1).connectedHubIds].sort(), ['hub-x', 'hub-y']);
  await stopApp(app, hubs, clock);
});

appTest('ready() reports a stop before any ack as not ready at its timeout', async () => {
  const clock = fakeClock(0);
  const made = [];
  const dial = () => {
    const hub = scriptedHub();
    hub.holdRegisters();
    made.push(hub);
    return hub.client;
  };
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000' },
    { dial, clock },
  );
  await app.start();
  await flush();
  const waited = app.ready(5000);
  await flush();
  const stopping = app.shutdown();
  for (const hub of made) {
    void hub.halfClosed.then(() => hub.end());
  }
  clock.advance(10_000);
  assert.equal(await waited, false);
  await flush();
  await stopping;
});

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { MemoryEventStore, MemoryStore, NoTelemetry, settingsFromEnv } from 'snodra-messaging';
import { ControlRequest, RequestKind, ServerMessage } from '../../../packages/snodra-messaging/dist/hubpb/hub.js';
import { fakeClock } from '../../../packages/snodra-messaging/tests/fake-clock.mjs';
import { scriptedHub } from '../../../packages/snodra-messaging/tests/scripted-hub.mjs';
import {
  build,
  GetOrder,
  NOTIFICATIONS,
  Order,
  OrderAccepted,
  OrderPlaced,
  PlaceOrder,
  PROCESSOR,
  SERVICE,
} from '../dist/service.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const serviceTest = (name, fn) => test(name, { timeout: 15_000 }, fn);

async function waitFor(done, what, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (!done()) {
    if (Date.now() > deadline) {
      assert.fail(`timed out waiting for ${what}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

/** The settings of a hubless test, read from the same `SNODRA_*` variables a deployment sets. */
function hublessSettings() {
  return settingsFromEnv({
    SNODRA_SERVICE_NAME: SERVICE,
    SNODRA_SERVER_ENABLED: 'false',
    SNODRA_OUTBOX_POLL_INTERVAL_MS: '10',
  });
}

/** A telemetry that records the consumed outcomes, so the marker's effect is stated directly. */
class Consumed extends NoTelemetry {
  constructor() {
    super();
    this.events = [];
  }

  eventConsumed(processor, type, outcome) {
    this.events.push({ processor, type, outcome });
  }
}

/** The subscription with every method delegated and `ack` recorded; a Proxy so nothing drifts. */
function observing(subscription, state) {
  return new Proxy(subscription, {
    get(target, property) {
      if (property === 'ack') {
        return async (segment, position) => {
          state.acks.push({ segment, position });
          return target.ack(segment, position);
        };
      }
      const value = Reflect.get(target, property, target);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

/** An event store that publishes the first event twice: the same record, with a tampered payload. */
function redelivering(inner, state) {
  return {
    name: inner.name,
    capabilities: inner.capabilities,
    supports: (capability) => inner.supports(capability),
    async publish(event) {
      state.publishes.push(event.type);
      await inner.publish(event);
      if (state.publishes.length === 1) {
        state.duplicated = true;
        const tampered = encoder.encode(JSON.stringify({ orderId: 'o-1', total: 999 }));
        await inner.publish({ ...event, payload: tampered });
      }
    },
    async subscribe(spec) {
      state.subscriptions.push(spec.name);
      return observing(await inner.subscribe(spec), state);
    },
    admin: (spec) => inner.admin(spec),
    compare: (a, b) => inner.compare(a, b),
  };
}

/** A request as the hub forwards it to one instance. */
function incoming(kind, id, type, payload) {
  return ServerMessage.create({
    message: {
      $case: 'request',
      request: { id, kind, type, payload: encoder.encode(JSON.stringify(payload)), headers: {} },
    },
  });
}

/** The decoded reply to `requestId`, failing with the service's error when it answered one. */
async function replyTo(hub, requestId) {
  let reply;
  await waitFor(() => {
    for (const entry of hub.received) {
      const message = entry.message;
      if (message?.$case === 'reply' && message.reply.requestId === requestId) {
        reply = message.reply;
        return true;
      }
    }
    return false;
  }, `the reply to ${requestId}`);
  if (reply.result?.$case === 'error') {
    assert.fail(`${requestId}: ${reply.result.error.code} ${reply.result.error.message}`);
  }
  if (reply.result?.$case !== 'payload') {
    assert.fail(`${requestId}: no payload`);
  }
  return JSON.parse(decoder.decode(reply.result.payload));
}

/** Stops an app over a scripted hub: the empty Register is followed by the half-close the hub ends. */
async function stopApp(app, hub) {
  const stopping = app.shutdown();
  void hub.halfClosed.then(() => hub.end());
  await stopping;
}

/** A fake hub connection for the App's control plane: it records the frames it answers with. */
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

/** Waits for the asynchronous `done`, failing after `timeoutMs`. */
async function waitUntil(done, what, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (!(await done())) {
    if (Date.now() > deadline) {
      assert.fail(`timed out waiting for ${what}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

serviceTest('the service starts hubless from the environment, publishes, projects and answers', async () => {
  const { app, projection } = build(hublessSettings());
  await app.start();
  try {
    assert.deepEqual(app.hubIds(), []);
    assert.deepEqual(await app.commands.send(PlaceOrder({ orderId: 'o-1', total: 42 }), OrderAccepted), {});
    await waitFor(() => projection.totals.get('o-1') === 42, 'the event handler to project the order');
    assert.deepEqual(await app.queries.send(GetOrder({ orderId: 'o-1' }), Order), { orderId: 'o-1', total: 42 });
    assert.deepEqual(await app.queries.send(GetOrder({ orderId: 'o-2' }), Order), { orderId: 'o-2', total: 0 });
  } finally {
    await app.shutdown();
  }
});

serviceTest('an event delivered twice is projected once, and reaches both processors', async () => {
  const state = { publishes: [], acks: [], subscriptions: [], duplicated: false };
  const telemetry = new Consumed();
  const eventStore = redelivering(new MemoryEventStore(), state);
  const settings = {
    serviceName: SERVICE,
    instanceId: 'instance-1',
    hubEnabled: false,
    outboxPollInterval: 10,
  };
  const { app, projection, notifications } = build(settings, undefined, { eventStore, telemetry });
  await app.start();
  try {
    await app.commands.send(PlaceOrder({ orderId: 'o-1', total: 42 }), OrderAccepted);
    await waitFor(() => state.acks.length === 4, 'both processors to acknowledge both deliveries');
    assert.equal(state.duplicated, true);
    // Two processors, each named with its own subscription; the relay published the event once, and
    // the store then handed both the same record again with a tampered payload.
    assert.deepEqual(state.subscriptions, [`${SERVICE}.${NOTIFICATIONS}`, `${SERVICE}.${PROCESSOR}`]);
    assert.deepEqual(state.publishes, [OrderPlaced.type]);
    const outcomes = telemetry.events.map(({ processor, outcome }) => `${processor}:${outcome}`).sort();
    assert.deepEqual(outcomes, [
      `${NOTIFICATIONS}:duplicate`,
      `${NOTIFICATIONS}:handled`,
      `${PROCESSOR}:duplicate`,
      `${PROCESSOR}:handled`,
    ]);
    // The second delivery carried total 999; the stage-1 marker skipped it in both processors.
    assert.equal(projection.totals.get('o-1'), 42);
    assert.deepEqual(notifications, ['o-1']);
  } finally {
    await app.shutdown();
  }
});

serviceTest('stop() leaves no timer behind', async () => {
  const clock = fakeClock(0);
  const { app } = build(hublessSettings(), undefined, { clock });
  await app.start();
  assert.ok(clock.pendingTimers() > 0, 'the running relay, processor and watch hold timers');
  await app.shutdown();
  assert.equal(clock.pendingTimers(), 0);
});

serviceTest('the scripted hub carries a command and its query', async () => {
  const hub = scriptedHub();
  const settings = {
    serviceName: SERVICE,
    instanceId: 'instance-1',
    hubAddress: 'static://hub:7000',
    outboxPollInterval: 10,
  };
  const { app, projection } = build(settings, undefined, { dial: () => hub.client });
  await app.start();
  try {
    await waitFor(() => hub.acks.length === 1, 'the RegisterAck');
    hub.send(incoming(RequestKind.COMMAND, 'r-1', PlaceOrder.type, { orderId: 'o-1', total: 42 }));
    assert.deepEqual(await replyTo(hub, 'r-1'), {});
    await waitFor(() => projection.totals.get('o-1') === 42, 'the event handler to project the order');
    hub.send(incoming(RequestKind.QUERY, 'r-2', GetOrder.type, { orderId: 'o-1' }));
    assert.deepEqual(await replyTo(hub, 'r-2'), { orderId: 'o-1', total: 42 });
  } finally {
    await stopApp(app, hub);
  }
});

serviceTest('the example serves without a hub until SIGTERM', async () => {
  const env = Object.fromEntries(Object.entries(process.env).filter(([name]) => !name.startsWith('SNODRA_')));
  env.SNODRA_SERVICE_NAME = SERVICE;
  env.SNODRA_SERVER_ENABLED = 'false';
  const child = spawn(process.execPath, ['dist/main.js'], {
    cwd: fileURLToPath(new URL('..', import.meta.url)),
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stdout = '';
  let stderr = '';
  child.stdout.setEncoding('utf8').on('data', (chunk) => {
    stdout += chunk;
  });
  child.stderr.setEncoding('utf8').on('data', (chunk) => {
    stderr += chunk;
  });
  try {
    await waitFor(() => stdout.includes('orders-service: serving'), `the startup line (stderr: ${stderr})`, 5000);
    child.kill('SIGTERM');
    const [code, signal] = await new Promise((resolve) =>
      child.once('exit', (code, signal) => resolve([code, signal])),
    );
    assert.equal(signal, null, stderr);
    assert.equal(code, 0, stderr);
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
    }
  }
});

// --- the operator demonstration: pause, reset and a dead-letter retry (Task 10) ---

serviceTest('pausing the projections processor leaves the notifications processor delivering', async () => {
  const store = new MemoryStore();
  const { app, projection, notifications } = build({ ...hublessSettings(), consumerMaxAttempts: 1 }, undefined, {
    store,
  });
  await app.start();
  try {
    await app.processorControl.pause(PROCESSOR);
    const paused = await store.control.get(PROCESSOR);
    assert.equal(paused.paused, true);
    assert.equal(paused.pausedBy, 'local');

    await app.commands.send(PlaceOrder({ orderId: 'o-1', total: 42 }), OrderAccepted);
    await waitFor(() => notifications.includes('o-1'), 'the notifications processor to deliver the event');
    assert.equal(projection.totals.has('o-1'), false, 'the paused processor kept its record');

    await app.processorControl.resume(PROCESSOR);
    await waitFor(() => projection.totals.get('o-1') === 42, 'the resumed processor to catch up');
    const resumed = await store.control.get(PROCESSOR);
    assert.equal(resumed.paused, false);
    assert.equal(resumed.pausedBy, undefined);
  } finally {
    await app.shutdown();
  }
});

serviceTest('a poisoned event parks a dead letter that a retry clears once the order is allowed', async () => {
  const store = new MemoryStore();
  const { app, projection, notifications } = build({ ...hublessSettings(), consumerMaxAttempts: 1 }, undefined, {
    store,
  });
  await app.start();
  try {
    await app.events.publish(OrderPlaced({ orderId: 'o-9', total: 7, poison: true }), { key: 'o-9' });
    await waitUntil(
      async () => (await store.deadLetters.list(PROCESSOR)).length === 1,
      'the poisoned event to park a letter',
    );
    const [letter] = await store.deadLetters.list(PROCESSOR);
    assert.equal(letter.processor, PROCESSOR);
    assert.match(String(letter.error?.message ?? ''), /poisoned/);
    // The other processor never failed: it delivered the same event.
    assert.ok(notifications.includes('o-9'));
    assert.equal(projection.totals.has('o-9'), false);

    projection.allowed.add('o-9');
    const connection = controlSink();
    app.controlPlaneForTest().handle(
      ControlRequest.create({
        controlId: 'retry',
        processor: PROCESSOR,
        action: { $case: 'deadLetterRetry', deadLetterRetry: { letterId: letter.id } },
      }),
      connection,
    );
    const reply = await controlReply(connection, 'retry');
    assert.equal(reply.result.$case, 'retry');
    assert.equal(reply.result.retry.result, 'Retried');
    assert.equal(projection.totals.get('o-9'), 7);
    assert.deepEqual(await store.deadLetters.list(PROCESSOR), []);
  } finally {
    await app.shutdown();
  }
});

serviceTest(
  'a reset runs the reset handler before the marker moves, and the replay rebuilds the projection',
  async () => {
    const store = new MemoryStore();
    const { app, projection, resets } = build(hublessSettings(), undefined, { store });
    await app.start();
    try {
      await app.commands.send(PlaceOrder({ orderId: 'o-1', total: 42 }), OrderAccepted);
      await waitFor(() => projection.totals.get('o-1') === 42, 'the event handler to project the order');

      const connection = controlSink();
      const plane = app.controlPlaneForTest();
      plane.handle(
        ControlRequest.create({
          controlId: 'prepare',
          processor: PROCESSOR,
          action: { $case: 'resetPrepare', resetPrepare: { operationId: 'op-1', leaseMs: 6_000n } },
        }),
        connection,
      );
      assert.equal((await controlReply(connection, 'prepare')).result.$case, 'ok');
      plane.handle(
        ControlRequest.create({
          controlId: 'execute',
          processor: PROCESSOR,
          action: {
            $case: 'resetExecute',
            resetExecute: { operationId: 'op-1', target: { to: { $case: 'earliest', earliest: true } } },
          },
        }),
        connection,
      );
      const executed = await controlReply(connection, 'execute');
      assert.equal(executed.result.$case, 'reset');
      assert.ok(executed.result.reset.resetHandlers >= 1);
      // The handler ran before anything moved, and cleared what the replay rebuilds.
      assert.equal(resets.length, 1);
      assert.equal(resets[0].processor, PROCESSOR);
      assert.equal(resets[0].operationId, 'op-1');
      assert.deepEqual(resets[0].target, { kind: 'earliest' });
      assert.ok(resets[0].ranges.length > 0, 'the reset replays a range');
      assert.equal(projection.totals.has('o-1'), false);

      plane.handle(
        ControlRequest.create({
          controlId: 'finish',
          processor: PROCESSOR,
          action: { $case: 'resetFinish', resetFinish: { operationId: 'op-1', aborted: false } },
        }),
        connection,
      );
      assert.equal((await controlReply(connection, 'finish')).result.$case, 'ok');
      await waitFor(() => projection.totals.get('o-1') === 42, 'the replay to rebuild the projection');
    } finally {
      await app.shutdown();
    }
  },
);

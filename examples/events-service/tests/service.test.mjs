import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { MemoryEventStore, settingsFromEnv } from 'snodra-messaging';
import { RequestKind, ServerMessage } from '../../../packages/snodra-messaging/dist/hubpb/hub.js';
import { scriptedHub } from '../../../packages/snodra-messaging/tests/scripted-hub.mjs';
import { build, GetOrder, Order, OrderAccepted, OrderPlaced, PlaceOrder, PROCESSOR, SERVICE } from '../dist/service.js';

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
      const subscription = await inner.subscribe(spec);
      return {
        next: () => subscription.next(),
        ack: async (segment, position) => {
          state.acks.push({ segment, position });
          return subscription.ack(segment, position);
        },
        redeliver: (segment, position) => subscription.redeliver(segment, position),
        pause: () => subscription.pause(),
        resume: () => subscription.resume(),
        segments: () => subscription.segments(),
        takeError: () => subscription.takeError(),
        close: () => subscription.close(),
      };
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
  const stopping = app.stop();
  void hub.halfClosed.then(() => hub.end());
  await stopping;
}

serviceTest('the service starts hubless from the environment, publishes, projects and answers', async () => {
  const { app, projection } = build(hublessSettings());
  await app.start();
  try {
    assert.deepEqual(app.hubIds(), []);
    assert.deepEqual(await app.send(PlaceOrder({ orderId: 'o-1', total: 42 }), OrderAccepted), {});
    await waitFor(() => projection.totals.get('o-1') === 42, 'the event handler to project the order');
    assert.deepEqual(await app.query(GetOrder({ orderId: 'o-1' }), Order), { orderId: 'o-1', total: 42 });
    assert.deepEqual(await app.query(GetOrder({ orderId: 'o-2' }), Order), { orderId: 'o-2', total: 0 });
  } finally {
    await app.stop();
  }
  // The relay, the processor and the event-loop watch left no timer behind.
  assert.deepEqual(
    process.getActiveResourcesInfo().filter((name) => name === 'Timeout' || name === 'Immediate'),
    [],
  );
});

serviceTest('an event delivered twice is projected once', async () => {
  const state = { publishes: [], acks: [], subscriptions: [], duplicated: false };
  const eventStore = redelivering(new MemoryEventStore(), state);
  const settings = {
    service: SERVICE,
    instance: 'instance-1',
    hubEnabled: false,
    outboxPollIntervalMs: 10,
  };
  const { app, projection } = build(settings, undefined, { eventStore });
  await app.start();
  try {
    await app.send(PlaceOrder({ orderId: 'o-1', total: 42 }), OrderAccepted);
    await waitFor(() => state.acks.length === 2, 'both deliveries to be acknowledged');
    assert.equal(state.duplicated, true);
    // One processor, named, with its own subscription; the relay published the event once, and the
    // store then handed the processor the same record again with a tampered payload.
    assert.deepEqual(state.subscriptions, [`${SERVICE}.${PROCESSOR}`]);
    assert.deepEqual(state.publishes, [OrderPlaced.type]);
    // The second delivery carried total 999; the stage-1 marker skipped it.
    assert.equal(projection.totals.get('o-1'), 42);
  } finally {
    await app.stop();
  }
});

serviceTest('the scripted hub carries a command and its query', async () => {
  const hub = scriptedHub();
  const settings = {
    service: SERVICE,
    instance: 'instance-1',
    address: 'static://hub:7000',
    outboxPollIntervalMs: 10,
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

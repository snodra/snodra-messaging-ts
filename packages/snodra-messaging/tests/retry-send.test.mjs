import assert from 'node:assert/strict';
import test from 'node:test';
import { ErrorCode, Reply, ServerMessage, Error as WireError } from '../dist/hubpb/hub.js';
import {
  App,
  CancelledError,
  HandlerBusyError,
  HandlerDisconnectedError,
  MessageTimeoutError,
  message,
  NeverSentError,
  NoHandlerError,
  OutcomeUnknownError,
  RetryPolicy,
  t,
} from '../dist/index.js';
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

async function flush() {
  for (let i = 0; i < 6; i += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

/** One app on a scripted hub, with a fake clock and a fixed random unit (0.5: the middle wait). */
async function setup(settings = {}, appOptions = {}) {
  const clock = fakeClock();
  const hubs = [];
  const dial = () => {
    const hub = scriptedHub({ hubId: 'hub-1' });
    hubs.push(hub);
    return hub.client;
  };
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'hub:7000', ...settings },
    { dial, clock, random: () => 0.5, ...appOptions },
  );
  await app.start();
  await flush();
  return { app, clock, hubs, hub: hubs[0] };
}

async function stop(app, hubs, clock) {
  const stopping = app.shutdown();
  for (const hub of hubs) {
    void hub.halfClosed.then(() => hub.end());
  }
  clock.advance(60_000);
  await flush();
  await stopping;
}

function requests(hub) {
  return hub.received.filter((entry) => entry.message?.$case === 'request').map((entry) => entry.message.request);
}

function errorReply(hub, id, code) {
  hub.send(
    ServerMessage.create({
      message: { $case: 'error', error: WireError.create({ requestId: id, code, message: 'scripted' }) },
    }),
  );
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

/** Returns the first request the hub received, once it has one. */
async function firstRequest(hub) {
  for (let attempt = 0; attempt < 20; attempt += 1) {
    await flush();
    const [request] = requests(hub);
    if (request !== undefined) {
      return request;
    }
  }
  throw new Error('the hub received no request');
}

appTest('NO_HANDLER is retried with a fresh id and what is left of the caller budget', async () => {
  const { app, hub, hubs, clock } = await setup({ retry: new RetryPolicy() });
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000 });
  const first = await firstRequest(hub);
  assert.equal(first.timeoutMs, 5000);
  errorReply(hub, first.id, ErrorCode.NO_HANDLER);
  await flush();
  assert.equal(requests(hub).length, 1, 'a retry waits before its attempt');
  clock.advance(100); // 100 ms doubling: the middle of a ±20 % wait
  await flush();
  const second = requests(hub)[1];
  assert.ok(second !== undefined, 'the second attempt was written after the wait');
  assert.notEqual(second.id, first.id, 'every attempt has a fresh request id');
  assert.ok(second.timeoutMs > 0 && second.timeoutMs < 5000, `remaining budget, got ${second.timeoutMs}`);
  replyPayload(hub, second.id, receipt());
  assert.deepEqual(await call, receipt());
  await stop(app, hubs, clock);
});

appTest('without a caller timeout the budget comes from the hub, never 0', async () => {
  const { app, hub, hubs, clock } = await setup({ retry: new RetryPolicy() });
  const call = app.commands.send(placeOrder(), OrderReceipt);
  const first = await firstRequest(hub);
  assert.equal(first.timeoutMs, 5000, 'the scripted hub default timeout');
  errorReply(hub, first.id, ErrorCode.NO_HANDLER);
  await flush();
  clock.advance(100);
  await flush();
  const second = requests(hub)[1];
  assert.ok(second !== undefined && second.timeoutMs > 0 && second.timeoutMs < 5000, 'a remaining budget, never 0');
  replyPayload(hub, second.id, receipt());
  assert.deepEqual(await call, receipt());
  await stop(app, hubs, clock);
});

appTest('RESOURCE_EXHAUSTED is retried for a command too', async () => {
  const { app, hub, hubs, clock } = await setup({ retry: new RetryPolicy() });
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000 });
  const first = await firstRequest(hub);
  errorReply(hub, first.id, ErrorCode.RESOURCE_EXHAUSTED);
  await flush();
  clock.advance(100);
  await flush();
  const second = requests(hub)[1];
  assert.ok(second !== undefined && second.id !== first.id);
  replyPayload(hub, second.id, receipt());
  assert.deepEqual(await call, receipt());
  await stop(app, hubs, clock);
});

appTest('a command is not retried after TIMEOUT or HANDLER_DISCONNECTED', async () => {
  for (const [code, error] of [
    [ErrorCode.TIMEOUT, MessageTimeoutError],
    [ErrorCode.HANDLER_DISCONNECTED, HandlerDisconnectedError],
  ]) {
    const { app, hub, hubs, clock } = await setup({ retry: new RetryPolicy() });
    const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000 });
    const first = await firstRequest(hub);
    errorReply(hub, first.id, code);
    await assert.rejects(call, (thrown) => thrown instanceof error);
    // Well past every wait the policy could schedule: the command was sent once.
    clock.advance(5000);
    await flush();
    assert.equal(requests(hub).length, 1, `sent again after ${error.name}`);
    await stop(app, hubs, clock);
  }
});

appTest('a query is retried after TIMEOUT and HANDLER_DISCONNECTED, a command is not', async () => {
  for (const code of [ErrorCode.TIMEOUT, ErrorCode.HANDLER_DISCONNECTED]) {
    const { app, hub, hubs, clock } = await setup({ retry: new RetryPolicy() });
    const call = app.queries.send(placeOrder(), OrderReceipt, { timeoutMs: 5000 });
    const first = await firstRequest(hub);
    errorReply(hub, first.id, code);
    await flush();
    clock.advance(100);
    await flush();
    const second = requests(hub)[1];
    assert.ok(second !== undefined && second.id !== first.id, `a query was not retried after ${code}`);
    replyPayload(hub, second.id, receipt());
    assert.deepEqual(await call, receipt());
    await stop(app, hubs, clock);
  }
});

appTest('a command whose stream broke after the write is not replayed', async () => {
  const { app, hub, hubs, clock } = await setup({ retry: new RetryPolicy() });
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000 });
  await firstRequest(hub);
  hub.end();
  await assert.rejects(call, (error) => error instanceof OutcomeUnknownError);
  clock.advance(5000);
  await flush();
  assert.equal(requests(hub).length, 1, 'the written command was replayed');
  assert.equal(hubs.length, 2, 'the app reconnected on a new stream');
  await stop(app, hubs, clock);
});

appTest('a query whose stream broke after the write is retried on the new stream', async () => {
  const { app, hubs, clock } = await setup({ retry: new RetryPolicy() });
  const call = app.queries.send(placeOrder(), OrderReceipt, { timeoutMs: 5000 });
  const first = await firstRequest(hubs[0]);
  hubs[0].end();
  await flush();
  // The retry waits 100 ms; the reconnect waits the 500 ms floor. Both are on the fake clock.
  clock.advance(500);
  await flush();
  assert.ok(hubs.length >= 2, 'the app reconnected on a new stream');
  const second = await firstRequest(hubs[1]);
  assert.notEqual(second.id, first.id);
  replyPayload(hubs[1], second.id, receipt());
  assert.deepEqual(await call, receipt());
  await stop(app, hubs, clock);
});

appTest('a retry that cannot leave max(initial backoff, 250 ms) of the budget ends with the error', async () => {
  const { app, hub, hubs, clock } = await setup({ retry: new RetryPolicy() });
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 300 });
  const first = await firstRequest(hub);
  errorReply(hub, first.id, ErrorCode.NO_HANDLER);
  await assert.rejects(call, (error) => error instanceof NoHandlerError);
  clock.advance(5000);
  await flush();
  assert.equal(requests(hub).length, 1, 'a 300 ms budget cannot pay a 100 ms wait and a 250 ms attempt');
  await stop(app, hubs, clock);
});

appTest('a retried attempt waits for a hub only what is left of the budget', async () => {
  const { app, hub, hubs, clock } = await setup({ retry: new RetryPolicy() });
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000 });
  const first = await firstRequest(hub);
  // The first attempt burns 4.6 s of the budget; the 100 ms wait leaves 300 ms for the retry.
  clock.advance(4600);
  errorReply(hub, first.id, ErrorCode.NO_HANDLER);
  await flush();
  let settled = false;
  call.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  hub.end(); // no acknowledged hub for the retry's readiness wait
  await flush();
  clock.advance(100); // t=4700: the retry attempt starts with 300 ms left
  await flush();
  clock.advance(200); // t=4900: still inside those 300 ms
  await flush();
  assert.equal(settled, false, 'the retry gave up before its remaining budget ran out');
  clock.advance(100); // t=5000: the readiness wait ran out, not 5 s after the attempt
  await flush();
  assert.equal(settled, true, 'the readiness wait outlived the attempt budget');
  await assert.rejects(call, (error) => error instanceof NeverSentError);
  assert.equal(hubs.length, 1, 'the call waited past its budget for the reconnect');
  await stop(app, hubs, clock);
});

appTest('a retry that runs out of attempts answers with the last failure', async () => {
  const { app, hub, hubs, clock } = await setup({ retry: new RetryPolicy({ maxAttempts: 2 }) });
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000 });
  const first = await firstRequest(hub);
  errorReply(hub, first.id, ErrorCode.NO_HANDLER);
  await flush();
  clock.advance(100);
  await flush();
  const second = requests(hub)[1];
  assert.ok(second !== undefined);
  errorReply(hub, second.id, ErrorCode.RESOURCE_EXHAUSTED);
  await assert.rejects(call, (error) => error instanceof HandlerBusyError);
  clock.advance(5000);
  await flush();
  assert.equal(requests(hub).length, 2);
  await stop(app, hubs, clock);
});

appTest('no policy means no retry, and retry false switches a configured one off', async () => {
  // The app has no policy: one attempt.
  const plain = await setup();
  const call = plain.app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000 });
  const first = await firstRequest(plain.hub);
  errorReply(plain.hub, first.id, ErrorCode.NO_HANDLER);
  await assert.rejects(call, (error) => error instanceof NoHandlerError);
  plain.clock.advance(5000);
  await flush();
  assert.equal(requests(plain.hub).length, 1);
  await stop(plain.app, plain.hubs, plain.clock);

  // A configured policy, switched off for this call.
  const configured = await setup({ retry: new RetryPolicy() });
  const off = configured.app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000, retry: false });
  const offFirst = await firstRequest(configured.hub);
  errorReply(configured.hub, offFirst.id, ErrorCode.NO_HANDLER);
  await assert.rejects(off, (error) => error instanceof NoHandlerError);
  configured.clock.advance(5000);
  await flush();
  assert.equal(requests(configured.hub).length, 1, 'retry: false still retried');
  await stop(configured.app, configured.hubs, configured.clock);
});

appTest('a call may take a policy of its own without an app default', async () => {
  const { app, hub, hubs, clock } = await setup();
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000, retry: new RetryPolicy() });
  const first = await firstRequest(hub);
  errorReply(hub, first.id, ErrorCode.NO_HANDLER);
  await flush();
  clock.advance(100);
  await flush();
  const second = requests(hub)[1];
  assert.ok(second !== undefined && second.id !== first.id);
  replyPayload(hub, second.id, receipt());
  assert.deepEqual(await call, receipt());
  await stop(app, hubs, clock);
});

appTest('an abort during the retry wait ends the call and writes nothing more', async () => {
  const { app, hub, hubs, clock } = await setup({ retry: new RetryPolicy() });
  const controller = new AbortController();
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000, signal: controller.signal });
  const first = await firstRequest(hub);
  errorReply(hub, first.id, ErrorCode.NO_HANDLER);
  await flush();
  controller.abort();
  await assert.rejects(call, (error) => error instanceof CancelledError);
  clock.advance(5000);
  await flush();
  assert.equal(requests(hub).length, 1, 'the aborted call was sent again');
  await stop(app, hubs, clock);
});

appTest('a hubless app does not retry its NO_HANDLER: no hub will bring an owner', async () => {
  const clock = fakeClock();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false, retry: new RetryPolicy() },
    {
      dial: () => {
        throw new Error('a hubless app must not dial');
      },
      clock,
    },
  );
  await app.start();
  await assert.rejects(app.commands.send(placeOrder(), OrderReceipt), (error) => error instanceof NoHandlerError);
  assert.equal(clock.pendingTimers(), 0, 'a retry wait was scheduled with no hub to retry on');
  await app.shutdown();
});

appTest('the waits double on the clock: 100 ms then 200 ms', async () => {
  const { app, hub, hubs, clock } = await setup({ retry: new RetryPolicy() });
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 5000 });
  const first = await firstRequest(hub);
  errorReply(hub, first.id, ErrorCode.NO_HANDLER);
  await flush();
  clock.advance(99);
  await flush();
  assert.equal(requests(hub).length, 1, 'the first retry waited less than 100 ms');
  clock.advance(1);
  await flush();
  assert.equal(requests(hub).length, 2);
  errorReply(hub, requests(hub)[1].id, ErrorCode.NO_HANDLER);
  await flush();
  clock.advance(199);
  await flush();
  assert.equal(requests(hub).length, 2, 'the second retry waited less than 200 ms');
  clock.advance(1);
  await flush();
  assert.equal(requests(hub).length, 3);
  replyPayload(hub, requests(hub)[2].id, receipt());
  assert.deepEqual(await call, receipt());
  await stop(app, hubs, clock);
});

appTest('at the cap a wait is 80 to 100 percent of it, on the clock', async () => {
  // A 2 s cap with a 2 s first backoff: the wait is 1.8 s at the middle random unit.
  const { app, hub, hubs, clock } = await setup({
    retry: new RetryPolicy({ initialBackoffMs: 2000, maxBackoffMs: 2000 }),
  });
  const call = app.commands.send(placeOrder(), OrderReceipt, { timeoutMs: 10_000 });
  const first = await firstRequest(hub);
  errorReply(hub, first.id, ErrorCode.NO_HANDLER);
  await flush();
  clock.advance(1799);
  await flush();
  assert.equal(requests(hub).length, 1, 'the capped retry waited less than 1.8 s');
  clock.advance(1);
  await flush();
  assert.equal(requests(hub).length, 2);
  replyPayload(hub, requests(hub)[1].id, receipt());
  assert.deepEqual(await call, receipt());
  await stop(app, hubs, clock);
});

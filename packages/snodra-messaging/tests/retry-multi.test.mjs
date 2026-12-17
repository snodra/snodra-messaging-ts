import assert from 'node:assert/strict';
import test from 'node:test';
import {
  ErrorCode,
  ReplyEnd,
  ReplyPart,
  RequestKind,
  ServerMessage,
  Error as WireError,
} from '../dist/hubpb/hub.js';
import {
  App,
  CancelledError,
  NoHandlerError,
  RetryPolicy,
  message,
  t,
} from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const appTest = (name, fn) => test(name, { timeout: 5000 }, fn);

const Find = message('orders.Find', { shape: t.object({ id: t.string() }) });
const Found = message('orders.Found', { shape: t.object({ id: t.string() }) });
const encoder = new TextEncoder();

async function flush() {
  for (let i = 0; i < 6; i += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

function requests(hub) {
  return hub.received.filter((entry) => entry.message?.$case === 'request').map((entry) => entry.message.request);
}

function errorFrame(hub, id, code, messageText = 'scripted') {
  hub.send(
    ServerMessage.create({
      message: { $case: 'error', error: WireError.create({ requestId: id, code, message: messageText }) },
    }),
  );
}

function partFrame(hub, id, seq, payload, { service = 'orders-service', instance = 'instance-1' } = {}) {
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'part',
        part: ReplyPart.create({
          requestId: id,
          seq: BigInt(seq),
          payload: encoder.encode(JSON.stringify(payload)),
          responderService: service,
          responderInstance: instance,
        }),
      },
    }),
  );
}

function endFrame(hub, id, parts = 0, error) {
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'end',
        end: ReplyEnd.create({ requestId: id, parts, ...(error === undefined ? {} : { error }) }),
      },
    }),
  );
}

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

appTest('a scatter-gather is retried whole with a fresh id and what is left of the budget', async () => {
  const { app, clock, hubs, hub } = await setup();
  const gathering = app.queries.scatterGather(Find({ id: 'o-1' }), Found, {
    timeoutMs: 5000,
    retry: new RetryPolicy(),
  });
  await flush();
  const first = requests(hub)[0];
  assert.equal(first.timeoutMs, 5000);
  errorFrame(hub, first.id, ErrorCode.NO_HANDLER);
  await flush();
  assert.equal(requests(hub).length, 1, 'the retry waits before its attempt');
  clock.advance(100);
  await flush();
  const second = requests(hub)[1];
  assert.ok(second !== undefined && second.id !== first.id, 'a fresh gather id');
  assert.ok(second.timeoutMs > 0 && second.timeoutMs < 5000, 'the remaining budget is sent');
  partFrame(hub, second.id, 1, { id: 'o-1' });
  endFrame(hub, second.id, 1);
  const gathered = await gathering;
  assert.deepEqual(gathered.parts.map((part) => part.value), [{ id: 'o-1' }]);
  assert.equal(gathered.targets, 1);
  await stop(app, hubs, clock);
});

appTest('a scatter-gather stream is retried only until its first part', async () => {
  const { app, clock, hubs, hub } = await setup();
  const parts = app.queries.scatterGatherStream(Find({ id: 'o-1' }), Found, {
    timeoutMs: 5000,
    retry: new RetryPolicy(),
  });
  const first = parts.next();
  await flush();
  const one = requests(hub)[0];
  errorFrame(hub, one.id, ErrorCode.NO_HANDLER);
  await flush();
  clock.advance(100);
  await flush();
  const two = requests(hub)[1];
  assert.ok(two !== undefined && two.id !== one.id, 'the gather stream retried before a part');
  assert.ok(two.timeoutMs > 0 && two.timeoutMs < 5000, 'remaining budget');
  partFrame(hub, two.id, 1, { id: 'o-1' });
  assert.deepEqual(await first, {
    done: false,
    value: { service: 'orders-service', instance: 'instance-1', value: { id: 'o-1' }, error: undefined },
  });

  // After the first part reached the caller, a failure ends the stream and is not retried.
  const second = parts.next();
  errorFrame(hub, two.id, ErrorCode.NO_HANDLER);
  await assert.rejects(second, (error) => error instanceof NoHandlerError);
  clock.advance(5000);
  await flush();
  assert.equal(requests(hub).length, 2, 'nothing is retried after a part reached the caller');
  await stop(app, hubs, clock);
});

appTest('a streaming query is retried before its first part, each attempt sending the whole idle timeout', async () => {
  const { app, clock, hubs, hub } = await setup();
  const items = app.queries.stream(Find({ id: 'o-1' }), Found, {
    timeoutMs: 1024,
    retry: new RetryPolicy(),
  });
  const first = items.next();
  await flush();
  const one = requests(hub)[0];
  assert.equal(one.timeoutMs, 1024);
  errorFrame(hub, one.id, ErrorCode.NO_HANDLER);
  await flush();
  assert.equal(requests(hub).length, 1);
  clock.advance(100);
  await flush();
  const two = requests(hub)[1];
  assert.ok(two !== undefined && two.id !== one.id, 'a fresh stream id');
  assert.equal(two.timeoutMs, 1024, 'the whole chosen idle timeout rides the retry');
  partFrame(hub, two.id, 1, { id: 'o-1' });
  assert.deepEqual(await first, { done: false, value: { id: 'o-1' } });

  // After the first part, a hub error ends the stream and is not retried.
  const next = items.next();
  errorFrame(hub, two.id, ErrorCode.NO_HANDLER);
  await assert.rejects(next, (error) => error instanceof NoHandlerError);
  clock.advance(5000);
  await flush();
  assert.equal(requests(hub).length, 2, 'nothing is retried after the first part');
  await items.return();
  await stop(app, hubs, clock);
});

appTest('a subscription is retried until its initial result with what is left of the budget', async () => {
  const { app, clock, hubs, hub } = await setup();
  const opening = app.queries.subscribe(Find({ id: 'o-1' }), Found, Found, {
    timeoutMs: 5000,
    retry: new RetryPolicy(),
  });
  await flush();
  const one = requests(hub)[0];
  assert.equal(one.timeoutMs, 5000);
  errorFrame(hub, one.id, ErrorCode.NO_HANDLER);
  await flush();
  assert.equal(requests(hub).length, 1);
  clock.advance(100);
  await flush();
  const two = requests(hub)[1];
  assert.ok(two !== undefined && two.id !== one.id, 'a fresh subscription id');
  assert.ok(two.timeoutMs > 0 && two.timeoutMs < 5000, 'the remaining budget is sent');
  partFrame(hub, two.id, 1, { id: 'o-1' });
  const subscription = await opening;
  assert.deepEqual(subscription.initial, { id: 'o-1' });

  // After the initial result, a failure is the subscription's and is not retried.
  const next = subscription.next();
  errorFrame(hub, two.id, ErrorCode.NO_HANDLER);
  await assert.rejects(next, (error) => error instanceof NoHandlerError);
  clock.advance(5000);
  await flush();
  assert.equal(requests(hub).length, 2, 'nothing is retried after the initial result');
  await stop(app, hubs, clock);
});

import assert from 'node:assert/strict';
import test from 'node:test';
import {
  ErrorCode,
  Reply,
  ReplyEnd,
  ReplyPart,
  RequestMode,
  ServerMessage,
  Error as WireError,
} from '../dist/hubpb/hub.js';
import {
  App,
  CommandBus,
  DeadLetterAdmin,
  EventBus,
  MemoryEventStore,
  MemoryStore,
  message,
  QueryBus,
  settingsFromEnv,
  t,
} from '../dist/index.js';
import { scriptedHub } from './scripted-hub.mjs';

const encoder = new TextEncoder();

const OrderPlaced = message('orders.OrderPlaced', { shape: t.object({ orderId: t.string() }) });
const Charge = message('orders.Charge', { shape: t.object({ amount: t.integer() }) });
const Receipt = message('orders.Receipt', { shape: t.object({ ok: t.boolean() }) });
const ListItems = message('orders.ListItems', { shape: t.object({ prefix: t.string() }) });
const Item = message('orders.Item', { shape: t.object({ id: t.string() }) });
const ConstructorMessage = message('constructor', { shape: t.object({ value: t.string() }) });

const flush = () => new Promise((resolve) => setImmediate(resolve));

function requests(hub) {
  return hub.received.filter((entry) => entry.message?.$case === 'request').map((entry) => entry.message.request);
}

async function startApp(t, app, hub) {
  await app.start();
  await flush();
  t.after(async () => {
    const stopping = app.shutdown();
    await hub.halfClosed;
    hub.end();
    await stopping;
  });
}

test('the public API exposes the shared buses, processor control and shutdown', () => {
  const app = new App({ serviceName: 'orders-service', hubEnabled: false });
  assert.ok(app.commands instanceof CommandBus);
  assert.ok(app.queries instanceof QueryBus);
  assert.ok(app.events instanceof EventBus);
  assert.ok(app.deadLetters instanceof DeadLetterAdmin);
  assert.equal(typeof app.shutdown, 'function');
  assert.equal(app.stop, undefined);
  assert.equal(app.send, undefined);
  assert.equal(app.query, undefined);
  assert.equal(app.gather, undefined);
  assert.equal(app.scatterGather, undefined);
  assert.equal(app.scatterGatherStream, undefined);
  assert.equal(app.stream, undefined);
  assert.equal(app.subscribe, undefined);
  assert.equal(app.publish, undefined);
  assert.equal(typeof app.streamingQueryHandler, 'function');
  assert.equal(typeof app.subscriptionQueryHandler, 'function');
  assert.equal(typeof app.processorControl.pause, 'function');
  assert.equal(typeof app.processorControl.resume, 'function');
  assert.equal(app.pauseProcessor, undefined);
  assert.equal(app.resumeProcessor, undefined);
});

test('Register carries loadFactor and tags from the shared settings', async (t) => {
  const hub = scriptedHub();
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'static://hub:7000',
      loadFactor: 150,
      tags: { zone: 'eu-1', tier: 'gold' },
    },
    { dial: () => hub.client },
  );
  await startApp(t, app, hub);
  assert.equal(hub.registers[0].loadFactor, 150);
  assert.deepEqual({ ...hub.registers[0].tags }, { zone: 'eu-1', tier: 'gold' });
});

test('aPriorityPerCallReachesTheRequest', async (t) => {
  const hub = scriptedHub();
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'static://hub:7000',
      alwaysRouteThroughHub: true,
      priorities: { 'orders.Charge': 3, 'orders.ListItems': 4 },
    },
    { dial: () => hub.client },
  );
  await startApp(t, app, hub);

  const replyTo = (request) =>
    hub.send(
      ServerMessage.create({
        message: {
          $case: 'reply',
          reply: Reply.create({
            requestId: request.id,
            result: { $case: 'payload', payload: encoder.encode('{"ok":true}') },
          }),
        },
      }),
    );

  const prioritized = app.commands.send(Charge({ amount: 1 }), Receipt, { priority: 9 });
  await flush();
  const first = requests(hub)[0];
  assert.equal(first.priority, 9);
  replyTo(first);
  await prioritized;

  const fromSettings = app.commands.send(Charge({ amount: 2 }), Receipt);
  await flush();
  const second = requests(hub)[1];
  assert.equal(second.priority, 3);
  replyTo(second);
  await fromSettings;

  const query = app.queries.send(ListItems({ prefix: 'a' }), Receipt, { priority: -2 });
  await flush();
  const third = requests(hub)[2];
  assert.equal(third.priority, -2);
  assert.equal(third.mode, RequestMode.UNARY);
  replyTo(third);
  await query;

  const defaultedQuery = app.queries.send(ListItems({ prefix: 'a' }), Receipt);
  await flush();
  const fourth = requests(hub)[3];
  assert.equal(fourth.priority, 4);
  replyTo(fourth);
  await defaultedQuery;
});

test('a priority default reads only own entries of settings.priorities', async (t) => {
  const hub = scriptedHub();
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'static://hub:7000',
      alwaysRouteThroughHub: true,
    },
    { dial: () => hub.client },
  );
  await startApp(t, app, hub);
  const call = app.commands.send(ConstructorMessage({ value: 'x' }), Receipt);
  await flush();
  const request = requests(hub)[0];
  assert.equal(request.priority, 0);
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'reply',
        reply: Reply.create({
          requestId: request.id,
          result: { $case: 'payload', payload: encoder.encode('{"ok":true}') },
        }),
      },
    }),
  );
  await call;
});

test('scatterGatherStream yields each part as it arrives, then the failure after it', async (t) => {
  const hub = scriptedHub();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000' },
    { dial: () => hub.client },
  );
  await startApp(t, app, hub);

  const stream = app.queries.scatterGatherStream(ListItems({ prefix: 'a' }), Item, { priority: 6 });
  const iterator = stream[Symbol.asyncIterator]();
  assert.equal(requests(hub).length, 0, 'nothing is sent until the first next()');
  const firstNext = iterator.next();
  await flush();
  const request = requests(hub)[0];
  assert.equal(request.mode, RequestMode.SCATTER_GATHER);
  assert.equal(request.priority, 6);

  hub.send(
    ServerMessage.create({
      message: {
        $case: 'part',
        part: ReplyPart.create({
          requestId: request.id,
          seq: 1n,
          responderService: 'stock-a',
          responderInstance: 'a1',
          payload: encoder.encode('{"id":"one"}'),
        }),
      },
    }),
  );
  const first = await firstNext;
  assert.equal(first.done, false);
  assert.deepEqual(first.value.value, { id: 'one' });
  assert.equal(first.value.service, 'stock-a');

  hub.send(
    ServerMessage.create({
      message: {
        $case: 'end',
        end: ReplyEnd.create({
          requestId: request.id,
          error: WireError.create({ requestId: request.id, code: ErrorCode.INTERNAL, message: 'broken' }),
        }),
      },
    }),
  );
  await assert.rejects(iterator.next(), /broken/);
  const done = await iterator.next();
  assert.deepEqual(done, { value: undefined, done: true });
});

test('scatterGatherStream drops later parts without a Cancel when left early', async (t) => {
  const hub = scriptedHub();
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000' },
    { dial: () => hub.client },
  );
  await startApp(t, app, hub);

  const iterator = app.queries.scatterGatherStream(ListItems({ prefix: 'a' }), Item)[Symbol.asyncIterator]();
  const next = iterator.next();
  await flush();
  const request = requests(hub)[0];
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'part',
        part: ReplyPart.create({
          requestId: request.id,
          seq: 1n,
          responderService: 'stock-a',
          responderInstance: 'a1',
          payload: encoder.encode('{"id":"one"}'),
        }),
      },
    }),
  );
  assert.equal((await next).value.value.id, 'one');
  assert.deepEqual(await iterator.return(), { value: undefined, done: true });
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'end',
        end: ReplyEnd.create({ requestId: request.id, parts: 1 }),
      },
    }),
  );
  await flush();
  assert.equal(
    hub.received.some((entry) => entry.message?.$case === 'cancel'),
    false,
    'leaving the loop sends no Cancel',
  );
  assert.deepEqual(await iterator.next(), { value: undefined, done: true });
});

function parkLetter(store, overrides) {
  const letter = {
    id: 'default:snodra.events:0:1',
    processor: 'default',
    source: 'snodra.events',
    segment: '0',
    position: '1',
    key: 'o-1',
    eventId: 'e-1',
    eventType: OrderPlaced.type,
    headers: { type: OrderPlaced.type, id: 'e-1', 'snodra-schema-version': '1' },
    payload: encoder.encode(JSON.stringify({ orderId: 'o-1' })),
    reason: 'HANDLER_FAILED',
    error: { type: 'Error', message: 'boom' },
    blockedBy: undefined,
    attempts: 1,
    parkedAtMs: 1000,
    lastAttemptAtMs: 1000,
    expireAtMs: Date.now() + 2_592_000_000,
    replay: false,
    ...overrides,
  };
  return store.deadLetters.park(letter).then(() => letter);
}

test('deadLettersAreAdministeredFromCode', async (t) => {
  const store = new MemoryStore();
  const eventStore = new MemoryEventStore();
  let handled = 0;
  const app = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubEnabled: false },
    { store, eventStore },
  );
  app.eventHandler(OrderPlaced, () => {
    handled += 1;
  });
  await app.start();
  t.after(() => app.shutdown());

  assert.ok(app.deadLetters instanceof DeadLetterAdmin);
  const good = await parkLetter(store, {});
  const invalid = await parkLetter(store, {
    id: 'default:snodra.events:0:2',
    eventId: 'e-2',
    position: '2',
    reason: 'INVALID',
    error: { type: 'InvalidMessage', message: 'bad payload' },
  });
  assert.ok(good.id);
  assert.ok(invalid.id);

  assert.deepEqual(
    (await app.deadLetters.list()).map((letter) => letter.id),
    [good.id, invalid.id],
  );
  assert.equal(await app.deadLetters.count(), 2);
  assert.equal(await app.deadLetters.count('default'), 2);
  assert.equal(await app.deadLetters.count('other'), 0);
  assert.equal((await app.deadLetters.get(good.id)).id, good.id);
  assert.equal(await app.deadLetters.get('missing'), undefined);

  const all = await app.deadLetters.retryAll('default');
  assert.deepEqual(all, { retried: 1, failed: 0, blocked: 0, skipped: 1 });
  assert.equal(handled, 1);
  assert.equal(await app.deadLetters.count(), 1);
  assert.equal((await app.deadLetters.get(invalid.id)).reason, 'INVALID');

  const retried = await app.deadLetters.retry('missing');
  assert.deepEqual(retried, { result: 'NotFound', detail: '' });
  const notRetriable = await app.deadLetters.retry(invalid.id);
  assert.deepEqual(notRetriable, { result: 'NotRetriable', detail: '' });

  assert.equal(await app.deadLetters.discard(invalid.id), true);
  assert.equal(await app.deadLetters.discard(invalid.id), false);
  assert.equal(await app.deadLetters.count(), 0);
  assert.deepEqual(await app.deadLetters.list(), []);
});

test('settingsFromEnv reads the new shared map settings and the public settings match', () => {
  const settings = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'orders-service',
    SNODRA_SERVER_TAGS: 'zone=eu-1,tier=gold',
    SNODRA_SERVER_PRIORITIES: 'orders.Charge=5',
  });
  assert.equal(settings.serviceName, 'orders-service');
  assert.equal(settings.loadFactor, 100);
  assert.deepEqual(settings.tags, { zone: 'eu-1', tier: 'gold' });
  assert.deepEqual(settings.priorities, { 'orders.Charge': 5 });
});

import assert from 'node:assert/strict';
import test from 'node:test';
import { ClientMessage, Register, RegisterAck, ServerMessage } from '../dist/hubpb/hub.js';
import { hubDial, openDuplex } from '../dist/internal/transport.js';
import { memoryDuplexPair } from './memory-duplex.mjs';

function registerMessage() {
  return ClientMessage.create({
    message: {
      $case: 'register',
      register: Register.create({
        serviceName: 'orders-service',
        instanceId: 'i-1',
        commandTypes: ['orders.PlaceOrder'],
        queryTypes: ['orders.GetOrder'],
        initialPermits: 10,
      }),
    },
  });
}

function ackMessage() {
  return ServerMessage.create({
    message: {
      $case: 'registerAck',
      registerAck: RegisterAck.create({ hubId: 'hub-1', heartbeatIntervalMs: 3000, heartbeatTimeoutMs: 10_000 }),
    },
  });
}

async function endWithin(duplex, milliseconds = 50) {
  let timer;
  try {
    return await Promise.race([
      duplex.ended.then((end) => ({ settled: true, end })),
      new Promise((resolve) => {
        timer = setTimeout(() => resolve({ settled: false }), milliseconds);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function iterateToEnd(run) {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  run(pair);
  const seen = [];
  for await (const message of duplex) {
    seen.push(message);
  }
  return { seen, end: await duplex.ended };
}

test('a Register envelope round-trips through the wrapper unchanged', () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);

  const register = registerMessage();
  duplex.send(register);

  assert.deepEqual(pair.sent, [register]);
  assert.deepEqual(ClientMessage.decode(ClientMessage.encode(pair.sent[0]).finish()), register);
  duplex.close();
});

test('a server message reaches the iterator', async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  const ack = ackMessage();

  pair.send(ack);
  const iterator = duplex[Symbol.asyncIterator]();
  const first = await iterator.next();

  assert.equal(first.done, false);
  assert.deepEqual(first.value, ack);

  pair.end();
  assert.equal((await iterator.next()).done, true);
  assert.deepEqual(await duplex.ended, { kind: 'server-end' });
});

test('breaking out of for await closes the stream and settles ended', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  const ack = ackMessage();

  pair.send(ack);
  for await (const message of duplex) {
    assert.deepEqual(message, ack);
    break;
  }

  assert.deepEqual(await endWithin(duplex), { settled: true, end: { kind: 'local-close' } });
  assert.equal(pair.client.destroyed, true);
  assert.equal((await duplex[Symbol.asyncIterator]().next()).done, true);
});

test('a server end and a transport drop give different reasons', async () => {
  const failure = new Error('connection reset');

  const clean = await iterateToEnd((pair) => pair.end());
  const dropped = await iterateToEnd((pair) => pair.drop(failure));

  assert.deepEqual(clean, { seen: [], end: { kind: 'server-end' } });
  assert.deepEqual(dropped.seen, []);
  assert.equal(dropped.end.kind, 'transport-error');
  assert.equal(dropped.end.error, failure);
});

test('half-close reaches the hub, keeps reads open and refuses further sends', async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  const register = registerMessage();

  duplex.send(register);
  duplex.halfClose();
  await pair.halfClosed;

  assert.throws(() => duplex.send(register), /closed/i);
  assert.deepEqual(pair.sent, [register]);

  const ack = ackMessage();
  pair.send(ack);
  const iterator = duplex[Symbol.asyncIterator]();
  assert.deepEqual((await iterator.next()).value, ack);

  pair.end();
  assert.equal((await iterator.next()).done, true);
  assert.deepEqual(await duplex.ended, { kind: 'server-end' });
});

test('a local close ends with local-close', async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);

  duplex.close();

  assert.deepEqual(await duplex.ended, { kind: 'local-close' });
  assert.equal((await duplex[Symbol.asyncIterator]().next()).done, true);
  assert.throws(() => duplex.send(registerMessage()), /closed/i);
});

test('the production dial calls connect with its call options', () => {
  const stream = {};
  const calls = [];
  const client = {
    connect(...args) {
      calls.push(args);
      return stream;
    },
  };

  const options = { deadline: 5000 };
  assert.equal(hubDial(client, options)(), stream);
  assert.equal(hubDial(client)(), stream);
  assert.deepEqual(calls, [[options], []]);
});

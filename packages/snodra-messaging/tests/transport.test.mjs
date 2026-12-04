import assert from 'node:assert/strict';
import test from 'node:test';
import { Metadata, status } from '@grpc/grpc-js';
import { ClientMessage, Heartbeat, Register, RegisterAck, ServerMessage } from '../dist/hubpb/hub.js';
import { HubStreamClosedError, hubDial, openDuplex } from '../dist/internal/transport.js';
import { memoryDuplexPair } from './memory-duplex.mjs';

function heartbeatMessage(sentAtMs = 1_700_000_000_000n) {
  return ClientMessage.create({ message: { $case: 'heartbeat', heartbeat: Heartbeat.create({ sentAtMs }) } });
}

function statusError(code, details) {
  return Object.assign(new Error(details), { code, details, metadata: new Metadata() });
}

function refusal(details = 'permission denied: the token is not authorized') {
  return statusError(status.PERMISSION_DENIED, details);
}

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
      registerAck: RegisterAck.create({
        hubId: 'hub-1',
        heartbeatIntervalMs: 3000,
        heartbeatTimeoutMs: 10_000,
        defaultTimeoutMs: 5000,
        maxTimeoutMs: 30_000,
        context: 'default',
        typeTimeoutsMs: { 'orders.PlaceOrder': 2000 },
      }),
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

test('a Heartbeat envelope round-trips through the wrapper unchanged', () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);

  const heartbeat = heartbeatMessage();
  duplex.send(heartbeat);

  assert.deepEqual(pair.sent, [heartbeat]);
  assert.deepEqual(ClientMessage.decode(ClientMessage.encode(pair.sent[0]).finish()), heartbeat);
  duplex.close();
});

test('a server message reaches the iterator', { timeout: 5000 }, async () => {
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

test('a RegisterAck envelope keeps every field through the iterator', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  const ack = ackMessage();

  pair.send(ack);
  const iterator = duplex[Symbol.asyncIterator]();
  assert.deepEqual((await iterator.next()).value, ack);

  pair.end();
  assert.equal((await iterator.next()).done, true);
  assert.deepEqual(await duplex.ended, { kind: 'server-end' });
});

test('a server end and a transport drop give different reasons', { timeout: 5000 }, async () => {
  const failure = statusError(status.UNAVAILABLE, 'connection reset');

  const clean = await iterateToEnd((pair) => pair.end());
  const dropped = await iterateToEnd((pair) => pair.drop(failure));

  assert.deepEqual(clean, { seen: [], end: { kind: 'server-end' } });
  assert.deepEqual(dropped.seen, []);
  assert.equal(dropped.end.kind, 'transport-error');
  assert.equal(dropped.end.error, failure);
  assert.equal(dropped.end.error.code, status.UNAVAILABLE);
});

test('a non-status transport failure is wrapped with UNKNOWN and keeps its cause', { timeout: 5000 }, async () => {
  const failure = new Error('connection reset');

  const dropped = await iterateToEnd((pair) => pair.drop(failure));

  assert.equal(dropped.end.kind, 'transport-error');
  assert.equal(dropped.end.error.code, status.UNKNOWN);
  assert.equal(dropped.end.error.details, 'connection reset');
  assert.equal(dropped.end.error.cause, failure);
});

test('a refused Register arrives as a gRPC status on the transport error', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  const refused = refusal();

  pair.drop(refused);
  const settled = await endWithin(duplex);

  assert.equal(settled.settled, true);
  assert.equal(settled.end.kind, 'transport-error');
  assert.equal(settled.end.error, refused);
  assert.equal(settled.end.error.code, status.PERMISSION_DENIED);
  assert.equal(settled.end.error.details, refused.details);
  assert.equal((await duplex[Symbol.asyncIterator]().next()).done, true);
});

test('half-close reaches the hub, keeps reads open and refuses further sends', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  const register = registerMessage();

  duplex.send(register);
  duplex.halfClose();
  await pair.halfClosed;

  assert.throws(() => duplex.send(register), HubStreamClosedError);
  assert.deepEqual(pair.sent, [register]);

  const ack = ackMessage();
  pair.send(ack);
  const iterator = duplex[Symbol.asyncIterator]();
  assert.deepEqual((await iterator.next()).value, ack);

  pair.end();
  assert.equal((await iterator.next()).done, true);
  assert.deepEqual(await duplex.ended, { kind: 'server-end' });
});

test('a local close ends with local-close', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);

  duplex.close();

  assert.deepEqual(await duplex.ended, { kind: 'local-close' });
  assert.equal((await duplex[Symbol.asyncIterator]().next()).done, true);
  assert.throws(() => duplex.send(registerMessage()), HubStreamClosedError);
});

test('a bare destroy without end or error settles transport-error', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);

  pair.abort();

  const settled = await endWithin(duplex);
  assert.equal(settled.settled, true);
  assert.equal(settled.end.kind, 'transport-error');
  assert.match(settled.end.error.message, /closed before it ended/);
  assert.equal((await duplex[Symbol.asyncIterator]().next()).done, true);
});

test('an end then an error keeps the first reason and a later close is inert', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);

  pair.end();
  assert.deepEqual(await duplex.ended, { kind: 'server-end' });

  pair.drop(new Error('late failure'));
  const cancels = pair.client.cancelCalls;
  const destroys = pair.client.destroyCalls;
  duplex.close();

  assert.deepEqual(await duplex.ended, { kind: 'server-end' });
  assert.equal(pair.client.cancelCalls, cancels);
  assert.equal(pair.client.destroyCalls, destroys);
});

test('close twice is idempotent', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);

  duplex.close();
  assert.deepEqual(await duplex.ended, { kind: 'local-close' });
  const cancels = pair.client.cancelCalls;
  const destroys = pair.client.destroyCalls;

  duplex.close();
  duplex.close();

  assert.equal(pair.client.cancelCalls, cancels);
  assert.equal(pair.client.destroyCalls, destroys);
  assert.deepEqual(await duplex.ended, { kind: 'local-close' });
  assert.throws(() => duplex.send(registerMessage()), HubStreamClosedError);
});

test('halfClose twice ends the writable side once', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);

  duplex.halfClose();
  await pair.halfClosed;
  assert.equal(pair.client.endCalls, 1);

  duplex.halfClose();
  assert.equal(pair.client.endCalls, 1);
  assert.throws(() => duplex.send(registerMessage()), HubStreamClosedError);

  duplex.close();
  assert.deepEqual(await duplex.ended, { kind: 'local-close' });
});

test('the production dial calls connect with its call options', () => {
  const streams = [{}, {}, {}];
  const calls = [];
  let next = 0;
  const client = {
    connect(...args) {
      calls.push(args);
      return streams[next++];
    },
  };

  const options = { deadline: 5000 };
  const dial = hubDial(client, options);
  assert.equal(dial(), streams[0]);
  assert.equal(dial(), streams[1]);

  const withoutOptions = hubDial(client);
  assert.equal(withoutOptions(), streams[2]);
  assert.deepEqual(calls, [[options], [options], []]);
});

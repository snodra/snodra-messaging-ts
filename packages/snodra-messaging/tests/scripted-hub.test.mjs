import assert from 'node:assert/strict';
import test from 'node:test';
import { status } from '@grpc/grpc-js';
import { ClientMessage, Heartbeat, Register, RegisterAck, ServerMessage } from '../dist/hubpb/hub.js';
import { openDuplex } from '../dist/internal/transport.js';
import { scriptedHub } from './scripted-hub.mjs';

function registerMessage(overrides = {}) {
  return ClientMessage.create({
    message: {
      $case: 'register',
      register: Register.create({
        serviceName: 'orders-service',
        instanceId: 'i-1',
        commandTypes: ['orders.PlaceOrder'],
        queryTypes: ['orders.GetOrder'],
        initialPermits: 10,
        ...overrides,
      }),
    },
  });
}

function heartbeatMessage(sentAtMs) {
  return ClientMessage.create({ message: { $case: 'heartbeat', heartbeat: Heartbeat.create({ sentAtMs }) } });
}

async function within(promise, milliseconds = 50) {
  let timer;
  try {
    return await Promise.race([
      promise.then((value) => ({ timedOut: false, value })),
      new Promise((resolve) => {
        timer = setTimeout(() => resolve({ timedOut: true }), milliseconds);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

test('an accepted Register is answered with the ack fields the proto has', { timeout: 5000 }, async () => {
  const hub = scriptedHub({
    hubId: 'hub-9',
    heartbeatIntervalMs: 1500,
    heartbeatTimeoutMs: 6000,
    defaultTimeoutMs: 2500,
    maxTimeoutMs: 9000,
    typeTimeoutsMs: { 'orders.PlaceOrder': 700 },
  });
  const duplex = openDuplex(() => hub.client);

  duplex.send(registerMessage());
  const first = await duplex[Symbol.asyncIterator]().next();

  const expectedAck = RegisterAck.create({
    hubId: 'hub-9',
    heartbeatIntervalMs: 1500,
    heartbeatTimeoutMs: 6000,
    defaultTimeoutMs: 2500,
    maxTimeoutMs: 9000,
    context: 'default',
    typeTimeoutsMs: { 'orders.PlaceOrder': 700 },
  });
  assert.deepEqual(first.value, ServerMessage.create({ message: { $case: 'registerAck', registerAck: expectedAck } }));
  assert.deepEqual(hub.acks, [expectedAck]);
  assert.equal(hub.registers.length, 1);
  assert.equal(hub.registers[0].serviceName, 'orders-service');
  assert.equal(hub.registers[0].instanceId, 'i-1');

  duplex.close();
  await duplex.ended;
});

test('the default ack carries the reference fields', { timeout: 5000 }, async () => {
  const hub = scriptedHub();
  const duplex = openDuplex(() => hub.client);

  duplex.send(registerMessage());
  const first = await duplex[Symbol.asyncIterator]().next();

  const expectedAck = RegisterAck.create({
    hubId: 'hub-1',
    heartbeatIntervalMs: 3000,
    heartbeatTimeoutMs: 10_000,
    defaultTimeoutMs: 5000,
    maxTimeoutMs: 60_000,
    context: 'default',
    typeTimeoutsMs: {},
  });
  assert.deepEqual(first.value, ServerMessage.create({ message: { $case: 'registerAck', registerAck: expectedAck } }));
  assert.deepEqual(hub.acks, [expectedAck]);

  duplex.close();
  await duplex.ended;
});

test('a Heartbeat is echoed with the same sent_at_ms', { timeout: 5000 }, async () => {
  const hub = scriptedHub();
  const duplex = openDuplex(() => hub.client);
  const iterator = duplex[Symbol.asyncIterator]();

  duplex.send(registerMessage());
  await iterator.next();

  const sentAtMs = 1_700_000_000_123n;
  duplex.send(heartbeatMessage(sentAtMs));
  const echo = await iterator.next();

  assert.deepEqual(
    echo.value,
    ServerMessage.create({ message: { $case: 'heartbeat', heartbeat: Heartbeat.create({ sentAtMs }) } }),
  );
  assert.deepEqual(hub.heartbeats, [Heartbeat.create({ sentAtMs })]);

  duplex.close();
  await duplex.ended;
});

test('a Register ack is written before the echo of a Heartbeat sent in the same tick', { timeout: 5000 }, async () => {
  const hub = scriptedHub();
  const duplex = openDuplex(() => hub.client);
  const iterator = duplex[Symbol.asyncIterator]();

  duplex.send(registerMessage());
  duplex.send(heartbeatMessage(9n));

  const first = await iterator.next();
  const second = await iterator.next();
  assert.equal(first.value.message.$case, 'registerAck');
  assert.equal(second.value.message.$case, 'heartbeat');
  assert.equal(second.value.message.heartbeat.sentAtMs, 9n);

  duplex.close();
  await duplex.ended;
});

test('a second Register on the same stream is acknowledged again', { timeout: 5000 }, async () => {
  const hub = scriptedHub();
  const duplex = openDuplex(() => hub.client);
  const iterator = duplex[Symbol.asyncIterator]();

  duplex.send(registerMessage());
  assert.equal((await iterator.next()).value.message.$case, 'registerAck');
  duplex.send(registerMessage({ commandTypes: ['orders.CancelOrder'], queryTypes: [] }));
  assert.equal((await iterator.next()).value.message.$case, 'registerAck');

  assert.equal(hub.acks.length, 2);
  assert.equal(hub.registers.length, 2);
  assert.deepEqual(hub.registers[1].commandTypes, ['orders.CancelOrder']);
  assert.deepEqual(hub.registers[1].queryTypes, []);

  duplex.close();
  await duplex.ended;
});

test('a scripted refusal closes the stream with its gRPC status', { timeout: 5000 }, async () => {
  const hub = scriptedHub();
  const duplex = openDuplex(() => hub.client);
  hub.refuseNextRegister(status.PERMISSION_DENIED, 'the token is not authorized');

  duplex.send(registerMessage());
  const end = await duplex.ended;

  assert.equal(end.kind, 'transport-error');
  assert.equal(end.error.code, status.PERMISSION_DENIED);
  assert.equal(end.error.details, 'the token is not authorized');
  assert.deepEqual(hub.acks, []);
  assert.deepEqual(hub.registers, []);
  assert.equal((await duplex[Symbol.asyncIterator]().next()).done, true);
});

test('a Register naming a taken type is refused with ALREADY_EXISTS', { timeout: 5000 }, async () => {
  const hub = scriptedHub();
  hub.takeType('orders.PlaceOrder', 'inventory-service');
  const duplex = openDuplex(() => hub.client);

  duplex.send(registerMessage());
  const end = await duplex.ended;

  assert.equal(end.kind, 'transport-error');
  assert.equal(end.error.code, status.ALREADY_EXISTS);
  assert.equal(end.error.details, 'type orders.PlaceOrder is owned by service inventory-service');
  assert.deepEqual(hub.acks, []);
  assert.deepEqual(hub.registers, []);
});

for (const [field, overrides] of [
  ['service_name', { serviceName: '' }],
  ['instance_id', { instanceId: '' }],
]) {
  test(`a Register with an empty ${field} is refused with INVALID_ARGUMENT`, { timeout: 5000 }, async () => {
    const hub = scriptedHub();
    const duplex = openDuplex(() => hub.client);

    duplex.send(registerMessage(overrides));
    const end = await duplex.ended;

    assert.equal(end.kind, 'transport-error');
    assert.equal(end.error.code, status.INVALID_ARGUMENT);
    assert.equal(end.error.details, 'Register.instance_id and Register.service_name must not be empty');
    assert.deepEqual(hub.acks, []);
    assert.deepEqual(hub.registers, []);
  });
}

test('silence and answer switch the automatic answers after an ack', { timeout: 5000 }, async () => {
  const hub = scriptedHub();
  const duplex = openDuplex(() => hub.client);
  const iterator = duplex[Symbol.asyncIterator]();

  duplex.send(registerMessage());
  await iterator.next();
  hub.silence();
  duplex.send(heartbeatMessage(1n));
  const pending = iterator.next();
  assert.deepEqual(await within(pending), { timedOut: true });
  assert.deepEqual(hub.heartbeats, [Heartbeat.create({ sentAtMs: 1n })]);

  hub.answer();
  duplex.send(heartbeatMessage(2n));
  const echo = await pending;
  assert.equal(echo.value.message.heartbeat.sentAtMs, 2n);
  assert.deepEqual(hub.heartbeats, [Heartbeat.create({ sentAtMs: 1n }), Heartbeat.create({ sentAtMs: 2n })]);

  duplex.close();
  await duplex.ended;
});

test('a silent hub sends no answer until it ends the stream', { timeout: 5000 }, async () => {
  const hub = scriptedHub({ silent: true });
  const duplex = openDuplex(() => hub.client);

  duplex.send(registerMessage());
  const iterator = duplex[Symbol.asyncIterator]();
  const pending = iterator.next();
  assert.deepEqual(await within(pending), { timedOut: true });

  hub.end();
  assert.deepEqual(await pending, { done: true, value: undefined });
  assert.deepEqual(await duplex.ended, { kind: 'server-end' });
  assert.equal(hub.received.length, 1);
});

test('abort destroys the stream so the end is a transport error', { timeout: 5000 }, async () => {
  const hub = scriptedHub();
  const duplex = openDuplex(() => hub.client);

  hub.abort();
  assert.equal((await duplex[Symbol.asyncIterator]().next()).done, true);
  const end = await duplex.ended;

  assert.equal(end.kind, 'transport-error');
  assert.equal(end.error.code, status.INTERNAL);
  assert.equal(end.error.details, 'the hub stream closed before it ended');
});

test('drop without a status or an Error is a scripting error', () => {
  const hub = scriptedHub();

  assert.throws(() => hub.drop(), TypeError);
  assert.equal(hub.client.destroyed, false);
  hub.end();
});

test('a clean end and a dropped status are different end reasons', { timeout: 5000 }, async () => {
  const cleanHub = scriptedHub();
  const clean = openDuplex(() => cleanHub.client);
  cleanHub.end();
  assert.equal((await clean[Symbol.asyncIterator]().next()).done, true);
  assert.deepEqual(await clean.ended, { kind: 'server-end' });

  const droppedHub = scriptedHub();
  const dropped = openDuplex(() => droppedHub.client);
  droppedHub.drop(status.UNAVAILABLE, 'the hub went away');
  assert.equal((await dropped[Symbol.asyncIterator]().next()).done, true);
  const end = await dropped.ended;
  assert.equal(end.kind, 'transport-error');
  assert.equal(end.error.code, status.UNAVAILABLE);
  assert.equal(end.error.details, 'the hub went away');
});

test('a later credentials message is accepted and recorded', { timeout: 5000 }, async () => {
  const hub = scriptedHub();
  const duplex = openDuplex(() => hub.client);
  duplex.send(registerMessage());
  await within(duplex[Symbol.asyncIterator]().next());

  duplex.send(
    ClientMessage.create({
      message: {
        $case: 'credentials',
        credentials: { kind: { $case: 'token', token: 'rotated' } },
      },
    }),
  );
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(hub.credentials.length, 1);
  assert.equal(hub.credentials[0].kind?.$case, 'token');
  assert.equal(hub.credentials[0].kind.token, 'rotated');
  assert.equal(hub.received.at(-1).message?.$case, 'credentials');
  duplex.close();
});

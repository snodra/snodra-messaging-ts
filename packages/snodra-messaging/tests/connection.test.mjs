import assert from 'node:assert/strict';
import test from 'node:test';
import { status } from '@grpc/grpc-js';
import {
  ContractKind,
  EventContract,
  Heartbeat,
  MessageContract,
  Register,
  RegisterAck,
  Request,
  RequestKind,
  ServerMessage,
} from '../dist/hubpb/hub.js';
import {
  connectRegister,
  DEREGISTER_ACK_TIMEOUT_MS,
  HANDSHAKE_TIMEOUT_MS,
  HandshakeTimeoutError,
  isRegisterRefusal,
  RegisterHandshakeError,
  RegisterRejectedError,
  SHUTDOWN_CLOSE_TIMEOUT_MS,
} from '../dist/internal/connection.js';
import { fakeClock } from './fake-clock.mjs';
import { scriptedHub } from './scripted-hub.mjs';

// The scripted hub answers in microtasks; one macrotask turn lets every answer land.
async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

const payloadSchema = new TextEncoder().encode('{"type":"object"}');
const responseSchema = new TextEncoder().encode('{"type":"object"}');

function suppliedRegister() {
  return {
    serviceName: 'orders-service',
    instanceId: 'i-1',
    commandTypes: ['orders.PlaceOrder'],
    queryTypes: ['orders.GetOrder'],
    sharedQueryTypes: ['search.FindAnything'],
    subscriptionQueryTypes: ['prices.WatchPrices'],
    credentials: { kind: { $case: 'token', token: 'token-1' } },
    initialPermits: 12,
    loadFactor: 150,
    tags: { zone: 'eu-1' },
    clientVersion: 'snodra-messaging/0.0.0',
    contracts: [
      MessageContract.create({
        type: 'orders.PlaceOrder',
        kind: ContractKind.CONTRACT_KIND_COMMAND,
        payloadVersion: 1,
        responseVersion: 1,
        payloadSchema,
        responseSchema,
      }),
    ],
    eventContracts: [EventContract.create({ type: 'orders.OrderPlaced', payloadVersion: 1, payloadSchema })],
  };
}

test('sends the caller-supplied Register fields unchanged and surfaces the ack', { timeout: 5000 }, async () => {
  const clock = fakeClock(1000);
  const hub = scriptedHub({
    hubId: 'hub-7',
    heartbeatIntervalMs: 1500,
    heartbeatTimeoutMs: 9000,
    defaultTimeoutMs: 1234,
    maxTimeoutMs: 4321,
    typeTimeoutsMs: { 'orders.GetOrder': 2500 },
  });
  const input = suppliedRegister();

  const connection = await connectRegister({ dial: () => hub.client, clock, input });

  const expected = Register.create({ ...input, tags: { ...input.tags } });
  // L1-REGISTER-FIRST: the Register is followed immediately by one Heartbeat, and nothing else.
  assert.deepEqual(
    hub.received.map((message) => message.message?.$case),
    ['register', 'heartbeat'],
  );
  assert.deepEqual(hub.received[0].message.register, expected);
  assert.deepEqual(hub.received[1].message.heartbeat, Heartbeat.create({ sentAtMs: 1000n }));
  assert.deepEqual(hub.registers, [expected]);

  assert.deepEqual(
    connection.ack,
    RegisterAck.create({
      hubId: 'hub-7',
      heartbeatIntervalMs: 1500,
      heartbeatTimeoutMs: 9000,
      defaultTimeoutMs: 1234,
      maxTimeoutMs: 4321,
      context: 'default',
      typeTimeoutsMs: { 'orders.GetOrder': 2500 },
    }),
  );
  assert.equal(connection.ack.hubId, 'hub-7');

  connection.abort();
  await flush();
});

test('starts the heartbeat from the ack one interval later, and abort clears it', { timeout: 5000 }, async () => {
  const clock = fakeClock(500);
  const hub = scriptedHub({ heartbeatIntervalMs: 1500, heartbeatTimeoutMs: 9000 });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });

  assert.equal(connection.heartbeat.intervalMs, 1500);
  assert.equal(connection.heartbeat.timeoutMs, 9000);
  // The Register's own Heartbeat is already written; the loop adds nothing until its interval.
  assert.deepEqual(hub.heartbeats, [Heartbeat.create({ sentAtMs: 500n })]);

  clock.advance(1499);
  await flush();
  assert.deepEqual(hub.heartbeats, [Heartbeat.create({ sentAtMs: 500n })]);

  clock.advance(1);
  await flush();
  assert.deepEqual(hub.heartbeats, [Heartbeat.create({ sentAtMs: 500n }), Heartbeat.create({ sentAtMs: 2000n })]);
  assert.equal(clock.pendingTimers(), 1); // still running

  connection.abort();
  assert.deepEqual(await connection.heartbeat.stopped, { kind: 'stopped' });
  assert.equal(clock.pendingTimers(), 0);
  assert.equal(hub.client.destroyed, true);
  assert.deepEqual(await connection.reader.ended, { kind: 'local-close' });
});

test('serves a request that arrived before the ack before the live messages', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const request = ServerMessage.create({
    message: {
      $case: 'request',
      request: Request.create({
        id: 'r-1',
        kind: RequestKind.COMMAND,
        type: 'orders.PlaceOrder',
        payload: new TextEncoder().encode('{"id":"o-1"}'),
      }),
    },
  });
  hub.send(request); // delivered before the Register is answered
  const early = [];
  const live = [];

  const connection = await connectRegister({
    dial: () => hub.client,
    clock,
    input: suppliedRegister(),
    onPreAck: (message, connection) => {
      assert.ok(connection.permits); // the provisional connection carries the stream's permits
      early.push(message);
    },
    onMessage: (message) => live.push(message),
  });

  // The protocol lets the hub route a request before the ack (L1-EARLY-REQUESTS): it is served at
  // once, through the provisional connection, not held for the reader.
  assert.deepEqual(early, [request]);
  assert.equal(early[0], request);
  assert.deepEqual(connection.ack, hub.acks[0]);
  assert.equal(hub.acks.length, 1);
  assert.equal(hub.registers.length, 1);

  const later = ServerMessage.create({
    message: {
      $case: 'request',
      request: Request.create({
        id: 'r-2',
        kind: RequestKind.COMMAND,
        type: 'orders.PlaceOrder',
        payload: new TextEncoder().encode('{"id":"o-2"}'),
      }),
    },
  });
  hub.send(later);
  await flush();
  assert.deepEqual(
    live.filter((message) => message.message?.$case === 'request').map((message) => message.message.request.id),
    ['r-2'],
  );

  connection.abort();
});

test('starts the unanswered tally at zero at the ack', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000, echoHeartbeats: false });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });

  clock.advance(4000);
  await flush();

  // The pre-ack Heartbeat is not counted: the ack starts the watch, so three loop writes are three unanswered beats.
  const stopped = await connection.heartbeat.stopped;
  assert.deepEqual(stopped, { kind: 'silent', silence: { sinceLastEchoMs: 4000, unanswered: 3, intervalMs: 1000 } });
  assert.equal(hub.heartbeats.length, 4); // the pre-ack beat plus three loop writes
  assert.equal(clock.pendingTimers(), 0);
  assert.deepEqual(await connection.reader.ended, { kind: 'local-close' }); // the loop closed it
});

test('a third tick 200 ms late keeps the stream open', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000, echoHeartbeats: false });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });

  clock.advance(1000);
  await flush();
  clock.advance(1000);
  await flush();
  clock.jump(1200); // now 3200: the tick due at 3000 has not run, so the next advance runs one late tick
  clock.advance(0);
  await flush();

  // More than three intervals have passed, but only two loop heartbeats are unanswered since the ack.
  assert.equal(clock.pendingTimers(), 1);
  assert.equal(hub.heartbeats.length, 4); // the pre-ack beat plus three loop writes
  assert.equal(hub.client.destroyed, false);

  clock.advance(1000); // the next tick, at 4200, has three unanswered beats
  await flush();
  const stopped = await connection.heartbeat.stopped;
  assert.deepEqual(stopped, { kind: 'silent', silence: { sinceLastEchoMs: 4200, unanswered: 3, intervalMs: 1000 } });
  assert.equal(clock.pendingTimers(), 0);
});

test('a stream end before the ack fails with a typed handshake error', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const pending = connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });
  hub.end();

  const error = await pending.then(
    () => assert.fail('the handshake resolved without a RegisterAck'),
    (reason) => reason,
  );
  assert.ok(error instanceof RegisterHandshakeError);
  assert.equal(error.name, 'RegisterHandshakeError');
  assert.deepEqual(error.end, { kind: 'server-end' });
  assert.equal(clock.pendingTimers(), 0); // no heartbeat loop was started
  assert.deepEqual(hub.heartbeats, []);
});

test('a transport failure before the ack keeps its status on the handshake error', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const pending = connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });
  hub.drop(status.UNAVAILABLE, 'the hub went away');

  const error = await pending.then(
    () => assert.fail('the handshake resolved without a RegisterAck'),
    (reason) => reason,
  );
  assert.ok(error instanceof RegisterHandshakeError);
  assert.equal(error.rejection, undefined); // UNAVAILABLE is an ordinary closure, not a refusal
  assert.equal(isRegisterRefusal(status.UNAVAILABLE), false);
  assert.equal(error.end.kind, 'transport-error');
  assert.equal(error.end.error.code, status.UNAVAILABLE);
  assert.equal(error.end.error.details, 'the hub went away');
  assert.match(error.message, /the hub went away/);
  assert.equal(clock.pendingTimers(), 0);
});

for (const code of [
  status.INVALID_ARGUMENT,
  status.FAILED_PRECONDITION,
  status.ALREADY_EXISTS,
  status.UNAUTHENTICATED,
  status.PERMISSION_DENIED,
]) {
  test(`classifies ${status[code]} as a terminal Register rejection`, { timeout: 5000 }, async () => {
    const clock = fakeClock(0);
    const details = `the hub refused it with ${status[code]}`;
    const hub = scriptedHub().refuseNextRegister(code, details);

    const error = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() }).then(
      () => assert.fail('the handshake resolved with a refused Register'),
      (reason) => reason,
    );

    assert.ok(error instanceof RegisterRejectedError);
    assert.ok(error instanceof RegisterHandshakeError); // the handshake still failed; this is how
    assert.equal(error.name, 'RegisterRejectedError');
    assert.equal(error.rejection.code, code);
    assert.equal(error.rejection.details, details);
    assert.match(error.rejection.message, new RegExp(details));
    assert.equal(error.end.kind, 'transport-error'); // the transport reason is still kept whole
    assert.equal(error.end.error.code, code);
    assert.equal(error.end.error.details, details);
    assert.equal(isRegisterRefusal(code), true);
    assert.match(error.message, new RegExp(`\\(${status[code]}\\)`));
    assert.equal(clock.pendingTimers(), 0); // no loop, no handshake timer left
    assert.deepEqual(hub.heartbeats, []);
  });
}

test('DEADLINE_EXCEEDED before the ack is an ordinary closure, not a rejection', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const pending = connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });
  hub.drop(status.DEADLINE_EXCEEDED, 'registration not confirmed in time');

  const error = await pending.then(
    () => assert.fail('the handshake resolved without a RegisterAck'),
    (reason) => reason,
  );
  assert.ok(error instanceof RegisterHandshakeError);
  assert.equal(error instanceof RegisterRejectedError, false);
  assert.equal(error.rejection, undefined);
  assert.equal(isRegisterRefusal(status.DEADLINE_EXCEEDED), false);
  assert.equal(error.end.error.code, status.DEADLINE_EXCEEDED);
  assert.equal(clock.pendingTimers(), 0);
});

test('bounds the wait for the ack at the protocol 10 s (L1-HANDSHAKE-ACK)', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ silent: true }); // never answers the Register
  const outcome = connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() }).then(
    (value) => ({ ok: true, value }),
    (error) => ({ ok: false, error }),
  );
  let settled = false;
  outcome.then(() => {
    settled = true;
  });

  clock.advance(HANDSHAKE_TIMEOUT_MS - 1);
  await flush();
  assert.equal(settled, false);
  assert.equal(clock.pendingTimers(), 1); // the handshake deadline is still running

  clock.advance(1);
  await flush();
  const result = await outcome;
  assert.equal(result.ok, false);
  const error = result.error;
  assert.ok(error instanceof HandshakeTimeoutError);
  assert.equal(error.name, 'HandshakeTimeoutError');
  assert.equal(error.timeoutMs, HANDSHAKE_TIMEOUT_MS);
  assert.match(error.message, /10s/);
  assert.match(error.message, /L1-HANDSHAKE-ACK/);
  assert.equal(hub.client.destroyed, true); // the timed-out stream is closed
  assert.equal(clock.pendingTimers(), 0); // no deadline and no heartbeat loop
  assert.equal(hub.acks.length, 0);
});

test('discards the pre-ack messages when the handshake times out', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ silent: true });
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'request',
        request: Request.create({
          id: 'r-early',
          kind: RequestKind.COMMAND,
          type: 'orders.PlaceOrder',
          payload: new TextEncoder().encode('{"id":"o-1"}'),
        }),
      },
    }),
  );
  const pending = connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() }).then(
    () => assert.fail('the handshake resolved without a RegisterAck'),
    (reason) => reason,
  );

  clock.advance(HANDSHAKE_TIMEOUT_MS);
  await flush();
  const error = await pending;
  assert.ok(error instanceof HandshakeTimeoutError);
  assert.equal(error.preAck, undefined); // the early request is discarded, not handed to the caller
  assert.equal(clock.pendingTimers(), 0);
});

test('clears the handshake deadline when the ack arrives', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub();
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });

  assert.equal(clock.pendingTimers(), 1); // the heartbeat loop only; the deadline is cleared

  connection.abort();
  assert.equal(clock.pendingTimers(), 0);
});

test('delivers the messages after the ack through the reader', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const seen = [];
  const connection = await connectRegister({
    dial: () => hub.client,
    clock,
    input: suppliedRegister(),
    onMessage: (message) => seen.push(message),
  });

  // The hub echoed the Register's Heartbeat after the ack; only the reader consumes the stream now.
  await flush();
  assert.deepEqual(seen, [
    ServerMessage.create({ message: { $case: 'heartbeat', heartbeat: Heartbeat.create({ sentAtMs: 0n }) } }),
  ]);

  connection.abort();
});

test('feeds the heartbeat loop every echo the reader delivers', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });

  // Six intervals of unanswered writes would make the loop close a stream whose echoes were not fed.
  for (let interval = 0; interval < 6; interval += 1) {
    clock.advance(1000);
    await flush();
  }
  assert.equal(hub.client.destroyed, false);
  assert.equal(clock.pendingTimers(), 1); // the loop is still running

  connection.abort();
  assert.equal(clock.pendingTimers(), 0);
});

test('a heartbeat loop that cannot start closes the stream', { timeout: 5000 }, async () => {
  const hub = scriptedHub();
  let timers = 0;
  const flakyClock = {
    now: () => 0,
    setTimeout: () => {
      timers += 1;
      if (timers > 1) {
        throw new Error('the clock is broken'); // the handshake deadline works; the loop's timer does not
      }
      return timers;
    },
    clearTimeout: () => {},
  };

  const error = await connectRegister({ dial: () => hub.client, clock: flakyClock, input: suppliedRegister() }).then(
    () => assert.fail('the handshake resolved with a broken clock'),
    (reason) => reason,
  );
  assert.equal(error.message, 'the clock is broken'); // the programming error is not rewritten
  assert.equal(hub.acks.length, 1); // the ack had arrived; only the loop failed
  assert.equal(hub.client.destroyed, true); // the failed stream is not left open
});

test('shutdown announces an empty Register, stops the loop, half-closes, then waits for the end', {
  timeout: 5000,
}, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });
  assert.deepEqual(
    hub.received.map((message) => message.message?.$case),
    ['register', 'heartbeat'],
  );

  const shutting = connection.shutdown();
  await flush();

  // The deregistration Register and the Heartbeat that must follow it go out before the half-close.
  assert.deepEqual(
    hub.received.map((message) => message.message?.$case),
    ['register', 'heartbeat', 'register', 'heartbeat'],
  );
  assert.deepEqual(
    hub.registers[1],
    Register.create({
      ...suppliedRegister(),
      commandTypes: [],
      queryTypes: [],
      sharedQueryTypes: [],
      subscriptionQueryTypes: [],
      contracts: [],
      eventContracts: [],
    }),
  );
  assert.deepEqual(hub.heartbeats.at(-1), Heartbeat.create({ sentAtMs: 0n }));
  await hub.halfClosed; // our side is half-closed; the hub has not finished its side yet
  assert.equal(clock.pendingTimers(), 1); // the bounded wait; the heartbeat loop's timer is gone
  assert.deepEqual(await connection.heartbeat.stopped, { kind: 'stopped' });

  hub.end();
  await shutting;
  assert.equal(clock.pendingTimers(), 0);
  assert.deepEqual(await connection.reader.ended, { kind: 'server-end' });
});

test('pins the protocol shutdown bounds', () => {
  assert.equal(HANDSHAKE_TIMEOUT_MS, 10_000); // L1-HANDSHAKE-ACK
  assert.equal(DEREGISTER_ACK_TIMEOUT_MS, 1000); // the empty Register's ack wait
  assert.equal(SHUTDOWN_CLOSE_TIMEOUT_MS, 2000); // the wait for the hub to finish its side
});

test('shutdown half-closes only after the empty Register is acknowledged', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 3000, heartbeatTimeoutMs: 10_000 });
  const seen = [];
  let halfClosed = false;
  hub.halfClosed.then(() => {
    halfClosed = true;
  });
  const connection = await connectRegister({
    dial: () => hub.client,
    clock,
    input: suppliedRegister(),
    onMessage: (message) => seen.push(message),
  });
  hub.holdRegisters(); // the empty Register is read but its ack is withheld

  const shutting = connection.shutdown();
  await flush();
  assert.equal(hub.received.length, 4); // the empty Register and its Heartbeat were written
  assert.equal(hub.registers.length, 1); // the ack is outstanding, so the hub took no second Register
  assert.equal(halfClosed, false); // and our side is still open
  assert.equal(clock.pendingTimers(), 2); // the heartbeat loop and the 1 s ack bound

  hub.releaseRegisters();
  await flush();
  assert.equal(hub.registers.length, 2);
  assert.equal(halfClosed, true); // the ack was read before the half-close
  assert.equal(seen.filter((message) => message.message?.$case === 'registerAck').length, 1); // the reader saw it
  assert.equal(clock.pendingTimers(), 1); // only the bounded wait for the hub's side

  hub.end();
  await shutting;
  assert.equal(clock.pendingTimers(), 0);
});

test('shutdown goes on after the 1 s bound when the ack never comes', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 3000, heartbeatTimeoutMs: 10_000 });
  const reported = [];
  let halfClosed = false;
  hub.halfClosed.then(() => {
    halfClosed = true;
  });
  const connection = await connectRegister({
    dial: () => hub.client,
    clock,
    input: suppliedRegister(),
    onDeregisterTimeout: (timeoutMs) => reported.push(timeoutMs),
  });
  hub.holdRegisters(); // never released: the hub stays silent about the empty Register

  const shutting = connection.shutdown();
  let settled = false;
  shutting.then(() => {
    settled = true;
  });
  await flush();
  assert.equal(halfClosed, false);

  clock.advance(DEREGISTER_ACK_TIMEOUT_MS - 1);
  await flush();
  assert.equal(halfClosed, false); // still inside the bound
  assert.deepEqual(reported, []);

  clock.advance(1);
  await flush();
  assert.deepEqual(reported, [DEREGISTER_ACK_TIMEOUT_MS]); // the missed ack is reported, not hidden
  assert.equal(halfClosed, true); // the half-close goes on after the bound
  assert.equal(settled, false); // the 2 s wait for the hub's side starts now
  assert.equal(clock.pendingTimers(), 1);

  clock.advance(SHUTDOWN_CLOSE_TIMEOUT_MS);
  await flush();
  await shutting;
  assert.equal(settled, true);
  assert.equal(hub.client.destroyed, true); // the hub never ended it; the client closed the stream
  assert.equal(clock.pendingTimers(), 0);
});

test('shutdown is idempotent and sends the empty Register once', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });

  const first = connection.shutdown();
  const second = connection.shutdown();
  assert.equal(first, second); // one promise, resolved once
  await flush();
  assert.equal(hub.registers.length, 2);
  assert.equal(hub.received.length, 4);

  hub.end();
  await Promise.all([first, second]);
  assert.equal(hub.registers.length, 2);
  assert.equal(clock.pendingTimers(), 0);
});

test('shutdown closes the stream when the hub does not finish it within the bound', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });

  const shutting = connection.shutdown();
  await hub.halfClosed;
  let settled = false;
  shutting.then(() => {
    settled = true;
  });

  clock.advance(SHUTDOWN_CLOSE_TIMEOUT_MS - 1);
  await flush();
  assert.equal(settled, false);
  assert.equal(clock.pendingTimers(), 1);

  clock.advance(1);
  await flush();
  await shutting;
  assert.equal(hub.client.destroyed, true); // the hub never ended; the client cancelled the RPC
  assert.equal(clock.pendingTimers(), 0);
});

test('shutdown after the stream already ended resolves without writing', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });
  const written = hub.received.length;

  hub.end();
  await connection.reader.ended;
  assert.equal((await connection.heartbeat.stopped).kind, 'stream-end');

  await connection.shutdown();
  await connection.shutdown();
  assert.equal(hub.received.length, written); // nothing was written after the end
  assert.equal(clock.pendingTimers(), 0);
});

test('shutdown after the stream was dropped resolves without writing', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });
  const written = hub.received.length;

  hub.drop(status.UNAVAILABLE, 'the hub went away');
  await connection.reader.ended;

  await connection.shutdown();
  assert.equal(hub.received.length, written);
  assert.equal(hub.client.destroyed, true);
  assert.equal(clock.pendingTimers(), 0);
});

test('abort closes the stream abruptly and is idempotent', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });

  connection.abort();
  connection.abort();

  assert.equal(hub.client.destroyed, true);
  assert.deepEqual(await connection.reader.ended, { kind: 'local-close' });
});

test('deregister announces the empty Register and leaves the stream open for a drain', {
  timeout: 5000,
}, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });

  await connection.deregister();
  assert.deepEqual(
    hub.received.map((message) => message.message?.$case),
    ['register', 'heartbeat', 'register', 'heartbeat'],
  );
  assert.deepEqual(hub.registers[1].commandTypes, []);
  assert.deepEqual(hub.registers[1].contracts, []);
  // Nothing is ended yet: the stream still writes and its heartbeat loop still ticks.
  assert.equal(hub.client.destroyed, false);
  const beats = hub.heartbeats.length;
  clock.advance(1000);
  await flush();
  assert.equal(hub.heartbeats.length, beats + 1);

  const closing = connection.close();
  await hub.halfClosed; // our side is half-closed only now
  hub.end();
  await closing;
  assert.deepEqual(await connection.reader.ended, { kind: 'server-end' });
});

test('close alone stops the heartbeat and half-closes without a Register', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const connection = await connectRegister({ dial: () => hub.client, clock, input: suppliedRegister() });
  const written = hub.received.length;

  const closing = connection.close();
  await hub.halfClosed;
  assert.equal(hub.received.length, written); // no empty Register was written
  assert.deepEqual(await connection.heartbeat.stopped, { kind: 'stopped' });

  hub.end();
  await closing;
  assert.deepEqual(await connection.reader.ended, { kind: 'server-end' });
});

test('a notice hook that throws is reported and the stream goes on', { timeout: 5000 }, async () => {
  const clock = fakeClock(1000);
  const hub = scriptedHub();
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, options) => warnings.push({ warning: String(warning), ...options });
  const messages = [];
  try {
    const connection = await connectRegister({
      dial: () => hub.client,
      clock,
      input: suppliedRegister(),
      onMessage: (message) => messages.push(message.message?.$case),
      onNotice: () => {
        throw new Error('the notice hook broke');
      },
    });
    hub.notify({ type: 'orders.PlaceOrder', payloadVersion: 1 });
    hub.send(ServerMessage.create({ message: { $case: 'cancel', cancel: { requestId: 'r-1' } } }));
    for (let i = 0; i < 20 && !messages.includes('cancel'); i += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    assert.ok(messages.includes('cancel'), 'the stream still reads after the failed notice');
    assert.ok(!messages.includes('notice'), 'the notice never reaches onMessage');
    const reported = warnings.filter((w) => w.code === 'SNODRA_NOTICE');
    assert.equal(reported.length, 1);
    assert.match(reported[0].warning, /a Notice frame could not be handled; dropped/);
    assert.match(reported[0].detail, /Error: the notice hook broke/);
    connection.abort();
  } finally {
    process.emitWarning = original;
  }
});

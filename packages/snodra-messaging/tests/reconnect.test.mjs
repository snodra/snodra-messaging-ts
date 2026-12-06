import assert from 'node:assert/strict';
import test from 'node:test';
import { status } from '@grpc/grpc-js';
import { Credentials, Register } from '../dist/hubpb/hub.js';
import { RECONNECT_BACKOFF_MAX_MS, RECONNECT_BACKOFF_MIN_MS } from '../dist/internal/backoff.js';
import { HANDSHAKE_TIMEOUT_MS, SHUTDOWN_CLOSE_TIMEOUT_MS } from '../dist/internal/connection.js';
import { reconnectHub } from '../dist/internal/reconnect.js';
import { fakeClock } from './fake-clock.mjs';
import { scriptedHub } from './scripted-hub.mjs';

// The scripted hub answers in microtasks; one macrotask turn lets every answer land.
async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

function input() {
  return {
    serviceName: 'orders-service',
    instanceId: 'i-1',
    commandTypes: ['orders.PlaceOrder'],
    clientVersion: 'snodra-messaging/0.0.0',
  };
}

// One fresh scripted hub, and therefore one fresh stream, per dial: a reconnect must dial again.
function hubFarm(options, prepare) {
  const hubs = [];
  const dial = () => {
    const hub = scriptedHub(options);
    prepare?.(hub, hubs.length);
    hubs.push(hub);
    return hub.client;
  };
  return { hubs, dial };
}

test('connects at once and keeps one registered stream', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ heartbeatIntervalMs: 1000 });
  const connections = [];
  const reconnecting = reconnectHub({
    dial,
    clock,
    input: input(),
    random: () => 0.5,
    onConnect: (connection) => connections.push(connection),
  });

  const first = await reconnecting.ready;
  assert.ok(first !== undefined);
  assert.equal(reconnecting.attempts, 1);
  assert.equal(hubs.length, 1);
  assert.deepEqual(
    hubs[0].received.map((message) => message.message?.$case),
    ['register', 'heartbeat'],
  );
  assert.deepEqual(hubs[0].registers, [Register.create(input())]);
  assert.equal(connections.length, 1);
  assert.equal(reconnecting.current, first);
  assert.equal(clock.pendingTimers(), 1); // the heartbeat loop only

  reconnecting.abort();
  assert.deepEqual(await reconnecting.done, { kind: 'aborted' });
  assert.equal(clock.pendingTimers(), 0);
  assert.equal(reconnecting.current, undefined);
});

test('reconnects after a non-refusal transport error with a fresh Register, reader and heartbeat', {
  timeout: 5000,
}, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ heartbeatIntervalMs: 1000 });
  const ends = [];
  const delays = [];
  const connections = [];
  const reconnecting = reconnectHub({
    dial,
    clock,
    input: input(),
    random: () => 0.5,
    onEnd: (end) => ends.push(end),
    onBackoff: (delayMs) => delays.push(delayMs),
    onConnect: (connection) => connections.push(connection),
  });
  const first = await reconnecting.ready;
  assert.ok(first !== undefined);

  hubs[0].drop(status.UNAVAILABLE, 'the hub went away');
  await first.reader.ended;
  await flush();

  // UNAVAILABLE is an ordinary closure: the first wait is the floor jittered by 0.5 (±20 %).
  assert.equal(ends.length, 1);
  assert.equal(ends[0].kind, 'transport-error');
  assert.equal(ends[0].error.code, status.UNAVAILABLE);
  assert.deepEqual(delays, [500]);
  assert.equal(reconnecting.current, undefined); // between attempts
  assert.equal(hubs.length, 1); // nothing dials before the wait elapses
  assert.equal(clock.pendingTimers(), 1); // the backoff timer
  assert.deepEqual(await first.heartbeat.stopped, {
    kind: 'stream-end',
    end: ends[0],
  });

  clock.advance(500);
  await flush();

  // The new attempt is a fresh stream, Register, reader and heartbeat; the old ones stay behind.
  assert.equal(hubs.length, 2);
  assert.equal(reconnecting.attempts, 2);
  const second = reconnecting.current;
  assert.ok(second !== undefined);
  assert.notEqual(second, first);
  assert.notEqual(second.reader, first.reader);
  assert.notEqual(second.heartbeat, first.heartbeat);
  assert.notEqual(second.ack, undefined);
  assert.equal(connections.length, 2);
  assert.deepEqual(
    hubs[1].received.map((message) => message.message?.$case),
    ['register', 'heartbeat'],
  );
  assert.deepEqual(hubs[1].registers, hubs[0].registers); // the same fields, a fresh message
  assert.notEqual(hubs[1].registers[0], hubs[0].registers[0]);
  assert.equal(hubs[1].registers[0].serviceName, 'orders-service');
  assert.equal(clock.pendingTimers(), 1); // the new heartbeat loop

  reconnecting.abort();
  assert.deepEqual(await reconnecting.done, { kind: 'aborted' });
  assert.equal(clock.pendingTimers(), 0);
});

test('a successful ack resets the wait to the floor', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ heartbeatIntervalMs: 1000 });
  const delays = [];
  const reconnecting = reconnectHub({
    dial,
    clock,
    input: input(),
    random: () => 0.5,
    onBackoff: (delayMs) => delays.push(delayMs),
  });
  await reconnecting.ready;

  // Two closures of acknowledged streams: each is an ordinary reconnect from the floor, because
  // the ack before it proved the hub healthy (protocol.md, "Reconnect and backoff").
  for (let round = 0; round < 2; round += 1) {
    hubs.at(-1).end();
    await flush();
    assert.equal(delays.at(-1), 500);
    clock.advance(500);
    await flush();
  }
  assert.deepEqual(delays, [500, 500]);
  assert.equal(hubs.length, 3);
  assert.equal(reconnecting.attempts, 3);

  reconnecting.abort();
  await reconnecting.done;
});

test('consecutive failed attempts grow the jittered wait to the cap and keep it there', {
  timeout: 5000,
}, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ silent: true }); // never answers the Register
  const delays = [];
  const failures = [];
  const reconnecting = reconnectHub({
    dial,
    clock,
    input: input(),
    random: () => 0.5, // jitter factor 1.0 below the cap, 0.9 at it
    onBackoff: (delayMs, count) => {
      delays.push(delayMs);
      failures.push(count);
    },
  });
  await flush();
  assert.equal(hubs.length, 1);
  assert.equal(clock.pendingTimers(), 1); // the handshake deadline

  const expected = [500, 1000, 2000, 4000, 4500];
  for (const [index, delayMs] of expected.entries()) {
    clock.advance(HANDSHAKE_TIMEOUT_MS);
    await flush();
    assert.equal(delays.length, failures.length);
    assert.equal(delays.at(-1), delayMs);
    // Inside the reference bounds: ±20 % of the base, never above the cap; at the cap 80-100 %.
    assert.ok(delays.at(-1) >= RECONNECT_BACKOFF_MIN_MS * 0.8);
    assert.ok(delays.at(-1) <= RECONNECT_BACKOFF_MAX_MS);
    assert.equal(hubs.length, index + 1); // no dial before the wait
    clock.advance(delayMs);
    await flush();
    assert.equal(hubs.length, index + 2); // the next attempt dialled
  }
  assert.deepEqual(failures, [1, 2, 3, 4, 5]);
  assert.equal(reconnecting.attempts, 6);

  reconnecting.abort();
  await reconnecting.done;
  assert.equal(clock.pendingTimers(), 0);
});

test('reconnects when the heartbeat loop finds the hub silent', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ heartbeatIntervalMs: 1000, echoHeartbeats: false });
  const ends = [];
  const delays = [];
  const reconnecting = reconnectHub({
    dial,
    clock,
    input: input(),
    random: () => 0.5,
    onEnd: (end) => ends.push(end),
    onBackoff: (delayMs) => delays.push(delayMs),
  });
  const first = await reconnecting.ready;
  assert.ok(first !== undefined);

  // The third unanswered beat plus more than three intervals closes the stream at 4000 ms.
  clock.advance(4000);
  await flush();
  assert.deepEqual(ends, [{ kind: 'local-close' }]);
  assert.equal((await first.heartbeat.stopped).kind, 'silent');
  assert.deepEqual(delays, [500]);
  assert.equal(hubs.length, 1);
  assert.equal(clock.pendingTimers(), 1); // the backoff timer; the silent loop's timer is gone

  clock.advance(500);
  await flush();
  assert.equal(hubs.length, 2);
  assert.equal(reconnecting.attempts, 2);
  assert.deepEqual(
    hubs[1].received.map((message) => message.message?.$case),
    ['register', 'heartbeat'],
  );
  assert.equal(clock.pendingTimers(), 1); // the new heartbeat loop

  reconnecting.abort();
  await reconnecting.done;
});

test('every refused Register is retried at 80-100 % of the cap and its rejection is kept', {
  timeout: 5000,
}, async () => {
  for (const code of [
    status.ALREADY_EXISTS,
    status.INVALID_ARGUMENT,
    status.FAILED_PRECONDITION,
    status.UNAUTHENTICATED,
    status.PERMISSION_DENIED,
  ]) {
    const clock = fakeClock(0);
    const { hubs, dial } = hubFarm({}, (hub, index) => {
      if (index === 0) {
        hub.refuseNextRegister(code, `refused with ${status[code]}`);
      }
    });
    const delays = [];
    const reconnecting = reconnectHub({
      dial,
      clock,
      input: input(),
      random: () => 0.5,
      onBackoff: (delayMs) => delays.push(delayMs),
    });
    let stopped = false;
    void reconnecting.done.then(() => {
      stopped = true;
    });
    await flush();

    // The refusal is kept for `lastRejection`, the wait is the cap jittered by 0.5 (90 %), and
    // the loop is still alive: L1-REJECTION retries all five codes.
    assert.equal(reconnecting.lastRejection?.code, code, status[code]);
    assert.equal(reconnecting.lastRejection?.details, `refused with ${status[code]}`);
    assert.equal(reconnecting.currentRejection?.code, code, status[code]);
    assert.deepEqual(delays, [4500], status[code]);
    assert.equal(hubs.length, 1, status[code]);
    assert.equal(stopped, false, status[code]);
    assert.equal(clock.pendingTimers(), 1, status[code]); // the cap wait

    clock.advance(4499);
    await flush();
    assert.equal(hubs.length, 1, status[code]);
    clock.advance(1);
    await flush();
    assert.equal(hubs.length, 2, status[code]);
    assert.equal(reconnecting.attempts, 2, status[code]);
    assert.ok(reconnecting.current !== undefined, status[code]);
    assert.equal(reconnecting.currentRejection, undefined, status[code]); // the ack cleared it
    assert.equal(reconnecting.lastRejection?.code, code, status[code]); // the public one stays
    assert.equal(stopped, false, status[code]);

    reconnecting.abort();
    await reconnecting.done;
  }
});

test('a refusal that ends an acknowledged stream is retried at the cap too', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ heartbeatIntervalMs: 1000 });
  const delays = [];
  const reconnecting = reconnectHub({
    dial,
    clock,
    input: input(),
    random: () => 0.5,
    onBackoff: (delayMs) => delays.push(delayMs),
  });
  assert.ok((await reconnecting.ready) !== undefined);

  hubs[0].drop(status.FAILED_PRECONDITION, 'a contract is live with another schema');
  await flush();

  assert.equal(reconnecting.lastRejection.code, status.FAILED_PRECONDITION);
  assert.equal(reconnecting.lastRejection.details, 'a contract is live with another schema');
  assert.deepEqual(delays, [4500]);
  assert.equal(hubs.length, 1);
  assert.equal(clock.pendingTimers(), 1);

  clock.advance(4500);
  await flush();
  assert.equal(hubs.length, 2);
  assert.equal(reconnecting.attempts, 2);
  assert.ok(reconnecting.current !== undefined);
  assert.equal(reconnecting.lastRejection.code, status.FAILED_PRECONDITION); // never cleared

  reconnecting.abort();
  await reconnecting.done;
});

test('a certificate-expired close is an ordinary reconnect at the floor, not a refusal', {
  timeout: 5000,
}, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ heartbeatIntervalMs: 1000 });
  const delays = [];
  const reconnecting = reconnectHub({
    dial,
    clock,
    input: input(),
    presentsCertificate: true,
    random: () => 0.5,
    onBackoff: (delayMs) => delays.push(delayMs),
  });
  assert.ok((await reconnecting.ready) !== undefined);

  hubs[0].drop(status.UNAUTHENTICATED, 'certificate expired');
  await flush();

  // L1-MTLS: the certificate's notAfter close is an ordinary closure, never a refusal.
  assert.equal(reconnecting.lastRejection, undefined);
  assert.equal(reconnecting.currentRejection, undefined);
  assert.deepEqual(delays, [500]); // the floor, not the cap
  assert.equal(hubs.length, 1);
  assert.equal(clock.pendingTimers(), 1);

  clock.advance(500);
  await flush();
  assert.equal(hubs.length, 2);
  assert.equal(reconnecting.attempts, 2);
  assert.equal(reconnecting.lastRejection, undefined);

  reconnecting.abort();
  await reconnecting.done;
});

test('another UNAUTHENTICATED close with a certificate, and the text without one, stay refusals', {
  timeout: 5000,
}, async () => {
  for (const { presentsCertificate, details } of [
    { presentsCertificate: true, details: 'the token expired' },
    { presentsCertificate: false, details: 'certificate expired' },
  ]) {
    const clock = fakeClock(0);
    const { hubs, dial } = hubFarm({ heartbeatIntervalMs: 1000 });
    const delays = [];
    const reconnecting = reconnectHub({
      dial,
      clock,
      input: input(),
      presentsCertificate,
      random: () => 0.5,
      onBackoff: (delayMs) => delays.push(delayMs),
    });
    assert.ok((await reconnecting.ready) !== undefined);

    hubs[0].drop(status.UNAUTHENTICATED, details);
    await flush();
    assert.equal(reconnecting.lastRejection?.code, status.UNAUTHENTICATED, details);
    assert.deepEqual(delays, [4500], details); // the cap
    reconnecting.abort();
    await reconnecting.done;
  }
});

test('an UNAUTHENTICATED refusal retires the token it presented; PERMISSION_DENIED keeps it', {
  timeout: 5000,
}, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ heartbeatIntervalMs: 1000 });
  const invalidated = [];
  const credentials = {
    kind: 'jwt',
    forRegister: async () => Credentials.create({ kind: { $case: 'jwt', jwt: 'token-1' } }),
    latest: () => undefined,
    invalidate: (presented) => invalidated.push(presented?.kind?.jwt),
    follow: () => () => {},
    status: () => ({ tokenExpiresAt: undefined, lastTokenError: undefined, tokenFetches: 1 }),
    close: () => {},
  };
  const reconnecting = reconnectHub({
    dial,
    clock,
    input: input(),
    credentials,
    random: () => 0.5,
  });
  assert.ok((await reconnecting.ready) !== undefined);

  hubs[0].drop(status.UNAUTHENTICATED, 'the token expired');
  await flush();
  assert.deepEqual(invalidated, ['token-1']);
  clock.advance(RECONNECT_BACKOFF_MAX_MS);
  await flush();
  assert.equal(hubs.length, 2);

  hubs[1].drop(status.PERMISSION_DENIED, 'no ACL entry');
  await flush();
  assert.deepEqual(invalidated, ['token-1']); // a new token would not help

  reconnecting.abort();
  await reconnecting.done;
});

test('exports the first ack values of every attempt, including a new hub id', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ hubId: 'hub-1', heartbeatIntervalMs: 1000 });
  const acks = [];
  const reconnecting = reconnectHub({
    dial,
    clock,
    input: input(),
    random: () => 0.5,
    onConnect: (connection) => acks.push(connection.ack),
  });
  await reconnecting.ready;
  hubs[0].end();
  await flush();
  clock.advance(500);
  await flush();
  assert.equal(acks.length, 2);
  assert.equal(acks[0].hubId, 'hub-1');
  assert.equal(acks[1].hubId, 'hub-1'); // the same configured hub, a fresh RegisterAck

  reconnecting.abort();
  await reconnecting.done;
});

test('shutdown during a backoff clears the timer and never dials again', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ heartbeatIntervalMs: 1000 });
  const delays = [];
  const reconnecting = reconnectHub({
    dial,
    clock,
    input: input(),
    random: () => 0.5,
    onBackoff: (delayMs) => delays.push(delayMs),
  });
  const first = await reconnecting.ready;
  assert.ok(first !== undefined);
  hubs[0].end();
  await first.reader.ended;
  await flush();
  assert.deepEqual(delays, [500]);
  assert.equal(clock.pendingTimers(), 1); // the backoff timer

  await reconnecting.shutdown();

  assert.equal(clock.pendingTimers(), 0); // no timer
  assert.deepEqual(await reconnecting.done, { kind: 'shutdown' });
  assert.equal(reconnecting.current, undefined);
  assert.equal(hubs[0].client.readableEnded, true); // the ended stream is not read again
  assert.equal((await first.heartbeat.stopped).kind, 'stream-end');

  clock.advance(RECONNECT_BACKOFF_MAX_MS * 10);
  await flush();
  assert.equal(hubs.length, 1); // the cancelled wait never dialled
  assert.equal(clock.pendingTimers(), 0);
});

test('abort during a backoff cancels the timer and leaves nothing scheduled', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ heartbeatIntervalMs: 1000 });
  const reconnecting = reconnectHub({ dial, clock, input: input(), random: () => 0.5 });
  const first = await reconnecting.ready;
  assert.ok(first !== undefined);
  hubs[0].end();
  await first.reader.ended;
  await flush();
  assert.equal(clock.pendingTimers(), 1);

  reconnecting.abort();
  reconnecting.abort(); // idempotent
  assert.deepEqual(await reconnecting.done, { kind: 'aborted' });

  assert.equal(clock.pendingTimers(), 0);
  clock.advance(RECONNECT_BACKOFF_MAX_MS * 10);
  await flush();
  assert.equal(hubs.length, 1);
});

test('shutdown during a handshake cancels the attempt and leaves no timer or stream', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ silent: true }); // the Register is never acknowledged
  const reconnecting = reconnectHub({ dial, clock, input: input(), random: () => 0.5 });
  await flush();
  assert.equal(hubs.length, 1);
  assert.equal(clock.pendingTimers(), 1); // the 10 s handshake deadline

  await reconnecting.shutdown();

  assert.equal(clock.pendingTimers(), 0); // the deadline was cleared by the cancelled attempt
  assert.deepEqual(await reconnecting.done, { kind: 'shutdown' });
  assert.equal(await reconnecting.ready, undefined); // stopped before any ack
  assert.equal(reconnecting.attempts, 1);
  assert.equal(hubs[0].client.destroyed, true); // the handshaking stream was cancelled

  clock.advance(HANDSHAKE_TIMEOUT_MS * 2);
  await flush();
  assert.equal(hubs.length, 1);
  assert.equal(clock.pendingTimers(), 0);
});

test('shutdown bounds the wait for the hub side at the protocol 2 s, through the reconnect loop', {
  timeout: 5000,
}, async () => {
  const clock = fakeClock(0);
  const { hubs, dial } = hubFarm({ heartbeatIntervalMs: 1000 });
  const reconnecting = reconnectHub({ dial, clock, input: input(), random: () => 0.5 });
  await reconnecting.ready;

  const shutting = reconnecting.shutdown();
  await hubs[0].halfClosed; // the empty Register was acknowledged and our side is half-closed
  let settled = false;
  shutting.then(() => {
    settled = true;
  });

  assert.equal(SHUTDOWN_CLOSE_TIMEOUT_MS, 2000); // the bound the earlier review found unpinned
  clock.advance(SHUTDOWN_CLOSE_TIMEOUT_MS - 1);
  await flush();
  assert.equal(settled, false);
  assert.equal(clock.pendingTimers(), 1);

  clock.advance(1);
  await flush();
  await shutting;
  assert.equal(settled, true);
  assert.equal(hubs[0].client.destroyed, true); // the hub never ended it; the client closed the stream
  assert.equal(clock.pendingTimers(), 0);
  assert.deepEqual(await reconnecting.done, { kind: 'shutdown' });
});

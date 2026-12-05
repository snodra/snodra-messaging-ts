import assert from 'node:assert/strict';
import test from 'node:test';
import { status } from '@grpc/grpc-js';
import { ClientMessage, Heartbeat, Register, ServerMessage } from '../dist/hubpb/hub.js';
import { startHeartbeat } from '../dist/internal/heartbeat.js';
import { openDuplex } from '../dist/internal/transport.js';
import { fakeClock } from './fake-clock.mjs';
import { scriptedHub } from './scripted-hub.mjs';

function registerMessage() {
  return ClientMessage.create({
    message: {
      $case: 'register',
      register: Register.create({ serviceName: 'orders-service', instanceId: 'i-1', initialPermits: 10 }),
    },
  });
}

// The scripted hub answers in microtasks; one macrotask turn lets every answer land.
async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

// One acknowledged stream driven by the loop's own reader, the shape the next slice will reuse.
async function liveHub(duplex, loop, seen = []) {
  return (async () => {
    for await (const message of duplex) {
      seen.push(message);
      loop.noteServerMessage(message);
    }
  })();
}

test('writes the first heartbeat one interval after the ack, then at the cadence', { timeout: 5000 }, async () => {
  const clock = fakeClock(1000);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const duplex = openDuplex(() => hub.client);

  duplex.send(registerMessage());
  await duplex[Symbol.asyncIterator]().next(); // the RegisterAck starts the loop
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 10_000 });
  const reading = liveHub(duplex, loop);

  clock.advance(999);
  await flush();
  assert.deepEqual(hub.heartbeats, []);

  clock.advance(1);
  await flush();
  assert.deepEqual(hub.heartbeats, [Heartbeat.create({ sentAtMs: 2000n })]);

  clock.advance(2000);
  await flush();
  assert.deepEqual(
    hub.heartbeats.map((h) => h.sentAtMs),
    [2000n, 3000n, 4000n],
  );

  loop.stop();
  duplex.close();
  await reading;
  assert.equal(clock.pendingTimers(), 0);
});

test('counts a heartbeat written after the ack toward unanswered', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000, echoHeartbeats: false });
  const duplex = openDuplex(() => hub.client);
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 10_000 }); // the ack starts the watch
  const reading = liveHub(duplex, loop);
  duplex.send(ClientMessage.create({ message: { $case: 'heartbeat', heartbeat: Heartbeat.create({ sentAtMs: 0n }) } })); // a later Register's
  loop.noteHeartbeatSent();

  clock.advance(4000);
  await reading;

  assert.deepEqual(await loop.stopped, {
    kind: 'silent',
    silence: { sinceLastEchoMs: 4000, unanswered: 4, intervalMs: 1000 },
  });
  assert.equal(hub.heartbeats.length, 4); // the external one plus three loop writes
  assert.equal(clock.pendingTimers(), 0);
});

test('the echo carries sent_at_ms unchanged and revives the silence watch', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const duplex = openDuplex(() => hub.client);

  duplex.send(registerMessage());
  const iterator = duplex[Symbol.asyncIterator]();
  await iterator.next(); // the RegisterAck
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 10_000 });
  const seen = [];
  const reading = liveHub(duplex, loop, seen);

  clock.advance(1000);
  await flush();
  assert.deepEqual(hub.heartbeats, [Heartbeat.create({ sentAtMs: 1000n })]);
  const firstEcho = ServerMessage.create({
    message: { $case: 'heartbeat', heartbeat: Heartbeat.create({ sentAtMs: 1000n }) },
  });
  assert.deepEqual(
    seen.filter((message) => message.message?.$case === 'heartbeat'),
    [firstEcho],
  );

  for (let tick = 0; tick < 5; tick += 1) {
    clock.advance(1000);
    await flush();
  }
  assert.equal(hub.heartbeats.length, 6);
  assert.deepEqual(
    seen
      .filter((message) => message.message?.$case === 'heartbeat')
      .map((message) => message.message.heartbeat.sentAtMs),
    hub.heartbeats.map((heartbeat) => heartbeat.sentAtMs),
  );
  assert.equal(clock.pendingTimers(), 1); // still running

  loop.stop();
  duplex.close();
  await reading;
  assert.equal(clock.pendingTimers(), 0);
});

test('an unechoing hub is silent at four intervals, never at three', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000, echoHeartbeats: false });
  const duplex = openDuplex(() => hub.client);
  let observed;
  const loop = startHeartbeat({
    duplex,
    clock,
    intervalMs: 1000,
    timeoutMs: 10_000,
    onSilent: (silence) => {
      observed = silence;
    },
  });
  const reading = liveHub(duplex, loop);

  clock.advance(3000);
  await flush();
  assert.equal(hub.heartbeats.length, 3); // three unanswered, three intervals: not silent yet
  assert.equal(clock.pendingTimers(), 1);

  clock.advance(999);
  await flush();
  assert.equal(hub.heartbeats.length, 3);
  assert.equal(clock.pendingTimers(), 1);

  clock.advance(1);
  await reading;
  assert.deepEqual(await loop.stopped, {
    kind: 'silent',
    silence: { sinceLastEchoMs: 4000, unanswered: 3, intervalMs: 1000 },
  });
  assert.deepEqual(observed, { sinceLastEchoMs: 4000, unanswered: 3, intervalMs: 1000 });
  assert.equal(clock.pendingTimers(), 0);
  assert.equal(hub.client.destroyed, true); // the loop closed the duplex itself
});

test('a late tick with a long gap and fewer than three unanswered beats stays open', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const duplex = openDuplex(() => hub.client);
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 10_000 });
  const reading = liveHub(duplex, loop);

  clock.advance(1000);
  await flush();
  assert.deepEqual(hub.heartbeats, [Heartbeat.create({ sentAtMs: 1000n })]); // echo reset, unanswered 0

  clock.jump(5000); // now 6000; the timer due at 2000 has not run, so this is one blocked/late tick
  assert.equal(clock.pendingTimers(), 1);
  clock.advance(0);
  await flush();

  // More than three intervals have passed, but only the 1000 ms beat is unanswered, not three.
  assert.deepEqual(hub.heartbeats, [Heartbeat.create({ sentAtMs: 1000n }), Heartbeat.create({ sentAtMs: 6000n })]);
  assert.equal(clock.pendingTimers(), 1);

  loop.stop();
  duplex.close();
  await reading;
  assert.equal(clock.pendingTimers(), 0);
});

test('heartbeat_timeout_ms is not the client-side silence threshold', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 2000, echoHeartbeats: false });
  const duplex = openDuplex(() => hub.client);
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 2000 });
  const reading = liveHub(duplex, loop);

  clock.advance(3000); // three intervals have passed; the hub's 2 s eviction window has not made it silent
  await flush();
  assert.equal(hub.heartbeats.length, 3);
  assert.equal(clock.pendingTimers(), 1);

  clock.advance(1000);
  await reading;
  assert.equal((await loop.stopped).kind, 'silent');
  assert.equal(clock.pendingTimers(), 0);
});

test('a late echo does not revive a silent hub', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000, echoHeartbeats: false });
  const duplex = openDuplex(() => hub.client);
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 10_000 });
  const reading = liveHub(duplex, loop);

  clock.advance(4000);
  await flush();
  assert.equal((await loop.stopped).kind, 'silent');

  loop.noteServerMessage(
    ServerMessage.create({
      message: { $case: 'heartbeat', heartbeat: Heartbeat.create({ sentAtMs: 1n }) },
    }),
  );
  assert.equal((await loop.stopped).kind, 'silent');
  await reading;
  assert.equal(clock.pendingTimers(), 0);
});

test('a non-heartbeat server message does not prove the hub alive', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000, echoHeartbeats: false });
  const duplex = openDuplex(() => hub.client);
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 10_000 });
  const reading = liveHub(duplex, loop);

  clock.advance(2000);
  await flush();
  loop.noteServerMessage(
    ServerMessage.create({
      message: { $case: 'registerAck', registerAck: { hubId: 'hub-1', heartbeatIntervalMs: 1000 } },
    }),
  );
  clock.advance(4000); // a bad reset would silence this at 6000 with five beats, not three
  await flush();
  await reading;

  assert.equal((await loop.stopped).kind, 'silent');
  assert.equal(hub.heartbeats.length, 3);
  assert.equal(clock.pendingTimers(), 0);
});

test('the loop stops on a clean server end', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const duplex = openDuplex(() => hub.client);
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 10_000 });
  const reading = liveHub(duplex, loop);

  clock.advance(1000);
  await flush();
  hub.end();
  await reading;

  assert.deepEqual(await loop.stopped, { kind: 'stream-end', end: { kind: 'server-end' } });
  assert.equal(clock.pendingTimers(), 0);
});

test('the loop stops on a transport drop and reports the status', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const duplex = openDuplex(() => hub.client);
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 10_000 });
  const reading = liveHub(duplex, loop);

  hub.drop(status.UNAVAILABLE, 'the hub went away');
  await reading;

  const stopped = await loop.stopped;
  assert.equal(stopped.kind, 'stream-end');
  assert.equal(stopped.end.kind, 'transport-error');
  assert.equal(stopped.end.error.code, status.UNAVAILABLE);
  assert.equal(clock.pendingTimers(), 0);
});

test('the loop stops on a local close', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const duplex = openDuplex(() => hub.client);
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 10_000 });
  const reading = liveHub(duplex, loop);

  clock.advance(1000);
  await flush();
  duplex.close();
  await reading;

  assert.deepEqual(await loop.stopped, { kind: 'stream-end', end: { kind: 'local-close' } });
  assert.equal(clock.pendingTimers(), 0);
});

test('stop() clears the timer and is idempotent', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const duplex = openDuplex(() => hub.client);
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 10_000 });
  const reading = liveHub(duplex, loop);

  loop.stop();
  loop.stop();
  assert.deepEqual(await loop.stopped, { kind: 'stopped' });
  assert.equal(clock.pendingTimers(), 0);

  clock.advance(10_000);
  await flush();
  assert.deepEqual(hub.heartbeats, []); // no heartbeat after the stop
  duplex.close();
  await reading;
});

test('a half-closed stream refuses the heartbeat and stops the loop', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 1000, heartbeatTimeoutMs: 10_000 });
  const duplex = openDuplex(() => hub.client);
  const loop = startHeartbeat({ duplex, clock, intervalMs: 1000, timeoutMs: 10_000 });

  duplex.halfClose(); // shutdown half-closes before the first tick
  clock.advance(1000);
  await flush();

  assert.deepEqual(await loop.stopped, { kind: 'stopped' });
  assert.deepEqual(hub.heartbeats, []);
  assert.equal(clock.pendingTimers(), 0);
  duplex.close();
});

test('a missing heartbeat interval uses the protocol default of 3000 ms', { timeout: 5000 }, async () => {
  const clock = fakeClock(0);
  const hub = scriptedHub({ heartbeatIntervalMs: 3000, heartbeatTimeoutMs: 10_000 });
  const duplex = openDuplex(() => hub.client);
  const loop = startHeartbeat({ duplex, clock, intervalMs: 0, timeoutMs: 0 });
  const reading = liveHub(duplex, loop);

  clock.advance(2999);
  await flush();
  assert.deepEqual(hub.heartbeats, []);
  assert.equal(loop.intervalMs, 3000);

  clock.advance(1);
  await flush();
  assert.deepEqual(hub.heartbeats, [Heartbeat.create({ sentAtMs: 3000n })]);

  loop.stop();
  duplex.close();
  await reading;
  assert.equal(clock.pendingTimers(), 0);
});

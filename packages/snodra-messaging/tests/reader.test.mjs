import assert from 'node:assert/strict';
import test from 'node:test';
import { Metadata, status } from '@grpc/grpc-js';
import { Heartbeat, RegisterAck, Request, RequestKind, ServerMessage } from '../dist/hubpb/hub.js';
import { StreamReaderBusyError, startReader } from '../dist/internal/reader.js';
import { openDuplex } from '../dist/internal/transport.js';
import { memoryDuplexPair } from './memory-duplex.mjs';

// The scripted hub answers in microtasks; one macrotask turn lets every stream event land.
async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

const payload = new TextEncoder().encode('{"id":"o-1"}');

function request(id) {
  return ServerMessage.create({
    message: {
      $case: 'request',
      request: Request.create({ id, kind: RequestKind.COMMAND, type: 'orders.PlaceOrder', payload }),
    },
  });
}

function heartbeat(sentAtMs) {
  return ServerMessage.create({ message: { $case: 'heartbeat', heartbeat: Heartbeat.create({ sentAtMs }) } });
}

function ack(hubId = 'hub-1') {
  return ServerMessage.create({ message: { $case: 'registerAck', registerAck: RegisterAck.create({ hubId }) } });
}

// A heartbeat monitor that records what the reader feeds it, without a loop or a timer.
function recordingHeartbeat() {
  const fed = [];
  return {
    fed,
    monitor: {
      stopped: new Promise(() => {}),
      intervalMs: 1000,
      timeoutMs: 10_000,
      noteServerMessage: (message) => {
        fed.push(message);
      },
      noteHeartbeatSent: () => {},
      stop: () => {},
    },
  };
}

function failure(code, details) {
  return Object.assign(new Error(details), { code, details, metadata: new Metadata() });
}

test('drains preAck before the live stream and feeds the heartbeat for every message', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  const { fed, monitor } = recordingHeartbeat();
  const seen = [];
  const ends = [];
  const early = [heartbeat(0n), request('r-early')];
  // Live messages are already buffered in the transport and still come after the pre-ack ones.
  pair.send(request('r-late-1'));
  pair.send(heartbeat(5n));

  const reader = startReader({
    duplex,
    heartbeat: monitor,
    preAck: early,
    onMessage: (message) => seen.push(message),
    onEnd: (end) => ends.push(end),
  });

  await flush();
  assert.deepEqual(seen, [...early, request('r-late-1'), heartbeat(5n)]);
  assert.deepEqual(fed, seen); // every delivered message reaches noteServerMessage, in order
  assert.deepEqual(ends, []); // nothing ended yet

  pair.end();
  assert.deepEqual(await reader.ended, { kind: 'server-end' });
  assert.deepEqual(ends, [{ kind: 'server-end' }]); // the end hook fires once
});

test('ends on a transport drop with the status the stream carried', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  const { monitor } = recordingHeartbeat();
  const ends = [];
  const reader = startReader({ duplex, heartbeat: monitor, onEnd: (end) => ends.push(end) });

  pair.drop(failure(status.UNAVAILABLE, 'the hub went away'));

  const end = await reader.ended;
  assert.equal(end.kind, 'transport-error');
  assert.equal(end.error.code, status.UNAVAILABLE);
  assert.equal(end.error.details, 'the hub went away');
  assert.deepEqual(ends, [end]);
});

test('stop closes the stream and leaves nothing reading or pending', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  const { monitor } = recordingHeartbeat();
  const seen = [];
  const reader = startReader({ duplex, heartbeat: monitor, onMessage: (message) => seen.push(message) });

  pair.send(request('r-1'));
  await flush();
  assert.equal(seen.length, 1);

  reader.stop();
  reader.stop(); // idempotent
  assert.deepEqual(await reader.ended, { kind: 'local-close' });
  assert.equal(pair.client.destroyed, true); // the read side is not left open

  pair.send(request('r-2')); // the closed side takes nothing more
  await flush();
  assert.equal(seen.length, 1);
});

test('refuses a second reader over the same duplex', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  const first = recordingHeartbeat().monitor;
  const second = recordingHeartbeat().monitor;
  const reader = startReader({ duplex, heartbeat: first });

  assert.throws(
    () => startReader({ duplex, heartbeat: second }),
    (error) => error instanceof StreamReaderBusyError && error.name === 'StreamReaderBusyError',
  );

  pair.end();
  await reader.ended;
  assert.throws(() => startReader({ duplex, heartbeat: second }), StreamReaderBusyError); // still one consumer
});

test('a reader replaces the old one over a fresh duplex', { timeout: 5000 }, async () => {
  const firstPair = memoryDuplexPair();
  const firstDuplex = openDuplex(() => firstPair.client);
  const first = startReader({ duplex: firstDuplex, heartbeat: recordingHeartbeat().monitor });
  first.stop();
  assert.deepEqual(await first.ended, { kind: 'local-close' });

  const secondPair = memoryDuplexPair();
  const secondDuplex = openDuplex(() => secondPair.client);
  const seen = [];
  const second = startReader({
    duplex: secondDuplex,
    heartbeat: recordingHeartbeat().monitor,
    onMessage: (message) => seen.push(message),
  });
  secondPair.send(ack('hub-2'));
  await flush();
  assert.deepEqual(seen, [ack('hub-2')]);

  secondPair.end();
  assert.deepEqual(await second.ended, { kind: 'server-end' });
});

test('waitForAck settles on the next RegisterAck or when the stream ends', { timeout: 5000 }, async () => {
  const pair = memoryDuplexPair();
  const duplex = openDuplex(() => pair.client);
  const reader = startReader({ duplex, heartbeat: recordingHeartbeat().monitor });

  let acknowledged = false;
  const waiting = reader.waitForAck().then(() => {
    acknowledged = true;
  });
  await flush();
  assert.equal(acknowledged, false);

  pair.send(ack());
  await waiting;
  assert.equal(acknowledged, true);

  let ended = false;
  const onEnd = reader.waitForAck().then(() => {
    ended = true;
  });
  pair.end();
  await onEnd;
  assert.equal(ended, true); // a register that will never be acknowledged does not hang the waiter
  assert.deepEqual(await reader.ended, { kind: 'server-end' });
});

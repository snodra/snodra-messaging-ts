import assert from 'node:assert/strict';
import test from 'node:test';
import { NoticeKind, Request, RequestKind, ServerMessage } from '../dist/hubpb/hub.js';
import { App, message, t } from '../dist/index.js';
import { NoticeLane, noticeOf, retireAtOf } from '../dist/internal/notice.js';
import { fakeClock } from './fake-clock.mjs';
import { RecordingTelemetry } from './recorder-telemetry.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const noticeTest = (name, fn) => test(name, { timeout: 10_000 }, fn);

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const PlaceOrder = message('orders.PlaceOrder', { shape: t.object({ orderId: t.string() }) });
const OrderAccepted = message('orders.OrderAccepted', { shape: t.object({ orderId: t.string() }) });

class NoticeTelemetry extends RecordingTelemetry {
  constructor() {
    super();
    this.notices = [];
  }

  noticeReceived(kind, type) {
    this.notices.push({ kind, type });
  }
}

/** Every `process.emitWarning` while the test runs, with its code and detail. */
function captureWarnings() {
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, options) => {
    const opts = typeof options === 'object' && options !== null ? options : {};
    warnings.push({ warning: String(warning), code: opts.code, detail: opts.detail });
  };
  return { warnings, restore: () => (process.emitWarning = original) };
}

async function flush() {
  for (let index = 0; index < 6; index += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

async function waitFor(done, what, ms = 3000) {
  const deadline = Date.now() + ms;
  while (!done()) {
    if (Date.now() > deadline) {
      assert.fail(`timed out waiting for ${what}`);
    }
    await flush();
  }
}

/** An app on scripted hubs, one fresh hub per dial, serving `orders.PlaceOrder`. */
function noticeApp({ onNotice, telemetry = new NoticeTelemetry(), prepare } = {}) {
  const hubs = [];
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'static://hub:7000',
      reconnectBackoffMin: 1,
      reconnectBackoffMax: 1,
    },
    {
      dial: () => {
        const hub = scriptedHub();
        prepare?.(hub, hubs.length);
        hubs.push(hub);
        return hub.client;
      },
      telemetry,
      ...(onNotice === undefined ? {} : { onNotice }),
    },
  );
  app.commandHandler(PlaceOrder, OrderAccepted, (command) => OrderAccepted({ orderId: command.orderId }));
  return { app, hubs, telemetry };
}

async function stopApp(app, hubs) {
  const stopping = app.shutdown();
  const hub = hubs.at(-1);
  if (hub !== undefined) {
    void hub.halfClosed.then(() => hub.end());
  }
  await stopping;
}

/** Sends a PlaceOrder request on `hub` and waits for its reply. */
async function served(hub, id) {
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'request',
        request: Request.create({
          id,
          kind: RequestKind.COMMAND,
          type: 'orders.PlaceOrder',
          payload: encoder.encode(JSON.stringify({ orderId: id })),
          headers: {},
        }),
      },
    }),
  );
  let reply;
  await waitFor(() => {
    reply = hub.received.find((m) => m.message?.$case === 'reply' && m.message.reply.requestId === id);
    return reply !== undefined;
  }, `the reply to ${id}`);
  return JSON.parse(decoder.decode(reply.message.reply.result.payload));
}

const deprecated = {
  kind: NoticeKind.NOTICE_KIND_DEPRECATED,
  type: 'orders.PlaceOrder',
  payloadVersion: 1,
  responseVersion: 1,
  event: false,
  message: 'use orders.PlaceOrder v2',
  retireAtMs: 1_767_225_600_000n,
};

const noticeWarnings = (warnings) => warnings.filter((w) => w.code === 'SNODRA_NOTICE');

noticeTest('notice is logged, counted and passed to the callback', async () => {
  const received = [];
  const { warnings, restore } = captureWarnings();
  const { app, hubs, telemetry } = noticeApp({ onNotice: (notice) => received.push(notice) });
  try {
    await app.start();
    await waitFor(() => hubs[0]?.acks.length === 1, 'the RegisterAck');
    hubs[0].notify(deprecated);
    await waitFor(() => received.length === 1, 'the callback');
    assert.deepEqual(received[0], {
      kind: 'deprecated',
      type: 'orders.PlaceOrder',
      payloadVersion: 1,
      responseVersion: 1,
      event: false,
      message: 'use orders.PlaceOrder v2',
      retireAt: new Date('2026-01-01T00:00:00.000Z'),
      hubId: 'hub-1',
    });
    assert.deepEqual(telemetry.notices, [{ kind: 'deprecated', type: 'orders.PlaceOrder' }]);
    assert.deepEqual(
      noticeWarnings(warnings).map((w) => w.warning),
      [
        'Hub hub-1 sent a deprecated notice for orders.PlaceOrder v1 (response v1): use orders.PlaceOrder v2 (retires at 2026-01-01T00:00:00.000Z)',
      ],
    );

    hubs[0].notify({
      kind: NoticeKind.NOTICE_KIND_INCOMPATIBLE,
      type: 'orders.OrderPlaced',
      payloadVersion: 3,
      event: true,
      message: 'breaks the BACKWARD policy',
    });
    await waitFor(() => received.length === 2, 'the second callback');
    assert.equal(received[1].retireAt, null);
    assert.equal(received[1].responseVersion, 0);
    assert.equal(
      noticeWarnings(warnings)[1].warning,
      'Hub hub-1 sent an incompatible notice for event orders.OrderPlaced v3: breaks the BACKWARD policy',
    );
  } finally {
    restore();
    await stopApp(app, hubs);
  }
});

noticeTest('notice is counted and logged without a callback', async () => {
  const { warnings, restore } = captureWarnings();
  const { app, hubs, telemetry } = noticeApp();
  try {
    await app.start();
    await waitFor(() => hubs[0]?.acks.length === 1, 'the RegisterAck');
    hubs[0].notify(deprecated);
    await waitFor(() => telemetry.notices.length === 1, 'the count');
    assert.equal(noticeWarnings(warnings).length, 1);
    assert.deepEqual(await served(hubs[0], 'r-1'), { orderId: 'r-1' });
  } finally {
    restore();
    await stopApp(app, hubs);
  }
});

noticeTest('notice logged once per contract per session', async () => {
  const received = [];
  const { warnings, restore } = captureWarnings();
  const { app, hubs, telemetry } = noticeApp({ onNotice: (notice) => received.push(notice) });
  try {
    await app.start();
    await waitFor(() => hubs[0]?.acks.length === 1, 'the RegisterAck');
    hubs[0].notify(deprecated);
    hubs[0].notify(deprecated);
    hubs[0].notify({ ...deprecated, message: 'the same contract, another text' });
    // Another key: another kind, another response version, an event of the same type.
    hubs[0].notify({ ...deprecated, kind: NoticeKind.NOTICE_KIND_INCOMPATIBLE });
    hubs[0].notify({ ...deprecated, responseVersion: 2 });
    hubs[0].notify({ ...deprecated, event: true, responseVersion: 0 });
    await waitFor(() => received.length === 6, 'every callback');
    assert.equal(telemetry.notices.length, 6, 'every notice is counted');
    assert.equal(noticeWarnings(warnings).length, 4, 'one warning per key on the stream');

    // A new stream session warns again.
    hubs[0].drop(14, 'the hub went away');
    await waitFor(() => hubs[1]?.acks.length === 1, 'the second RegisterAck');
    hubs[1].notify(deprecated);
    await waitFor(() => received.length === 7, 'the callback on the new stream');
    assert.equal(noticeWarnings(warnings).length, 5);
  } finally {
    restore();
    await stopApp(app, hubs);
  }
});

noticeTest('unknown notice kind is counted as unknown', async () => {
  const received = [];
  const { warnings, restore } = captureWarnings();
  const { app, hubs, telemetry } = noticeApp({ onNotice: (notice) => received.push(notice) });
  try {
    await app.start();
    await waitFor(() => hubs[0]?.acks.length === 1, 'the RegisterAck');
    hubs[0].notify({ ...deprecated, kind: 9 });
    hubs[0].notify({ ...deprecated, kind: NoticeKind.NOTICE_KIND_UNSPECIFIED });
    await waitFor(() => received.length === 2, 'the callbacks');
    assert.deepEqual(
      received.map((n) => n.kind),
      ['unknown', 'unknown'],
    );
    assert.deepEqual(telemetry.notices, [
      { kind: 'unknown', type: 'orders.PlaceOrder' },
      { kind: 'unknown', type: 'orders.PlaceOrder' },
    ]);
    // One key: both are `unknown` for this library.
    assert.equal(noticeWarnings(warnings).length, 1);
    assert.match(noticeWarnings(warnings)[0].warning, /^Hub hub-1 sent an unknown notice for orders\.PlaceOrder v1/);
    assert.equal(noticeOf({ ...deprecated, kind: NoticeKind.UNRECOGNIZED }, 'hub-1').kind, 'unknown');
    assert.deepEqual(await served(hubs[0], 'r-1'), { orderId: 'r-1' });
  } finally {
    restore();
    await stopApp(app, hubs);
  }
});

noticeTest('notice callback failure does not break the stream', async () => {
  const seen = [];
  const unhandled = [];
  const onUnhandled = (reason) => unhandled.push(reason);
  process.on('unhandledRejection', onUnhandled);
  const { warnings, restore } = captureWarnings();
  const { app, hubs } = noticeApp({
    onNotice: (notice) => {
      seen.push(notice.message);
      if (notice.message === 'error') throw new Error('the callback broke');
      if (notice.message === 'string') throw 'a thrown string';
      if (notice.message === 'null') throw null;
      if (notice.message === 'rejects') return Promise.reject(new Error('the async callback broke'));
    },
  });
  try {
    await app.start();
    await waitFor(() => hubs[0]?.acks.length === 1, 'the RegisterAck');
    for (const text of ['error', 'string', 'null', 'rejects', 'fine']) {
      hubs[0].notify({ ...deprecated, message: text });
    }
    await waitFor(() => seen.length === 5, 'every callback');
    await waitFor(
      () =>
        noticeWarnings(warnings).some(
          (w) => w.warning.includes('callback failed') && w.detail?.includes('async callback broke'),
        ),
      'the rejection report',
    );
    assert.deepEqual(seen, ['error', 'string', 'null', 'rejects', 'fine']);
    const failures = noticeWarnings(warnings).filter((w) => w.warning.includes('callback failed'));
    assert.equal(failures.length, 4);
    assert.match(failures[0].warning, /deprecated notice for orders\.PlaceOrder v1 \(response v1\)/);
    assert.match(failures[0].detail, /Error: the callback broke\n\s+at /, 'the stack is reported');
    assert.equal(failures[1].detail, 'a thrown string');
    assert.equal(failures[2].detail, 'null');
    // The stream still serves.
    assert.deepEqual(await served(hubs[0], 'r-1'), { orderId: 'r-1' });
    assert.equal(hubs.length, 1, 'no reconnect');
    assert.deepEqual(unhandled, []);
  } finally {
    process.off('unhandledRejection', onUnhandled);
    restore();
    await stopApp(app, hubs);
  }
});

noticeTest('notice with out-of-range retire-at keeps the stream', async () => {
  const received = [];
  const { warnings, restore } = captureWarnings();
  const { app, hubs } = noticeApp({ onNotice: (notice) => received.push(notice) });
  try {
    await app.start();
    await waitFor(() => hubs[0]?.acks.length === 1, 'the RegisterAck');
    hubs[0].notify({ ...deprecated, retireAtMs: 2n ** 63n - 1n });
    hubs[0].notify({ ...deprecated, type: 'orders.A', retireAtMs: -(2n ** 63n) });
    hubs[0].notify({ ...deprecated, type: 'orders.B', retireAtMs: 253_402_300_800_000n });
    hubs[0].notify({ ...deprecated, type: 'orders.C', retireAtMs: 253_402_300_799_999n });
    await waitFor(() => received.length === 4, 'the callbacks');
    assert.deepEqual(
      received.map((n) => n.retireAt),
      [null, null, null, new Date('9999-12-31T23:59:59.999Z')],
    );
    for (const w of warnings) {
      assert.doesNotMatch(w.warning, /Invalid Date|RangeError/);
    }
    assert.equal(noticeWarnings(warnings).length, 4);
    assert.match(noticeWarnings(warnings)[3].warning, /\(retires at 9999-12-31T23:59:59\.999Z\)$/);
    assert.deepEqual(await served(hubs[0], 'r-1'), { orderId: 'r-1' });
    assert.equal(hubs.length, 1, 'no reconnect');
  } finally {
    restore();
    await stopApp(app, hubs);
  }
});

noticeTest('a notice before the RegisterAck is handled at once, naming the target', async () => {
  const received = [];
  const { warnings, restore } = captureWarnings();
  const { app, hubs, telemetry } = noticeApp({
    onNotice: (notice) => received.push(notice),
    prepare: (hub) => hub.holdRegisters(),
  });
  try {
    const starting = app.start();
    await waitFor(() => hubs[0]?.received.some((m) => m.message?.$case === 'register'), 'the Register');
    hubs[0].notify(deprecated);
    await waitFor(() => received.length === 1, 'the callback before the ack');
    assert.equal(hubs[0].acks.length, 0, 'not acknowledged yet');
    assert.equal(received[0].hubId, 'hub:7000');
    assert.equal(telemetry.notices.length, 1);
    assert.match(noticeWarnings(warnings)[0].warning, /^Hub hub:7000 sent a deprecated notice/);
    hubs[0].releaseRegisters();
    await starting;
    await waitFor(() => hubs[0].acks.length === 1, 'the RegisterAck');
    // The same key on the same stream, after its ack: counted and delivered, not warned again.
    hubs[0].notify(deprecated);
    await waitFor(() => received.length === 2, 'the callback after the ack');
    assert.equal(received[1].hubId, 'hub-1');
    assert.equal(noticeWarnings(warnings).length, 1);
    assert.deepEqual(await served(hubs[0], 'r-1'), { orderId: 'r-1' });
  } finally {
    restore();
    await stopApp(app, hubs);
  }
});

noticeTest('the shutdown delivers the queued notices before it resolves', async () => {
  const received = [];
  const { app, hubs } = noticeApp({ onNotice: (notice) => received.push(notice.message) });
  await app.start();
  await waitFor(() => hubs[0]?.acks.length === 1, 'the RegisterAck');
  hubs[0].notify({ ...deprecated, message: 'one' });
  hubs[0].notify({ ...deprecated, message: 'two' });
  await stopApp(app, hubs);
  assert.deepEqual(received, ['one', 'two']);
});

test('retire-at: none for 0, a negative value or past 9999-12-31T23:59:59.999Z', () => {
  assert.equal(retireAtOf(0n), null);
  assert.equal(retireAtOf(-1n), null);
  assert.equal(retireAtOf(2n ** 63n - 1n), null);
  assert.equal(retireAtOf(-(2n ** 63n)), null);
  assert.equal(retireAtOf(253_402_300_800_000n), null);
  assert.equal(retireAtOf(8_640_000_000_000_000n), null);
  assert.deepEqual(retireAtOf(253_402_300_799_999n), new Date('9999-12-31T23:59:59.999Z'));
  assert.deepEqual(retireAtOf(1n), new Date(1));
});

/** The lane's notice, its fields beside the point here. */
function plain(message) {
  return noticeOf({ ...deprecated, message }, 'hub-1');
}

test('the notice lane drains at shutdown within its bound, then no callback starts', async () => {
  const clock = fakeClock(0);
  const debug = [];
  const calls = [];
  const lane = new NoticeLane(
    (notice) => {
      calls.push(notice.message);
      // The first callback takes the whole bound: the shutdown's wait runs out while it runs.
      if (notice.message === 'one') clock.advance(1000);
    },
    { clock, debug: (line) => debug.push(line) },
  );
  lane.received(plain('one'));
  lane.received(plain('two'));
  lane.received(plain('three'));
  await lane.close(1000);
  assert.deepEqual(calls, ['one'], 'the callback running when the wait ran out finished; none started after');
  assert.deepEqual(debug, ["hub notice callbacks not done within the shutdown's wait of 1s: 2 hub notice(s) dropped"]);
  await flush();
  lane.received(plain('four'));
  await flush();
  assert.deepEqual(calls, ['one'], 'nothing runs after the shutdown');
  assert.equal(clock.pendingTimers(), 0, 'the wait left no timer');
});

test('the notice lane runs the callbacks off the caller, in arrival order', async () => {
  const clock = fakeClock(0);
  const calls = [];
  const lane = new NoticeLane((notice) => calls.push(notice.message), { clock, debug: () => {} });
  lane.received(plain('one'));
  lane.received(plain('two'));
  assert.deepEqual(calls, [], 'never on the read path');
  await flush();
  assert.deepEqual(calls, ['one', 'two']);
  await lane.close();
  assert.equal(clock.pendingTimers(), 0);
});

test('the notice lane survives a failing warning sink', async () => {
  const clock = fakeClock(0);
  const calls = [];
  const lane = new NoticeLane(
    (notice) => {
      calls.push(notice.message);
      throw new Error('broken');
    },
    {
      clock,
      debug: () => {},
      warn: () => {
        throw new Error('the sink broke too');
      },
    },
  );
  lane.received(plain('one'));
  lane.received(plain('two'));
  await flush();
  assert.deepEqual(calls, ['one', 'two']);
  await lane.close();
});

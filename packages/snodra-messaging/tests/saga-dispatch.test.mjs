import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { ErrorCode } from '../dist/hubpb/hub.js';
import {
  App,
  InvalidRequestError,
  MemoryEventStore,
  MemoryStore,
  message,
  NoTelemetry,
  retryable,
  SagaCommandFailed,
  saga,
  t,
} from '../dist/index.js';
import { MessageStoreFailedError, MessageStoreInvalidMessageError } from '../dist/store.js';
import { fakeClock } from './fake-clock.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const relayTest = (name, fn) => test(name, { timeout: 5000 }, fn);
const Order = message('orders.OrderPlaced', { shape: t.object({ id: t.string() }) });
const Charge = message('billing.Charge', { shape: t.object({}) });
const Reply = message('billing.Charged', { shape: t.object({}) });
const traceparent = '00-11111111111111111111111111111111-2222222222222222-01';
const encoder = new TextEncoder();
const nodeTimerMax = 0x7fffffff;

function payment(start = () => {}) {
  return saga('orders.Payment', { state: t.object({}) })
    .initial(() => ({}))
    .start(Order, { association: 'id' }, start);
}

function entry(sagaId, seq, options = {}) {
  return {
    id: `${sagaId}:${seq}`,
    sagaId,
    seq,
    kind: 'COMMAND',
    type: Charge.type,
    payload: '{}',
    headers: { 'correlation-id': 'stored-correlation', traceparent, Authorization: 'never-forward' },
    routingKey: 'customer-one',
    createdAtMs: 0,
    dispatchedAtMs: undefined,
    attempts: 0,
    nextAttemptAtMs: undefined,
    failedAtMs: undefined,
    failureReason: undefined,
    failureMessage: undefined,
    noticePending: undefined,
    noticeAttempts: undefined,
    noticeNextAtMs: undefined,
    ...options,
  };
}

function appHarness(
  t,
  { hub, sagaDefinition = payment(), clock = fakeClock(0), store = new MemoryStore(), settings = {} } = {},
) {
  const counts = [];
  const published = [];
  const telemetry = new NoTelemetry();
  telemetry.sagaCommandFailure = (type, reason) => counts.push([type, reason]);
  const eventStore = new MemoryEventStore();
  const publish = eventStore.publish.bind(eventStore);
  eventStore.publish = async (event) => {
    published.push(event);
    return publish(event);
  };
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'orders-1',
      ...(hub ? { hubAddress: 'static://hub:7000' } : { hubEnabled: false }),
      consumerEnabled: false,
      outboxEnabled: false,
      ...settings,
    },
    { clock, store, eventStore, telemetry, random: () => 0.5, ...(hub ? { dial: () => hub.client } : {}) },
  );
  app.saga(sagaDefinition);
  t.after(async () => {
    const stopping = app.shutdown();
    await setImmediate();
    clock.advance(5000);
    await stopping;
    assert.equal(clock.pendingTimers(), 0);
  });
  return { app, store, clock, queue: store.sagas.dispatch, eventStore, published, counts };
}

async function relayHarness(
  t,
  {
    store = new MemoryStore(),
    clock = fakeClock(0),
    send = async () => {},
    settings = {},
    dispatch = async () => 'no-interest',
    random = () => 0.5,
  } = {},
) {
  const { SagaDispatchRelay } = await import('../dist/internal/saga-dispatch.js').catch(() => ({}));
  assert.ok(SagaDispatchRelay, 'the saga dispatch relay is available');
  const counts = [];
  const telemetry = new NoTelemetry();
  telemetry.sagaCommandFailure = (type, reason) => counts.push([type, reason]);
  let seq = 0;
  const relay = new SagaDispatchRelay({
    store,
    clock,
    telemetry,
    random,
    settings: {
      sagasRelayPollInterval: 500,
      sagasRelayLease: 30_000,
      sagasRelaySendTimeout: 60_000,
      sagasRelayMaxAttempts: 10,
      sagasRelayInitialBackoff: 1000,
      sagasRelayMaxBackoff: 300_000,
      ...settings,
    },
    command: () => ({ send, timeoutMs: settings.sagasRelaySendTimeout ?? 60_000, throughHub: false }),
    local: { dispatch },
    nextOutboxSeq: () => ++seq,
  });
  t.after(async () => {
    const stopping = relay.stop();
    clock.advance(5000);
    await stopping;
  });
  return { relay, clock, store, queue: store.sagas.dispatch, counts };
}

async function until(read, label) {
  for (let tries = 0; tries < 40; tries += 1) {
    const result = await read();
    if (result) return result;
    await setImmediate();
  }
  assert.fail(label);
}

const requests = (hub) =>
  hub.received.filter(({ message }) => message?.$case === 'request').map(({ message }) => message.request);

function answer(hub, request, code, details = '') {
  const result =
    code === undefined
      ? { $case: 'payload', payload: encoder.encode('{"notTheLocalReply":true}') }
      : {
          $case: 'error',
          error: { requestId: request.id, code, details: encoder.encode(details), message: 'adapter result' },
        };
  hub.send({ message: { $case: 'reply', reply: { requestId: request.id, result } } });
}

relayTest(
  'claimed commands are committed-only, per-saga ordered, four in flight, and at most 100 sagas per pass',
  async (t) => {
    const fourStarted = Promise.withResolvers();
    const release = Promise.withResolvers();
    t.after(release.resolve);
    const sent = [];
    const { relay, store, queue } = await relayHarness(t, {
      send: async (request) => {
        const id = request.headers['idempotency-key'];
        sent.push(id);
        if (sent.length === 4) fourStarted.resolve();
        await release.promise;
      },
    });
    const staged = Promise.withResolvers();
    const commit = Promise.withResolvers();
    const recording = store.transaction(async (tx) => {
      await queue.record(
        [entry('a', 1), entry('a', 0), ...Array.from({ length: 100 }, (_, i) => entry(`b-${i}`, 0))],
        tx,
      );
      staged.resolve();
      await commit.promise;
    });
    try {
      await staged.promise;
      await relay.runOnce();
      assert.deepEqual(sent, []);
    } finally {
      commit.resolve();
      await recording;
    }
    const run = relay.runOnce();
    try {
      await fourStarted.promise;
      await setImmediate();
      assert.deepEqual(sent, ['a:0', 'b-0:0', 'b-1:0', 'b-10:0']);
    } finally {
      release.resolve();
      await run;
    }
    assert.equal(sent.length, 101);
    assert.ok(sent.indexOf('a:0') < sent.indexOf('a:1'));
    assert.equal(await queue.pending(), 1);
    await relay.runOnce();
    await relay.runOnce();
    assert.equal(new Set(sent).size, 102);
    assert.equal(sent.length, 102);
  },
);

for (const forceHub of [false, true]) {
  relayTest(
    `a registered command ${forceHub ? 'uses the hub when forced' : 'runs in-process with a hub connected'}`,
    async (t) => {
      const hub = scriptedHub();
      const { app, queue } = appHarness(t, { hub, settings: { alwaysRouteThroughHub: forceHub } });
      const local = [];
      app.commandHandler(Charge, Reply, (_value, context) => {
        local.push(context);
        return Reply({});
      });
      await queue.record([
        entry('a', 12, { headers: { ...entry('a', 12).headers, 'snodra-response-schema-version': '2' } }),
      ]);
      await app.start();
      await app.ready();
      let headers;
      if (forceHub) {
        const request = await until(() => requests(hub)[0], 'relay wrote a command to the hub');
        assert.equal(request.routingKey, 'customer-one');
        assert.equal(new TextDecoder().decode(request.payload), '{}');
        headers = request.headers;
        answer(hub, request);
      } else {
        const context = await until(() => local[0], 'relay invoked the registered handler');
        assert.equal(context.caller, undefined);
        assert.equal(context.correlationId, 'stored-correlation');
        headers = context.headers;
      }
      await until(async () => (await queue.pending()) === 0, 'reply settled dispatch');
      assert.deepEqual(headers, {
        'idempotency-key': 'a:12',
        'saga-id': 'a',
        correlationId: 'stored-correlation',
        traceparent,
        'snodra-schema-version': '1',
        'snodra-response-schema-version': '2',
      });
      assert.equal(local.length, forceHub ? 0 : 1);
      assert.equal(requests(hub).length, forceHub ? 1 : 0);
    },
  );
}

const wireCases = [
  ['timeout', ErrorCode.TIMEOUT, '', 'EXHAUSTED'],
  ['handler disconnected', ErrorCode.HANDLER_DISCONNECTED, '', 'EXHAUSTED'],
  ['resource exhausted', ErrorCode.RESOURCE_EXHAUSTED, '', 'EXHAUSTED'],
  ['hub no handler', ErrorCode.NO_HANDLER, '', 'EXHAUSTED'],
  ['retryable marker', ErrorCode.HANDLER_ERROR, ' \n{"snodra":"retryable"}\t', 'EXHAUSTED'],
  ['unknown marker', ErrorCode.HANDLER_ERROR, '{"snodra":"unknown-outcome"}', 'UNKNOWN_OUTCOME'],
  ['reformatted marker', ErrorCode.HANDLER_ERROR, '{ "snodra": "retryable" }', 'FAILED'],
  ['unauthenticated', ErrorCode.UNAUTHENTICATED, '', 'DENIED'],
  ['permission denied', ErrorCode.PERMISSION_DENIED, '', 'DENIED'],
  ['invalid request', ErrorCode.INVALID_REQUEST, '', 'INVALID'],
  ['ordinary handler error', ErrorCode.HANDLER_ERROR, '', 'FAILED'],
  ['unspecified error', ErrorCode.ERROR_CODE_UNSPECIFIED, '', 'FAILED'],
  ['unknown error', 12345, '', 'FAILED'],
  ['cancelled', ErrorCode.CANCELLED, '', 'FAILED'],
];

for (const [label, code, details, reason] of wireCases) {
  relayTest(`scripted hub: ${label} becomes ${reason} without applying the app sender retry`, async (t) => {
    const hub = scriptedHub();
    const { app, queue, counts, clock } = appHarness(t, {
      hub,
      settings: { sagasRelayMaxAttempts: 1, retry: { maxAttempts: 3, initialBackoffMs: 1, maxBackoffMs: 1 } },
    });
    await queue.record([entry('a', 0)]);
    await app.start();
    const request = await until(() => requests(hub)[0], 'relay wrote a command to the hub');
    answer(hub, request, code, details);
    await setImmediate();
    clock.advance(5);
    await until(() => counts.length > 0, 'failure notice was classified');
    assert.deepEqual(counts, [[Charge.type, reason]]);
    assert.equal(await queue.pending(), 0);
    assert.equal(requests(hub).length, 1);
  });
}

relayTest('a local adapter marker is transient, and a short relay timeout abandons a hung local adapter', async (t) => {
  const { app, queue, clock } = appHarness(t, { settings: { sagasRelaySendTimeout: 20 } });
  const calls = [];
  app.commandHandler(Charge, Reply, (_value, context) => {
    calls.push(context);
    if (context.headers['saga-id'] === 'a') throw retryable();
    return new Promise(() => {});
  });
  await queue.record([entry('a', 0), entry('b', 0)]);
  await app.start();
  await until(() => calls.length === 2, 'both local commands entered the adapter');
  await until(async () => (await queue.nextPending('a')).attempts === 1, 'local marker recorded a retry');
  clock.advance(19);
  assert.equal(calls[1].signal.aborted, false);
  clock.advance(1);
  await until(async () => (await queue.nextPending('b')).attempts === 1, 'timeout recorded a retry');
  assert.equal(calls[1].signal.aborted, true);
  assert.equal((await queue.nextPending('a')).nextAttemptAtMs, 1000);
  assert.equal((await queue.nextPending('b')).nextAttemptAtMs, 1020);
});

relayTest(
  'transient retries hold only that saga, double to the cap and persist EXHAUSTED before the following send',
  async (t) => {
    const sent = [];
    const failed = [];
    const { relay, clock, queue, counts } = await relayHarness(t, {
      send: async ({ headers }) => {
        const id = headers['idempotency-key'];
        sent.push(id);
        if (id === 'a:0') throw new Error('sender storage failed');
        if (id === 'a:1') assert.equal(failed[0].reason, 'EXHAUSTED', 'failure and notice are already written');
      },
    });
    const markFailed = queue.markFailed.bind(queue);
    queue.markFailed = async (id, failure) => {
      await markFailed(id, failure);
      failed.push(failure);
    };
    await queue.record([entry('a', 0), entry('a', 1), entry('b', 0)]);
    const waits = [1000, 2000, 4000, 8000, 16_000, 32_000, 64_000, 128_000, 256_000];
    for (let i = 0; i < waits.length; i += 1) {
      await relay.runOnce();
      const pending = await queue.nextPending('a');
      assert.equal(pending.attempts, i + 1);
      assert.equal(pending.nextAttemptAtMs, clock.now() + waits[i]);
      clock.advance(waits[i] - 1);
      await relay.runOnce();
      assert.equal(sent.filter((id) => id === 'a:0').length, i + 1);
      assert.equal(sent.includes('a:1'), false);
      assert.equal(sent.includes('b:0'), true);
      clock.advance(1);
    }
    await relay.runOnce();
    assert.equal(failed[0].attempts, 10);
    assert.ok(failed[0].noticeAtMs !== undefined);
    assert.equal(sent.at(-1), 'a:1');
    assert.deepEqual(counts, [[Charge.type, 'EXHAUSTED']]);
    assert.equal(await queue.pending(), 0);
  },
);

relayTest('positive jitter is capped and huge backoffs persist a representable deadline', async (t) => {
  const now = 1_800_000_000_000;
  const { relay, queue, clock } = await relayHarness(t, {
    clock: fakeClock(now),
    send: async () => {
      throw new Error('again');
    },
    random: () => 1,
    settings: { sagasRelayInitialBackoff: 275_000 },
  });
  await queue.record([entry('a', 0)]);
  await relay.runOnce();
  assert.equal((await queue.nextPending('a')).nextAttemptAtMs, now + 300_000);

  const huge = await relayHarness(t, {
    clock,
    send: async () => {
      throw new Error('again');
    },
    settings: {
      sagasRelayLease: Number.MAX_SAFE_INTEGER,
      sagasRelayInitialBackoff: Number.MAX_SAFE_INTEGER,
      sagasRelayMaxBackoff: Number.MAX_SAFE_INTEGER,
    },
  });
  const claimLease = huge.queue.claimLease.bind(huge.queue);
  huge.queue.claimLease = (id, owner, at, untilMs) => {
    assert.ok(Number.isFinite(new Date(untilMs).getTime()));
    return claimLease(id, owner, at, untilMs);
  };
  await huge.queue.record([entry('b', 0)]);
  await huge.relay.runOnce();
  const due = (await huge.queue.nextPending('b')).nextAttemptAtMs;
  assert.ok(due > now + nodeTimerMax && Number.isFinite(new Date(due).getTime()));
});

relayTest(
  'an event append and mark roll back together; outbox refusal is counted INVALID without a notice',
  async (t) => {
    const notices = [];
    const { relay, store, queue, counts } = await relayHarness(t, {
      dispatch: async (id) => {
        notices.push(id);
        return 'handled';
      },
    });
    const markDispatched = queue.markDispatched.bind(queue);
    let failCommit = true;
    queue.markDispatched = async (id, now, tx) => {
      assert.ok(tx);
      await markDispatched(id, now, tx);
      if (failCommit) throw new MessageStoreFailedError('could not finish');
    };
    const append = store.outbox.append.bind(store.outbox);
    store.outbox.append = (record, tx) => {
      if (record.key === 'refused') throw new MessageStoreInvalidMessageError('outbox refused fixture');
      return append(record, tx);
    };
    await queue.record([
      entry('a', 0, { kind: 'EVENT', type: Order.type, payload: '{"id":"one"}' }),
      entry('a', 1, { kind: 'EVENT', type: Order.type, routingKey: 'refused' }),
      entry('a', 2, { kind: 'EVENT', type: Order.type, headers: { 'snodra-schema-version': '01' } }),
    ]);
    await relay.runOnce();
    assert.equal(await store.outbox.pending(), 0);
    assert.equal(await queue.pending(), 3);
    failCommit = false;
    await relay.runOnce();
    assert.equal(await queue.pending(), 0);
    assert.deepEqual(notices, []);
    assert.deepEqual(counts, [
      [Order.type, 'INVALID'],
      [Order.type, 'INVALID'],
    ]);
    assert.equal(await queue.claimDueNotice(100_000, 200_000), undefined);
    const [record] = await store.outbox.claim('outbox', 60_000, 10);
    assert.equal(await store.outbox.pending(), 1);
    assert.equal(record.key, 'customer-one');
    assert.deepEqual(record.headers, {
      correlationId: 'stored-correlation',
      userId: '',
      traceparent,
      'snodra-schema-version': '1',
    });
  },
);

for (const lease of [60, 11]) {
  relayTest(`a ${lease} ms configured lease protects a hung send across renewal and a competing relay`, async (t) => {
    const started = Promise.withResolvers();
    const release = Promise.withResolvers();
    t.after(release.resolve);
    const settings = { sagasRelayLease: lease };
    const owner = await relayHarness(t, {
      settings,
      send: () => {
        started.resolve();
        return release.promise;
      },
    });
    let competingSends = 0;
    const peer = await relayHarness(t, {
      settings,
      clock: owner.clock,
      store: owner.store,
      send: async () => {
        competingSends += 1;
      },
    });
    await owner.queue.record([entry('a', 0), entry('a', 1)]);
    const run = owner.relay.runOnce();
    try {
      await started.promise;
      owner.clock.advance(2);
      await peer.relay.runOnce();
      assert.equal(competingSends, 0, 'a contender before the first heartbeat cannot acquire the lease');
      for (let i = 0; i < 110; i += 1) {
        owner.clock.advance(1);
        await setImmediate();
        if (i % 5 === 4) await peer.relay.runOnce();
      }
      assert.equal(competingSends, 0);
    } finally {
      release.resolve();
      await run;
    }
    assert.equal(await owner.queue.pending(), 0);
    assert.equal(owner.clock.pendingTimers(), 0);
  });
}

relayTest('loss of a lease aborts the send and leaves its result and the later entry untouched', async (t) => {
  const started = Promise.withResolvers();
  const { relay, queue, clock } = await relayHarness(t, {
    settings: { sagasRelayLease: 60 },
    send: (_request, signal) => {
      started.resolve(signal);
      return new Promise(() => {});
    },
  });
  await queue.record([entry('a', 0), entry('a', 1)]);
  const run = relay.runOnce();
  const signal = await started.promise;
  clock.jump(61);
  assert.equal(await queue.claimLease('a', 'other', 61, 121), true);
  clock.advance(0);
  await run;
  assert.equal(signal.aborted, true);
  assert.equal((await queue.nextPending('a')).id, 'a:0');
  assert.equal((await queue.nextPending('a')).attempts, 0);
  assert.equal(await queue.renewLease('a', 'other', 200), true);
  assert.equal(clock.pendingTimers(), 0);
});

relayTest('a reply arriving after a lease takeover cannot mark the old entry sent', async (t) => {
  const started = Promise.withResolvers();
  const reply = Promise.withResolvers();
  const { relay, queue, clock } = await relayHarness(t, {
    settings: { sagasRelayLease: 60 },
    send: () => {
      started.resolve();
      return reply.promise;
    },
  });
  await queue.record([entry('a', 0), entry('a', 1)]);
  const run = relay.runOnce();
  await started.promise;
  clock.jump(61);
  assert.equal(await queue.claimLease('a', 'other', 61, 121), true);
  reply.resolve();
  await run;
  assert.equal((await queue.nextPending('a')).id, 'a:0');
});

for (const outcome of ['success', 'retry', 'permanent']) {
  relayTest(`an expired renewal acknowledgement cannot settle command ${outcome}`, async (t) => {
    const entered = Promise.withResolvers();
    const reply = Promise.withResolvers();
    const renewed = Promise.withResolvers();
    const acknowledge = Promise.withResolvers();
    const { relay, queue, clock } = await relayHarness(t, {
      settings: { sagasRelayLease: 60 },
      send: (_request, signal) => {
        entered.resolve(signal);
        return reply.promise;
      },
    });
    const renew = queue.renewLease.bind(queue);
    queue.renewLease = async (id, owner, untilMs) => {
      const held = await renew(id, owner, untilMs);
      if (untilMs === 80) {
        renewed.resolve(held);
        await acknowledge.promise;
      }
      return held;
    };
    await queue.record([entry('a', 0), entry('a', 1)]);
    const running = relay.runOnce();
    const signal = await entered.promise;
    try {
      clock.advance(20);
      assert.equal(await renewed.promise, true);
      clock.jump(61);
      assert.equal(await queue.claimLease('a', 'other', 81, 141), true);
      if (outcome === 'success') reply.resolve();
      else reply.reject(outcome === 'retry' ? new Error('again') : new InvalidRequestError('invalid'));
      await setImmediate();
    } finally {
      acknowledge.resolve();
      await running;
    }
    assert.equal((await queue.nextPending('a')).id, 'a:0');
    assert.equal((await queue.nextPending('a')).attempts, 0);
    assert.equal(signal.aborted, true);
    assert.equal(await queue.claimDueNotice(100, 160), undefined);
  });
}

for (const refused of [false, true]) {
  relayTest(`a late outbox ${refused ? 'refusal' : 'append'} cannot settle the event after takeover`, async (t) => {
    const entered = Promise.withResolvers();
    const reply = Promise.withResolvers();
    const { relay, queue, store, clock, counts } = await relayHarness(t, { settings: { sagasRelayLease: 60 } });
    const append = store.outbox.append.bind(store.outbox);
    store.outbox.append = async (record, tx) => {
      if (!refused) await append(record, tx);
      entered.resolve();
      await reply.promise;
      if (refused) throw new MessageStoreInvalidMessageError('late refusal');
    };
    await queue.record([entry('a', 0, { kind: 'EVENT' })]);
    const running = relay.runOnce();
    await entered.promise;
    try {
      clock.jump(61);
      assert.equal(await queue.claimLease('a', 'other', 61, 121), true);
    } finally {
      reply.resolve();
      await running;
    }
    assert.equal((await queue.nextPending('a')).id, 'a:0');
    assert.equal(await store.outbox.pending(), 0);
    assert.deepEqual(counts, []);
  });
}

relayTest(
  'stop awaits a held store poll beyond the handler deadline and does not start the returned work',
  async (t) => {
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    const { relay, queue, clock } = await relayHarness(t, { send: () => assert.fail('send after stop') });
    const claims = [];
    const dueSagas = queue.dueSagas.bind(queue);
    const claimLease = queue.claimLease.bind(queue);
    queue.dueSagas = async (...args) => {
      entered.resolve();
      await release.promise;
      return dueSagas(...args);
    };
    queue.claimLease = (...args) => {
      claims.push(args[0]);
      return claimLease(...args);
    };
    await queue.record([entry('a', 0)]);
    relay.start();
    await entered.promise;
    let stopped = false;
    const stopping = relay.stop().then(() => {
      stopped = true;
    });
    try {
      clock.advance(5001);
      await setImmediate();
      assert.equal(stopped, false);
    } finally {
      release.resolve();
      await stopping;
    }
    assert.deepEqual(claims, []);
    assert.equal(await queue.pending(), 1);
    assert.equal(clock.pendingTimers(), 0);
  },
);

relayTest('the relay starts a newly committed saga while another saga’s send remains blocked', async (t) => {
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  t.after(release.resolve);
  const seen = [];
  const { relay, clock, queue } = await relayHarness(t, {
    send: ({ headers }) => {
      const id = headers['saga-id'];
      seen.push(id);
      if (id !== 'a') return Promise.resolve();
      started.resolve();
      return release.promise;
    },
  });
  await queue.record([entry('a', 0)]);
  relay.start();
  await started.promise;
  try {
    await queue.record([entry('b', 0)]);
    clock.advance(500);
    await until(() => seen.includes('b'), 'the later saga used a free slot');
    assert.deepEqual(seen, ['a', 'b']);
  } finally {
    release.resolve();
  }
});

relayTest(
  'stop stops new claims, lets in-flight sends drain 5 s, and abandons the rest pending without timers',
  async (t) => {
    const started = Promise.withResolvers();
    const released = Promise.withResolvers();
    let sends = 0;
    const { relay, queue, clock } = await relayHarness(t, {
      send: ({ headers }, signal) => {
        sends += 1;
        if (headers['saga-id'] === 'a') {
          started.resolve(signal);
          return new Promise(() => {});
        }
        return released.promise;
      },
    });
    await queue.record([entry('a', 0), entry('a', 1), entry('b', 0), entry('b', 1)]);
    relay.start();
    const signal = await started.promise;
    await until(() => sends === 2, 'both sends started');
    const stopping = relay.stop();
    released.resolve();
    clock.advance(4999);
    await until(async () => (await queue.nextPending('b')).id === 'b:1', 'successful send drained');
    assert.equal(signal.aborted, false);
    await queue.record([entry('c', 0)]);
    clock.advance(1);
    await stopping;
    await relay.runOnce();
    assert.equal(signal.aborted, true);
    assert.equal(sends, 2);
    assert.equal(await queue.pending(), 4);
    assert.equal((await queue.nextPending('a')).attempts, 0);
    assert.equal(await queue.claimLease('a', 'next', 5000, 5100), true);
    assert.equal(clock.pendingTimers(), 0);
  },
);

relayTest(
  'a permanent hubless failure reaches both ordinary processors and the originating saga, once and locally',
  async (t) => {
    const received = [];
    const def = payment((_state, _event, context) => context.send(Charge({}))).commandFailed(
      { end: true },
      (_state, notice, context) => received.push(['saga', notice, context.correlationId]),
    );
    const { app, store, queue, eventStore, published, counts, clock } = appHarness(t, {
      sagaDefinition: def,
      settings: { consumerEnabled: true, outboxEnabled: true },
    });
    for (const processor of ['reports', 'default']) {
      app.eventHandler(
        SagaCommandFailed,
        (notice, context) => received.push([processor, notice, context.correlationId]),
        { processingGroup: processor },
      );
    }
    assert.equal(
      app.contracts().events.some(({ type }) => type === SagaCommandFailed.type),
      false,
    );
    await app.start();
    await eventStore.publish({
      source: 'snodra.events',
      id: 'start',
      type: Order.type,
      headers: {
        type: Order.type,
        id: 'start',
        correlationId: 'original',
      },
      payload: encoder.encode('{"id":"one"}'),
    });
    const [owner] = await until(async () => {
      const live = await store.sagas.sagas.findLive('orders.Payment', 'id', 'one');
      return live.length > 0 && live;
    }, 'the triggering event committed');
    clock.advance(500);
    await until(() => received.length === 3, 'all three notice handlers ran');
    const id = `failed:${owner.id}:0`;
    assert.deepEqual(
      received.map(([label, notice, correlationId]) => [label, notice.reason, notice.idempotencyKey, correlationId]),
      ['default', 'reports', 'saga'].map((label) => [label, 'NO_HANDLER', `${owner.id}:0`, 'original']),
    );
    assert.equal(await store.processed.exists(`processor:default:${id}`), true);
    assert.equal(await store.processed.exists(`processor:reports:${id}`), true);
    assert.equal(await store.sagas.markers.exists(`saga:orders.Payment:${id}`), true);
    assert.equal((await store.sagas.sagas.findById(owner.id)).ended, true);
    assert.equal(await queue.pending(), 0);
    assert.deepEqual(counts, []);
    assert.deepEqual(
      published.map(({ id }) => id),
      ['start'],
    );
  },
);

for (const mode of ['no-handler', 'ended']) {
  relayTest(
    `a notice ${mode === 'ended' ? 'for an ended saga is unclaimed' : 'without a handler has no interest'} and is counted and cleared`,
    async (t) => {
      const def =
        mode === 'ended' ? payment().commandFailed({}, () => assert.fail('ended saga received notice')) : payment();
      const { app, queue, store, counts, published } = appHarness(t, { sagaDefinition: def });
      await store.sagas.sagas.insert({
        id: 'a',
        type: 'orders.Payment',
        state: '{}',
        associations: [],
        version: 0,
        startKey: undefined,
        createdAtMs: 0,
        updatedAtMs: 0,
        ended: mode === 'ended',
        endedAtMs: mode === 'ended' ? 0 : undefined,
      });
      await queue.record([entry('a', 0)]);
      await app.start();
      await until(() => counts.length === 1, 'notice was counted');
      await setImmediate();
      assert.deepEqual(counts, [[Charge.type, 'NO_HANDLER']]);
      assert.equal(await queue.claimDueNotice(100_000, 200_000), undefined);
      assert.equal(await store.sagas.markers.exists('saga:orders.Payment:failed:a:0'), false);
      assert.deepEqual(published, []);
    },
  );
}

relayTest(
  'a failing notice retries independently with backoff and gives up without sending the command again',
  async (t) => {
    const { app, store, clock, queue, counts, published } = appHarness(t, { settings: { sagasRelayMaxAttempts: 3 } });
    const attempts = [];
    const succeeded = [];
    app.eventHandler(SagaCommandFailed, () => {
      attempts.push(clock.now());
      throw new Error('ordinary notice handler failed');
    });
    app.eventHandler(SagaCommandFailed, () => succeeded.push(clock.now()), { processingGroup: 'reports' });
    await queue.record([entry('a', 0)]);
    await app.start();
    await until(() => attempts.length === 1, 'notice invoked at once');
    await setImmediate();
    for (let tick = 0; tick < 2; tick += 1) {
      clock.advance(500);
      await setImmediate();
    }
    await until(() => attempts.length === 2, 'notice retried at 1000 ms');
    await setImmediate();
    for (let tick = 0; tick < 4; tick += 1) {
      clock.advance(500);
      await setImmediate();
    }
    await until(() => counts.length === 1, 'notice exhausted at 3000 ms');
    assert.deepEqual(attempts, [0, 1000, 3000]);
    assert.deepEqual(succeeded, [0]);
    assert.deepEqual(counts, [[Charge.type, 'NO_HANDLER']]);
    assert.equal(await store.processed.exists('processor:default:failed:a:0'), false);
    assert.equal(await store.processed.exists('processor:reports:failed:a:0'), true);
    assert.equal(await queue.claimDueNotice(100_000, 200_000), undefined);
    assert.deepEqual(published, []);
  },
);

relayTest('shutdown abandons a hung ordinary notice delivery and keeps its marker and notice retryable', async (t) => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const lateWrite = Promise.withResolvers();
  const { app, store, queue, clock } = appHarness(t);
  app.eventHandler(SagaCommandFailed, async (_notice, context) => {
    entered.resolve(context.signal);
    await release.promise;
    try {
      await store.processed.record({ id: 'late-effect', type: 'orders.Effect', processedAtMs: clock.now() });
      lateWrite.resolve('committed');
    } catch (error) {
      lateWrite.resolve(error);
      throw error;
    }
  });
  await queue.record([entry('a', 0)]);
  await app.start();
  try {
    const signal = await entered.promise;
    const stopping = app.shutdown();
    clock.advance(5000);
    await until(() => signal.aborted, 'notice handler was signalled');
    await Promise.race([stopping, setImmediate().then(() => assert.fail('an uncooperative notice held shutdown'))]);
    assert.equal(clock.pendingTimers(), 0);
  } finally {
    release.resolve();
    await app.shutdown();
  }
  assert.ok((await lateWrite.promise) instanceof Error, 'abandoned ambient write was refused');
  await setImmediate();
  const notice = await queue.claimDueNotice(100_000, 200_000);
  assert.equal(notice.noticeAttempts, 0);
  assert.equal(await store.processed.exists('processor:default:failed:a:0'), false);
  assert.equal(await store.processed.exists('late-effect'), false);
});

relayTest(
  'another relay can reclaim an expired notice, dedupe committed effects, and keep its newer retry',
  async (t) => {
    const clock = fakeClock(0);
    const store = new MemoryStore();
    const staleHandler = Promise.withResolvers();
    const resumeStale = Promise.withResolvers();
    const old = appHarness(t, { clock, store, settings: { sagasRelayLease: 60 } });
    const peer = appHarness(t, { clock, store, settings: { sagasRelayLease: 60 } });
    const effects = [];
    for (const { app } of [old, peer]) {
      app.eventHandler(SagaCommandFailed, async () => {
        effects.push('default');
        await store.processed.record({ id: 'notice-effect', type: 'orders.Effect', processedAtMs: clock.now() });
      });
    }
    old.app.eventHandler(
      SagaCommandFailed,
      async () => {
        staleHandler.resolve();
        await resumeStale.promise;
      },
      { processingGroup: 'reports' },
    );
    peer.app.eventHandler(
      SagaCommandFailed,
      () => {
        throw new Error('peer delivery failed');
      },
      { processingGroup: 'audit' },
    );
    await old.queue.record([entry('a', 0)]);
    await old.app.start();
    await staleHandler.promise;
    try {
      clock.jump(61);
      const retry = Promise.withResolvers();
      const schedule = old.queue.scheduleNoticeRetry.bind(old.queue);
      old.queue.scheduleNoticeRetry = async (...args) => {
        await schedule(...args);
        retry.resolve(args);
      };
      await peer.app.start();
      assert.deepEqual(await retry.promise, ['a:0', 1, 1061]);
    } finally {
      resumeStale.resolve();
      await old.app.shutdown();
    }
    assert.deepEqual(effects, ['default']);
    assert.equal(await store.processed.exists('notice-effect'), true);
    assert.equal(await store.processed.exists('processor:reports:failed:a:0'), false);
    assert.equal(await store.processed.exists('processor:audit:failed:a:0'), false);
    assert.equal((await old.queue.claimDueNotice(1061, 1121))?.noticeAttempts, 1);
    assert.deepEqual(old.counts, []);
  },
);

for (const lease of [60, 11]) {
  relayTest(`a slow notice consumes both attempts and gives up under a ${lease} ms configured lease`, async (t) => {
    const { app, store, queue, clock, counts } = appHarness(t, {
      settings: {
        sagasRelayLease: lease,
        sagasRelayPollInterval: 1,
        sagasRelayMaxAttempts: 2,
        sagasRelayInitialBackoff: 10,
      },
    });
    const budget = lease === 11 ? 5 : 30;
    const handlers = [];
    const retries = [];
    const schedule = queue.scheduleNoticeRetry.bind(queue);
    queue.scheduleNoticeRetry = async (...args) => {
      await schedule(...args);
      retries.push(args);
    };
    app.eventHandler(SagaCommandFailed, async (_notice, context) => {
      const release = Promise.withResolvers();
      const finished = Promise.withResolvers();
      handlers.push({ signal: context.signal, release, finished });
      await release.promise;
      try {
        await store.processed.record({ id: 'late-effect', type: Charge.type, processedAtMs: clock.now() });
      } catch (error) {
        finished.resolve(error);
        throw error;
      }
      finished.resolve('committed');
      throw new Error('slow failure');
    });
    await queue.record([entry('a', 0)]);
    await app.start();
    try {
      await until(() => handlers.length === 1, 'first attempt entered');
      clock.advance(budget - 1);
      await setImmediate();
      assert.equal(handlers[0].signal.aborted, false);
      clock.advance(1);
      await until(() => retries.length === 1, 'timeout recorded a retry');
      assert.equal(handlers[0].signal.aborted, true);
      assert.deepEqual(retries, [['a:0', 1, budget + 10]]);
      assert.deepEqual(counts, []);
      clock.advance(9);
      await setImmediate();
      assert.equal(handlers.length, 1);
      clock.advance(1);
      await until(() => handlers.length === 2, 'second attempt entered after backoff');
      clock.advance(budget);
      await until(() => counts.length === 1, 'second timeout gave up');
      assert.equal(handlers[1].signal.aborted, true);
      assert.deepEqual(counts, [[Charge.type, 'NO_HANDLER']]);
      assert.equal(await queue.claimDueNotice(100_000, 200_000), undefined);
    } finally {
      const stopping = app.shutdown();
      for (const handler of handlers) handler.release.resolve();
      await stopping;
    }
    for (const handler of handlers) assert.ok((await handler.finished.promise) instanceof Error);
    assert.equal(await store.processed.exists('late-effect'), false);
    assert.equal(clock.pendingTimers(), 0);
  });
}

relayTest('a stalled clock does not redeliver the same expired notice within one poll', async (t) => {
  const clock = fakeClock(0);
  let deliveries = 0;
  const { relay, queue, counts } = await relayHarness(t, {
    clock,
    settings: { sagasRelayLease: 60, sagasRelayMaxAttempts: 2 },
    dispatch: async () => {
      deliveries += 1;
      clock.jump(61);
      throw new Error('failure after the reservation');
    },
  });
  await queue.record([entry('a', 0)]);
  await queue.markFailed('a:0', { reason: 'FAILED', message: '', failedAtMs: 0, noticeAtMs: 0 });
  await relay.runOnce();
  assert.equal(deliveries, 1);
  assert.deepEqual(counts, []);
  const recovered = await queue.claimDueNotice(121, 181);
  assert.equal(recovered?.noticeAttempts, 0);
  assert.equal(clock.pendingTimers(), 0);
});

for (const [path, lateAt] of [
  ['ordinary', 20],
  ['ordinary', 31],
  ['saga', 20],
  ['saga effects', 20],
  ['saga parking', 20],
]) {
  relayTest(`an overdue notice timer cannot let ${path} commit at ${lateAt} ms`, async (testContext) => {
    const entered = Promise.withResolvers();
    const resume = Promise.withResolvers();
    const settlements = [];
    let pauseOnce = true;
    const pause = async () => {
      if (!pauseOnce) return;
      pauseOnce = false;
      entered.resolve();
      await resume.promise;
    };
    const def = saga('orders.Payment', { state: t.object({ count: t.integer() }) })
      .initial(() => ({ count: 0 }))
      .start(Order, { association: 'id' }, () => {})
      .commandFailed({}, async (state, _notice, context) => {
        if (path === 'saga parking') throw new Error('park this notice');
        if (path === 'saga') await pause();
        state.count += 1;
        context.send(Charge({}));
      });
    const ordinary = path === 'ordinary';
    const { app, store, queue, clock, counts } = appHarness(testContext, {
      sagaDefinition: ordinary ? payment() : def,
      settings: { sagasRelayLease: 30, sagasMaxAttempts: 1 },
    });
    const claim = queue.claimDueNotice.bind(queue);
    queue.claimDueNotice = async (...args) => {
      const result = await claim(...args);
      if (result !== undefined) clock.jump(10);
      return result;
    };
    await queue.record([entry('a', 0)]);
    await queue.markFailed('a:0', { reason: 'FAILED', message: '', failedAtMs: 0, noticeAtMs: 0 });
    for (const method of ['clearNotice', 'scheduleNoticeRetry']) {
      const original = queue[method].bind(queue);
      queue[method] = async (...args) => {
        await original(...args);
        settlements.push(method);
      };
    }
    if (ordinary) {
      app.eventHandler(SagaCommandFailed, () =>
        store.processed.record({ id: 'early-effect', type: Charge.type, processedAtMs: 10 }),
      );
      app.eventHandler(
        SagaCommandFailed,
        async () => {
          await pause();
          await store.processed.record({ id: 'late-effect', type: Charge.type, processedAtMs: lateAt });
        },
        { processingGroup: 'reports' },
      );
    } else {
      await store.sagas.sagas.insert({
        id: 'a',
        type: def.name,
        version: 0,
        state: '{"count":0}',
        ended: false,
        associations: [],
        createdAtMs: 0,
        updatedAtMs: 0,
      });
      const target = path === 'saga parking' ? store.sagas.failures : queue;
      const method = path === 'saga parking' ? 'save' : 'record';
      if (path !== 'saga') {
        const original = target[method].bind(target);
        target[method] = async (...args) => {
          await original(...args);
          await pause();
        };
      }
    }
    // Seed a due failure so the claim can consume 10 ms of the original 30 ms reservation.
    await app.start();
    try {
      await entered.promise;
      clock.jump(lateAt - clock.now());
    } finally {
      resume.resolve();
    }
    if (lateAt < 30) assert.equal(await until(() => settlements[0], 'notice settled'), 'scheduleNoticeRetry');
    await app.shutdown();
    assert.deepEqual(counts, []);
    if (ordinary) {
      assert.equal(await store.processed.exists('early-effect'), true);
      assert.equal(await store.processed.exists('processor:default:failed:a:0'), true);
      assert.equal(await store.processed.exists('late-effect'), false);
      assert.equal(await store.processed.exists('processor:reports:failed:a:0'), false);
    } else {
      assert.equal((await store.sagas.sagas.findById('a')).state, '{"count":0}');
      assert.equal(await store.sagas.markers.exists(`saga:${def.name}:failed:a:0`), false);
      assert.equal(await queue.pending(), 0);
      assert.deepEqual(await store.sagas.failures.list(), []);
    }
    assert.equal((await claim(100_000, 200_000))?.noticeAttempts, lateAt < 30 ? 1 : 0);
    assert.equal(clock.pendingTimers(), 0);
  });
}

relayTest('the relay waits beyond the hub guard even when the derived wait exceeds Node’s timer limit', async (t) => {
  const hub = scriptedHub({ maxTimeoutMs: nodeTimerMax });
  const clock = fakeClock(0);
  const schedule = clock.setTimeout;
  clock.setTimeout = (callback, delay) => {
    assert.ok(delay <= nodeTimerMax, `Node would turn ${delay} ms into 1 ms`);
    return schedule(callback, delay);
  };
  const { app, queue } = appHarness(t, {
    hub,
    clock,
    settings: { sagasRelaySendTimeout: 1, sagasRelayLease: Number.MAX_SAFE_INTEGER },
  });
  await queue.record([entry('a', 0)]);
  await app.start();
  const request = await until(() => requests(hub)[0], 'relay wrote a command to the hub');
  clock.advance(2);
  await setImmediate();
  assert.equal((await queue.nextPending('a')).attempts, 0);
  answer(hub, request);
  await until(async () => (await queue.pending()) === 0, 'reply settled dispatch');
  assert.equal(requests(hub).length, 1);
});

for (const breakStream of [false, true]) {
  relayTest(
    `a hub ${breakStream ? 'disconnect after the write' : 'never acknowledging registration'} is transient`,
    async (t) => {
      const hub = scriptedHub({ silent: !breakStream });
      const { app, queue, clock } = appHarness(t, { hub });
      await queue.record([entry('a', 0)]);
      await app.start();
      if (breakStream) {
        await until(() => requests(hub)[0], 'relay wrote a command to the hub');
        hub.end();
      } else {
        await setImmediate();
        clock.advance(5000);
      }
      await until(async () => (await queue.nextPending('a')).attempts === 1, 'hub failure recorded a retry');
      assert.equal(requests(hub).length, Number(breakStream));
    },
  );
}

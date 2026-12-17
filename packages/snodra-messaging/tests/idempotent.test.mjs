import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { ErrorCode, Request, RequestKind } from '../dist/hubpb/hub.js';
import {
  App,
  ConfigurationError,
  currentTransaction,
  isRetryable,
  isUnknownOutcome,
  MemoryEventStore,
  MemoryStore,
  message,
  NoTelemetry,
  RegistrationClosedError,
  RetryableError,
  role,
  SagaCommandFailed,
  saga,
  t,
  UnknownOutcomeError,
} from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';
import { claimsAt, jwksEndpoint, signToken } from './jwks-fixture.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const check = (name, run) => test(name, { timeout: 5000 }, run);
const Charge = message('billing.Charge', { shape: t.object({ id: t.string() }) });
const Refund = message('billing.Refund', { shape: Charge.shape });
const Receipt = message('billing.Receipt', { shape: t.object({ number: t.integer() }) });
const Order = message('orders.OrderPlaced', { shape: Charge.shape });
const encoder = new TextEncoder();
const decoder = new TextDecoder();
const epoch = Date.parse('2026-12-07T10:00:00Z');

function harness(t, { hub, store = new MemoryStore(), eventStore, clock = fakeClock(epoch), settings, seams } = {}) {
  const outcomes = [];
  const telemetry = new NoTelemetry();
  telemetry.externalCall = (type, outcome) => outcomes.push([type, outcome]);
  const app = new App(
    {
      serviceName: 'billing-service',
      instanceId: 'billing-1',
      ...(hub ? { hubAddress: 'static://hub:7000' } : { hubEnabled: false }),
      outboxEnabled: false,
      externalCallsLease: 100,
      ...settings,
    },
    {
      clock,
      ...(store === null ? {} : { store }),
      eventStore,
      telemetry,
      ...(hub ? { dial: () => hub.client } : {}),
      ...seams,
    },
  );
  t.after(async () => {
    const stopped = app.shutdown();
    if (hub) void hub.halfClosed.then(() => hub.end());
    await stopped;
    assert.equal(clock.pendingTimers(), 0);
  });
  return { app, store, clock, outcomes };
}

const call = (app, key, id = 'order', signal) =>
  app.commands.send(Charge({ id }), Receipt, { headers: key === undefined ? {} : { 'idempotency-key': key }, signal });

const marked = (predicate) => (error) => error.code === 'HANDLER_ERROR' && predicate(error);

async function until(read, label) {
  for (let attempt = 0; attempt < 50; attempt += 1) {
    const value = await read();
    if (value) return value;
    await setImmediate();
  }
  assert.fail(label);
}

check('replays the encoded command reply, preserves the key verbatim and shares records across types', async (t) => {
  const { app, store, outcomes } = harness(t);
  let runs = 0;
  app.idempotentCommandHandler(Charge, Receipt, () => ({ number: ++runs }));
  app.idempotentCommandHandler(Refund, Receipt, () => assert.fail('the same key already succeeded'), {
    key: (value, context) => `${context.headers['key-prefix']}${value.id} `,
  });
  await app.start();
  assert.deepEqual(await call(app, ' order '), { number: 1 });
  assert.deepEqual(await call(app, ' order ', 'other-order'), { number: 1 });
  assert.deepEqual(await app.commands.send(Refund({ id: 'order' }), Receipt, { headers: { 'key-prefix': ' ' } }), {
    number: 1,
  });
  assert.equal((await store.external.find(' order ')).reply, '{"number":1}');
  assert.deepEqual(await call(app, 'order'), { number: 2 });
  assert.deepEqual(outcomes, [
    ['<anonymous>', 'succeeded'],
    ['<anonymous>', 'replayed'],
    ['<anonymous>', 'replayed'],
    ['<anonymous>', 'succeeded'],
  ]);
});

check('the external-call label is the handler function name, never the message type', async (t) => {
  const { app, outcomes } = harness(t);
  function chargeCustomer() {
    return { number: 1 };
  }
  app.idempotentCommandHandler(Charge, Receipt, chargeCustomer);
  await app.start();
  assert.deepEqual(await call(app, 'named'), { number: 1 });
  assert.deepEqual(await call(app, 'named'), { number: 1 });
  assert.deepEqual(outcomes, [
    ['chargeCustomer', 'succeeded'],
    ['chargeCustomer', 'replayed'],
  ]);
});

check('refuses missing, blank and invalid keys before inserting or running the handler', async (t) => {
  const { app, store, outcomes } = harness(t);
  store.external.insert = () => assert.fail('invalid key touched the store');
  app.idempotentCommandHandler(Charge, Receipt, () => assert.fail('invalid key ran'));
  app.idempotentCommandHandler(Refund, Receipt, () => assert.fail('invalid key ran'), {
    key: ({ id }) => {
      if (id === 'throws') throw new Error('could not compute');
      return id === 'missing' ? undefined : ' \t';
    },
  });
  await app.start();
  for (const key of [undefined, ' \n']) {
    await assert.rejects(call(app, key), { code: 'HANDLER_ERROR', message: /billing\.Charge.*key/ });
  }
  for (const id of ['blank', 'missing', 'throws']) {
    await assert.rejects(
      app.commands.send(Refund({ id }), Receipt, { headers: { 'idempotency-key': 'no-fallback' } }),
      {
        code: 'HANDLER_ERROR',
        message: /billing\.Refund.*key/,
      },
    );
  }
  assert.deepEqual(outcomes, []);
});

check('idempotent registrations close at start and require the message store', async (t) => {
  const { app } = harness(t, { store: null });
  app.idempotentCommandHandler(Charge, Receipt, () => ({ number: 1 }));
  const starting = app.start();
  assert.throws(() => app.idempotentCommandHandler(Refund, Receipt, () => {}), RegistrationClosedError);
  assert.throws(() => app.idempotentEventHandler(Order, () => {}), RegistrationClosedError);
  await assert.rejects(starting, { name: ConfigurationError.name, message: /idempotent.*message store/ });
});

check('idempotent events name the required store at startup', async (t) => {
  const { app } = harness(t, { store: null, eventStore: new MemoryEventStore() });
  app.idempotentEventHandler(Order, () => {});
  await assert.rejects(app.start(), { name: ConfigurationError.name, message: /idempotent.*message store/ });
});

check('guarded idempotent commands require a verifier at startup', async (t) => {
  const { app } = harness(t);
  app.idempotentCommandHandler(Charge, Receipt, () => {}, { guard: role('operator') });
  await assert.rejects(app.start(), { name: ConfigurationError.name, message: /billing\.Charge.*JWKS/ });
});

async function incoming(hub, id, key, headers = {}) {
  hub.send({
    message: {
      $case: 'request',
      request: Request.create({
        id,
        kind: RequestKind.COMMAND,
        type: Charge.type,
        payload: encoder.encode('{"id":"order"}'),
        headers: { 'idempotency-key': key, ...headers },
      }),
    },
  });
  return until(
    () =>
      hub.received.find(({ message }) => message?.$case === 'reply' && message.reply.requestId === id)?.message.reply
        .result,
    'handler replied',
  );
}

check('hub admission checks the guard before key derivation even on replay', async (t) => {
  const hub = scriptedHub();
  const issuer = 'https://issuer.test/';
  const { app, store } = harness(t, {
    hub,
    settings: { jwksUrl: 'https://issuer.test/keys', issuer },
    seams: { jwksHttp: jwksEndpoint().http },
  });
  const token = (roles) => ({ authorization: `Bearer ${signToken(claimsAt(epoch, issuer, { roles }))}` });
  let keys = 0;
  let runs = 0;
  app.idempotentCommandHandler(Charge, Receipt, () => ({ number: ++runs }), {
    guard: role('operator'),
    key: (_, context) => {
      keys += 1;
      return context.headers['idempotency-key'];
    },
  });
  await app.start();
  await app.ready();
  assert.equal((await incoming(hub, 'anonymous', 'guarded')).error.code, ErrorCode.UNAUTHENTICATED);
  assert.equal(await store.external.find('guarded'), undefined);
  assert.equal((await incoming(hub, 'allowed', 'guarded', token(['operator']))).$case, 'payload');
  assert.equal((await incoming(hub, 'denied', 'guarded', token(['reader']))).error.code, ErrorCode.PERMISSION_DENIED);
  assert.equal((await incoming(hub, 'again', 'guarded', token(['operator']))).$case, 'payload');
  assert.equal(keys, 2);
  assert.equal(runs, 1);
});

check('settles body failures and records retryable, failed and unknown outcomes on replay paths', async (t) => {
  const { app, store, outcomes } = harness(t);
  let runs = 0;
  app.idempotentCommandHandler(Charge, Receipt, ({ id }) => {
    runs += 1;
    if (id === 'failed') throw new Error('card declined');
    if (id === 'unknown') throw new UnknownOutcomeError(new Error('partner disconnected'));
    if (id === 'retry') throw new RetryableError(new Error('partner unavailable'));
    return { number: 3 };
  });
  await app.start();
  await assert.rejects(call(app, 'failure', 'failed'), { code: 'HANDLER_ERROR', message: 'card declined' });
  assert.equal((await store.external.find('failure')).error, '{"code":"HANDLER_ERROR","message":"card declined"}');
  await assert.rejects(call(app, 'failure'), { code: 'HANDLER_ERROR', message: 'card declined' });
  await assert.rejects(call(app, 'uncertain', 'unknown'), marked(isUnknownOutcome));
  assert.equal((await store.external.find('uncertain')).status, 'UNKNOWN');
  await assert.rejects(call(app, 'uncertain'), marked(isUnknownOutcome));
  await assert.rejects(call(app, 'transient', 'retry'), marked(isRetryable));
  assert.equal(await store.external.find('transient'), undefined);
  assert.deepEqual(await call(app, 'transient'), { number: 3 });
  assert.equal(runs, 4);
  assert.deepEqual(
    outcomes.map(([, outcome]) => outcome),
    ['failed', 'failed', 'unknown', 'unknown', 'retryable', 'succeeded'],
  );
});

for (const externalIdempotent of [false, true]) {
  check(`competing calls fence stale success (externalIdempotent: ${externalIdempotent})`, async (t) => {
    const { app, store, clock, outcomes } = harness(t);
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    let runs = 0;
    app.idempotentCommandHandler(
      Charge,
      Receipt,
      async () => {
        runs += 1;
        if (runs === 1) {
          entered.resolve();
          await release.promise;
          return { number: 1 };
        }
        return { number: 2 };
      },
      { externalIdempotent },
    );
    await app.start();
    const first = call(app, 'competing');
    const stale = assert.rejects(first, marked(externalIdempotent ? isRetryable : isUnknownOutcome));
    void stale.catch(() => {});
    await entered.promise;
    const original = await store.external.find('competing');
    clock.advance(99);
    await assert.rejects(call(app, 'competing'), marked(isRetryable));
    clock.advance(1);
    if (externalIdempotent) assert.deepEqual(await call(app, 'competing'), { number: 2 });
    else await assert.rejects(call(app, 'competing'), marked(isUnknownOutcome));
    release.resolve();
    await stale;
    const final = await store.external.find('competing');
    assert.equal(runs, externalIdempotent ? 2 : 1);
    assert.equal(original.attempts, 1);
    assert.equal(final.attempts, externalIdempotent ? 2 : 1);
    assert.equal(final.status, externalIdempotent ? 'SUCCEEDED' : 'UNKNOWN');
    assert.equal(final.reply, externalIdempotent ? '{"number":2}' : undefined);
    assert.deepEqual(
      outcomes.map(([, outcome]) => outcome),
      externalIdempotent ? ['retryable', 'succeeded', 'retryable'] : ['retryable', 'unknown', 'unknown'],
    );
  });
}

check('retries a lost lease CAS at most three rounds and reports a retryable result', async (t) => {
  const { app, store, clock, outcomes } = harness(t);
  const insert = store.external.insert.bind(store.external);
  await insert({
    key: 'racing',
    status: 'IN_PROGRESS',
    attempts: 1,
    owner: 'other',
    leaseUntilMs: epoch,
    updatedAtMs: epoch - 1,
  });
  let races = 0;
  store.external.expire = async () => {
    races += 1;
    return false;
  };
  app.idempotentCommandHandler(Charge, Receipt, () => assert.fail('CAS never won'));
  await app.start();
  await assert.rejects(call(app, 'racing'), marked(isRetryable));
  assert.equal(races, 3);
  assert.deepEqual(outcomes, [['<anonymous>', 'retryable']]);
  assert.equal(clock.now(), epoch);
});

check('a late insert may commit after timeout but cannot run the body or continue acquisition', async (t) => {
  const { app, store, clock, outcomes } = harness(t);
  const insert = store.external.insert.bind(store.external);
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const committed = Promise.withResolvers();
  store.external.insert = async (record) => {
    entered.resolve();
    await release.promise;
    try {
      return await insert(record);
    } finally {
      committed.resolve();
    }
  };
  let runs = 0;
  app.idempotentCommandHandler(Charge, Receipt, () => {
    runs += 1;
    return { number: 1 };
  });
  await app.start();
  const pending = assert.rejects(call(app, 'hung'), marked(isRetryable));
  void pending.catch(() => {});
  await entered.promise;
  clock.advance(100);
  await pending;
  assert.equal(await store.external.find('hung'), undefined);
  release.resolve();
  await committed.promise;
  await setImmediate();
  assert.equal((await store.external.find('hung')).status, 'IN_PROGRESS');
  assert.equal(runs, 0);
  await assert.rejects(call(app, 'hung'), marked(isUnknownOutcome));
  assert.deepEqual(
    outcomes.map(([, outcome]) => outcome),
    ['retryable', 'unknown'],
  );
});

check('an acquisition timeout covers insert and find together and abandons a late read', async (t) => {
  const { app, store, clock } = harness(t);
  const inserted = Promise.withResolvers();
  const read = Promise.withResolvers();
  const found = Promise.withResolvers();
  let inserts = 0;
  store.external.insert = () => {
    inserts += 1;
    return inserted.promise;
  };
  store.external.find = () => {
    read.resolve();
    return found.promise;
  };
  app.idempotentCommandHandler(Charge, Receipt, () => assert.fail('acquisition did not finish'));
  await app.start();
  const pending = assert.rejects(call(app, 'hung'), marked(isRetryable));
  void pending.catch(() => {});
  await until(() => inserts, 'insert started');
  clock.advance(90);
  inserted.resolve(false);
  await read.promise;
  clock.advance(10);
  await pending;
  found.resolve(undefined);
  await setImmediate();
  assert.equal(inserts, 1, 'a late read cannot start a second round');
});

check('long configured leases use supported timers and saturate the stored expiry', async (t) => {
  const time = fakeClock(epoch);
  const maxDelay = 0x7fffffff;
  const clock = {
    ...time,
    setTimeout(fn, delay) {
      assert.ok(delay <= maxDelay, 'Node would shorten an oversized timer');
      return time.setTimeout(fn, delay);
    },
  };
  const { app, store } = harness(t, { clock, settings: { externalCallsLease: Number.MAX_SAFE_INTEGER } });
  const insert = store.external.insert.bind(store.external);
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  store.external.insert = async (record) => {
    const result = await insert(record);
    entered.resolve();
    await release.promise;
    return result;
  };
  app.idempotentCommandHandler(Charge, Receipt, () => ({ number: 1 }));
  await app.start();
  const pending = call(app, 'long');
  void pending.catch(() => {});
  await entered.promise;
  assert.equal((await store.external.find('long')).leaseUntilMs, 253_402_300_799_999);
  clock.jump(maxDelay + 1);
  clock.advance(0);
  release.resolve();
  assert.deepEqual(await pending, { number: 1 });
});

check('timed-out success and best-effort UNKNOWN are distinct owner-guarded writes', async (t) => {
  const { app, store, clock, outcomes } = harness(t);
  const succeed = store.external.succeed.bind(store.external);
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const followUp = Promise.withResolvers();
  const mark = store.external.markUnknown.bind(store.external);
  const releaseMark = Promise.withResolvers();
  store.external.succeed = async (...args) => {
    started.resolve();
    await release.promise;
    return succeed(...args);
  };
  store.external.markUnknown = async (...args) => {
    followUp.resolve();
    await releaseMark.promise;
    return mark(...args);
  };
  app.idempotentCommandHandler(Charge, Receipt, () => ({ number: 1 }));
  await app.start();
  const pending = assert.rejects(call(app, 'settle'), marked(isUnknownOutcome));
  void pending.catch(() => {});
  await started.promise;
  clock.advance(100);
  await followUp.promise;
  clock.advance(5000);
  await pending;
  assert.equal((await store.external.find('settle')).status, 'IN_PROGRESS');
  release.resolve();
  await until(async () => (await store.external.find('settle')).status === 'SUCCEEDED', 'late success writes');
  releaseMark.resolve();
  await setImmediate();
  assert.deepEqual(await call(app, 'settle'), { number: 1 });
  assert.deepEqual(outcomes, [
    ['<anonymous>', 'unknown'],
    ['<anonymous>', 'replayed'],
  ]);
});

check('an aborted acquisition does not run the body even if the insert subsequently succeeds', async (t) => {
  const { app, store, outcomes } = harness(t);
  const insert = store.external.insert.bind(store.external);
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  store.external.insert = async (record) => {
    entered.resolve();
    await release.promise;
    return insert(record);
  };
  app.idempotentCommandHandler(Charge, Receipt, () => assert.fail('the acquisition was cancelled'));
  await app.start();
  const controller = new AbortController();
  const pending = assert.rejects(call(app, 'cancelled', 'order', controller.signal), (error) => !isRetryable(error));
  void pending.catch(() => {});
  await entered.promise;
  controller.abort();
  await pending;
  release.resolve();
  await until(() => store.external.find('cancelled'), 'late insert can still write');
  assert.deepEqual(outcomes, []);
});

check('shutdown aborts a local idempotent command; a cancelled body leaves its lease in progress', async (t) => {
  const { app, store, outcomes } = harness(t);
  const entered = Promise.withResolvers();
  app.idempotentCommandHandler(Charge, Receipt, async (_value, context) => {
    entered.resolve(context.signal);
    await new Promise((resolve) => context.signal.addEventListener('abort', resolve, { once: true }));
    context.signal.throwIfAborted();
  });
  await app.start();
  const pending = assert.rejects(call(app, 'shutdown'));
  void pending.catch(() => {});
  const signal = await entered.promise;
  await app.shutdown();
  assert.equal(signal.aborted, true);
  await pending;
  assert.equal((await store.external.find('shutdown')).status, 'IN_PROGRESS');
  assert.deepEqual(outcomes, []);
});

check('shutdown drains a held local settlement before stopping store background work', async (t) => {
  const { app, store, clock } = harness(t);
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const succeed = store.external.succeed.bind(store.external);
  let backgroundStopped = false;
  store.background = (signal) =>
    new Promise((resolve) => {
      signal.addEventListener(
        'abort',
        () => {
          backgroundStopped = true;
          resolve();
        },
        { once: true },
      );
    });
  store.external.succeed = async (...args) => {
    started.resolve();
    await release.promise;
    assert.equal(backgroundStopped, false);
    return succeed(...args);
  };
  app.idempotentCommandHandler(Charge, Receipt, () => ({ number: 12 }));
  await app.start();
  const pending = call(app, 'drained');
  const result = pending.catch((error) => error);
  await started.promise;
  let stopped = false;
  const stopping = app.shutdown().then(() => {
    stopped = true;
  });
  await setImmediate();
  const stoppedWhileHeld = stopped;
  release.resolve();
  await stopping;
  assert.equal(stoppedWhileHeld, false);
  assert.equal(backgroundStopped, true);
  assert.deepEqual(await result, { number: 12 });
  assert.equal(clock.pendingTimers(), 0);
});

check(
  'shutdown drains the separately bounded UNKNOWN follow-up without waiting for uncancellable writes',
  async (t) => {
    const { app, store, clock, outcomes } = harness(t);
    const started = Promise.withResolvers();
    const followUp = Promise.withResolvers();
    const succeed = store.external.succeed.bind(store.external);
    const release = Promise.withResolvers();
    store.external.succeed = async (...args) => {
      started.resolve();
      await release.promise;
      return succeed(...args);
    };
    store.external.markUnknown = () => {
      followUp.resolve();
      return new Promise(() => {});
    };
    app.idempotentCommandHandler(Charge, Receipt, () => ({ number: 1 }));
    await app.start();
    const pending = call(app, 'follow-up').catch((error) => error);
    await started.promise;
    let stopped = false;
    const stopping = app.shutdown().then(() => {
      stopped = true;
    });
    clock.advance(100);
    await followUp.promise;
    clock.advance(4999);
    await setImmediate();
    const stoppedBeforeFollowUpExpired = stopped;
    clock.advance(1);
    await stopping;
    assert.equal(stoppedBeforeFollowUpExpired, false);
    assert.equal(isUnknownOutcome(await pending), true);
    assert.equal(clock.pendingTimers(), 0);
    assert.deepEqual(outcomes, [['<anonymous>', 'unknown']]);
    release.resolve();
    await until(
      async () => (await store.external.find('follow-up')).status === 'SUCCEEDED',
      'an issued write can still commit',
    );
    assert.equal(clock.pendingTimers(), 0);
    assert.deepEqual(outcomes, [['<anonymous>', 'unknown']]);
  },
);

for (const entryPoint of ['hub', 'event']) {
  check(`shutdown drains ${entryPoint} settlement beyond the handler drain`, async (t) => {
    const hub = entryPoint === 'hub' ? scriptedHub() : undefined;
    const eventStore = entryPoint === 'event' ? new MemoryEventStore({ segments: 1 }) : undefined;
    const { app, store, clock } = harness(t, { hub, eventStore, settings: { externalCallsLease: 20_000 } });
    const started = Promise.withResolvers();
    const release = Promise.withResolvers();
    const succeed = store.external.succeed.bind(store.external);
    store.external.succeed = async (...args) => {
      started.resolve();
      await release.promise;
      return succeed(...args);
    };
    if (hub) app.idempotentCommandHandler(Charge, Receipt, () => ({ number: 12 }));
    else app.idempotentEventHandler(Order, () => {});
    await app.start();
    if (hub) {
      await app.ready();
      hub.send({
        message: {
          $case: 'request',
          request: Request.create({
            id: 'hub-delivery',
            kind: RequestKind.COMMAND,
            type: Charge.type,
            payload: encoder.encode('{"id":"order"}'),
            headers: { 'idempotency-key': 'drained' },
          }),
        },
      });
    } else await eventStore.publish(order('event-delivery', 'drained'));
    await started.promise;
    let stopped = false;
    const stopping = app.shutdown().then(() => {
      stopped = true;
    });
    if (hub) void hub.halfClosed.then(() => hub.end());
    await setImmediate();
    clock.advance(5000);
    await setImmediate();
    const stoppedWhileHeld = stopped;
    release.resolve();
    await stopping;
    assert.equal(stoppedWhileHeld, false);
    assert.equal((await store.external.find('drained')).status, 'SUCCEEDED');
    assert.equal(clock.pendingTimers(), 0);
  });
}

check('a local adapter can await its own app shutdown without admitting a late settlement', async (t) => {
  const { app, store, clock, outcomes } = harness(t);
  const release = Promise.withResolvers();
  const bodyStoppedApp = Promise.withResolvers();
  app.idempotentCommandHandler(Charge, Receipt, async () => {
    await app.shutdown();
    bodyStoppedApp.resolve();
    await release.promise;
    return { number: 12 };
  });
  await app.start();
  const pending = call(app, 'self-stop').catch((error) => error);
  await bodyStoppedApp.promise;
  release.resolve();
  const result = await pending;
  assert.ok(result instanceof Error);
  assert.equal((await store.external.find('self-stop')).status, 'IN_PROGRESS');
  assert.equal(clock.pendingTimers(), 0);
  assert.deepEqual(outcomes, []);
});

check('caller cancellation while running still records a completed external effect', async (t) => {
  const { app, store } = harness(t);
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  app.idempotentCommandHandler(Charge, Receipt, async (_, context) => {
    started.resolve(context.signal);
    await release.promise;
    assert.equal(context.signal.aborted, true);
    return { number: 12 };
  });
  await app.start();
  const controller = new AbortController();
  const pending = call(app, 'completed', 'order', controller.signal).catch(() => undefined);
  await started.promise;
  controller.abort();
  release.resolve();
  await pending;
  assert.equal((await store.external.find('completed')).status, 'SUCCEEDED');
  assert.deepEqual(await call(app, 'completed'), { number: 12 });
});

check('ingress cancellation still lets a completed idempotent effect settle and replay', async (tc) => {
  const { app, store } = harness(tc, { eventStore: new MemoryEventStore(), settings: { consumerEnabled: false } });
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  let runs = 0;
  app.idempotentEventHandler(Order, async () => {
    runs++;
    entered.resolve();
    await release.promise;
  });
  await app.start();
  const controller = new AbortController();
  const deliver = (signal) =>
    app.acceptExternal('partner', 'one', Order({ id: 'one' }), {
      headers: { 'idempotency-key': 'completed-ingress' },
      signal,
    });
  const pending = assert.rejects(deliver(controller.signal), { name: 'AbortError' });
  await entered.promise;
  controller.abort();
  await pending;
  release.resolve();
  await until(
    async () => (await store.external.find('completed-ingress'))?.status === 'SUCCEEDED',
    'effect did not settle',
  );
  assert.equal(await deliver(), 'accepted');
  assert.equal(runs, 1);
});

check('idempotent registration accepts a frozen external port with private receiver state', async (tc) => {
  const store = new MemoryStore();
  class ExternalPort {
    #calls = store.external;
    insert = (record) => this.#calls.insert(record);
    find(key) {
      return this.#calls.find(key);
    }
    succeed(key, owner, reply, at) {
      return this.#calls.succeed(key, owner, reply, at);
    }
  }
  store.external = Object.freeze(new ExternalPort());
  const { app } = harness(tc, { store });
  let runs = 0;
  app.idempotentCommandHandler(Charge, Receipt, () => ({ number: ++runs }));
  await app.start();
  assert.deepEqual(await call(app, 'frozen'), { number: 1 });
  assert.deepEqual(await call(app, 'frozen'), { number: 1 });
});

check('ingress completion after shutdown cannot start idempotent settlement', async (tc) => {
  const { app, store } = harness(tc, { eventStore: new MemoryEventStore(), settings: { consumerEnabled: false } });
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  app.idempotentEventHandler(Order, async () => {
    entered.resolve();
    await release.promise;
  });
  await app.start();
  const delivery = assert.rejects(
    app.acceptExternal('partner', 'one', Order({ id: 'one' }), {
      headers: { 'idempotency-key': 'after-stop' },
    }),
    { name: 'AbortError' },
  );
  await entered.promise;
  await app.shutdown();
  await delivery;
  release.resolve();
  await setImmediate();
  assert.equal((await store.external.find('after-stop')).status, 'IN_PROGRESS');
});

check('a rejected acquisition is retryable at the absolute deadline even before the timer callback', async (t) => {
  const { app, store, clock, outcomes } = harness(t);
  const started = Promise.withResolvers();
  const write = Promise.withResolvers();
  store.external.insert = () => {
    started.resolve();
    return write.promise;
  };
  app.idempotentCommandHandler(Charge, Receipt, () => assert.fail('acquisition failed'));
  await app.start();
  const pending = call(app, 'deadline').catch((error) => error);
  await started.promise;
  clock.jump(100);
  write.reject(new Error('store rejected at deadline'));
  assert.equal(isRetryable(await pending), true);
  assert.deepEqual(outcomes, [['<anonymous>', 'retryable']]);
});

check('an early store rejection preserves its message, and cancellation beats the acquisition deadline', async (t) => {
  const { app, store, clock, outcomes } = harness(t);
  store.external.insert = async () => {
    throw new Error('store rejected early');
  };
  app.idempotentCommandHandler(Charge, Receipt, () => assert.fail('acquisition failed'));
  await app.start();
  await assert.rejects(call(app, 'early'), { code: 'HANDLER_ERROR', message: 'store rejected early' });
  const started = Promise.withResolvers();
  const write = Promise.withResolvers();
  store.external.insert = () => {
    started.resolve();
    return write.promise;
  };
  const controller = new AbortController();
  const pending = call(app, 'cancelled-at-deadline', 'order', controller.signal).catch((error) => error);
  await started.promise;
  clock.jump(100);
  write.reject(new Error('store rejected at deadline'));
  controller.abort(new Error('caller cancelled at deadline'));
  const error = await pending;
  assert.equal(isRetryable(error), false);
  assert.equal(error.message, 'caller cancelled at deadline');
  assert.deepEqual(outcomes, []);
});

function order(id, key) {
  return {
    source: 'snodra.events',
    id,
    type: Order.type,
    key: id,
    headers: {
      id,
      type: Order.type,
      source: 'orders-service',
      timestamp: new Date(epoch).toISOString(),
      correlationId: id,
      userId: '',
      'snodra-schema-version': '1',
      'idempotency-key': key,
    },
    payload: encoder.encode('{"id":"order"}'),
  };
}

check(
  'event body is transactional but its external record survives rollback; processor and replay options apply',
  async (t) => {
    const events = new MemoryEventStore({ segments: 1 });
    const { app, store, outcomes } = harness(t, { eventStore: events, settings: { consumerMaxAttempts: 1 } });
    let skipped = 0;
    let runs = 0;
    app.idempotentEventHandler(
      Order,
      () => {
        skipped += 1;
      },
      {
        processingGroup: 'billing',
        replay: false,
        key: (_, context) => `skip:${context.headers.id}`,
      },
    );
    app.idempotentEventHandler(
      Order,
      async () => {
        assert.ok(currentTransaction());
        runs += 1;
        await store.processed.record({ id: 'transactional-effect', type: Order.type, processedAtMs: epoch });
      },
      { processingGroup: 'billing' },
    );
    app.eventHandler(
      Order,
      (_value, context) => {
        if (context.headers.id === 'first') throw new Error('roll back the processor transaction');
      },
      { processingGroup: 'billing' },
    );
    await store.control.setReplay(
      'billing',
      [{ source: 'snodra.events', segment: '0', start: '0', until: '2' }],
      epoch,
    );
    await app.start();
    await events.publish(order('first', 'event-key'));
    await until(async () => (await store.deadLetters.list('billing'))[0], 'event was parked');
    assert.equal(await store.processed.exists('transactional-effect'), false);
    assert.equal((await store.external.find('event-key')).status, 'SUCCEEDED');
    await events.publish(order('second', 'event-key'));
    await until(() => outcomes.length === 2, 'second event replayed the external result');
    await events.publish(order('live', 'different-key'));
    await until(() => skipped === 1 && runs === 2, 'a live event runs both configured handlers');
    assert.equal(await store.external.find('skip:first'), undefined);
    assert.equal(await store.external.find('skip:second'), undefined);
    assert.deepEqual(outcomes.slice(0, 2), [
      ['<anonymous>', 'succeeded'],
      ['<anonymous>', 'replayed'],
    ]);
  },
);

check('the handler emits exact marker bytes and its local caller classifies both markers', async (t) => {
  const hub = scriptedHub();
  const { app, outcomes } = harness(t, { hub });
  app.idempotentCommandHandler(Charge, Receipt, (_value, context) => {
    if (context.headers['idempotency-key'] === 'retry') throw new RetryableError();
    throw new UnknownOutcomeError();
  });
  await app.start();
  await app.ready();
  for (const [key, bytes, predicate] of [
    ['retry', '{"snodra":"retryable"}', isRetryable],
    ['unknown', '{"snodra":"unknown-outcome"}', isUnknownOutcome],
  ]) {
    const result = await incoming(hub, key, key);
    assert.equal(result.error.code, ErrorCode.HANDLER_ERROR);
    assert.equal(decoder.decode(result.error.details), bytes);
    await assert.rejects(call(app, key), marked(predicate));
  }
  assert.deepEqual(
    outcomes.map(([, outcome]) => outcome),
    ['retryable', 'retryable', 'unknown', 'unknown'],
  );
});

check('the saga relay retries a local idempotent marker and gives up a local unknown outcome', async (ctx) => {
  const { app, store } = harness(ctx, { eventStore: new MemoryEventStore(), settings: { consumerEnabled: false } });
  const notices = [];
  app.eventHandler(SagaCommandFailed, (notice) => notices.push(notice));
  app.saga(
    saga('orders.Payment', { state: t.object({}) })
      .initial(() => ({}))
      .start(Order, { association: 'id' }, () => {}),
  );
  app.idempotentCommandHandler(Charge, Receipt, ({ id }) => {
    if (id === 'retry') throw new RetryableError();
    throw new UnknownOutcomeError();
  });
  const queue = store.sagas.dispatch;
  await queue.record(
    ['retry', 'unknown'].map((id) => ({
      id: `${id}:0`,
      sagaId: id,
      seq: 0,
      kind: 'COMMAND',
      type: Charge.type,
      payload: JSON.stringify({ id }),
      headers: {},
      routingKey: '',
      createdAtMs: epoch,
      attempts: 0,
    })),
  );
  await app.start();
  await until(async () => (await queue.nextPending('retry'))?.attempts === 1, 'retryable marker was retried');
  const notice = await until(() => notices[0], 'unknown outcome was noticed');
  assert.equal(notice.reason, 'UNKNOWN_OUTCOME');
  assert.equal(await store.external.find('retry:0'), undefined);
  assert.equal((await store.external.find('unknown:0')).status, 'UNKNOWN');
});

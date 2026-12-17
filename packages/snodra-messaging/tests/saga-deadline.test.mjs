import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate } from 'node:timers/promises';
import {
  App,
  currentTransaction,
  MemoryEventStore,
  MemoryStore,
  message,
  NoTelemetry,
  SagaError,
  saga,
  t,
} from '../dist/index.js';
import { SagaRegistry } from '../dist/internal/saga-registry.js';
import { SagaStage } from '../dist/internal/saga-stage.js';
import { fakeClock } from './fake-clock.mjs';

const deadlineTest = (name, fn) => test(name, { timeout: 5000 }, fn);
const sagaType = 'orders.Payment';
const Order = message('orders.OrderPlaced', { shape: t.object({ id: t.string() }) });
const Timeout = message('orders.Timeout', { shape: t.object({ amount: t.integer() }) });

function payment() {
  return saga(sagaType, { state: t.object({ count: t.integer() }) })
    .initial(() => ({ count: 0 }))
    .start(Order, { association: 'id' }, () => {});
}

async function seed(store, id = 'payment', ended = false) {
  await store.sagas.sagas.insert({
    id,
    type: sagaType,
    state: '{"count":0}',
    associations: [],
    ended,
    endedAtMs: ended ? 0 : undefined,
    version: 0,
    createdAtMs: 0,
    updatedAtMs: 0,
  });
}

function deadline(id, options = {}) {
  return { id, sagaId: 'payment', sagaType, name: 'timeout', dueAtMs: 0, status: 'SCHEDULED', ...options };
}

async function harness(t, def, { counts = true, lease = 20, now = 0 } = {}) {
  const { SagaDeadlineScheduler } = await import('../dist/internal/saga-deadline.js').catch(() => ({}));
  assert.ok(SagaDeadlineScheduler, 'the saga deadline scheduler is available');
  const store = new MemoryStore();
  const clock = fakeClock(now);
  const fired = [];
  const telemetry = new NoTelemetry();
  telemetry.countsSagas = counts;
  telemetry.deadlineFired = (name) => fired.push(name);
  const registry = new SagaRegistry();
  registry.add(def);
  const stage = new SagaStage({ store, registry, clock, maxAttempts: 1, telemetry, replyVersion: () => undefined });
  const deadlines = store.sagas.deadlines;
  function scheduler(workerClock = clock) {
    const worker = new SagaDeadlineScheduler({
      deadlines,
      stage,
      clock: workerClock,
      telemetry,
      settings: { deadlinesLease: lease, deadlinesPollInterval: 100 },
    });
    t.after(() => worker.stop());
    return worker;
  }
  return { store, clock, fired, deadlines, scheduler };
}

function appHarness(t, def, { store = new MemoryStore(), clock = fakeClock(), settings = {}, observe, dial } = {}) {
  const telemetry = new NoTelemetry();
  telemetry.countsSagas = true;
  let gauges;
  telemetry.observeGauges = (read) => {
    gauges = read;
    observe?.(app);
  };
  const app = new App(
    {
      serviceName: 'orders-service',
      hubEnabled: false,
      consumerEnabled: false,
      outboxEnabled: false,
      ...settings,
    },
    { store, clock, eventStore: new MemoryEventStore(), telemetry, ...(dial === undefined ? {} : { dial }) },
  );
  if (def !== undefined) app.saga(def);
  t.after(async () => {
    await app.shutdown();
    assert.equal(clock.pendingTimers(), 0);
  });
  return { app, store, clock, deadlines: store.sagas.deadlines, gauges: () => gauges() };
}

deadlineTest('two schedulers overlap without firing the same live claim', async (t) => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  let calls = 0;
  const def = payment().deadline('timeout', {}, async (state) => {
    calls += 1;
    entered.resolve();
    await release.promise;
    state.count += 1;
  });
  const { store, fired, deadlines, scheduler } = await harness(t, def);
  await seed(store);
  await deadlines.insert(deadline('due'));
  await deadlines.insert(deadline('future', { dueAtMs: 1 }));
  await deadlines.insert(deadline('cancelled'));
  await deadlines.cancel('payment', 'cancelled', 0);
  const first = scheduler();
  const second = scheduler();
  const polling = first.runOnce();
  try {
    await entered.promise;
    assert.equal((await deadlines.findScheduled('due')).claimedUntilMs, 20);
    await second.runOnce();
    assert.equal(calls, 1);
    assert.deepEqual(fired, []);
    assert.deepEqual([...second.deadlinesDue], [['timeout', 1]]);
  } finally {
    release.resolve();
    await polling;
  }
  await second.runOnce();
  assert.equal(calls, 1);
  assert.deepEqual(fired, ['timeout']);
  assert.deepEqual([...second.deadlinesDue], [['timeout', 0]]);
  assert.equal((await deadlines.findScheduled('future')).claimedBy, undefined);
});

for (const hubEnabled of [false, true]) {
  deadlineTest(`stop from observeGauges does not start workers (hubEnabled: ${hubEnabled})`, async (t) => {
    let stopping;
    let dials = 0;
    const { app, store, deadlines, clock } = appHarness(t, payment(), {
      settings: { hubEnabled, ...(hubEnabled ? { hubAddress: 'static://hub:7000' } : {}), outboxEnabled: true },
      observe: (started) => {
        stopping = started.shutdown();
      },
      dial: () => {
        dials += 1;
        throw new Error('unexpected dial');
      },
    });
    const claims = t.mock.method(deadlines, 'claimDue');
    const counts = t.mock.method(deadlines, 'countOverdueByName');
    const dispatch = t.mock.method(store.sagas.dispatch, 'dueSagas');
    const outbox = t.mock.method(store.outbox, 'onAppend');
    await app.start();
    assert.ok(stopping);
    await stopping;
    await setImmediate();
    assert.deepEqual(
      [dials, claims, counts, dispatch, outbox].map((item) => item.mock?.callCount() ?? item),
      [0, 0, 0, 0, 0],
    );
    assert.equal(clock.pendingTimers(), 0);
  });
}

deadlineTest('stop from the outbox subscription hook prevents later startup work', async (t) => {
  let stopping;
  const { app, store, deadlines } = appHarness(t, payment(), { settings: { outboxEnabled: true } });
  const subscribe = store.outbox.onAppend.bind(store.outbox);
  t.mock.method(store.outbox, 'onAppend', (listener) => {
    stopping = app.shutdown();
    return subscribe(listener);
  });
  const claims = t.mock.method(deadlines, 'claimDue');
  const dispatch = t.mock.method(store.sagas.dispatch, 'dueSagas');
  await app.start();
  assert.ok(stopping);
  await stopping;
  await setImmediate();
  assert.equal(claims.mock.callCount(), 0);
  assert.equal(dispatch.mock.callCount(), 0);
});

for (const method of ['findScheduled', 'findById', 'markFired']) {
  deadlineTest(`stop waits for ${method} and skips the remaining firing work`, async (t) => {
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    let calls = 0;
    const { app, store, deadlines } = appHarness(
      t,
      payment().deadline('timeout', {}, () => (calls += 1)),
    );
    await seed(store);
    await deadlines.insert(deadline('due'));
    const port = method === 'findById' ? store.sagas.sagas : deadlines;
    const operation = port[method].bind(port);
    t.mock.method(port, method, async (...args) => {
      entered.resolve();
      await release.promise;
      return operation(...args);
    });
    const next =
      method === 'findScheduled'
        ? t.mock.method(store.sagas.sagas, 'findById')
        : method === 'findById'
          ? t.mock.method(deadlines, 'markFired')
          : undefined;
    await app.start();
    let stopped = false;
    let stopping;
    try {
      await entered.promise;
      stopping = app.shutdown().then(() => {
        stopped = true;
      });
      await setImmediate();
      assert.equal(stopped, false);
    } finally {
      release.resolve();
      await (stopping ?? app.shutdown());
    }
    assert.equal(calls, 0);
    assert.equal(next?.mock.callCount() ?? 0, 0);
    assert.ok(await deadlines.findScheduled('due'));
    assert.equal((await store.sagas.sagas.findById('payment')).version, 0);
  });
}

deadlineTest('stop waits for an issued commit and keeps its successful result', async (t) => {
  const committing = Promise.withResolvers();
  const release = Promise.withResolvers();
  const { app, store, deadlines } = appHarness(
    t,
    payment().deadline('timeout', {}, (state) => {
      state.count += 1;
    }),
  );
  await seed(store);
  await deadlines.insert(deadline('due'));
  const transaction = store.transaction.bind(store);
  t.mock.method(store, 'transaction', (body) =>
    transaction(async (tx) => {
      const result = await body(tx);
      committing.resolve();
      await release.promise;
      return result;
    }),
  );
  await app.start();
  let stopping;
  let stopped = false;
  try {
    await committing.promise;
    stopping = app.shutdown().then(() => {
      stopped = true;
    });
    await setImmediate();
    assert.equal(stopped, false);
  } finally {
    release.resolve();
    await (stopping ?? app.shutdown());
  }
  assert.equal((await store.sagas.sagas.findById('payment')).version, 1);
  assert.equal(await deadlines.findScheduled('due'), undefined);
});

deadlineTest('unprintable poll and handler failures leave the scheduler running', async (t) => {
  const def = payment().deadline('timeout', {}, (_state, _payload, ctx) => {
    if (ctx.correlationId === 'bad') throw Object.create(null);
  });
  const { store, deadlines, scheduler, clock, fired } = await harness(t, def, { lease: 1000 });
  await seed(store);
  await deadlines.insert(deadline('bad'));
  await deadlines.insert(deadline('good'));
  const claimDue = deadlines.claimDue.bind(deadlines);
  let first = true;
  t.mock.method(deadlines, 'claimDue', async (...args) => {
    if (first) {
      first = false;
      throw Object.create(null);
    }
    return claimDue(...args);
  });
  const worker = scheduler();
  worker.start();
  await setImmediate();
  assert.equal(clock.pendingTimers(), 1);
  clock.advance(100);
  await setImmediate();
  assert.deepEqual(fired, ['timeout']);
  assert.ok(await deadlines.findScheduled('bad'));
  assert.equal(await deadlines.findScheduled('good'), undefined);
  await worker.stop();
  assert.equal(clock.pendingTimers(), 0);
});

deadlineTest('timer arming failure stops automatic polls without a rejected task or retry spin', async (t) => {
  const { clock, deadlines, scheduler } = await harness(t, payment());
  const claim = t.mock.method(deadlines, 'claimDue');
  const arm = t.mock.method(clock, 'setTimeout', () => {
    throw Object.create(null);
  });
  const worker = scheduler();
  worker.start();
  await setImmediate();
  clock.advance(10_000);
  await setImmediate();
  assert.equal(arm.mock.callCount(), 1);
  assert.equal(claim.mock.callCount(), 1);
  await worker.stop();
  assert.equal(clock.pendingTimers(), 0);
});

for (const boundary of ['claimDue', 'findScheduled', 'peer owner', 'findById', 'markFired', 'handler']) {
  deadlineTest(`expired work does not fire or settle after ${boundary} returns`, async (t) => {
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    let calls = 0;
    const def = payment().deadline('timeout', {}, async (state) => {
      calls += 1;
      if (boundary === 'handler' && calls === 1) {
        entered.resolve();
        await release.promise;
      }
      state.count += 1;
    });
    const { store, clock, deadlines, scheduler, fired } = await harness(t, def);
    await seed(store);
    await deadlines.insert(deadline('due'));
    const first = scheduler();
    const second = scheduler(boundary === 'peer owner' ? fakeClock(21) : clock);
    let firstOwner;
    let firstClaim = true;
    const claimDue = deadlines.claimDue.bind(deadlines);
    t.mock.method(deadlines, 'claimDue', async (owner, now, until) => {
      // Observe the result of the original transaction before allowing a fresh claim in these cases.
      if (!firstClaim && owner === firstOwner && (boundary === 'markFired' || boundary === 'handler')) return;
      const claim = await claimDue(owner, now, until);
      firstClaim = false;
      if (firstOwner === undefined) {
        firstOwner = owner;
        if (boundary === 'claimDue') {
          entered.resolve();
          await release.promise;
        }
      }
      // Let the peer claim, but keep the deadline scheduled so stale work can't pass by finding it gone.
      return owner === firstOwner ? claim : undefined;
    });
    if (boundary !== 'claimDue' && boundary !== 'handler') {
      const method = boundary === 'peer owner' ? 'findScheduled' : boundary;
      const port = method === 'findById' ? store.sagas.sagas : deadlines;
      const operation = port[method].bind(port);
      let firstCall = true;
      t.mock.method(port, method, async (...args) => {
        if (firstCall) {
          firstCall = false;
          entered.resolve();
          await release.promise;
        }
        return operation(...args);
      });
    }
    const pending = first.runOnce();
    const peerMayClaim = ['claimDue', 'findScheduled', 'peer owner', 'findById'].includes(boundary);
    try {
      await entered.promise;
      if (boundary !== 'peer owner') {
        clock.advance(20);
        if (peerMayClaim) assert.equal(await claimDue('peer-at-equality', 20, 40), undefined);
        clock.advance(1);
      }
      if (peerMayClaim) await second.runOnce();
    } finally {
      release.resolve();
      await pending;
    }
    assert.equal(calls, boundary === 'handler' ? 1 : 0);
    assert.deepEqual(fired, []);
    assert.equal((await store.sagas.sagas.findById('payment')).version, 0);
    const claim = await deadlines.findScheduled('due');
    assert.ok(claim);
    if (peerMayClaim) assert.notEqual(claim.claimedBy, firstOwner);
  });
}

deadlineTest('firing uses a separate transaction, declared payload, fallback correlation and no trace', async (t) => {
  const seen = [];
  let ambient;
  const handle = (state, payload, ctx) => {
    seen.push([payload?.amount, ctx.correlationId, ctx.headers, currentTransaction()]);
    state.count += 1;
    ctx.send(Order({ id: ctx.sagaId }));
  };
  const def = payment().deadline('timeout', { payload: Timeout }, handle).deadline('plain', {}, handle);
  const { store, fired, deadlines, scheduler } = await harness(t, def);
  await seed(store);
  await deadlines.insert(
    deadline('a', { payload: '{"amount":7}', payloadType: 'other.Timeout', correlationId: 'from-scheduler' }),
  );
  await deadlines.insert(deadline('b', { correlationId: '' }));
  await deadlines.insert(deadline('c', { name: 'plain', payload: 'not JSON' }));
  const worker = scheduler();
  await assert.rejects(
    store.transaction(async (tx) => {
      ambient = tx;
      await worker.runOnce();
      throw new Error('outer rollback');
    }),
    /outer rollback/,
  );
  assert.deepEqual(
    seen.map(([payload, correlation, headers]) => [payload, correlation, headers]),
    [
      [7, 'from-scheduler', {}],
      [undefined, 'b', {}],
      [undefined, 'c', {}],
    ],
  );
  for (const [, , , tx] of seen) {
    assert.ok(tx);
    assert.notEqual(tx, ambient);
  }
  assert.deepEqual(JSON.parse((await store.sagas.sagas.findById('payment')).state), { count: 3 });
  const entry = await store.sagas.dispatch.nextPending('payment');
  assert.equal(entry.headers['correlation-id'], 'from-scheduler');
  assert.equal(entry.headers.traceparent, undefined);
  assert.deepEqual(fired, ['timeout', 'timeout', 'plain']);
});

deadlineTest('missing, ended, handlerless and cancelled-after-claim deadlines never fire', async (t) => {
  let calls = 0;
  const def = payment().deadline('timeout', {}, () => (calls += 1));
  const { store, fired, deadlines, scheduler } = await harness(t, def);
  await seed(store);
  await seed(store, 'ended', true);
  await deadlines.insert(deadline('a-missing', { sagaId: 'missing' }));
  await deadlines.insert(deadline('b-ended', { sagaId: 'ended' }));
  await deadlines.insert(deadline('c-handlerless', { name: 'removed' }));
  await deadlines.insert(deadline('d-cancelled-after-claim'));
  await deadlines.insert(deadline('e-good'));
  const claimDue = deadlines.claimDue.bind(deadlines);
  const cancel = deadlines.cancel.bind(deadlines);
  const cancelled = [];
  const log = t.mock.method(console, 'error', () => {});
  deadlines.cancel = async (sagaId, id, now, tx) => {
    assert.ok(tx, 'stage cancellation joins its transaction');
    await cancel(sagaId, id, now, tx);
    cancelled.push(id);
  };
  deadlines.claimDue = async (...args) => {
    const claim = await claimDue(...args);
    if (claim?.id === 'd-cancelled-after-claim') await cancel(claim.sagaId, claim.id, 0);
    return claim;
  };
  await scheduler().runOnce();
  assert.deepEqual(cancelled, ['a-missing', 'b-ended', 'c-handlerless']);
  assert.equal(log.mock.callCount(), 1);
  assert.match(log.mock.calls[0].arguments[0], /no handler.*removed.*c-handlerless/);
  assert.equal(calls, 1);
  assert.deepEqual(fired, ['timeout']);
  assert.deepEqual(await deadlines.countOverdueByName(0), {});
});

deadlineTest(
  'a failed transaction rolls back every firing write and another scheduler retries after expiry',
  async (t) => {
    let calls = 0;
    let followUp;
    const def = payment().deadline('timeout', {}, (state, _payload, ctx) => {
      calls += 1;
      state.count += 1;
      ctx.send(Order({ id: ctx.sagaId }));
      followUp = ctx.deadlines.schedule('later', { afterMs: 100 });
    });
    const { store, clock, fired, deadlines, scheduler } = await harness(t, def);
    await seed(store);
    await deadlines.insert(deadline('due'));
    const transaction = store.transaction.bind(store);
    const rolledBack = new Error('transaction failed before commit');
    let fail = true;
    store.transaction = (body) =>
      transaction(async (tx) => {
        const result = await body(tx);
        if (fail) throw rolledBack;
        return result;
      });
    const first = scheduler();
    const second = scheduler();
    await first.runOnce();
    fail = false;
    assert.deepEqual(fired, []);
    assert.equal((await store.sagas.sagas.findById('payment')).version, 0);
    assert.equal(await store.sagas.dispatch.nextPending('payment'), undefined);
    assert.equal(await deadlines.findScheduled(followUp), undefined);
    const saved = await deadlines.findScheduled('due');
    assert.ok(saved.claimedBy);
    assert.equal(saved.claimedUntilMs, 20);
    clock.advance(19);
    await second.runOnce();
    assert.equal(calls, 1);
    clock.advance(2);
    await second.runOnce();
    assert.equal(calls, 2);
    assert.equal((await store.sagas.sagas.findById('payment')).version, 1);
    assert.ok(await store.sagas.dispatch.nextPending('payment'));
    assert.ok(await deadlines.findScheduled(followUp));
    assert.equal(await deadlines.findScheduled('due'), undefined);
    assert.deepEqual(fired, ['timeout']);
  },
);

deadlineTest('poll work is capped at 100 and counting is opt-in', async (t) => {
  let calls = 0;
  const { store, deadlines, scheduler } = await harness(
    t,
    payment().deadline('timeout', {}, () => (calls += 1)),
    {
      counts: false,
    },
  );
  const count = t.mock.method(deadlines, 'countOverdueByName');
  await seed(store);
  for (let i = 0; i < 101; i += 1) await deadlines.insert(deadline(`due-${i}`));
  const worker = scheduler();
  await worker.runOnce();
  assert.equal(calls, 100);
  await worker.runOnce();
  assert.equal(calls, 101);
  assert.equal(count.mock.callCount(), 0);
});

deadlineTest('a large configured lease keeps the stored claim timestamp representable', async (t) => {
  const { store, deadlines, scheduler } = await harness(
    t,
    payment().deadline('timeout', {}, () => {}),
    {
      lease: Number.MAX_SAFE_INTEGER,
      now: 1000,
    },
  );
  await seed(store);
  await deadlines.insert(deadline('due'));
  const claim = t.mock.method(deadlines, 'claimDue');
  await scheduler().runOnce();
  assert.deepEqual(claim.mock.calls[0].arguments.slice(1), [1000, Date.parse('9999-12-31T23:59:59.999Z')]);
});

deadlineTest('the app exposes deadline samples and uses its configured poll interval', async (t) => {
  const clock = fakeClock(0);
  const timer = t.mock.method(clock, 'setTimeout');
  const interval = 0x7fffffff;
  const def = payment().deadline('timeout', {}, () => {});
  const { app, store, deadlines, gauges } = appHarness(t, def, {
    clock,
    settings: { deadlinesPollInterval: interval },
  });
  await seed(store);
  await deadlines.insert(deadline('due', { claimedUntilMs: 1, claimedBy: 'other-scheduler' }));
  await app.start();
  await setImmediate();
  assert.deepEqual([...gauges().deadlinesDue], [['timeout', 1]]);
  assert.ok(timer.mock.calls.some(({ arguments: args }) => args[1] === interval));
  clock.advance(interval - 1);
  await setImmediate();
  assert.ok(await deadlines.findScheduled('due'));
  clock.advance(1);
  await setImmediate();
  assert.deepEqual([...gauges().deadlinesDue], [['timeout', 0]]);
  await app.shutdown();
  assert.equal(clock.pendingTimers(), 0);
});

deadlineTest('the app does not poll without an enabled saga', async (t) => {
  for (const [def, settings] of [
    [undefined, {}],
    [payment(), { sagasEnabled: false }],
  ]) {
    const { app, deadlines } = appHarness(t, def, { settings });
    const claim = t.mock.method(deadlines, 'claimDue');
    const count = t.mock.method(deadlines, 'countOverdueByName');
    await app.start();
    await setImmediate();
    await app.shutdown();
    assert.equal(claim.mock.callCount(), 0);
    assert.equal(count.mock.callCount(), 0);
  }
});

async function settled(promise, turns = 20) {
  let done = false;
  void promise.then(
    () => {
      done = true;
    },
    () => {
      done = true;
    },
  );
  for (let turn = 0; turn < turns && !done; turn += 1) await setImmediate();
  return done;
}

deadlineTest('app stop gives a firing that ignores its signal five seconds, then abandons it', async (t) => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const def = payment().deadline('timeout', {}, async (state, _payload, ctx) => {
    entered.resolve(ctx.signal);
    await release.promise;
    state.count += 1;
  });
  const { app, store, deadlines, clock } = appHarness(t, def);
  await seed(store);
  await deadlines.insert(deadline('first'));
  await deadlines.insert(deadline('second'));
  await app.start();
  let stopping;
  try {
    await setImmediate();
    assert.equal((await deadlines.findScheduled('first')).claimedUntilMs, 30_000);
    const signal = await entered.promise;
    stopping = app.shutdown();
    clock.advance(4_999);
    assert.equal(await settled(stopping), false);
    assert.equal(signal.aborted, true);
    assert.equal((await deadlines.findScheduled('second')).claimedBy, undefined);
    clock.advance(1);
    assert.equal(await settled(stopping), true, 'stop finishes once the drain bound passes');
    await stopping;
  } finally {
    release.resolve();
    await (stopping ?? app.shutdown());
  }
  assert.equal((await store.sagas.sagas.findById('payment')).version, 0);
  assert.equal((await deadlines.findScheduled('first')).claimedUntilMs, 30_000);
  assert.equal((await deadlines.findScheduled('second')).claimedBy, undefined);
  assert.equal(clock.pendingTimers(), 0);
});

deadlineTest('a deadline handler cannot stop its own app', async (t) => {
  const refused = Promise.withResolvers();
  let selfStop;
  const def = payment().deadline('timeout', {}, async (state) => {
    selfStop = app.shutdown();
    selfStop.catch(() => {});
    refused.resolve();
    await selfStop.catch(() => {});
    state.count += 1;
  });
  const { app, store, deadlines, clock } = appHarness(t, def);
  await seed(store);
  await deadlines.insert(deadline('due'));
  await app.start();
  await refused.promise;
  await assert.rejects(selfStop, (error) => error instanceof SagaError && /outside/i.test(error.message));
  await setImmediate();
  assert.equal(await deadlines.findScheduled('due'), undefined);
  assert.equal((await store.sagas.sagas.findById('payment')).version, 1);
  const stopping = app.shutdown();
  assert.equal(await settled(stopping), true);
  await stopping;
  assert.equal(clock.pendingTimers(), 0);
});

deadlineTest('app stop awaits an issued claim but starts neither a firing nor a count after it returns', async (t) => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  let calls = 0;
  const def = payment().deadline('timeout', {}, () => (calls += 1));
  const { app, store, deadlines, clock } = appHarness(t, def);
  await seed(store);
  await deadlines.insert(deadline('due'));
  const claimDue = deadlines.claimDue.bind(deadlines);
  const claim = t.mock.method(deadlines, 'claimDue', async (...args) => {
    entered.resolve();
    await release.promise;
    return claimDue(...args);
  });
  const count = t.mock.method(deadlines, 'countOverdueByName');
  await app.start();
  let stopping;
  try {
    // Let startup settle so a missing scheduler is an assertion, not a hung barrier.
    await setImmediate();
    assert.equal(claim.mock.callCount(), 1);
    await entered.promise;
    let stopped = false;
    stopping = app.shutdown().then(() => {
      stopped = true;
    });
    clock.advance(60_000);
    await setImmediate();
    assert.equal(stopped, false);
  } finally {
    release.resolve();
    await (stopping ?? app.shutdown());
  }
  assert.ok((await deadlines.findScheduled('due')).claimedBy);
  assert.equal(claim.mock.callCount(), 1);
  assert.equal(calls, 0);
  assert.equal(count.mock.callCount(), 0);
  assert.equal(clock.pendingTimers(), 0);
});

deadlineTest('a stopped app reads no saga gauges', async (t) => {
  const { app, store, deadlines, clock, gauges } = appHarness(
    t,
    payment().deadline('timeout', {}, () => {}),
  );
  await seed(store);
  await deadlines.insert(deadline('due', { claimedUntilMs: 1_000_000, claimedBy: 'other-scheduler' }));
  await app.start();
  await setImmediate();
  const live = gauges();
  assert.equal(live.sagasSampled, true);
  assert.deepEqual([...live.deadlinesDue], [['timeout', 1]]);
  await app.shutdown();
  const stopped = gauges();
  assert.deepEqual(
    [stopped.sagasSampled, [...stopped.sagasActive], stopped.sagaDispatchPending, [...stopped.deadlinesDue]],
    [false, [], 0, []],
  );
  assert.equal(clock.pendingTimers(), 0);
});

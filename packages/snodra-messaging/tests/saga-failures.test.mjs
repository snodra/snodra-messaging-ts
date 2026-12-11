import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate } from 'node:timers/promises';
import {
  App,
  InvalidRequestError,
  MemoryEventStore,
  MemoryStore,
  MessageStoreConflictError,
  message,
  NoTelemetry,
  saga,
  t,
} from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';

const sagaTest = (name, body) => test(name, { timeout: 5000 }, body);
const payment = 'orders.Payment';
const shipping = 'orders.Shipping';
const Order = message('orders.OrderPlaced', { shape: t.object({ id: t.string() }) });

for (const boundary of ['lookup', 'list', 'transactional find']) {
  sagaTest(`a replacement survives a retry suspended at ${boundary}`, async (context) => {
    let calls = 0;
    const { app, store, failures } = harness(context, {
      defs: [
        definition(payment, () => {
          calls += 1;
        }),
      ],
    });
    const row = await park(store, 'replace');
    const method = boundary === 'list' ? 'list' : 'find';
    const read = failures[method].bind(failures);
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    context.mock.method(failures, method, async (id, tx) => {
      const result = await read(id, tx);
      if (boundary !== 'transactional find' || (tx && !tx.isNone)) {
        entered.resolve();
        await release.promise;
      }
      return result;
    });
    await app.start();
    const retry = boundary === 'list' ? app.sagaFailures.retryAll(payment) : app.sagaFailures.retry(row.id);
    const replacement = { ...row, headers: { 'snodra-schema-version': '2' } };
    try {
      await Promise.race([entered.promise, retry]);
      assert.equal(calls, 0, 'retry reached the read barrier before invoking the handler');
      await app.sagaFailures.discard(row.id);
      await failures.save(replacement);
    } finally {
      release.resolve();
      await retry;
    }
    assert.equal(await retry, boundary === 'list' ? 0 : false);
    assert.deepEqual(await failures.find(row.id), replacement);
    assert.equal(calls, 0);
  });
}

for (const change of ['newer update', 'replacement', 'unrelated conflict']) {
  sagaTest(`held failedAgain cannot hide or clobber a ${change}`, async (context) => {
    const { app, store, failures } = harness(context, {
      defs: [
        definition(payment, () => {
          throw new Error('old retry');
        }),
      ],
    });
    const row = await park(store, 'failed');
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    const update = failures.failedAgain.bind(failures);
    let first = true;
    const conflict = new MessageStoreConflictError('unrelated bookkeeping failure');
    context.mock.method(failures, 'failedAgain', async (...args) => {
      if (change === 'unrelated conflict') throw conflict;
      if (first) {
        first = false;
        entered.resolve();
        await release.promise;
      }
      return update(...args);
    });
    await app.start();
    if (change === 'unrelated conflict') {
      await assert.rejects(app.sagaFailures.retry(row.id), (error) => error === conflict);
      return;
    }
    const retry = app.sagaFailures.retry(row.id);
    const replacement = { ...row, firstFailedAtMs: 200, lastFailedAtMs: 200 };
    try {
      await entered.promise;
      if (change === 'replacement') {
        await failures.delete(row.id);
        await failures.save(replacement);
      } else {
        await update(row.id, 'newer', 7, 200);
      }
    } finally {
      release.resolve();
      assert.equal(await retry, false);
    }
    assert.deepEqual(
      await failures.find(row.id),
      change === 'replacement'
        ? replacement
        : {
            ...row,
            error: 'newer',
            lastFailedAtMs: 200,
            attempts: 10,
          },
    );
  });
}

for (const boundary of ['list', 'find', 'delete', 'handler', 'failedAgain']) {
  sagaTest(`app stop drains admitted administration at ${boundary}`, async (context) => {
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    let calls = 0;
    let signal;
    let reentered;
    const { app, store, failures } = harness(context, {
      defs: [
        definition(payment, async (_state, _event, ctx) => {
          calls += 1;
          signal = ctx.signal;
          signal.addEventListener(
            'abort',
            () => {
              reentered = app.stop();
            },
            { once: true },
          );
          if (boundary === 'failedAgain') throw new Error('again');
          entered.resolve();
          await release.promise;
        }),
      ],
    });
    const row = await park(store, 'shutdown');
    let stopping;
    if (boundary !== 'handler') {
      const operation = failures[boundary].bind(failures);
      context.mock.method(failures, boundary, (...args) => {
        // A synchronous adapter can ask the app to stop on the very first issued operation.
        if (boundary === 'list') stopping = app.stop();
        entered.resolve();
        return release.promise.then(() => operation(...args));
      });
    }
    await app.start();
    const admin =
      boundary === 'list'
        ? app.sagaFailures.list()
        : boundary === 'delete'
          ? app.sagaFailures.discard(row.id)
          : app.sagaFailures.retry(row.id);
    const settled = Promise.allSettled([admin]);
    let stopped = false;
    try {
      await entered.promise;
      const shutdown = stopping ?? app.stop();
      stopping = shutdown.then(() => {
        stopped = true;
      });
      await setImmediate();
      assert.equal(stopped, false);
      await assert.rejects(app.sagaFailures.list(), /stopping/);
      if (boundary === 'handler') {
        assert.equal(signal.aborted, true);
        assert.equal(reentered, shutdown);
      }
    } finally {
      release.resolve();
      await Promise.all([stopping, settled]);
    }
    assert.equal(calls, Number(boundary === 'handler' || boundary === 'failedAgain'));
    if (boundary === 'handler') assert.deepEqual(await failures.find(row.id), row);
  });
}

sagaTest('app stop drains an issued applying commit without changing its result', async (context) => {
  const { app, store, failures } = harness(context);
  const row = await park(store, 'committing');
  const committing = Promise.withResolvers();
  const release = Promise.withResolvers();
  const transaction = store.transaction.bind(store);
  context.mock.method(store, 'transaction', (body) =>
    transaction(async (tx) => {
      const result = await body(tx);
      committing.resolve();
      await release.promise;
      return result;
    }),
  );
  await app.start();
  const admin = app.sagaFailures.retry(row.id);
  let stopping;
  try {
    await committing.promise;
    let stopped = false;
    stopping = app.stop().then(() => {
      stopped = true;
    });
    await setImmediate();
    assert.equal(stopped, false);
  } finally {
    release.resolve();
    await Promise.all([stopping, admin]);
  }
  assert.equal(await admin, true);
  assert.equal(await failures.find(row.id), undefined);
});

function definition(name, handle = () => {}) {
  return saga(name, { state: t.object({ count: t.integer() }) })
    .initial(() => ({ count: 0 }))
    .start(Order, { association: 'id' }, handle);
}

function harness(
  t,
  {
    defs = [definition(payment)],
    telemetry = new NoTelemetry(),
    settings = {},
    store = new MemoryStore(),
    observe,
  } = {},
) {
  const clock = fakeClock(100);
  let read;
  telemetry.observeGauges = (gauges) => {
    read = gauges;
    observe?.(app);
  };
  const app = new App(
    {
      service: 'orders-service',
      hubEnabled: false,
      consumerEnabled: false,
      outboxEnabled: false,
      sagaMaxAttempts: 1,
      ...settings,
    },
    { store, clock, eventStore: new MemoryEventStore(), telemetry },
  );
  for (const def of defs) app.saga(def);
  t.after(async () => {
    await app.stop();
    assert.equal(clock.pendingTimers(), 0);
  });
  return { app, store, clock, failures: store.sagas.failures, gauges: () => read() };
}

async function park(store, eventId, options = {}) {
  const row = {
    sagaType: payment,
    eventId,
    eventType: Order.type,
    payload: JSON.stringify({ id: eventId }),
    headers: {},
    error: 'original error',
    attempts: 2,
    firstFailedAtMs: 1,
    lastFailedAtMs: 2,
    ...options,
  };
  row.id = `${row.sagaType}:${eventId}`;
  await store.transaction(async (tx) => {
    await store.sagas.markers.insert(`saga:${row.id}`, row.eventType, 1, tx);
    await store.sagas.failures.save(row, tx);
  });
  return row;
}

sagaTest('list follows the store order and filter, including foreign saga types', async (t) => {
  const { app, store } = harness(t);
  assert.ok(app.sagaFailures, 'the app exposes its parked event administration');
  const late = await park(store, 'late', { lastFailedAtMs: 9 });
  const other = await park(store, 'other', { sagaType: shipping, lastFailedAtMs: 4 });
  const early = await park(store, 'early');
  await app.start();
  assert.deepEqual(await app.sagaFailures.list(), [early, other, late]);
  assert.deepEqual(await app.sagaFailures.list(payment), [early, late]);
  assert.deepEqual(await app.sagaFailures.list('orders.Unknown'), []);
});

sagaTest('all administration calls require a started app', async (t) => {
  const { app, store } = harness(t);
  const row = await park(store, 'kept');
  assert.ok(app.sagaFailures);
  const check = async (state) => {
    for (const call of [
      () => app.sagaFailures.list(),
      () => app.sagaFailures.retry(row.id),
      () => app.sagaFailures.retryAll(payment),
      () => app.sagaFailures.discard(row.id),
    ]) {
      await assert.rejects(call, { name: 'InvalidRequestError', message: new RegExp(`\\b${state}\\b`) });
    }
  };
  await check('new');
  const starting = app.start();
  await assert.rejects(() => app.sagaFailures.list(), /starting/);
  await starting;
  const stopping = app.stop();
  await assert.rejects(() => app.sagaFailures.discard(row.id), /stopping/);
  await stopping;
  await check('stopped');
  assert.deepEqual(await store.sagas.failures.find(row.id), row);
});

sagaTest(
  'retryAll counts compatible events (including no match) and leaves incompatible rows intact',
  async (testContext) => {
    const onOnly = saga(shipping, { state: t.object({ count: t.integer() }) })
      .initial(() => ({ count: 0 }))
      .start(
        message('orders.ShippingRequested', { shape: t.object({ id: t.string() }) }),
        { association: 'id' },
        () => {},
      )
      .on(Order, { association: 'id' }, () => assert.fail('no live saga'));
    const { app, store, failures } = harness(testContext, { defs: [definition(payment), onOnly] });
    assert.ok(app.sagaFailures);
    const valid = await park(store, 'valid');
    const noMatch = await park(store, 'unmatched', { sagaType: shipping });
    const wrongType = await park(store, 'wrong-type', { eventType: 'orders.Removed' });
    const wrongVersion = await park(store, 'wrong-version', { headers: { 'snodra-schema-version': '2' } });
    const foreign = await park(store, 'foreign', { sagaType: 'orders.Foreign' });
    await app.start();
    await assert.rejects(
      () => app.sagaFailures.retry(foreign.id),
      (err) => err instanceof InvalidRequestError && /orders.Foreign/.test(err.message),
    );
    await assert.rejects(() => app.sagaFailures.retryAll(foreign.sagaType), /orders.Foreign/);
    assert.deepEqual(await failures.find(foreign.id), foreign);
    assert.equal(await app.sagaFailures.retry('missing'), false);
    assert.equal(await app.sagaFailures.retryAll(payment), 1);
    assert.equal(await app.sagaFailures.retry(noMatch.id), true);
    assert.equal(await failures.find(valid.id), undefined);
    assert.equal(await failures.find(noMatch.id), undefined);
    assert.deepEqual(await app.sagaFailures.list(payment), [wrongType, wrongVersion]);
    assert.equal(await store.sagas.markers.exists(`saga:${valid.id}`), true);
  },
);

sagaTest('retry rolls back the deletion and adds the new error and attempts on failure', async (t) => {
  const { app, store, failures } = harness(t, {
    defs: [
      definition(payment, () => {
        throw new Error('again');
      }),
    ],
  });
  assert.ok(app.sagaFailures);
  const row = await park(store, 'bad');
  await app.start();
  assert.equal(await app.sagaFailures.retry(row.id), false);
  assert.deepEqual(await failures.find(row.id), { ...row, error: 'Error: again', attempts: 3, lastFailedAtMs: 100 });
  assert.deepEqual(await store.sagas.sagas.countLiveByType(), {});
  assert.equal(await store.sagas.markers.exists(`saga:${row.id}`), true);
});

for (const maxAttempts of [1, 2])
  sagaTest(`two apps retry the same parked event across a held transaction (${maxAttempts} attempts)`, async (t) => {
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    let calls = 0;
    const first = harness(t, {
      defs: [
        definition(payment, async (state) => {
          calls += 1;
          entered.resolve();
          await release.promise;
          state.count += 1;
        }),
      ],
      settings: { sagaMaxAttempts: maxAttempts },
    });
    const second = harness(t, {
      defs: [
        definition(payment, () => {
          calls += 1;
        }),
      ],
      store: first.store,
      settings: { sagaMaxAttempts: maxAttempts },
    });
    assert.ok(first.app.sagaFailures);
    const row = await park(first.store, 'race');
    await Promise.all([first.app.start(), second.app.start()]);
    const retrying = first.app.sagaFailures.retry(row.id);
    try {
      await entered.promise;
      assert.deepEqual(await first.failures.find(row.id), row, 'the delete is invisible before the applying commit');
      const deleting = t.mock.method(first.failures, 'delete');
      const competing = second.app.sagaFailures.retry(row.id);
      void competing.catch(() => {});
      await setImmediate();
      assert.equal(deleting.mock.callCount(), 1, 'the competing retry reached the same row while held');
      assert.equal(calls, 1);
      if (maxAttempts === 1) assert.equal(await competing, false);
      release.resolve();
      assert.equal(await retrying, true);
      second.clock.advance(500);
      assert.equal(await competing, false);
    } finally {
      release.resolve();
      await retrying;
    }
    assert.equal(calls, 1);
    assert.equal(await first.failures.find(row.id), undefined);
    const [instance] = await first.store.sagas.sagas.findLive(payment, 'id', 'race');
    assert.deepEqual(JSON.parse(instance.state), { count: 1 });
    assert.equal(await first.store.sagas.markers.exists(`saga:${row.id}`), true);
  });

for (const handlerFails of [false, true]) {
  sagaTest(`concurrent discard wins over a held retry (handler fails: ${handlerFails})`, async (t) => {
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    const { app, store, failures } = harness(t, {
      defs: [
        definition(payment, async (state) => {
          entered.resolve();
          await release.promise;
          if (handlerFails) throw new Error('again');
          state.count += 1;
        }),
      ],
    });
    assert.ok(app.sagaFailures);
    const row = await park(store, 'race');
    await app.start();
    const retrying = app.sagaFailures.retry(row.id);
    try {
      await entered.promise;
      assert.equal(await app.sagaFailures.discard(row.id), true);
    } finally {
      release.resolve();
      assert.equal(await retrying, false);
    }
    assert.equal(await app.sagaFailures.discard(row.id), false);
    assert.equal(await failures.find(row.id), undefined, 'failedAgain must not revive discarded rows');
    assert.deepEqual(await store.sagas.sagas.countLiveByType(), {});
    assert.equal(await store.sagas.markers.exists(`saga:${row.id}`), true);
  });
}

sagaTest(
  'gauges publish complete snapshots at startup and 15-second intervals; deadlines use the poll snapshot',
  async (t) => {
    const telemetry = new NoTelemetry();
    let optedIn = false;
    let flagReads = 0;
    let initial;
    Object.defineProperty(telemetry, 'countsSagas', {
      get: () => {
        flagReads += 1;
        return optedIn;
      },
    });
    const { app, store, clock, gauges } = harness(t, {
      telemetry,
      defs: [definition(payment), definition(shipping)],
      settings: { deadlinePollIntervalMs: 120_000, sagaRelayPollIntervalMs: 120_000 },
      observe: () => {
        initial = gauges();
      },
    });
    const live = t.mock.method(store.sagas.sagas, 'countLiveByType');
    const pending = t.mock.method(store.sagas.dispatch, 'pending');
    const overdue = t.mock.method(store.sagas.deadlines, 'countOverdueByName');
    const row = await park(store, 'sample');
    await store.sagas.deadlines.insert({
      id: 'due',
      sagaId: 'external',
      sagaType: payment,
      name: 'follow-up',
      status: 'SCHEDULED',
      dueAtMs: 0,
      claimedBy: 'peer',
      claimedUntilMs: 200_000,
    });
    optedIn = true;
    await app.start();
    await setImmediate();
    optedIn = false;
    assert.deepEqual([initial.sagasSampled, [...initial.sagasActive], [...initial.deadlinesDue]], [false, [], []]);
    const first = gauges();
    assert.equal(first.sagasSampled, true);
    assert.deepEqual(
      [...first.sagasActive],
      [
        [payment, 0],
        [shipping, 0],
      ],
    );
    assert.equal(first.sagaDispatchPending, 0);
    assert.deepEqual([...first.deadlinesDue], [['follow-up', 1]]);
    assert.deepEqual(
      [flagReads, live.mock.callCount(), pending.mock.callCount(), overdue.mock.callCount()],
      [1, 1, 1, 1],
    );

    assert.equal(await app.sagaFailures.retry(row.id), true);
    const [instance] = await store.sagas.sagas.findLive(payment, 'id', 'sample');
    await store.sagas.dispatch.record([
      {
        id: `${instance.id}:0`,
        sagaId: instance.id,
        seq: 0,
        kind: 'EVENT',
        type: Order.type,
        payload: '{}',
        headers: {},
        createdAtMs: 100,
        attempts: 0,
      },
    ]);
    await store.sagas.deadlines.cancel('external', 'due', 100);
    clock.advance(14_999);
    await setImmediate();
    assert.deepEqual([gauges().sagasActive.get(payment), gauges().sagaDispatchPending], [0, 0]);
    clock.advance(1);
    await setImmediate();
    assert.deepEqual([gauges().sagasActive.get(payment), gauges().sagaDispatchPending], [1, 1]);
    assert.equal(first.sagasActive.get(payment), 0);
    assert.deepEqual([...gauges().deadlinesDue], [['follow-up', 1]]);
    assert.deepEqual(
      [flagReads, live.mock.callCount(), pending.mock.callCount(), overdue.mock.callCount()],
      [1, 2, 2, 1],
    );
    clock.advance(105_000);
    await setImmediate();
    assert.deepEqual([...gauges().deadlinesDue], [['follow-up', 0]]);
    assert.equal(overdue.mock.callCount(), 2);
  },
);

for (const mode of ['not opted in', 'no registrations', 'disabled']) {
  sagaTest(`nothing counts saga gauges when ${mode}`, async (t) => {
    const telemetry = new NoTelemetry();
    telemetry.countsSagas = mode !== 'not opted in';
    const { app, store, clock, gauges } = harness(t, {
      telemetry,
      defs: mode === 'no registrations' ? [] : [definition(payment)],
      settings: { sagasEnabled: mode !== 'disabled' },
    });
    const live = t.mock.method(store.sagas.sagas, 'countLiveByType');
    const pending = t.mock.method(store.sagas.dispatch, 'pending');
    const overdue = t.mock.method(store.sagas.deadlines, 'countOverdueByName');
    await app.start();
    await setImmediate();
    clock.advance(15_000);
    await setImmediate();
    assert.deepEqual([live.mock.callCount(), pending.mock.callCount(), overdue.mock.callCount()], [0, 0, 0]);
    assert.equal(gauges().sagasSampled, false);
  });
}

for (const boundary of ['live', 'pending']) {
  sagaTest(
    `sampler shutdown drains a held ${boundary} count without publishing or starting another count`,
    async (t) => {
      const telemetry = new NoTelemetry();
      telemetry.countsSagas = true;
      const release = Promise.withResolvers();
      const { app, store, clock, gauges } = harness(t, { telemetry });
      const live = t.mock.method(store.sagas.sagas, 'countLiveByType', async () => {
        if (boundary === 'live') await release.promise;
        return { [payment]: 3 };
      });
      const pending = t.mock.method(store.sagas.dispatch, 'pending', async () => {
        if (boundary === 'pending') await release.promise;
        return 4;
      });
      try {
        await app.start();
        await setImmediate();
        assert.equal(live.mock.callCount(), 1);
        assert.equal(pending.mock.callCount(), Number(boundary === 'pending'));
        assert.equal(gauges().sagasSampled, false);
        assert.deepEqual([...gauges().sagasActive], []);
        let stopped = false;
        const stopping = app.stop().then(() => {
          stopped = true;
        });
        clock.advance(60_000);
        await setImmediate();
        assert.equal(stopped, false);
        release.resolve();
        await stopping;
        assert.equal(gauges().sagasSampled, false);
        assert.equal(pending.mock.callCount(), Number(boundary === 'pending'));
      } finally {
        release.resolve();
      }
    },
  );
}

sagaTest('stop reentered from the first count drains the sample before resolving', async (t) => {
  const telemetry = new NoTelemetry();
  telemetry.countsSagas = true;
  const release = Promise.withResolvers();
  const { app, store, gauges } = harness(t, { telemetry });
  let stopped = false;
  let stopping;
  t.mock.method(store.sagas.sagas, 'countLiveByType', () => {
    stopping = app.stop().then(() => {
      stopped = true;
    });
    return release.promise;
  });
  const pending = t.mock.method(store.sagas.dispatch, 'pending');
  try {
    await app.start();
    await setImmediate();
    assert.ok(stopping);
    assert.equal(stopped, false);
  } finally {
    release.resolve({});
    await stopping;
  }
  assert.equal(gauges().sagasSampled, false);
  assert.equal(pending.mock.callCount(), 0);
});

sagaTest('stop from observeGauges prevents saga sampling during startup', async (t) => {
  const telemetry = new NoTelemetry();
  telemetry.countsSagas = true;
  let stopping;
  const { app, store } = harness(t, {
    telemetry,
    observe: (started) => {
      stopping = started.stop();
    },
  });
  const live = t.mock.method(store.sagas.sagas, 'countLiveByType');
  const pending = t.mock.method(store.sagas.dispatch, 'pending');
  await app.start();
  assert.ok(stopping);
  await stopping;
  assert.deepEqual([live.mock.callCount(), pending.mock.callCount()], [0, 0]);
});

sagaTest('a bad sample keeps the previous snapshot and does not stop future samples', async (t) => {
  const telemetry = new NoTelemetry();
  telemetry.countsSagas = true;
  const { app, store, clock, gauges } = harness(t, { telemetry });
  let live = 0;
  let pending = 0;
  t.mock.method(store.sagas.sagas, 'countLiveByType', async () => ({ [payment]: ++live }));
  t.mock.method(store.sagas.dispatch, 'pending', async () => {
    pending += 1;
    if (pending === 2) throw Object.create(null);
    return pending;
  });
  await app.start();
  const values = () => [gauges().sagasActive.get(payment), gauges().sagaDispatchPending];
  await setImmediate();
  assert.deepEqual(values(), [1, 1]);
  clock.advance(15_000);
  await setImmediate();
  assert.deepEqual(values(), [1, 1]);
  clock.advance(15_000);
  await setImmediate();
  assert.deepEqual(values(), [3, 3]);
});

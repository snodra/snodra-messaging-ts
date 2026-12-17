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
  SagaError,
  saga,
  t,
} from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';

const sagaTest = (name, body) => test(name, { timeout: 5000 }, body);
const payment = 'orders.Payment';
const shipping = 'orders.Shipping';
const Order = message('orders.OrderPlaced', { shape: t.object({ id: t.string() }) });

sagaTest(
  'incompatible retries leave the row unchanged even if the store cannot begin a transaction',
  async (context) => {
    const { app, store, failures } = harness(context, {
      defs: [definition(payment, () => assert.fail('handler ran'))],
    });
    const row = await park(store, 'incompatible', { headers: { 'snodra-schema-version': '2' } });
    await app.start();
    const transaction = store.transaction.bind(store);
    let first = true;
    context.mock.method(store, 'transaction', (body) => {
      if (first) {
        first = false;
        throw new MessageStoreConflictError('cannot begin the applying transaction');
      }
      return transaction(body);
    });
    assert.equal(await app.sagaFailures.retry(row.id), false);
    assert.deepEqual(await failures.find(row.id), row);
  },
);

sagaTest('an exhausted delete conflict surfaces and records only the earlier execution error', async (context) => {
  const { app, store, failures, clock } = harness(context, {
    defs: [
      definition(payment, () => {
        throw new Error('actual application failure');
      }),
    ],
    settings: { sagasMaxAttempts: 2 },
  });
  const row = await park(store, 'admission');
  await app.start();
  const remove = failures.delete.bind(failures);
  const conflict = new MessageStoreConflictError('unrelated delete conflict');
  let deletes = 0;
  context.mock.method(failures, 'delete', (id, tx) => {
    if (++deletes === 2) throw conflict;
    return remove(id, tx);
  });
  const retry = app.sagaFailures.retry(row.id);
  const rejected = assert.rejects(retry, (error) => error === conflict);
  await setImmediate();
  clock.advance(50);
  await rejected;
  assert.deepEqual(await failures.find(row.id), {
    ...row,
    attempts: 3,
    error: 'Error: actual application failure',
    lastFailedAtMs: 100,
  });
});

sagaTest('a retry handler cannot await stopping its own app but may stop another app', async (context) => {
  const other = harness(context);
  await other.app.start();
  const release = Promise.withResolvers();
  let selfStop;
  const { app, store, failures } = harness(context, {
    defs: [
      definition(payment, async (state) => {
        await other.app.shutdown();
        selfStop = app.shutdown();
        await Promise.race([selfStop, release.promise]);
        state.count += 1;
      }),
    ],
  });
  const row = await park(store, 'self-stop');
  await app.start();
  const retry = app.sagaFailures.retry(row.id);
  // Use an event-loop turn to detect the circular wait without holding the test open on it.
  const result = await Promise.race([retry, setImmediate('deadlocked')]);
  release.resolve();
  assert.equal(result, false);
  await assert.rejects(selfStop, (error) => error instanceof SagaError && /outside/i.test(error.message));
  assert.match((await failures.find(row.id)).error, /SagaError/);
  assert.deepEqual(await store.sagas.sagas.countLiveByType(), {});
  assert.equal(await store.sagas.markers.exists(`saga:${row.id}`), true);
  await app.shutdown();
});

sagaTest(
  'independent adapters account for both failed executions when the older retry loses its final delete',
  async (context) => {
    const first = harness(context, {
      defs: [
        definition(payment, () => {
          throw new Error('older execution');
        }),
      ],
      settings: { sagasMaxAttempts: 2 },
    });
    const competing = Promise.withResolvers();
    const releasePeer = Promise.withResolvers();
    const contested = Promise.withResolvers();
    const bookkeepingConflict = Promise.withResolvers();
    const ports = first.store.sagas;
    const deleteRow = ports.failures.delete.bind(ports.failures);
    // Distinct failure-port identities model independent clients of the same transactional store.
    const peerFailures = new Proxy(ports.failures, {
      get(target, key) {
        return target[key].bind(target);
      },
    });
    const peerStore = new Proxy(first.store, {
      get(target, key) {
        if (key === 'sagas') return { ...ports, failures: peerFailures };
        const value = target[key];
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    const peer = harness(context, {
      store: peerStore,
      defs: [
        definition(payment, async () => {
          competing.resolve();
          await releasePeer.promise;
          throw new Error('newer execution');
        }),
      ],
    });
    const row = await park(first.store, 'independent');
    await Promise.all([first.app.start(), peer.app.start()]);
    context.mock.method(ports.failures, 'delete', async (id, tx) => {
      try {
        return await deleteRow(id, tx);
      } catch (error) {
        contested.resolve();
        throw error;
      }
    });
    const update = ports.failures.failedAgain.bind(ports.failures);
    context.mock.method(ports.failures, 'failedAgain', async (...args) => {
      try {
        return await update(...args);
      } catch (error) {
        bookkeepingConflict.resolve(error);
        throw error;
      }
    });
    const older = first.app.sagaFailures.retry(row.id);
    const checkOlder = assert.rejects(older, MessageStoreConflictError);
    void checkOlder.catch(() => {});
    await setImmediate();
    peer.clock.advance(200);
    const newer = peer.app.sagaFailures.retry(row.id);
    try {
      await competing.promise;
      first.clock.advance(50);
      await contested.promise;
      assert.ok((await bookkeepingConflict.promise) instanceof MessageStoreConflictError);
      await setImmediate();
      assert.equal(ports.failures.failedAgain.mock.callCount(), 1, 'bookkeeping waits while the peer holds the row');
      releasePeer.resolve();
      assert.equal(await newer, false);
      first.clock.advance(500);
    } finally {
      releasePeer.resolve();
      await newer;
    }
    await checkOlder;
    assert.deepEqual(await ports.failures.find(row.id), {
      ...row,
      attempts: 4,
      error: 'Error: newer execution',
      lastFailedAtMs: 300,
    });
  },
);

sagaTest('shutdown cancels bookkeeping backoff before another write', async (context) => {
  const { app, store, failures, clock } = harness(context, {
    defs: [
      definition(payment, () => {
        throw new Error('application failure');
      }),
    ],
  });
  const row = await park(store, 'cancel-bookkeeping');
  const writes = context.mock.method(failures, 'failedAgain', () => {
    throw new MessageStoreConflictError('busy');
  });
  await app.start();
  const retry = app.sagaFailures.retry(row.id);
  const settled = Promise.allSettled([retry]);
  await setImmediate();
  assert.equal(writes.mock.callCount(), 1);
  await app.shutdown();
  assert.equal((await settled)[0].reason.name, 'AbortError');
  assert.equal(clock.pendingTimers(), 0);
  assert.equal(writes.mock.callCount(), 1);
  assert.deepEqual(await failures.find(row.id), row);
});

sagaTest(
  'active retry handlers cannot start nested retries; detached work can after the handler returns',
  async (context) => {
    const release = Promise.withResolvers();
    const detached = Promise.withResolvers();
    const attempts = [];
    let peer;
    const { app, store } = harness(context, {
      defs: [
        definition(payment, async (_state, event) => {
          if (event.id !== 'outer') return;
          await Promise.resolve();
          for (const call of [
            () => app.sagaFailures.retry(`${payment}:outer`),
            () => app.sagaFailures.retryAll(payment),
            () => peer.app.sagaFailures.retry(`${payment}:different`),
          ]) {
            const result = await Promise.race([call().catch((error) => error), setImmediate('queued')]);
            attempts.push(result);
          }
          void release.promise.then(() => detached.resolve(app.sagaFailures.retry(`${payment}:detached`)));
        }),
      ],
    });
    peer = harness(context, { store });
    const outer = await park(store, 'outer');
    const different = await park(store, 'different');
    await park(store, 'detached');
    await Promise.all([app.start(), peer.app.start()]);
    assert.equal(await app.sagaFailures.retry(outer.id), true);
    release.resolve();
    assert.equal(await detached.promise, true);
    assert.equal(attempts.length, 3);
    for (const result of attempts) assert.ok(result instanceof SagaError);
    assert.deepEqual(await app.sagaFailures.list(), [different]);
  },
);

sagaTest('a microtask scheduled by a synchronous retry handler can retry after it returns', async (context) => {
  const detached = Promise.withResolvers();
  const { app, store } = harness(context, {
    defs: [
      definition(payment, () => {
        queueMicrotask(() => detached.resolve(app.sagaFailures.retryAll(shipping)));
      }),
      definition(shipping),
    ],
  });
  const outer = await park(store, 'outer');
  await park(store, 'detached', { sagaType: shipping });
  await app.start();

  assert.deepEqual(await Promise.all([app.sagaFailures.retry(outer.id), detached.promise]), [true, 1]);
  assert.deepEqual(await app.sagaFailures.list(), []);
});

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
    const { app, store, failures, clock } = harness(context, {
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
      const rejected = assert.rejects(app.sagaFailures.retry(row.id), (error) => error === conflict);
      for (const calls of [1, 2]) {
        await setImmediate();
        assert.equal(failures.failedAgain.mock.callCount(), calls);
        clock.advance(500);
      }
      await rejected;
      assert.equal(failures.failedAgain.mock.callCount(), 3);
      assert.deepEqual(await failures.find(row.id), row);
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
      await setImmediate();
      clock.advance(500);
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
              reentered = app.shutdown();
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
        if (boundary === 'list') stopping = app.shutdown();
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
      const shutdown = stopping ?? app.shutdown();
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

sagaTest('app stop gives a retry handler that ignores its signal five seconds, then abandons it', async (context) => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  context.after(release.resolve);
  const { app, store, failures, clock } = harness(context, {
    defs: [
      definition(payment, async (state, _event, ctx) => {
        entered.resolve(ctx.signal);
        await release.promise;
        state.count += 1;
      }),
    ],
  });
  const row = await park(store, 'ignores-signal');
  await app.start();
  const retry = app.sagaFailures.retry(row.id);
  retry.catch(() => {});
  const signal = await entered.promise;
  const stopping = app.shutdown();
  const done = { value: false };
  void stopping.then(
    () => (done.value = true),
    () => (done.value = true),
  );
  clock.advance(4_999);
  for (let turn = 0; turn < 20; turn += 1) await setImmediate();
  assert.equal(signal.aborted, true);
  assert.equal(done.value, false);
  clock.advance(1);
  for (let turn = 0; turn < 20 && !done.value; turn += 1) await setImmediate();
  assert.equal(done.value, true, 'stop finishes once the drain bound passes');
  await stopping;
  await assert.rejects(retry);
  assert.deepEqual(await failures.find(row.id), row);
  assert.deepEqual(await store.sagas.sagas.countLiveByType(), {});
  assert.equal(clock.pendingTimers(), 0);
});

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
    stopping = app.shutdown().then(() => {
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
      serviceName: 'orders-service',
      hubEnabled: false,
      consumerEnabled: false,
      outboxEnabled: false,
      sagasMaxAttempts: 1,
      ...settings,
    },
    { store, clock, eventStore: new MemoryEventStore(), telemetry },
  );
  for (const def of defs) app.saga(def);
  t.after(async () => {
    await app.shutdown();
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
  const stopping = app.shutdown();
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
      settings: { sagasMaxAttempts: maxAttempts },
    });
    const second = harness(t, {
      defs: [
        definition(payment, () => {
          calls += 1;
        }),
      ],
      store: first.store,
      settings: { sagasMaxAttempts: maxAttempts },
    });
    assert.ok(first.app.sagaFailures);
    const row = await park(first.store, 'race');
    await Promise.all([first.app.start(), second.app.start()]);
    const retrying = first.app.sagaFailures.retry(row.id);
    try {
      await entered.promise;
      assert.deepEqual(await first.failures.find(row.id), row, 'the delete is invisible before the applying commit');
      const finding = t.mock.method(first.failures, 'find');
      const competing = second.app.sagaFailures.retry(row.id);
      void competing.catch(() => {});
      await setImmediate();
      assert.equal(finding.mock.callCount(), 1, 'the competing retry read the committed row while the first was held');
      assert.equal(calls, 1);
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
      settings: { deadlinesPollInterval: 120_000, sagasRelayPollInterval: 120_000 },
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
        assert.equal(gauges().sagasSampled, true);
        assert.deepEqual([...gauges().sagasActive], [[payment, 0]]);
        assert.equal(gauges().sagaDispatchPending, 0);
        let stopped = false;
        const stopping = app.shutdown().then(() => {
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
    stopping = app.shutdown().then(() => {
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
      stopping = started.shutdown();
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

import assert from 'node:assert/strict';
import test from 'node:test';
import * as snodra from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';

const { App, ConfigurationError, InvalidRequestError, MemoryEventStore, MemoryStore, message, saga, t } = snodra;
const shape = t.object({ id: t.string() });
const Order = message('orders.OrderPlaced', { shape });
const order = Order({ id: 'one' });
const settings = { serviceName: 'orders-service', hubEnabled: false, consumerEnabled: false, outboxEnabled: false };

function fixture(testContext, overrides = {}) {
  const store = new MemoryStore();
  const clock = fakeClock();
  const eventStore = new MemoryEventStore();
  eventStore.publish = () => assert.fail('ingress published to the event store');
  store.outbox.append = () => assert.fail('ingress appended to the outbox');
  const app = new App({ ...settings, ...overrides }, { store, clock, eventStore });
  testContext.after(async () => {
    await app.shutdown();
    assert.equal(clock.pendingTimers(), 0);
  });
  return { app, store, clock };
}

function payment(start) {
  return saga('orders.Payment', { state: t.object({}) })
    .initial(() => ({}))
    .start(Order, { header: 'tracking' }, start);
}

test('invalid ingress requests never read or write markers', async (testContext) => {
  const { app, store } = fixture(testContext);
  store.processed.exists = store.processed.record = () => assert.fail('invalid ingress touched the marker store');
  await assert.rejects(app.acceptExternal('partner', 'one', order), InvalidRequestError);
  const starting = app.start();
  await assert.rejects(app.acceptExternal('partner', 'one', order), InvalidRequestError);
  await starting;
  for (const source of ['', ' \t', 'processor', 'saga', 'ingress', 'failed', 'failed:notice']) {
    await assert.rejects(app.acceptExternal(source, 'one', order), InvalidRequestError);
  }
  await assert.rejects(app.acceptExternal('partner', ' \t', order), InvalidRequestError);
  const stopping = app.shutdown();
  await assert.rejects(app.acceptExternal('partner', 'one', order), InvalidRequestError);
  await stopping;
  await assert.rejects(app.acceptExternal('partner', 'one', order), InvalidRequestError);
});

test('ingress names the missing message store on a started app', async (testContext) => {
  const app = new App(settings);
  testContext.after(() => app.shutdown());
  await app.start();
  await assert.rejects(app.acceptExternal('partner', 'one', order), {
    name: ConfigurationError.name,
    message: /message store/,
  });
});

test('ingress runs every processor then the header-routed saga with authoritative headers and no identity', async (tc) => {
  const { app, store } = fixture(tc);
  const seen = [];
  app.eventHandler(Order, (value, context) => {
    assert.equal(value.id, 'one');
    assert.equal(context.caller, undefined);
    assert.equal(context.correlationId, 'upstream');
    assert.deepEqual(context.headers, {
      id: 'partner:one',
      type: 'orders.OrderPlaced',
      source: 'partner',
      'snodra-schema-version': '1',
      correlationId: 'upstream',
      tracking: 'shipment-one',
    });
    seen.push('default');
  });
  app.eventHandler(Order, () => seen.push('reporting'), { processingGroup: 'reporting' });
  app.saga(payment(() => seen.push('saga')));
  await app.start();
  assert.equal(snodra.INGRESS_MARKER_PREFIX, 'ingress:');
  assert.equal(
    await app.acceptExternal('partner', 'one', order, {
      headers: {
        ID: 'bad-id',
        type: 'bad-type',
        Source: 'bad-source',
        'Snodra-Schema-Version': '8',
        'snodra-schema-version': '9',
        AUTHORIZATION: 'Bearer untrusted',
        UserID: 'untrusted',
        correlationId: 'upstream',
        tracking: 'shipment-one',
      },
    }),
    'accepted',
  );
  for (const marker of ['ingress:partner:one', 'processor:default:partner:one', 'processor:reporting:partner:one']) {
    assert.equal(await store.processed.exists(marker), true);
  }
  assert.equal(await store.sagas.markers.exists('saga:orders.Payment:partner:one'), true);
  assert.equal(await app.acceptExternal('partner', 'one', order), 'duplicate');
  assert.deepEqual(seen, ['default', 'reporting', 'saga']);
});

test('a message store failure in the saga stage rejects without rerunning the handler or parking', async (tc) => {
  const { app, store } = fixture(tc);
  let runs = 0;
  app.saga(
    payment(() => {
      runs += 1;
    }),
  );
  store.sagas.sagas.insert = () => {
    throw new snodra.MessageStoreFailedError('store failed');
  };
  await app.start();
  await assert.rejects(
    app.acceptExternal('partner', 'one', order, { headers: { tracking: 'one' } }),
    (error) => error instanceof snodra.MessageStoreFailedError && error.message.includes('store failed'),
  );
  assert.equal(runs, 1, 'the handler ran once, not again as a handler failure');
  assert.deepEqual(await store.sagas.failures.list(), [], 'the event was not parked as a saga failure');
});

test('retry after partial failure runs only the processor that rolled back', async (tc) => {
  const { app, store } = fixture(tc);
  const failed = new Error('transaction failed');
  const rolledBack = new Error('ambient transaction rolled back');
  const seen = [];
  app.eventHandler(Order, async (_event, ctx) => {
    assert.equal(ctx.correlationId, 'partner:one');
    seen.push('default');
    await store.processed.record({ id: 'effect', type: Order.type, processedAtMs: 0 });
    if (seen.length === 1) throw failed;
  });
  app.eventHandler(Order, () => seen.push('reporting'), { processingGroup: 'reporting' });
  app.saga(payment(() => seen.push('saga')));
  await app.start();
  const deliver = () => app.acceptExternal('partner', 'one', order, { headers: { tracking: 'one' } });
  await assert.rejects(deliver(), failed);
  assert.deepEqual(seen, ['default', 'reporting', 'saga']);
  assert.equal(await store.processed.exists('effect'), false);
  assert.equal(await store.processed.exists('ingress:partner:one'), false);
  await assert.rejects(
    store.transaction(async () => {
      assert.equal(await deliver(), 'accepted');
      throw rolledBack;
    }),
    rolledBack,
  );
  assert.equal(await store.processed.exists('effect'), true);
  assert.equal(await store.processed.exists('ingress:partner:one'), true);
  assert.deepEqual(seen, ['default', 'reporting', 'saga', 'default']);
});

for (const failFirst of [false, true]) {
  test(`overlapping same-key calls ${failFirst ? 'retry after a failure' : 'apply once and return duplicate'}`, async (tc) => {
    const { app, store } = fixture(tc);
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    const refused = new Error('first delivery failed');
    let runs = 0;
    app.eventHandler(Order, async () => {
      if (++runs !== 1) return;
      entered.resolve();
      await release.promise;
      if (failFirst) throw refused;
    });
    await app.start();
    assert.equal(typeof app.acceptExternal, 'function');
    const first = app.acceptExternal('partner', 'one', order);
    const firstResult = failFirst ? assert.rejects(first, refused) : first;
    await entered.promise;
    const second = app.acceptExternal('partner', 'one', order);
    const unrelated = await app.acceptExternal('partner', 'two', order);
    release.resolve();
    assert.equal(unrelated, 'accepted');
    if (failFirst) await firstResult;
    else assert.equal(await firstResult, 'accepted');
    assert.equal(await second, failFirst ? 'accepted' : 'duplicate');
    assert.equal(runs, failFirst ? 3 : 2);
    assert.equal(await store.processed.exists('ingress:partner:one'), true);
  });
}

test('no interest warns and does not reserve the key', async (tc) => {
  const { app, store } = fixture(tc);
  const warnings = tc.mock.method(process, 'emitWarning', () => {});
  app.eventHandler(Order, () => {});
  await app.start();
  const Other = message('orders.Other', { shape });
  assert.equal(await app.acceptExternal('partner', 'one', Other({ id: 'one' })), 'accepted');
  assert.equal(await store.processed.exists('ingress:partner:one'), false);
  assert.match(warnings.mock.calls[0].arguments[0], /orders.Other.*partner.*no handler or saga/);
  assert.equal(await app.acceptExternal('partner', 'one', order), 'accepted');
});

test('incompatible versions skip both stages and log once per minute per source, type and version', async (tc) => {
  const { app, store, clock } = fixture(tc);
  const warnings = tc.mock.method(process, 'emitWarning', () => {});
  const Other = message('orders.Other', { shape });
  const version = (type, v) => message(type, { shape, version: v })({ id: 'one' });
  app.eventHandler(Order, () => assert.fail('an incompatible handler ran'));
  app.saga(payment(() => assert.fail('an incompatible saga ran')));
  app.eventHandler(Other, () => assert.fail('an incompatible handler ran'));
  await app.start();
  const skip = async (source, key, type, v) => {
    assert.equal(await app.acceptExternal(source, key, version(type, v)), 'accepted');
    assert.equal(await store.processed.exists(`ingress:${source}:${key}`), false);
  };
  await Promise.all([skip('partner', 'one', Order.type, 2), skip('partner', 'two', Order.type, 2)]);
  clock.jump(59_999);
  await skip('partner', 'three', Order.type, 2);
  assert.equal(warnings.mock.callCount(), 1);
  await skip('other-partner', 'one', Order.type, 2);
  await skip('partner', 'one', Other.type, 2);
  await skip('partner', 'one', Order.type, 3);
  assert.equal(warnings.mock.callCount(), 4);
  clock.jump(1);
  await skip('partner', 'four', Order.type, 2);
  assert.equal(warnings.mock.callCount(), 5);
  assert.match(warnings.mock.calls[0].arguments[0], /orders.OrderPlaced.*partner.*version 2.*skipped/);
});

test('cancellation and shutdown abandon ingress handlers before committing markers', async (tc) => {
  const { app, store } = fixture(tc);
  const entered = [Promise.withResolvers(), Promise.withResolvers()];
  let runs = 0;
  app.eventHandler(Order, (_value, context) => {
    entered[runs++].resolve(context.signal);
    return new Promise(() => {});
  });
  await app.start();
  assert.equal(typeof app.acceptExternal, 'function');
  const controller = new AbortController();
  const cancelled = new Error('partner disconnected');
  const first = assert.rejects(app.acceptExternal('partner', 'one', order, { signal: controller.signal }), cancelled);
  const signal = await entered[0].promise;
  controller.abort(cancelled);
  await first;
  assert.equal(signal.aborted, true);
  assert.equal(await store.processed.exists('processor:default:partner:one'), false);

  const second = assert.rejects(app.acceptExternal('partner', 'two', order), { name: 'AbortError' });
  const shutdownSignal = await entered[1].promise;
  await app.shutdown();
  assert.equal(shutdownSignal.aborted, true);
  await second;
  for (const id of ['one', 'two']) assert.equal(await store.processed.exists(`ingress:partner:${id}`), false);
});

test('shutdown waits for a marker write already issued after successful dispatch', async (tc) => {
  const { app, store } = fixture(tc);
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const record = store.processed.record.bind(store.processed);
  store.processed.record = async (marker, tx) => {
    if (marker.id === 'ingress:partner:one') {
      entered.resolve();
      await release.promise;
    }
    return record(marker, tx);
  };
  app.eventHandler(Order, () => {});
  await app.start();
  const delivery = app.acceptExternal('partner', 'one', order);
  await entered.promise;
  let stopped = false;
  const stopping = app.shutdown().then(() => {
    stopped = true;
  });
  await new Promise((resolve) => setImmediate(resolve));
  try {
    assert.equal(stopped, false);
    assert.equal(await store.processed.exists('processor:default:partner:one'), true);
  } finally {
    release.resolve();
  }
  assert.equal(await delivery, 'accepted');
  await stopping;
  assert.equal(await store.processed.exists('ingress:partner:one'), true);
});

test('shutdown abandons an ingress saga handler that does not observe cancellation', async (tc) => {
  const { app, store } = fixture(tc);
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  app.saga(
    payment(async (_state, _event, context) => {
      entered.resolve(context.signal);
      await release.promise;
    }),
  );
  await app.start();
  const delivery = assert.rejects(app.acceptExternal('partner', 'one', order, { headers: { tracking: 'one' } }), {
    name: 'AbortError',
  });
  const signal = await entered.promise;
  let stopped = false;
  const stopping = app.shutdown().then(() => {
    stopped = true;
  });
  await new Promise((resolve) => setImmediate(resolve));
  try {
    assert.equal(signal.aborted, true);
    assert.equal(stopped, true);
  } finally {
    release.resolve();
    await delivery;
    await stopping;
  }
  assert.equal(await store.sagas.markers.exists('saga:orders.Payment:partner:one'), false);
  assert.equal(await store.processed.exists('ingress:partner:one'), false);
});

test('a concurrent final marker committed by another app returns duplicate', async (tc) => {
  const { app, store } = fixture(tc);
  const other = new App(settings, { store, eventStore: new MemoryEventStore() });
  tc.after(() => other.shutdown());
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const record = store.processed.record.bind(store.processed);
  let writes = 0;
  store.processed.record = async (marker, tx) => {
    if (marker.id === 'ingress:partner:one' && ++writes === 1) {
      entered.resolve();
      await release.promise;
    }
    return record(marker, tx);
  };
  let runs = 0;
  for (const instance of [app, other]) instance.eventHandler(Order, () => runs++);
  await Promise.all([app.start(), other.start()]);
  const first = app.acceptExternal('partner', 'one', order);
  await entered.promise;
  try {
    assert.equal(await other.acceptExternal('partner', 'one', order), 'accepted');
  } finally {
    release.resolve();
  }
  assert.equal(await first, 'duplicate');
  assert.equal(runs, 1);
});

for (const stage of ['processor', 'saga']) {
  test(`shutdown drains an issued ${stage} store operation before rollback and refuses another`, async (tc) => {
    const { app, store } = fixture(tc);
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    const attemptLate = Promise.withResolvers();
    const late = Promise.withResolvers();
    const record = store.processed.record.bind(store.processed);
    let adapterCalls = 0;
    store.processed.record = async (marker, tx) => {
      if (!marker.id.startsWith('body-')) return record(marker, tx);
      adapterCalls++;
      if (marker.id === 'body-issued') {
        // Capture the transaction at admission, as a database adapter captures its session.
        tx = snodra.currentTransaction();
        entered.resolve();
        await release.promise;
      }
      return record(marker, tx);
    };
    const marker = (id) => ({ id, type: Order.type, processedAtMs: 0 });
    const handler = async () => {
      const issued = store.processed.record(marker('body-issued'));
      await attemptLate.promise;
      try {
        await store.processed.record(marker('body-late'), snodra.NO_TRANSACTION);
        late.resolve(undefined);
      } catch (error) {
        late.resolve(error);
      }
      await issued;
      return new Promise(() => {});
    };
    if (stage === 'saga') app.saga(payment(handler));
    else app.eventHandler(Order, handler);
    await app.start();
    const delivery = assert.rejects(app.acceptExternal('partner', 'one', order, { headers: { tracking: 'one' } }), {
      name: 'AbortError',
    });
    await entered.promise;
    let stopped = false;
    let delivered = false;
    const finishing = delivery.then(() => {
      delivered = true;
    });
    const stopping = app.shutdown().then(() => {
      stopped = true;
    });
    attemptLate.resolve();
    try {
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(stopped, false);
      assert.equal(delivered, false);
      assert.equal((await late.promise)?.name, 'AbortError');
      assert.equal(adapterCalls, 1);
    } finally {
      release.resolve();
      await Promise.all([finishing, stopping]);
    }
    assert.equal(await store.processed.exists('body-issued'), false);
    assert.equal(await store.processed.exists('body-late'), false);
    assert.equal(await store.processed.exists('ingress:partner:one'), false);
  });
}

for (const indirect of [false, true]) {
  test(`ingress refuses ${indirect ? 'indirect' : 'direct'} same-key reentry`, async (tc) => {
    const { app } = fixture(tc);
    const nested = Promise.withResolvers();
    const cancellation = new AbortController();
    const deliver = (key) => app.acceptExternal('partner', key, Order({ id: key }), { signal: cancellation.signal });
    app.eventHandler(Order, async ({ id }) => {
      if (id === 'outer' && indirect) {
        await deliver('inner');
      } else {
        const rejection = assert.rejects(deliver('outer'), /reentrant.*ingress/i);
        nested.resolve(rejection);
        await rejection;
      }
    });
    await app.start();
    const outer = deliver('outer');
    void outer.catch(() => {});
    const result = await Promise.race([
      nested.promise.then(
        () => 'rejected',
        () => 'wrong error',
      ),
      new Promise((resolve) => setImmediate(resolve, 'blocked')),
    ]);
    if (result === 'blocked') cancellation.abort();
    await outer.catch(() => {});
    assert.equal(result, 'rejected');
    assert.equal(await outer, 'accepted');
  });
}

test('a continuation of a settled ingress may deliver the same key again', async (tc) => {
  const { app } = fixture(tc);
  const release = Promise.withResolvers();
  let detached;
  app.eventHandler(Order, () => {
    detached = release.promise.then(() => app.acceptExternal('partner', 'one', order));
  });
  await app.start();
  assert.equal(await app.acceptExternal('partner', 'one', order), 'accepted');
  release.resolve();
  assert.equal(await detached, 'duplicate');
});

test('an ingress handler cannot stop the app that is delivering it', async (tc) => {
  const { app } = fixture(tc);
  app.eventHandler(Order, async () => {
    await assert.rejects(app.shutdown(), /stop.*outside.*ingress/i);
  });
  await app.start();
  assert.equal(await app.acceptExternal('partner', 'one', order), 'accepted');
});

test('a saga cannot commit nested ingress before its own transaction is parked', async (tc) => {
  const { app, store } = fixture(tc, { sagasMaxAttempts: 1 });
  const Nested = message('orders.Nested', { shape });
  const failed = new Error('saga needs parking');
  let nestedRuns = 0;
  app.eventHandler(Nested, () => nestedRuns++);
  app.saga(
    payment(async () => {
      await assert.rejects(app.acceptExternal('partner', 'nested', Nested({ id: 'one' })), snodra.SagaError);
      throw failed;
    }),
  );
  await app.start();
  assert.equal(await app.acceptExternal('partner', 'one', order, { headers: { tracking: 'one' } }), 'accepted');
  assert.equal(nestedRuns, 0);
  assert.equal(await store.processed.exists('ingress:partner:nested'), false);
  assert.match((await store.sagas.failures.find('orders.Payment:partner:one')).error, /saga needs parking/);
});

import assert from 'node:assert/strict';
import test from 'node:test';
import { MemoryStore, message, NoTelemetry, SagaCommandFailed, SagaError, saga, t } from '../dist/index.js';
import { MessageStoreConflictError, MessageStoreInvalidMessageError } from '../dist/store.js';
import { fakeClock } from './fake-clock.mjs';

const stageTest = (name, fn) => test(name, { timeout: 5000 }, fn);
const encoder = new TextEncoder();
const Order = message('orders.OrderPlaced', { shape: t.object({ id: t.string() }) });
const Remove = message('orders.Remove', { shape: t.object({ id: t.string() }) });
const Charge = message('billing.Charge', { version: 3, shape: t.object({ id: t.string() }) });
const Reply = message('billing.Reply', { version: 2, shape: t.object({}) });

function definition(initial = () => ({ count: 0 })) {
  return saga('orders.Payment', { state: t.object({ count: t.integer() }) }).initial(initial);
}

async function setup(def, { maxAttempts = 1, random = () => 0.5, store = new MemoryStore() } = {}) {
  const { SagaRegistry } = await import('../dist/internal/saga-registry.js');
  const { SagaStage } = await import('../dist/internal/saga-stage.js');
  const registry = new SagaRegistry();
  registry.add(def);
  const clock = fakeClock(0);
  const outcomes = [];
  const telemetry = new NoTelemetry();
  telemetry.sagaEvent = (_type, outcome) => outcomes.push(outcome);
  const makeStage = () =>
    new SagaStage({ store, registry, clock, maxAttempts, telemetry, random, replyVersion: () => 4 });
  return { store, clock, outcomes, stage: makeStage(), makeStage };
}

function context(eventId, headers = {}) {
  return { eventId, correlationId: 'correlation', headers, signal: new AbortController().signal };
}

function deliver(stage, eventId, id = 'o-1', event = Order, headers = {}) {
  return stage.apply(event.type, encoder.encode(JSON.stringify({ id })), context(eventId, headers));
}

function live(store, value = 'o-1', key = 'id') {
  return store.sagas.sagas.findLive('orders.Payment', key, value);
}

async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

stageTest(
  'starts at version zero, continues on the same key, and frees the key when its association is removed',
  async () => {
    let factoryCalls = 0;
    const def = definition(() => ({ count: ++factoryCalls }))
      .start(Order, { association: 'id' }, (state) => {
        state.count += 10;
      })
      .on(Remove, { association: 'id' }, (_state, event, ctx) => ctx.removeAssociationWith('id', event.id));
    const { stage, store, outcomes } = await setup(def);
    await deliver(stage, 'start');
    const [started] = await live(store);
    assert.equal(started.version, 0);
    assert.equal(started.startKey, 'orders.Payment|id=o-1');
    assert.deepEqual(started.associations, [{ key: 'id', value: 'o-1' }]);
    assert.deepEqual(JSON.parse(started.state), { count: 12 });
    assert.equal(await store.sagas.markers.exists('saga:orders.Payment:start'), true);
    await deliver(stage, 'start');
    assert.equal(outcomes.length, 1);
    await deliver(stage, 'next');
    assert.equal((await live(store))[0].id, started.id);
    assert.equal((await live(store))[0].version, 1);
    assert.equal(factoryCalls, 2);
    await deliver(stage, 'remove', 'o-1', Remove);
    assert.equal((await store.sagas.sagas.findById(started.id)).startKey, undefined);
    await deliver(stage, 'another-start');
    assert.notEqual((await live(store))[0].id, started.id);
  },
);

stageTest('forceNew adds a keyless instance; a start can also remove its own start association', async () => {
  const def = definition()
    .start(Order, { association: 'id' }, (_state, event, ctx) => {
      if (event.id === 'discard') {
        ctx.removeAssociationWith('id', event.id);
        ctx.associateWith('other', 'kept');
      }
    })
    .start(Remove, { association: 'id', forceNew: true }, () => {});
  const { stage, store } = await setup(def);
  await deliver(stage, 'normal');
  await deliver(stage, 'forced', 'o-1', Remove);
  assert.deepEqual((await live(store)).map((doc) => doc.startKey).sort(), ['orders.Payment|id=o-1', undefined]);
  await deliver(stage, 'no-key', 'discard');
  assert.equal((await live(store, 'kept', 'other'))[0].startKey, undefined);
});

stageTest('handlers route independently by field, header, or derivation; blank values match nothing', async () => {
  const seen = [];
  const def = definition()
    .start(Order, { association: 'id' }, (_state, event, ctx) => ctx.associateWith('tracking', `ref-${event.id}`))
    .on(Remove, { association: 'id' }, (_state, _event, ctx) => seen.push(['field', ctx.sagaId]))
    .on(Remove, { header: 'tracking' }, (_state, _event, ctx) => seen.push(['header', ctx.sagaId]))
    .on(Remove, { key: 'id', value: (_event, headers) => headers.derived }, (_state, _event, ctx) => {
      seen.push(['derived', ctx.sagaId]);
    });
  const { stage, store } = await setup(def);
  await deliver(stage, 'left', 'left');
  await deliver(stage, 'right', 'right');
  const left = (await live(store, 'left'))[0].id;
  const right = (await live(store, 'right'))[0].id;
  await deliver(stage, 'both', 'left', Remove, { tracking: 'ref-right', derived: 'left' });
  assert.deepEqual(seen, [
    ['field', left],
    ['derived', left],
    ['header', right],
  ]);
  assert.equal(await deliver(stage, 'blank', ' ', Remove, { tracking: '\t', derived: ' ' }), false);
  assert.equal(await deliver(stage, 'blank-start', ' '), false);
  assert.equal(seen.length, 3);
});

stageTest('an existing match suppresses a normal start on an unrelated route', async () => {
  let continued;
  const def = definition()
    .start(Order, { association: 'id' }, () => {})
    .on(Remove, { association: 'id' }, (_state, _event, ctx) => {
      continued = ctx.sagaId;
    })
    .start(Remove, { header: 'tracking' }, () => {});
  const { stage, store } = await setup(def);
  await deliver(stage, 'seed');
  const [original] = await live(store);
  await deliver(stage, 'both', 'o-1', Remove, { tracking: 'new' });
  assert.equal(continued, original.id);
  assert.deepEqual(await live(store, 'new', 'tracking'), []);
});

stageTest('only the first eligible normal route starts when none match, independently of forced starts', async () => {
  const calls = [];
  const def = definition()
    .start(Order, { header: 'tracking' }, () => calls.push('first'))
    .start(Order, { association: 'id' }, () => calls.push('second'))
    .on(Order, { header: 'tracking' }, () => calls.push('same association'))
    .start(Order, { header: 'force', forceNew: true }, () => calls.push('forced'));
  const { stage, store } = await setup(def);
  await deliver(stage, 'start', 'o-1', Order, { tracking: 'ref', force: 'other' });
  assert.deepEqual(calls, ['forced', 'first', 'same association']);
  assert.deepEqual(await live(store), []);
  assert.equal((await live(store, 'ref', 'tracking'))[0]?.startKey, 'orders.Payment|tracking=ref');
  assert.equal((await live(store, 'other', 'force')).length, 1);
});

stageTest('stage 2 commits independently of an ambient message-store transaction', async () => {
  const { stage, store } = await setup(definition().start(Order, { association: 'id' }, () => {}));
  await assert.rejects(
    store.transaction(async () => {
      await deliver(stage, 'independent');
      throw new Error('roll back the outer transaction');
    }),
    /roll back the outer transaction/,
  );
  assert.equal((await live(store)).length, 1);
  assert.equal(await store.sagas.markers.exists('saga:orders.Payment:independent'), true);
});

stageTest('a throwing handler rolls back its marker and every effect before parking its failure', async () => {
  let sagaId;
  let deadlineId;
  let beforePark;
  const def = definition().start(Order, { association: 'id' }, (state, event, ctx) => {
    sagaId = ctx.sagaId;
    state.count = 8;
    ctx.send(Charge(event));
    deadlineId = ctx.deadlines.schedule('payment', { afterMs: 42 });
    throw new Error('handler broke');
  });
  const store = new MemoryStore();
  const save = store.sagas.failures.save.bind(store.sagas.failures);
  store.sagas.failures.save = async (failure, tx) => {
    beforePark = await store.sagas.markers.exists('saga:orders.Payment:bad', store.plain());
    assert.equal(await store.sagas.markers.exists('saga:orders.Payment:bad', tx), true);
    return save(failure, tx);
  };
  const { stage, clock, outcomes } = await setup(def, { store, maxAttempts: 5 });
  const delivery = deliver(stage, 'bad');
  await flush();
  assert.equal(clock.pendingTimers(), 1);
  clock.advance(49);
  assert.equal(await store.sagas.failures.find('orders.Payment:bad'), undefined);
  clock.advance(1);
  assert.equal(await delivery, true);
  assert.equal(beforePark, false);
  assert.equal(await store.sagas.markers.exists('saga:orders.Payment:bad'), true);
  assert.equal(await store.sagas.sagas.findById(sagaId), undefined);
  assert.equal(await store.sagas.dispatch.pending(), 0);
  assert.equal(await store.sagas.deadlines.findScheduled(deadlineId), undefined);
  assert.equal((await store.sagas.failures.find('orders.Payment:bad')).attempts, 2);
  assert.deepEqual(outcomes, ['parked']);
});

stageTest(
  'a real two-stage conflict re-reads the winner’s state and discards the loser’s buffered effects',
  async () => {
    const entered = Promise.withResolvers();
    const release = Promise.withResolvers();
    const counts = [];
    const def = definition().start(Order, { association: 'id' }, async (state, _event, ctx) => {
      state.count += 1;
      ctx.send(Charge({ id: `${ctx.headers.who}-${state.count}` }));
      if (ctx.headers.who === 'loser') {
        counts.push(state.count);
        if (counts.length === 1) {
          entered.resolve();
          await release.promise;
        }
      }
    });
    const { stage, makeStage, store, clock, outcomes } = await setup(def, { maxAttempts: 5 });
    await deliver(stage, 'seed', 'o-1', Order, { who: 'seed' });
    const loser = deliver(makeStage(), 'loser', 'o-1', Order, { who: 'loser' });
    try {
      await entered.promise;
      await deliver(stage, 'winner', 'o-1', Order, { who: 'winner' });
      assert.deepEqual(counts, [2]);
      assert.equal(await store.sagas.dispatch.pending(), 2);
    } finally {
      release.resolve();
    }
    await flush();
    assert.deepEqual(outcomes, ['handled', 'handled', 'conflict']);
    assert.equal(await store.sagas.markers.exists('saga:orders.Payment:loser'), false);
    clock.advance(200);
    await loser;
    assert.deepEqual(counts, [2, 3]);
    const [doc] = await live(store);
    assert.deepEqual(JSON.parse(doc.state), { count: 3 });
    for (const [seq, label] of [
      [0, 'seed-1'],
      [1000, 'winner-2'],
      [2000, 'loser-3'],
    ]) {
      const entry = await store.sagas.dispatch.nextPending(doc.id);
      assert.equal(entry.id, `${doc.id}:${seq}`);
      assert.deepEqual(JSON.parse(entry.payload), { id: label });
      await store.sagas.dispatch.markDispatched(entry.id, 1000);
    }
    assert.equal(await store.sagas.dispatch.pending(), 0);
  },
);

stageTest('five conflicts park one failure after the fixed jittered waits', async () => {
  const times = [];
  const store = new MemoryStore();
  store.sagas.sagas.insert = () => {
    times.push(clock.now());
    throw new MessageStoreConflictError('start key race');
  };
  const { stage, clock, outcomes } = await setup(
    definition().start(Order, { association: 'id' }, () => {}),
    {
      store,
      maxAttempts: 5,
      random: () => 0,
    },
  );
  const delivery = deliver(stage, 'conflict');
  for (const wait of [160, 320, 640, 1280]) {
    await flush();
    const made = times.length;
    clock.advance(wait - 1);
    await flush();
    assert.equal(times.length, made);
    clock.advance(1);
  }
  await delivery;
  assert.deepEqual(times, [0, 160, 480, 1120, 2400]);
  assert.deepEqual(outcomes, [...Array(5).fill('conflict'), 'parked']);
  assert.equal((await store.sagas.failures.find('orders.Payment:conflict')).attempts, 5);
  assert.equal(await store.sagas.markers.exists('saga:orders.Payment:conflict'), true);
});

stageTest(
  'dispatch entries retain protocol headers, routing keys and the per-handling sequence; schedule and end commit together',
  async () => {
    let deadline;
    let endedDeadline;
    const traceparent = '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01';
    const def = definition()
      .start(Order, { association: 'id' }, (_state, event, ctx) => {
        ctx.send(Charge(event), { reply: Reply, routingKey: 'route' });
        ctx.publish(Order(event), { key: 'o-1' });
        deadline = ctx.deadlines.schedule('payment', { afterMs: 42 }, Reply({}));
      })
      .on(Remove, { association: 'id' }, (_state, event, ctx) => {
        ctx.send(Charge(event));
        endedDeadline = ctx.deadlines.schedule('payment', { at: new Date(43) });
        ctx.end();
      });
    const { stage, store } = await setup(def);
    await deliver(stage, 'start', 'o-1', Order, { traceparent });
    const [doc] = await live(store);
    const scheduled = await store.sagas.deadlines.findScheduled(deadline);
    assert.equal(scheduled.correlationId, 'correlation');
    assert.equal(scheduled.dueAtMs, 42);
    assert.equal(scheduled.payloadType, Reply.type);
    await deliver(stage, 'finish', 'o-1', Remove, { traceparent: 'invalid' });
    assert.equal((await store.sagas.sagas.findById(doc.id)).ended, true);
    assert.equal(await store.sagas.deadlines.findScheduled(deadline), undefined);
    assert.equal(await store.sagas.deadlines.findScheduled(endedDeadline), undefined);
    const common = { 'correlation-id': 'correlation' };
    const expected = [
      [
        0,
        'COMMAND',
        'route',
        { ...common, traceparent, 'snodra-schema-version': '3', 'snodra-response-schema-version': '2' },
      ],
      [1, 'EVENT', 'o-1', { ...common, traceparent, 'snodra-schema-version': '1' }],
      [1000, 'COMMAND', undefined, { ...common, 'snodra-schema-version': '3', 'snodra-response-schema-version': '4' }],
    ];
    for (const [seq, kind, routingKey, headers] of expected) {
      const entry = await store.sagas.dispatch.nextPending(doc.id);
      assert.equal(entry.id, `${doc.id}:${seq}`);
      assert.equal(entry.kind, kind);
      assert.equal(entry.routingKey, routingKey);
      assert.deepEqual(entry.headers, headers);
      await store.sagas.dispatch.markDispatched(entry.id, 1000);
    }
  },
);

stageTest(
  'recording rejects an invalid outbox payload, invalid deadlines and the thousandth dispatch synchronously',
  async () => {
    const def = definition().start(Order, { association: 'id' }, (_state, event, ctx) => {
      assert.throws(() => ctx.publish(Order({ id: '\ud800' })), MessageStoreInvalidMessageError);
      assert.throws(() => ctx.send({}), TypeError);
      assert.throws(() => ctx.deadlines.schedule('payment', { afterMs: Infinity }), RangeError);
      assert.throws(() => ctx.deadlines.schedule('payment', { at: new Date(NaN) }), RangeError);
      assert.throws(() => ctx.deadlines.schedule('payment', { afterMs: 1 }, {}), TypeError);
      for (let index = 0; index < 999; index += 1) ctx.send(Charge(event));
      assert.throws(() => ctx.send(Charge(event)), SagaError);
    });
    const { stage, store } = await setup(def);
    await deliver(stage, 'start');
    assert.deepEqual(await store.sagas.failures.list(), []);
    assert.equal(await store.sagas.dispatch.pending(), 999);
  },
);

stageTest('an outbox refusal that parks the event is counted INVALID once, after parking', async () => {
  const def = definition().start(Order, { association: 'id' }, (_state, _event, ctx) => {
    ctx.publish(Order({ id: '\ud800' }));
  });
  const { SagaRegistry } = await import('../dist/internal/saga-registry.js');
  const { SagaStage } = await import('../dist/internal/saga-stage.js');
  const registry = new SagaRegistry();
  registry.add(def);
  const store = new MemoryStore();
  const clock = fakeClock(0);
  const counted = [];
  const telemetry = new NoTelemetry();
  telemetry.sagaCommandFailure = (type, reason) => counted.push(`${type}:${reason}`);
  telemetry.sagaEvent = (_type, outcome) => counted.push(`event:${outcome}`);
  const stage = new SagaStage({ store, registry, clock, maxAttempts: 5, telemetry, replyVersion: () => 4 });
  const delivering = deliver(stage, 'refused');
  for (let turn = 0; turn < 5; turn += 1) {
    await flush();
    clock.advance(50);
  }
  assert.equal(await delivering, true);
  assert.equal((await store.sagas.failures.list()).length, 1);
  assert.deepEqual(counted, [`${Order.type}:INVALID`, 'event:parked']);
});

stageTest('a nullable integer written as null persists and can be continued', async () => {
  const def = saga('orders.Payment', { state: t.object({ count: t.nullable(t.integer()) }) })
    .initial(() => ({ count: 1 }))
    .start(Order, { association: 'id' }, (state) => {
      if (state.count === null) state.count = 2;
    })
    .on(Remove, { association: 'id' }, (state, event, ctx) => {
      state.count = null;
      ctx.send(Charge(event));
    });
  const { stage, store } = await setup(def);
  await deliver(stage, 'seed');
  await deliver(stage, 'null-state', 'o-1', Remove);
  const [doc] = await live(store);
  assert.equal(doc.version, 1);
  assert.deepEqual(JSON.parse(doc.state), { count: null });
  await deliver(stage, 'continued');
  const continued = await store.sagas.sagas.findById(doc.id);
  assert.equal(continued.version, 2);
  assert.deepEqual(JSON.parse(continued.state), { count: 2 });
  assert.equal(await store.sagas.dispatch.pending(), 1);
  assert.deepEqual(await store.sagas.failures.list(), []);
});

stageTest('reapply keeps incompatible parked events and completes a compatible no-match', async () => {
  const calls = [];
  const def = definition()
    .start(Order, { association: 'id' }, () => calls.push('start'))
    .on(Remove, { association: 'id' }, () => calls.push('on'));
  const { stage, store } = await setup(def);
  const cases = [
    ['removed', 'orders.Removed', '1'],
    ['old-version', Order.type, '2'],
    ['bad-version', Order.type, 'bogus'],
    ['removed-notice', SagaCommandFailed.type, '1'],
    ['no-match', Remove.type, '1'],
  ];
  for (const [eventId, eventType, version] of cases) {
    const failure = {
      id: `orders.Payment:${eventId}`,
      sagaType: 'orders.Payment',
      eventId,
      eventType,
      payload: '{"id":"missing"}',
      headers: { 'snodra-schema-version': version },
      error: 'original',
      attempts: 2,
      firstFailedAtMs: 1,
      lastFailedAtMs: 2,
    };
    await store.sagas.failures.save(failure);
    const compatible = eventId === 'no-match';
    assert.equal(await stage.reapply(failure), compatible, eventId);
    assert.deepEqual(await store.sagas.failures.find(failure.id), compatible ? undefined : failure, eventId);
  }
  assert.deepEqual(calls, []);
});

stageTest('the stage can reapply a parked event once and fires deadlines and notices transactionally', async () => {
  let shouldFail = true;
  let deadlineId;
  const seen = [];
  const def = definition()
    .start(Order, { association: 'id' }, (_state, _event, ctx) => {
      if (shouldFail) throw new Error('not yet');
      deadlineId = ctx.deadlines.schedule('payment', { afterMs: 10 }, Charge({ id: 'payload' }));
    })
    .deadline('payment', { payload: Charge }, (state, payload, ctx) => {
      state.count += 1;
      seen.push([payload.id, ctx.correlationId, ctx.headers]);
    })
    .commandFailed({ end: true }, (_state, failed) => {
      seen.push(failed.reason);
    });
  const { stage, store } = await setup(def);
  await deliver(stage, 'parked');
  const failure = await store.sagas.failures.find('orders.Payment:parked');
  assert.equal(await stage.reapply(failure), false);
  assert.equal((await store.sagas.failures.find(failure.id)).attempts, 2);
  shouldFail = false;
  assert.equal(await stage.reapply(failure), true);
  assert.equal(await stage.reapply(failure), false);
  assert.equal(await store.sagas.markers.exists('saga:orders.Payment:parked'), true);
  const deadline = await store.sagas.deadlines.claimDue('owner', 10, 100);
  assert.equal(deadline.id, deadlineId);
  assert.equal(await stage.applyDeadline(deadline), 'fired');
  assert.equal(await stage.applyDeadline(deadline), 'gone');
  const [doc] = await live(store);
  const notice = encoder.encode(
    JSON.stringify({
      sagaId: doc.id,
      commandType: Charge.type,
      idempotencyKey: 'key',
      reason: 'FAILED',
      message: 'oops',
    }),
  );
  assert.equal(SagaCommandFailed.type, 'snodra.SagaCommandFailed');
  assert.equal(await stage.applyNotice(notice, context('failed:notice')), true);
  assert.equal(await stage.applyNotice(notice, context('failed:another')), false);
  assert.equal(await stage.applyNotice(notice, context('failed:another')), false);
  assert.deepEqual(seen, [['payload', 'correlation', {}], 'FAILED']);
  assert.equal((await store.sagas.sagas.findById(doc.id)).ended, true);
});

import assert from 'node:assert/strict';
import test from 'node:test';
import * as root from '../dist/index.js';
import { message, SagaCommandFailed, SagaError, saga, t } from '../dist/index.js';
import * as testing from '../dist/testing/index.js';

const { SAGA_FIXTURE_DEFAULT_TIME, sagaFixture } = testing;
const fixtureTest = (name, fn) => test(name, { timeout: 20_000 }, fn);

// The orders example of the level-4 API note, as written.
const OrderPlaced = message('orders.OrderPlaced', {
  shape: t.object({ orderId: t.string(), amount: t.integer() }),
});
const PaymentCaptured = message('billing.PaymentCaptured', {
  shape: t.object({ paymentRef: t.string() }),
});
const ChargeCard = message('billing.ChargeCard', {
  shape: t.object({ orderId: t.string(), paymentRef: t.string(), amount: t.integer() }),
});
const ChargeAccepted = message('billing.ChargeAccepted', { version: 2, shape: t.object({}) });
const OrderConfirmed = message('orders.OrderConfirmed', { shape: t.object({ orderId: t.string() }) });
const OrderPaymentFailed = message('orders.OrderPaymentFailed', {
  shape: t.object({ orderId: t.string(), reason: t.string() }),
});
const ChargeTimeout = message('orders.ChargeTimeout', { shape: t.object({ attempt: t.integer() }) });

const orderPayment = saga('orders.OrderPayment', {
  state: t.object({
    orderId: t.string(),
    paymentRef: t.string(),
    step: t.enum(['charging', 'charged', 'failed']),
  }),
})
  .initial(() => ({ orderId: '', paymentRef: '', step: 'charging' }))
  .start(OrderPlaced, { association: 'orderId' }, (state, event, ctx) => {
    state.orderId = event.orderId;
    state.paymentRef = `pay-${event.orderId}`;
    ctx.associateWith('paymentRef', state.paymentRef);
    ctx.send(ChargeCard({ orderId: event.orderId, paymentRef: state.paymentRef, amount: event.amount }), {
      routingKey: event.orderId,
      reply: ChargeAccepted, // billing-service answers version 2
    });
    ctx.deadlines.schedule('charge-timeout', { afterMs: 15 * 60_000 }, ChargeTimeout({ attempt: 1 }));
  })
  .on(PaymentCaptured, { association: 'paymentRef', end: true }, (state, _event, ctx) => {
    state.step = 'charged';
    ctx.publish(OrderConfirmed({ orderId: state.orderId }), { key: state.orderId });
    // end: true cancels the pending charge-timeout in the same transaction
  })
  .deadline('charge-timeout', { payload: ChargeTimeout, end: true }, (state, timeout, ctx) => {
    state.step = 'failed';
    ctx.publish(OrderPaymentFailed({ orderId: state.orderId, reason: `timeout ${timeout?.attempt ?? 0}` }), {
      key: state.orderId,
    });
  })
  .commandFailed({ end: true }, (state, failed, ctx) => {
    state.step = 'failed';
    ctx.publish(OrderPaymentFailed({ orderId: state.orderId, reason: failed.reason }), { key: state.orderId });
  });

fixtureTest('a placed order charges the card and waits 15 minutes', async () => {
  const fixture = sagaFixture(orderPayment, { now: new Date('2026-11-03T10:00:00Z') });
  await fixture.whenEvent(OrderPlaced({ orderId: 'o-1', amount: 42 }));
  await fixture.expectActiveSagas(1);
  await fixture.expectAssociation('paymentRef', 'pay-o-1');
  await fixture.expectDispatchedCommands(ChargeCard({ orderId: 'o-1', paymentRef: 'pay-o-1', amount: 42 }));
  await fixture.expectScheduledDeadline('charge-timeout', new Date('2026-11-03T10:15:00Z'));
  await fixture.whenTimeElapses(15 * 60_000);
  await fixture.expectPublishedEvents(OrderPaymentFailed({ orderId: 'o-1', reason: 'timeout 1' }));
  await fixture.expectSagaEnded();
});

fixtureTest('a captured payment confirms the order and cancels the timeout in its transaction', async () => {
  const fixture = sagaFixture(orderPayment);
  await fixture.givenEvents(OrderPlaced({ orderId: 'o-2', amount: 7 }));
  await fixture.expectScheduledDeadline('charge-timeout', new Date(SAGA_FIXTURE_DEFAULT_TIME.getTime() + 15 * 60_000));
  await fixture.whenEvent(PaymentCaptured({ paymentRef: 'pay-o-2' }));
  // The given phase's command is not observed.
  await fixture.expectDispatchedCommands();
  await fixture.expectPublishedEvents(OrderConfirmed({ orderId: 'o-2' }));
  await fixture.expectNoScheduledDeadlines();
  await fixture.expectActiveSagas(0);
  await fixture.expectSagaEnded();
  await fixture.whenTimeElapses(60 * 60_000);
  await fixture.expectPublishedEvents(OrderConfirmed({ orderId: 'o-2' }));
});

fixtureTest('the default time is 2026-01-01T00:00:00.000Z and givenCurrentTime moves it', async () => {
  assert.ok(SAGA_FIXTURE_DEFAULT_TIME instanceof Date);
  assert.equal(SAGA_FIXTURE_DEFAULT_TIME.toISOString(), '2026-01-01T00:00:00.000Z');
  const fixture = sagaFixture(orderPayment);
  await fixture.givenCurrentTime(new Date('2026-05-05T05:00:00Z'));
  await fixture.whenEvent(OrderPlaced({ orderId: 'o-3', amount: 1 }));
  await fixture.expectScheduledDeadline('charge-timeout', new Date('2026-05-05T05:15:00Z'));
  await assert.rejects(fixture.givenCurrentTime(new Date(Number.NaN)), RangeError);
});

fixtureTest('a given step ends the observed phase: dispatch expectations see the when steps after it', async () => {
  const fixture = sagaFixture(orderPayment);
  await fixture.whenEvent(OrderPlaced({ orderId: 'a', amount: 1 }));
  await fixture.givenEvents(OrderPlaced({ orderId: 'b', amount: 2 }));
  await fixture.whenEvent(OrderPlaced({ orderId: 'c', amount: 3 }));
  await fixture.whenEvent(OrderPlaced({ orderId: 'd', amount: 4 }));
  await fixture.expectDispatchedCommands(
    ChargeCard({ orderId: 'c', paymentRef: 'pay-c', amount: 3 }),
    ChargeCard({ orderId: 'd', paymentRef: 'pay-d', amount: 4 }),
  );
  await fixture.givenCurrentTime(new Date('2026-02-01T00:00:00Z'));
  await fixture.expectDispatchedCommands();
  await fixture.expectActiveSagas(4);
});

fixtureTest('every step is awaited: a forgotten await is caught and the step had not run', async () => {
  let runs = 0;
  const counted = saga('orders.Counted', { state: t.object({ n: t.integer() }) })
    .initial(() => ({ n: 0 }))
    .start(OrderPlaced, { association: 'orderId' }, (state) => {
      runs += 1;
      state.n += 1;
    });
  const fixture = sagaFixture(counted);
  const forgotten = fixture.whenEvent(OrderPlaced({ orderId: 'o-1', amount: 1 }));
  assert.ok(forgotten instanceof Promise, 'a step returns a promise');
  let settled = false;
  forgotten.then(() => {
    settled = true;
  });
  // The caller went on without awaiting: the step's promise has not settled and its handler has not run.
  assert.equal(settled, false);
  assert.equal(runs, 0);
  const next = fixture.expectActiveSagas(1);
  assert.equal(runs, 0);
  assert.equal(settled, false);
  await assert.rejects(next, (error) => {
    assert.ok(error instanceof Error);
    assert.match(error.message, /whenEvent/);
    assert.match(error.message, /await/);
    return true;
  });
  await forgotten;
  assert.equal(runs, 1);
  // The fixture is usable again once every step settled.
  await fixture.expectActiveSagas(1);
});

fixtureTest('a handler error fails the step naming the saga and event, and rolls back its effects', async () => {
  const failing = saga('orders.Failing', { state: t.object({ n: t.integer() }) })
    .initial(() => ({ n: 0 }))
    .start(OrderPlaced, { association: 'orderId' }, (_state, event, ctx) => {
      ctx.send(ChargeCard({ orderId: event.orderId, paymentRef: 'p', amount: event.amount }));
      if (event.amount < 0) throw new Error('negative amount');
    });
  const fixture = sagaFixture(failing);
  await assert.rejects(fixture.whenEvent(OrderPlaced({ orderId: 'o-1', amount: -1 })), (error) => {
    assert.ok(error instanceof Error);
    assert.ok(!(error instanceof assert.AssertionError));
    assert.match(error.message, /orders\.Failing/);
    assert.match(error.message, /orders\.OrderPlaced/);
    assert.match(error.message, /negative amount/);
    return true;
  });
  await fixture.expectActiveSagas(0);
  await fixture.expectDispatchedCommands();
  await fixture.expectNoScheduledDeadlines();
  // The parked failure does not leak into the next step.
  await fixture.whenEvent(OrderPlaced({ orderId: 'o-2', amount: 2 }));
  await fixture.expectActiveSagas(1);
});

fixtureTest('a state that does not round-trip through the shape fails the step', async () => {
  const outside = saga('orders.Outside', { state: t.object({ step: t.enum(['a', 'b']) }) })
    .initial(() => ({ step: 'a' }))
    .start(OrderPlaced, { association: 'orderId' }, (state) => {
      state.step = 'not-in-the-enum';
    });
  const fixture = sagaFixture(outside);
  await assert.rejects(fixture.whenEvent(OrderPlaced({ orderId: 'o-1', amount: 1 })), (error) => {
    assert.match(error.message, /orders\.Outside/);
    assert.match(error.message, /orders\.OrderPlaced/);
    return true;
  });
  await fixture.expectActiveSagas(0);
});

fixtureTest('a deadline handler error fails whenTimeElapses naming the saga and the deadline', async () => {
  const late = saga('orders.Late', { state: t.object({ n: t.integer() }) })
    .initial(() => ({ n: 0 }))
    .start(OrderPlaced, { association: 'orderId' }, (_state, _event, ctx) => {
      ctx.deadlines.schedule('reminder', { afterMs: 1000 });
    })
    .deadline('reminder', {}, () => {
      throw new Error('reminder broke');
    });
  const fixture = sagaFixture(late);
  await fixture.whenEvent(OrderPlaced({ orderId: 'o-1', amount: 1 }));
  await assert.rejects(fixture.whenTimeElapses(5000), (error) => {
    assert.match(error.message, /orders\.Late/);
    assert.match(error.message, /reminder/);
    assert.match(error.message, /reminder broke/);
    return true;
  });
  // The firing rolled back: the deadline is still scheduled.
  await fixture.expectScheduledDeadline('reminder', new Date(SAGA_FIXTURE_DEFAULT_TIME.getTime() + 1000));
});

fixtureTest('whenCommandFailed delivers the notice failed:<entryId> to the saga that sent the command', async () => {
  const Noticed = message('orders.Noticed', {
    shape: t.object({ sagaId: t.string(), key: t.string(), reason: t.string(), message: t.string() }),
  });
  let notices = 0;
  const watched = saga('orders.Watched', { state: t.object({ sagaId: t.string() }) })
    .initial(() => ({ sagaId: '' }))
    .start(OrderPlaced, { association: 'orderId' }, (state, event, ctx) => {
      state.sagaId = ctx.sagaId;
      ctx.send(ChargeCard({ orderId: event.orderId, paymentRef: 'p', amount: event.amount }));
    })
    .commandFailed({}, (state, failed, ctx) => {
      notices += 1;
      assert.equal(failed.commandType, ChargeCard.type);
      ctx.publish(
        Noticed({ sagaId: state.sagaId, key: failed.idempotencyKey, reason: failed.reason, message: failed.message }),
      );
    });
  const fixture = sagaFixture(watched);
  await fixture.whenEvent(OrderPlaced({ orderId: 'o-1', amount: 5 }));
  await assert.rejects(
    fixture.whenCommandFailed(ChargeCard({ orderId: 'o-1', paymentRef: 'p', amount: 6 }), 'DENIED'),
    (error) => {
      assert.match(error.message, /orders\.Watched/);
      assert.match(error.message, /billing\.ChargeCard/);
      assert.match(error.message, /cannot have failed/);
      return true;
    },
  );
  assert.equal(notices, 0);
  await fixture.givenCurrentTime(SAGA_FIXTURE_DEFAULT_TIME);
  await fixture.whenCommandFailed(ChargeCard({ orderId: 'o-1', paymentRef: 'p', amount: 5 }), 'DENIED', 'no card');
  assert.equal(notices, 1);
  // The notice's idempotency key is the dispatch entry's id: the first message of version 0 is `<sagaId>:0`.
  await assert.rejects(fixture.expectPublishedEvents(), (error) => {
    assert.ok(error instanceof assert.AssertionError);
    const match = /"key":"([^"]+):0"[^}]*"sagaId":"\1"/.exec(error.message);
    assert.ok(match, `the notice carries the entry id <sagaId>:0: ${error.message}`);
    return true;
  });
  // A second delivery of the same notice is the same event id: the saga marker makes it a duplicate.
  await fixture.whenCommandFailed(ChargeCard({ orderId: 'o-1', paymentRef: 'p', amount: 5 }), 'DENIED', 'no card');
  assert.equal(notices, 1);
});

fixtureTest('the orders saga ends on a failed charge', async () => {
  const fixture = sagaFixture(orderPayment);
  await fixture.givenEvents(OrderPlaced({ orderId: 'o-9', amount: 9 }));
  await fixture.whenCommandFailed(ChargeCard({ orderId: 'o-9', paymentRef: 'pay-o-9', amount: 9 }), 'NO_HANDLER');
  await fixture.expectPublishedEvents(OrderPaymentFailed({ orderId: 'o-9', reason: 'NO_HANDLER' }));
  await fixture.expectNoScheduledDeadlines();
  await fixture.expectSagaEnded();
});

fixtureTest('whenTimeElapses fires each due deadline at its own due time, in due order', async () => {
  const Fired = message('orders.Fired', { shape: t.object({ name: t.string(), count: t.integer() }) });
  const timed = saga('orders.Timed', { state: t.object({ ticks: t.integer() }) })
    .initial(() => ({ ticks: 0 }))
    .start(OrderPlaced, { association: 'orderId' }, (_state, _event, ctx) => {
      ctx.deadlines.schedule('late', { afterMs: 3000 });
      ctx.deadlines.schedule('tick', { afterMs: 1000 });
      ctx.deadlines.schedule('early', { afterMs: 1000 });
    })
    .deadline('tick', {}, (state, _payload, ctx) => {
      state.ticks += 1;
      ctx.publish(Fired({ name: 'tick', count: state.ticks }));
      // The polling pattern: due 1 s after this firing, so it fires once per interval.
      ctx.deadlines.schedule('tick', { afterMs: 1000 });
    })
    .deadline('early', {}, (state, _payload, ctx) => {
      ctx.publish(Fired({ name: 'early', count: state.ticks }));
    })
    .deadline('late', {}, (state, _payload, ctx) => {
      ctx.publish(Fired({ name: 'late', count: state.ticks }));
    });
  const start = SAGA_FIXTURE_DEFAULT_TIME.getTime();
  const fixture = sagaFixture(timed);
  await fixture.givenEvents(OrderPlaced({ orderId: 'o-1', amount: 1 }));
  await fixture.whenTimeElapses(3500);
  // Deadlines due at one time fire in the order they were scheduled (Kotlin's `minByOrNull`).
  await fixture.expectPublishedEvents(
    Fired({ name: 'tick', count: 1 }),
    Fired({ name: 'early', count: 1 }),
    Fired({ name: 'tick', count: 2 }),
    Fired({ name: 'late', count: 2 }),
    Fired({ name: 'tick', count: 3 }),
  );
  await fixture.expectScheduledDeadline('tick', new Date(start + 4000));
  // The clock stops at the step's target: what the next step schedules is relative to it.
  await fixture.whenTimeElapses(0);
  await fixture.expectScheduledDeadline('tick', new Date(start + 4000));
  await assert.rejects(fixture.whenTimeElapses(-1), RangeError);
  await assert.rejects(fixture.whenTimeElapses(Number.NaN), RangeError);
});

fixtureTest('whenTimeElapses stops at 10 000 deadlines in one step', async () => {
  let fired = 0;
  const looping = saga('orders.Looping', { state: t.object({ n: t.integer() }) })
    .initial(() => ({ n: 0 }))
    .start(OrderPlaced, { association: 'orderId' }, (_state, _event, ctx) => {
      ctx.deadlines.schedule('again', { afterMs: 1 });
    })
    .deadline('again', {}, (_state, _payload, ctx) => {
      fired += 1;
      ctx.deadlines.schedule('again', { afterMs: 1 });
    });
  const fixture = sagaFixture(looping);
  await fixture.whenEvent(OrderPlaced({ orderId: 'o-1', amount: 1 }));
  await assert.rejects(fixture.whenTimeElapses(20_000), (error) => {
    assert.match(error.message, /10000|10 000/);
    assert.match(error.message, /orders\.Looping/);
    return true;
  });
  assert.equal(fired, 10_000);
});

fixtureTest('dispatch expectations compare the type and the canonical JSON, in order', async () => {
  const Tagged = message('orders.Tagged', { shape: t.object({ tags: t.map(t.integer()) }) });
  const Other = message('orders.Other', { shape: t.object({ tags: t.map(t.integer()) }) });
  const tagging = saga('orders.Tagging', { state: t.object({ n: t.integer() }) })
    .initial(() => ({ n: 0 }))
    .start(OrderPlaced, { association: 'orderId' }, (_state, _event, ctx) => {
      ctx.publish(Tagged({ tags: { a: 1, b: 2 } }));
      ctx.send(ChargeCard({ orderId: 'x', paymentRef: 'y', amount: 1 }));
    });
  const fixture = sagaFixture(tagging);
  await fixture.whenEvent(OrderPlaced({ orderId: 'o-1', amount: 1 }));
  // The map's key order differs; the canonical JSON is the same.
  await fixture.expectPublishedEvents(Tagged({ tags: { b: 2, a: 1 } }));
  await fixture.expectDispatchedCommands(ChargeCard({ orderId: 'x', paymentRef: 'y', amount: 1 }));
  await assert.rejects(fixture.expectPublishedEvents(Other({ tags: { a: 1, b: 2 } })), (error) => {
    assert.ok(error instanceof assert.AssertionError);
    assert.match(error.message, /orders\.Tagging/);
    assert.match(error.message, /orders\.Other/);
    assert.match(error.message, /orders\.Tagged/);
    return true;
  });
  await assert.rejects(fixture.expectPublishedEvents(Tagged({ tags: { a: 1, b: 3 } })), assert.AssertionError);
  await assert.rejects(fixture.expectPublishedEvents(), assert.AssertionError);
  await assert.rejects(
    fixture.expectDispatchedCommands(
      ChargeCard({ orderId: 'x', paymentRef: 'y', amount: 1 }),
      ChargeCard({ orderId: 'x', paymentRef: 'y', amount: 1 }),
    ),
    assert.AssertionError,
  );
  await assert.rejects(fixture.expectPublishedEvents({ tags: { a: 1, b: 2 } }), TypeError);
  await assert.rejects(fixture.whenEvent({ orderId: 'o-1', amount: 1 }), TypeError);
});

fixtureTest('expectations fail with an AssertionError saying what was expected and found', async () => {
  const fixture = sagaFixture(orderPayment);
  await assert.rejects(fixture.expectSagaEnded(), (error) => {
    assert.ok(error instanceof assert.AssertionError);
    assert.match(error.message, /orders\.OrderPayment/);
    assert.match(error.message, /no instance was ever started/);
    return true;
  });
  await fixture.whenEvent(OrderPlaced({ orderId: 'o-1', amount: 1 }));
  await assert.rejects(fixture.expectActiveSagas(2), /expected 2 active sagas but found 1/);
  await assert.rejects(fixture.expectAssociation('paymentRef', 'pay-o-2'), (error) => {
    assert.ok(error instanceof assert.AssertionError);
    assert.match(error.message, /paymentRef=pay-o-2/);
    assert.match(error.message, /paymentRef=pay-o-1/);
    return true;
  });
  await assert.rejects(fixture.expectSagaEnded(), /1 of 1 instances are not ended/);
  await assert.rejects(
    fixture.expectScheduledDeadline('charge-timeout', new Date('2026-01-01T00:10:00Z')),
    /'charge-timeout' at 2026-01-01T00:15:00.000Z/,
  );
  await assert.rejects(fixture.expectNoScheduledDeadlines(), assert.AssertionError);
});

fixtureTest('the definition is checked as app.saga checks it', () => {
  const noStart = saga('orders.NoStart', { state: t.object({ n: t.integer() }) }).initial(() => ({ n: 0 }));
  assert.throws(() => sagaFixture(noStart), SagaError);
  assert.throws(() => sagaFixture(orderPayment, { now: new Date(Number.NaN) }), RangeError);
  assert.throws(() => sagaFixture({ name: 'x' }), SagaError);
});

fixtureTest('an event no handler of the saga wants changes nothing', async () => {
  const fixture = sagaFixture(orderPayment);
  await fixture.whenEvent(OrderConfirmed({ orderId: 'o-1' }));
  await fixture.whenEvent(
    SagaCommandFailed({ sagaId: 's', commandType: 'c', idempotencyKey: 'k', reason: 'FAILED', message: '' }),
  );
  await fixture.expectActiveSagas(0);
});

fixtureTest('a step runs no timer and leaves no background work', async () => {
  const timers = () =>
    process.getActiveResourcesInfo().filter((resource) => resource === 'Timeout' || resource === 'Immediate').length;
  const before = timers();
  const fixture = sagaFixture(orderPayment, { now: new Date('2026-11-03T10:00:00Z') });
  await fixture.whenEvent(OrderPlaced({ orderId: 'o-1', amount: 42 }));
  await fixture.whenTimeElapses(24 * 60 * 60_000);
  await fixture.expectSagaEnded();
  assert.equal(timers(), before);
});

fixtureTest('the fixture is exported from the testing subpath only, with its seam kept internal', () => {
  assert.equal(typeof testing.sagaFixture, 'function');
  assert.ok(testing.SAGA_FIXTURE_DEFAULT_TIME instanceof Date);
  for (const name of Object.keys(root)) {
    assert.doesNotMatch(name, /fixture/i, `the package root exports ${name}`);
  }
  for (const name of Object.keys(testing)) {
    assert.doesNotMatch(name, /seam|runtime/i, `the testing subpath exports ${name}`);
  }
});

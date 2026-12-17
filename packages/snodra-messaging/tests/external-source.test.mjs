import assert from 'node:assert/strict';
import test from 'node:test';
import {
  App,
  ConfigurationError,
  InvalidRequestError,
  MemoryEventStore,
  MemoryStore,
  MessageStoreInvalidMessageError,
  message,
  RegistrationClosedError,
  saga,
  t,
} from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';

// Partner sources (Kotlin `ExternalSources`): a scripted provider over `MemoryEventStore`
// subscriptions feeds the app's local dispatch. The clock is fake, so every retry, backoff and
// stop is driven by the test; `pendingTimers()` proves nothing is left behind.

const sourceTest = (name, fn) => test(name, { timeout: 15_000 }, fn);

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const Order = message('orders.OrderPlaced', { shape: t.object({ id: t.string() }) });
const OrderV2 = message('orders.OrderPlaced', { version: 2, shape: t.object({ id: t.string() }) });
const PARTNER_TOPIC = 'partner.orders';
const GROUP = 'orders-service.external.partner';

/** A provider over a `MemoryEventStore` of the partner's, with switches for its failures. */
function partner(overrides = {}) {
  const events = new MemoryEventStore({ segments: 1 });
  const state = {
    subscribes: 0,
    closes: 0,
    providerCloses: 0,
    acks: [],
    failSubscribe: 0,
    failNext: 0,
    takeErrorThrows: false,
    nextResolves: false,
  };
  const provider = {
    source: PARTNER_TOPIC,
    subscription: GROUP,
    async subscribe() {
      state.subscribes += 1;
      if (state.failSubscribe > 0) {
        state.failSubscribe -= 1;
        throw new Error('the partner cluster is down');
      }
      const inner = await events.subscribe({ name: GROUP, source: PARTNER_TOPIC });
      return {
        next() {
          if (state.failNext > 0) {
            state.failNext -= 1;
            return Promise.reject(new Error('the partner subscription broke'));
          }
          if (state.nextResolves !== false) return Promise.resolve(state.nextResolves.value);
          return inner.next();
        },
        async ack(segment, position) {
          state.acks.push(`${segment}@${position}`);
          return inner.ack(segment, position);
        },
        redeliver: (segment, position) => inner.redeliver(segment, position),
        pause: () => inner.pause(),
        resume: () => inner.resume(),
        segments: () => inner.segments(),
        takeError() {
          if (state.takeErrorThrows && state.acks.length > 0) throw new Error('a provider bug');
          return undefined;
        },
        async close() {
          state.closes += 1;
          return inner.close();
        },
      };
    },
    async close() {
      state.providerCloses += 1;
    },
    ...overrides,
  };
  const produce = (payload, { key, headers = {} } = {}) =>
    events.publish({
      source: PARTNER_TOPIC,
      id: 'partner-record',
      type: 'partner.Order',
      key,
      headers,
      payload: encoder.encode(typeof payload === 'string' ? payload : JSON.stringify(payload)),
    });
  return { provider, state, produce };
}

/** A hubless app on a fake clock; consuming is off, which the sources do not follow. */
function fixture(tc, settings = {}, options = {}) {
  const clock = fakeClock(0);
  const store = new MemoryStore({ clock: () => clock.now() });
  const eventStore = new MemoryEventStore();
  // A source never republishes. A guard that throws would only fail the record, which the reader
  // retries and skips, so every publish and outbox append is recorded for the test to assert on.
  const republished = [];
  const publish = eventStore.publish.bind(eventStore);
  eventStore.publish = (event) => {
    republished.push(['publish', event.type]);
    return publish(event);
  };
  const append = store.outbox.append.bind(store.outbox);
  store.outbox.append = (entry, tx) => {
    republished.push(['outbox', entry.type]);
    return append(entry, tx);
  };
  const app = new App(
    {
      serviceName: 'orders-service',
      hubEnabled: false,
      outboxEnabled: false,
      consumerEnabled: false,
      consumerMaxAttempts: 3,
      ...settings,
    },
    { store, clock, eventStore, ...options },
  );
  const warnings = tc.mock.method(process, 'emitWarning', () => {});
  tc.after(async () => {
    await app.shutdown();
    assert.equal(clock.pendingTimers(), 0, 'no timer is left after stop');
  });
  return { app, store, clock, warnings, republished };
}

const translate = (record) => ({ event: Order(JSON.parse(decoder.decode(record.payload))) });

async function flush() {
  for (let index = 0; index < 6; index += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

async function waitFor(done, what, ms = 3000) {
  const deadline = Date.now() + ms;
  while (!(await done())) {
    if (Date.now() > deadline) assert.fail(`timed out waiting for ${what}`);
    await flush();
  }
}

sourceTest('a source name is validated at registration, and registration closes at start', async (tc) => {
  const { app } = fixture(tc);
  const { provider } = partner();
  for (const name of ['', '  ', ' partner', 'partner ', 'processor', 'saga', 'ingress', 'failed', 'failed:x']) {
    assert.throws(
      () => app.externalSource(name, provider, translate),
      ConfigurationError,
      `name ${JSON.stringify(name)}`,
    );
  }
  assert.throws(() => app.externalSource('partner', { ...provider, name: 'other' }, translate), {
    name: ConfigurationError.name,
    message: /partner.*other|other.*partner/,
  });
  assert.throws(() => app.externalSource('partner', provider, undefined), ConfigurationError);
  assert.throws(() => app.externalSource('partner', undefined, translate), ConfigurationError);
  app.externalSource('partner', { ...provider, name: 'partner' }, translate);
  assert.throws(() => app.externalSource('partner', provider, translate), {
    name: ConfigurationError.name,
    message: /twice/,
  });
  await app.start();
  assert.throws(() => app.externalSource('late', provider, translate), RegistrationClosedError);
});

sourceTest('a source needs a message store', (tc) => {
  const app = new App({ serviceName: 'orders-service', hubEnabled: false });
  tc.after(() => app.shutdown());
  assert.throws(() => app.externalSource('partner', partner().provider, translate), {
    name: ConfigurationError.name,
    message: /message store/,
  });
});

sourceTest('records dispatch locally under <name>:<dedupeKey> or <name>:<segment>:<position>', async (tc) => {
  const { app, store, republished } = fixture(tc);
  const { provider, state, produce } = partner();
  const seen = [];
  const records = [];
  app.eventHandler(Order, (order, context) => seen.push(['default', order.id, context.headers, context.caller]));
  app.eventHandler(Order, (order, context) => seen.push(['reporting', order.id, context.headers.id]), {
    processingGroup: 'reporting',
  });
  app.externalSource('partner', provider, (record) => {
    records.push(record);
    const body = JSON.parse(decoder.decode(record.payload));
    return { event: Order({ id: body.id }), ...(body.key === undefined ? {} : { dedupeKey: body.key }) };
  });
  await app.start();
  await produce(
    { id: 'one', key: 'p-1' },
    { key: 'order-1', headers: { correlationId: 'upstream', authorization: 'Bearer x', userId: 'u', tracking: 't' } },
  );
  await produce({ id: 'two' });
  await produce({ id: 'three', key: '  ' });
  await produce({ id: 'again', key: 'p-1' });
  await waitFor(() => state.acks.length === 4, 'four acknowledgements');

  assert.deepEqual(
    seen.filter(([processor]) => processor === 'reporting').map(([, id, eventId]) => [id, eventId]),
    [
      ['one', 'partner:p-1'],
      ['two', 'partner:0:1'],
      ['three', 'partner:0:2'],
    ],
  );
  const defaults = seen.filter(([processor]) => processor === 'default');
  const [, , headers, caller] = defaults[0];
  assert.equal(caller, undefined);
  assert.deepEqual(headers, {
    tracking: 't',
    id: 'partner:p-1',
    type: 'orders.OrderPlaced',
    source: 'partner',
    'snodra-schema-version': '1',
    correlationId: 'upstream',
  });
  assert.equal(defaults[1][2].correlationId, 'partner:0:1');
  assert.deepEqual(state.acks, ['0@0', '0@1', '0@2', '0@3']);
  for (const id of ['partner:p-1', 'partner:0:1', 'partner:0:2']) {
    assert.equal(await store.processed.exists(`processor:default:${id}`), true);
    assert.equal(await store.processed.exists(`processor:reporting:${id}`), true);
  }
  assert.deepEqual(
    { ...records[0], payload: undefined, headers: { ...records[0].headers } },
    {
      source: PARTNER_TOPIC,
      key: 'order-1',
      headers: { correlationId: 'upstream', authorization: 'Bearer x', userId: 'u', tracking: 't' },
      payload: undefined,
      segment: '0',
      position: '0',
    },
  );
  // Never republished: nothing reached the event store or the outbox.
  assert.deepEqual(republished, []);
  assert.deepEqual(await store.outbox.claim('test', 1000, 10), []);
});

sourceTest('a source dispatches to the sagas after the ordinary handlers', async (tc) => {
  const { app, store } = fixture(tc);
  const { provider, state, produce } = partner();
  const order = [];
  app.eventHandler(Order, () => order.push('handler'));
  app.saga(
    saga('orders.Payment', { state: t.object({}) })
      .initial(() => ({}))
      .start(Order, { association: 'id' }, () => {
        order.push('saga');
      }),
  );
  app.externalSource('partner', provider, translate);
  await app.start();
  await produce({ id: 'one' });
  await waitFor(() => state.acks.length === 1, 'the acknowledgement');
  assert.deepEqual(order, ['handler', 'saga']);
  assert.equal(await store.sagas.markers.exists('saga:orders.Payment:partner:0:0'), true);
});

sourceTest('an ignored record is acknowledged without a marker', async (tc) => {
  const { app, store } = fixture(tc);
  const { provider, state, produce } = partner();
  app.eventHandler(Order, () => assert.fail('an ignored record ran a handler'));
  let calls = 0;
  app.externalSource('partner', provider, () => {
    calls += 1;
    return undefined;
  });
  await app.start();
  await produce({ id: 'one' });
  await waitFor(() => state.acks.length === 1, 'the acknowledgement');
  assert.equal(calls, 1);
  assert.equal(await store.processed.exists('processor:default:partner:0:0'), false);
});

for (const where of ['translator', 'handler']) {
  sourceTest(
    `a ${where} failure retries up to the consumer's attempts, then skips without a dead letter`,
    async (tc) => {
      const { app, store, clock, warnings } = fixture(tc);
      const { provider, state, produce } = partner();
      const records = [];
      let runs = 0;
      app.eventHandler(Order, () => {
        runs += 1;
        if (where === 'handler') throw new Error('the handler failed');
      });
      app.externalSource('partner', provider, (record) => {
        records.push(record);
        if (where === 'translator') throw new Error('the translator failed');
        return translate(record);
      });
      await app.start();
      await produce({ id: 'secret-card-4111' });
      await waitFor(() => records.length === 1, 'the first attempt');
      await flush();
      assert.deepEqual(state.acks, []);
      clock.advance(999);
      await flush();
      assert.equal(records.length, 1, 'the second attempt waits a full second');
      clock.advance(1);
      await waitFor(() => records.length === 2, 'the second attempt');
      await flush();
      clock.advance(1000);
      await waitFor(() => state.acks.length === 1, 'the record given up and acknowledged');
      assert.equal(records.length, 3, 'consumerMaxAttempts invocations in all');
      assert.notEqual(records[0], records[1], 'a fresh record for every attempt');
      assert.notEqual(records[0].payload, records[1].payload);
      assert.equal(runs, where === 'handler' ? 3 : 0);
      assert.deepEqual(await store.deadLetters.list(), []);
      assert.equal(await store.processed.exists('processor:default:partner:0:0'), false);
      for (const call of warnings.mock.calls) {
        assert.doesNotMatch(String(call.arguments[0]), /secret-card/);
        assert.doesNotMatch(JSON.stringify(call.arguments[1] ?? {}), /secret-card/);
      }
      assert.ok(warnings.mock.calls.some((call) => /giving up.*partner/i.test(String(call.arguments[0]))));
    },
  );
}

for (const [label, failure] of [
  ['InvalidRequestError', () => new InvalidRequestError('the record can never be read')],
  ['MessageStoreInvalidMessageError', () => new MessageStoreInvalidMessageError('never storable')],
]) {
  sourceTest(`an ${label} skips the record at once`, async (tc) => {
    const { app } = fixture(tc);
    const { provider, state, produce } = partner();
    let calls = 0;
    app.eventHandler(Order, () => {});
    app.externalSource('partner', provider, () => {
      calls += 1;
      throw failure();
    });
    await app.start();
    await produce({ id: 'one' });
    await waitFor(() => state.acks.length === 1, 'the acknowledgement');
    assert.equal(calls, 1);
  });
}

sourceTest('a translation that is not a built event, or breaks its shape, skips at once', async (tc) => {
  const { app } = fixture(tc);
  const { provider, state, produce } = partner();
  let calls = 0;
  app.eventHandler(Order, () => assert.fail('a broken translation ran a handler'));
  app.externalSource('partner', provider, (record) => {
    calls += 1;
    return position(record) === '0' ? { event: { id: 'plain object' } } : { event: Order({ id: 7 }) };
  });
  const position = (record) => record.position;
  await app.start();
  await produce({ id: 'one' });
  await produce({ id: 'two' });
  await waitFor(() => state.acks.length === 2, 'both acknowledged');
  assert.equal(calls, 2);
});

sourceTest('an event of another version is acknowledged without running anything or a marker', async (tc) => {
  const { app, store } = fixture(tc);
  const { provider, state, produce } = partner();
  app.eventHandler(Order, () => assert.fail('a version 1 handler received version 2'));
  app.externalSource('partner', provider, (record) => ({
    event: OrderV2(JSON.parse(decoder.decode(record.payload))),
  }));
  await app.start();
  await produce({ id: 'one' });
  await waitFor(() => state.acks.length === 1, 'the acknowledgement');
  assert.equal(await store.processed.exists('processor:default:partner:0:0'), false);
});

sourceTest('a failed subscription is closed and joined again after a doubling backoff', async (tc) => {
  const { app, clock } = fixture(tc);
  const { provider, state, produce } = partner();
  const seen = [];
  app.eventHandler(Order, (order) => seen.push(order.id));
  app.externalSource('partner', provider, translate);
  state.failSubscribe = 1;
  state.failNext = 2;
  await app.start();
  await waitFor(() => state.subscribes === 1, 'the first subscribe');
  await flush();
  clock.advance(999);
  await flush();
  assert.equal(state.subscribes, 1);
  clock.advance(1);
  await waitFor(() => state.closes === 1, 'the broken subscription closed');
  assert.equal(state.subscribes, 2);
  clock.advance(1999);
  await flush();
  assert.equal(state.subscribes, 2, 'the wait doubles while nothing is delivered');
  clock.advance(1);
  await waitFor(() => state.closes === 2, 'the second broken subscription closed');
  assert.equal(state.subscribes, 3);
  clock.advance(4000);
  await waitFor(() => state.subscribes === 4, 'the fourth subscribe');
  await produce({ id: 'one' });
  await waitFor(() => state.acks.length === 1, 'the record read by the rejoined subscription');
  assert.deepEqual(seen, ['one']);
});

sourceTest('a reader killed outside the translator stays stopped and is listed', async (tc) => {
  const { app, clock } = fixture(tc);
  const broken = partner();
  const healthy = partner({ subscription: 'orders-service.external.healthy' });
  const seen = [];
  app.eventHandler(Order, (order) => seen.push(order.id));
  app.externalSource('partner', broken.provider, translate);
  app.externalSource('healthy', healthy.provider, translate);
  assert.deepEqual(app.stoppedSources(), []);
  broken.state.takeErrorThrows = true;
  await app.start();
  await broken.produce({ id: 'one' });
  await waitFor(() => app.stoppedSources().length === 1, 'the stopped source');
  assert.deepEqual(app.stoppedSources(), ['partner']);
  assert.equal(broken.state.closes, 1, 'its subscription was left');
  clock.advance(120_000);
  await flush();
  assert.equal(broken.state.subscribes, 1, 'never joined again');
  await healthy.produce({ id: 'two' });
  await waitFor(() => healthy.state.acks.length === 1, 'the other source still reads');
  assert.deepEqual(seen, ['one', 'two']);
});

for (const value of [undefined, null]) {
  sourceTest(`a reader whose provider ends with ${value} stays stopped, is listed and warns`, async (tc) => {
    const { app, clock, warnings } = fixture(tc);
    const broken = partner();
    const healthy = partner({ subscription: 'orders-service.external.healthy' });
    app.eventHandler(Order, () => {});
    app.externalSource('partner', broken.provider, translate);
    app.externalSource('healthy', healthy.provider, translate);
    broken.state.nextResolves = { value };
    await app.start();
    await waitFor(() => app.stoppedSources().length === 1, 'the stopped source');
    assert.deepEqual(app.stoppedSources(), ['partner']);
    assert.ok(
      warnings.mock.calls.some(({ arguments: [message] }) => /external source partner stopped reading/.test(message)),
      'a warning names the source',
    );
    assert.equal(broken.state.closes, 1, 'its subscription was left');
    clock.advance(120_000);
    await flush();
    assert.equal(broken.state.subscribes, 1, 'never joined again');
    await healthy.produce({ id: 'two' });
    await waitFor(() => healthy.state.acks.length === 1, 'the other source still reads');
  });
}

sourceTest('a reader stopped by the app is not listed and does not warn', async (tc) => {
  const { app, warnings } = fixture(tc);
  const { provider, state } = partner();
  app.externalSource('partner', provider, translate);
  await app.start();
  await waitFor(() => state.subscribes === 1, 'the subscription');
  await app.shutdown();
  assert.deepEqual(app.stoppedSources(), []);
  assert.ok(
    !warnings.mock.calls.some(({ arguments: [message] }) => /external source partner/.test(String(message))),
    'a stop is silent',
  );
});

sourceTest(
  'stop aborts the record in hand without acknowledging it, then closes the subscription and the provider',
  async (tc) => {
    const { app } = fixture(tc);
    const { provider, state, produce } = partner();
    let aborted = false;
    let entered = false;
    app.eventHandler(Order, (_order, context) => {
      entered = true;
      return new Promise((resolve) => {
        context.signal.addEventListener('abort', () => {
          aborted = true;
          resolve();
        });
      });
    });
    app.externalSource('partner', provider, translate);
    await app.start();
    await produce({ id: 'one' });
    await waitFor(() => entered, 'the handler running');
    await app.shutdown();
    assert.equal(aborted, true);
    assert.deepEqual(state.acks, []);
    assert.equal(state.closes, 1);
    assert.equal(state.providerCloses, 1);
    const subscribes = state.subscribes;
    await produce({ id: 'two' });
    await flush();
    assert.equal(state.subscribes, subscribes, 'no read after stop');
  },
);

sourceTest('stop during a retry wait or a resubscribe backoff leaves no timer and no read', async (tc) => {
  const { app, clock } = fixture(tc);
  const waiting = partner();
  const failing = partner({ subscription: 'orders-service.external.failing' });
  let translations = 0;
  app.eventHandler(Order, () => {});
  app.externalSource('waiting', waiting.provider, () => {
    translations += 1;
    throw new Error('not yet');
  });
  app.externalSource('failing', failing.provider, translate);
  failing.state.failSubscribe = 10;
  await app.start();
  await waiting.produce({ id: 'one' });
  await waitFor(() => translations === 1 && failing.state.subscribes === 1, 'both readers waiting');
  await flush();
  assert.ok(clock.pendingTimers() >= 2);
  await app.shutdown();
  assert.equal(clock.pendingTimers(), 0);
  assert.deepEqual(waiting.state.acks, []);
  assert.equal(waiting.state.closes, 1);
  assert.equal(waiting.state.providerCloses, 1);
  assert.equal(failing.state.providerCloses, 1);
  clock.advance(60_000);
  await flush();
  assert.equal(translations, 1);
  assert.equal(failing.state.subscribes, 1);
});

sourceTest('a subscribe still pending at stop is closed once it arrives', async (tc) => {
  const { app } = fixture(tc);
  const events = new MemoryEventStore({ segments: 1 });
  const arrival = Promise.withResolvers();
  let closed = 0;
  const provider = {
    source: PARTNER_TOPIC,
    subscription: GROUP,
    subscribe: () => arrival.promise,
    close: async () => {},
  };
  app.eventHandler(Order, () => {});
  app.externalSource('partner', provider, translate);
  await app.start();
  await flush();
  const stopping = app.shutdown();
  await flush();
  const inner = await events.subscribe({ name: GROUP, source: PARTNER_TOPIC });
  arrival.resolve({
    ...inner,
    next: () => inner.next(),
    close: async () => {
      closed += 1;
      await inner.close();
    },
  });
  await stopping;
  assert.equal(closed, 1);
});

sourceTest('a provider that resolves no subscription is a failed subscribe, joined again later', async (tc) => {
  const { app, clock } = fixture(tc);
  const { provider, state, produce } = partner();
  let calls = 0;
  const subscribe = provider.subscribe;
  provider.subscribe = async () => {
    calls += 1;
    return calls === 1 ? undefined : subscribe();
  };
  app.eventHandler(Order, () => {});
  app.externalSource('partner', provider, translate);
  await app.start();
  await waitFor(() => calls === 1, 'the first subscribe');
  await flush();
  clock.advance(1000);
  await waitFor(() => calls === 2, 'the subscribe after the backoff');
  await produce({ id: 'one' });
  await waitFor(() => state.acks.length === 1, 'the record read');
  assert.deepEqual(app.stoppedSources(), []);
});

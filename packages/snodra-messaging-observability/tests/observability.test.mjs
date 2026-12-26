import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { context, metrics, propagation, SpanKind, SpanStatusCode, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import {
  AggregationTemporality,
  InMemoryMetricExporter,
  MeterProvider,
  PeriodicExportingMetricReader,
} from '@opentelemetry/sdk-metrics';
import { InMemorySpanExporter, SimpleSpanProcessor } from '@opentelemetry/sdk-trace-base';
import { NodeTracerProvider } from '@opentelemetry/sdk-trace-node';
import { App, MemoryEventStore, MemoryStore, MessageStoreConflictError, message, saga, t } from 'snodra-messaging';
import { fakeClock } from '../../snodra-messaging/tests/fake-clock.mjs';
import { Observability, observability, SCOPE_NAME } from '../dist/index.js';

// The application installs the SDK; its context manager is what makes a span current across the
// handler's awaits (the API's own is a no-op).
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

const TRACE_ID = '4bf92f3577b34da6a3ce929d0e0e4736';
const PARENT_ID = '00f067aa0ba902b7';
const INCOMING = `00-${TRACE_ID}-${PARENT_ID}-01`;

function metricsOf(temporality = AggregationTemporality.DELTA) {
  const exporter = new InMemoryMetricExporter(temporality);
  const reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 3_600_000 });
  const provider = new MeterProvider({ readers: [reader] });
  return { exporter, reader, provider };
}

/** One collection, as the metric names map. */
async function collect({ exporter, reader }) {
  exporter.reset();
  await reader.forceFlush();
  const byName = new Map();
  for (const resource of exporter.getMetrics()) {
    for (const scope of resource.scopeMetrics) {
      assert.equal(scope.scope.name, SCOPE_NAME);
      for (const metric of scope.metrics) {
        byName.set(metric.descriptor.name, metric);
      }
    }
  }
  return byName;
}

function spansOf() {
  const exporter = new InMemorySpanExporter();
  const provider = new NodeTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] });
  return { exporter, provider };
}

function pointsOf(metric) {
  return new Map(metric.dataPoints.map((point) => [JSON.stringify(point.attributes), point]));
}

test('the six hub client instruments have the documented names, units, labels and scope', async () => {
  const sink = metricsOf();
  const obs = new Observability({ meterProvider: sink.provider });

  obs.requestDone('command', 'orders.PlaceOrder', 'ok', 0.03);
  obs.requestDone('query', 'orders.GetOrder', 'timeout', 2);
  obs.tokenFetched('ok');
  obs.tokenFetched('ok');
  obs.tokenFetched('oauth_error');
  obs.certificateRotated();
  obs.credentialsRefreshSent();
  obs.credentialsRefreshSent();
  obs.observeGauges(() => ({ handlersInFlight: 3, connectedHubs: 2 }));

  const metricsByName = await collect(sink);

  const duration = metricsByName.get('snodra.hub.client.request.duration');
  assert.equal(duration.descriptor.unit, 's');
  assert.equal(
    duration.descriptor.description,
    'Commands and queries sent through the hub, from the call to its result (retries included), per kind, type and outcome',
  );
  const durations = pointsOf(duration);
  const ok = durations.get(JSON.stringify({ kind: 'command', type: 'orders.PlaceOrder', outcome: 'ok' }));
  const timeout = durations.get(JSON.stringify({ kind: 'query', type: 'orders.GetOrder', outcome: 'timeout' }));
  assert.equal(ok.value.count, 1);
  assert.ok(Math.abs(ok.value.sum - 0.03) < 1e-9);
  assert.equal(timeout.value.count, 1);
  assert.ok(Math.abs(timeout.value.sum - 2) < 1e-9);
  assert.deepEqual(
    [...ok.value.buckets.boundaries],
    [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60],
  );

  const handlers = metricsByName.get('snodra.hub.client.handlers.in.flight');
  assert.equal(handlers.descriptor.description, 'Incoming hub requests being handled or waiting for a handler permit');
  assert.equal(handlers.descriptor.unit, '');
  assert.equal(handlers.dataPoints.length, 1);
  assert.equal(handlers.dataPoints[0].value, 3);

  const hubs = metricsByName.get('snodra.hub.client.connected.hubs');
  assert.equal(hubs.descriptor.description, 'Hubs with an acknowledged stream');
  assert.equal(hubs.dataPoints[0].value, 2);

  const tokens = metricsByName.get('snodra.hub.client.token.fetches');
  assert.equal(tokens.descriptor.description, 'Access token fetches by result');
  assert.deepEqual(Object.fromEntries(tokens.dataPoints.map((point) => [point.attributes.result, point.value])), {
    ok: 2,
    http_error: 0,
    oauth_error: 1,
    io_error: 0,
    bad_response: 0,
  });

  const rotations = metricsByName.get('snodra.hub.client.certificate.rotations');
  assert.equal(rotations.descriptor.description, 'Client certificate pairs adopted from the files');
  assert.equal(rotations.dataPoints[0].value, 1);

  const refreshes = metricsByName.get('snodra.hub.client.credentials.refreshes.sent');
  assert.equal(refreshes.descriptor.description, 'ClientMessage.credentials written to the hubs');
  assert.equal(refreshes.dataPoints[0].value, 2);

  assert.deepEqual(
    [...metricsByName.keys()].sort(),
    [
      'snodra.hub.client.certificate.rotations',
      'snodra.hub.client.connected.hubs',
      'snodra.hub.client.credentials.refreshes.sent',
      'snodra.hub.client.handlers.in.flight',
      'snodra.hub.client.request.duration',
      'snodra.hub.client.token.fetches',
    ],
    'the six hub client instruments, and nothing else before the outbox or a consumer reports',
  );
});

test('notices are counted per kind and type from the first one', async () => {
  const sink = metricsOf(AggregationTemporality.CUMULATIVE);
  const obs = new Observability({ meterProvider: sink.provider });
  assert.equal((await collect(sink)).has('snodra.hub.client.notices'), false, 'no series before the first notice');

  obs.noticeReceived('deprecated', 'orders.PlaceOrder');
  obs.noticeReceived('deprecated', 'orders.PlaceOrder');
  obs.noticeReceived('unknown', 'orders.OrderPlaced');

  const notices = (await collect(sink)).get('snodra.hub.client.notices');
  assert.equal(
    notices.descriptor.description,
    'Notices received from the hubs about a contract this instance uses, per kind (deprecated, incompatible, unknown) and type',
  );
  const points = pointsOf(notices);
  assert.equal(points.size, 2);
  assert.equal(points.get(JSON.stringify({ kind: 'deprecated', type: 'orders.PlaceOrder' })).value, 2);
  assert.equal(points.get(JSON.stringify({ kind: 'unknown', type: 'orders.OrderPlaced' })).value, 1);
});

test('the outbox and event instruments have the documented names, units and labels', async () => {
  const sink = metricsOf();
  const obs = new Observability({ meterProvider: sink.provider });
  assert.equal(obs.countsOutbox, true, 'the package asks the relay for the outbox gauges');

  obs.outboxPublished('ok');
  obs.outboxPublished('ok');
  obs.outboxPublished('failed');
  obs.eventConsumed('default', 'orders.OrderPlaced', 'handled');
  obs.eventConsumed('billing', 'other', 'skipped');
  obs.eventHandled('default', 'orders.OrderPlaced', 0.03);
  obs.observeGauges(() => ({
    handlersInFlight: 0,
    connectedHubs: 1,
    outboxCounted: true,
    outboxPending: 4,
    outboxOldestAgeSeconds: 2.5,
  }));

  const metricsByName = await collect(sink);

  const published = metricsByName.get('snodra.outbox.published');
  assert.equal(published.descriptor.description, 'Outbox send attempts by outcome');
  assert.equal(published.descriptor.unit, '');
  assert.deepEqual(Object.fromEntries(published.dataPoints.map((point) => [point.attributes.outcome, point.value])), {
    ok: 2,
    failed: 1,
  });

  const consumed = metricsByName.get('snodra.events.consumed');
  assert.equal(consumed.descriptor.description, 'Records consumed per event processor, by final outcome');
  assert.equal(consumed.descriptor.unit, '');
  const consumedPoints = pointsOf(consumed);
  assert.equal(consumed.dataPoints.length, 2);
  const handled = consumedPoints.get(
    JSON.stringify({ processor: 'default', type: 'orders.OrderPlaced', outcome: 'handled' }),
  );
  assert.equal(handled.value, 1);
  const skipped = consumedPoints.get(JSON.stringify({ processor: 'billing', type: 'other', outcome: 'skipped' }));
  assert.equal(skipped.value, 1);

  const duration = metricsByName.get('snodra.event.handler.duration');
  assert.equal(duration.descriptor.unit, 's');
  assert.equal(duration.descriptor.description, 'Stage-1 handling time of a consumed record');
  const [[key, point]] = [...pointsOf(duration)];
  assert.equal(key, JSON.stringify({ processor: 'default', type: 'orders.OrderPlaced' }));
  assert.equal(point.value.count, 1);
  assert.ok(Math.abs(point.value.sum - 0.03) < 1e-9);
  assert.deepEqual(
    [...point.value.buckets.boundaries],
    [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60],
  );

  const pending = metricsByName.get('snodra.outbox.pending');
  assert.equal(pending.descriptor.description, 'Outbox documents not yet published (and not given up on)');
  assert.equal(pending.descriptor.unit, '');
  assert.equal(pending.dataPoints.length, 1);
  assert.equal(pending.dataPoints[0].value, 4);

  const age = metricsByName.get('snodra.outbox.oldest.age');
  assert.equal(age.descriptor.description, 'Age of the oldest unpublished outbox document, 0 when none');
  assert.equal(age.descriptor.unit, 's');
  assert.equal(age.dataPoints.length, 1);
  assert.equal(age.dataPoints[0].value, 2.5);
});

test('the outbox series exist from the relay’s first count, at 0 for an empty outbox', async () => {
  const sink = metricsOf();
  const obs = new Observability({ meterProvider: sink.provider });
  let counted = false;
  let pending = 0;
  let oldest = 0;
  obs.observeGauges(() => ({
    handlersInFlight: 0,
    connectedHubs: 0,
    outboxCounted: counted,
    outboxPending: pending,
    outboxOldestAgeSeconds: oldest,
  }));

  let metricsByName = await collect(sink);
  assert.equal(metricsByName.has('snodra.outbox.published'), false, 'nothing before the relay counted');
  assert.equal(metricsByName.has('snodra.outbox.pending'), false);
  assert.equal(metricsByName.has('snodra.outbox.oldest.age'), false);

  counted = true;
  metricsByName = await collect(sink);
  assert.deepEqual(
    Object.fromEntries(
      metricsByName.get('snodra.outbox.published').dataPoints.map((point) => [point.attributes.outcome, point.value]),
    ),
    { ok: 0, failed: 0 },
    'both send outcomes exist at 0 from the first count',
  );
  assert.equal(metricsByName.get('snodra.outbox.pending').dataPoints[0].value, 0);
  assert.equal(metricsByName.get('snodra.outbox.oldest.age').dataPoints[0].value, 0);

  pending = 5;
  oldest = 7.5;
  metricsByName = await collect(sink);
  assert.equal(metricsByName.get('snodra.outbox.pending').dataPoints[0].value, 5);
  assert.equal(metricsByName.get('snodra.outbox.oldest.age').dataPoints[0].value, 7.5);
});

test('the gauges are read at every collection, from memory', async () => {
  const sink = metricsOf();
  const obs = new Observability({ meterProvider: sink.provider });
  let gauges = { handlersInFlight: 0, connectedHubs: 1 };
  obs.observeGauges(() => gauges);

  let metricsByName = await collect(sink);
  assert.equal(metricsByName.get('snodra.hub.client.handlers.in.flight').dataPoints[0].value, 0);
  assert.equal(metricsByName.get('snodra.hub.client.connected.hubs').dataPoints[0].value, 1);

  gauges = { handlersInFlight: 4, connectedHubs: 0 };
  metricsByName = await collect(sink);
  assert.equal(metricsByName.get('snodra.hub.client.handlers.in.flight').dataPoints[0].value, 4);
  assert.equal(metricsByName.get('snodra.hub.client.connected.hubs').dataPoints[0].value, 0);

  // A read that throws must not fail the collection.
  obs.observeGauges(() => {
    throw new Error('the app is gone');
  });
  metricsByName = await collect(sink);
  assert.equal(metricsByName.get('snodra.hub.client.handlers.in.flight').dataPoints[0].value, 0);
});

test('the handler span is a child of the incoming traceparent and carries its tracestate', async () => {
  const sink = metricsOf();
  const { exporter, provider } = spansOf();
  const obs = new Observability({ meterProvider: sink.provider, tracerProvider: provider });

  const headers = {};
  await obs.handle({ type: 'orders.PlaceOrder', kind: 'command', traceparent: INCOMING, tracestate: 'v=1' }, () => {
    obs.inject(headers);
  });

  const spans = exporter.getFinishedSpans();
  assert.equal(spans.length, 1);
  const [span] = spans;
  assert.equal(span.name, 'orders.PlaceOrder');
  assert.equal(span.kind, SpanKind.SERVER);
  assert.equal(span.instrumentationScope.name, SCOPE_NAME);
  assert.equal(span.spanContext().traceId, TRACE_ID);
  assert.equal(span.parentSpanContext.spanId, PARENT_ID);
  assert.equal(span.parentSpanContext.isRemote, true);
  assert.equal(span.attributes.kind, undefined, 'the reference libraries set no span attributes');
  assert.equal(headers.traceparent, `00-${TRACE_ID}-${span.spanContext().spanId}-01`);
  assert.equal(headers.tracestate, 'v=1');
});

test('a failed handling marks its span with the error', async () => {
  const sink = metricsOf();
  const { exporter, provider } = spansOf();
  const obs = new Observability({ meterProvider: sink.provider, tracerProvider: provider });

  await assert.rejects(
    obs.handle({ type: 'orders.GetOrder', kind: 'query', traceparent: undefined, tracestate: undefined }, () => {
      throw new Error('handler timed out');
    }),
    /handler timed out/,
  );

  const [span] = exporter.getFinishedSpans();
  assert.equal(span.name, 'orders.GetOrder');
  assert.equal(span.status.code, SpanStatusCode.ERROR);
  assert.match(span.status.message, /handler timed out/);
  assert.equal(span.events[0].name, 'exception');
});

test('an asynchronous handling keeps the span active until the body settles', async () => {
  const sink = metricsOf();
  const { exporter, provider } = spansOf();
  const obs = new Observability({ meterProvider: sink.provider, tracerProvider: provider });

  const headers = {};
  await obs.handle(
    { type: 'orders.PlaceOrder', kind: 'command', traceparent: INCOMING, tracestate: undefined },
    async () => {
      await new Promise((resolve) => setTimeout(resolve, 5));
      obs.inject(headers);
    },
  );

  const [span] = exporter.getFinishedSpans();
  assert.equal(headers.traceparent, `00-${TRACE_ID}-${span.spanContext().spanId}-01`);
  assert.equal(headers.tracestate, undefined);
});

test('inject writes nothing outside any handling', async () => {
  const sink = metricsOf();
  const { provider } = spansOf();
  const obs = new Observability({ meterProvider: sink.provider, tracerProvider: provider });
  const headers = {};
  obs.inject(headers);
  assert.deepEqual(headers, {});
});

test('a supplied propagator reads and writes the trace context', async () => {
  const sink = metricsOf();
  const { provider } = spansOf();
  const calls = [];
  const propagator = {
    fields: () => ['traceparent', 'tracestate'],
    inject(_context, carrier) {
      calls.push('inject');
      carrier.traceparent = 'injected-by-the-propagator';
    },
    extract(_context, carrier) {
      calls.push(`extract:${carrier.traceparent}`);
      return context.active();
    },
  };
  const obs = new Observability({ meterProvider: sink.provider, tracerProvider: provider, propagator });
  const headers = {};
  await obs.handle({ type: 'orders.PlaceOrder', kind: 'command', traceparent: INCOMING, tracestate: 'v=1' }, () => {
    obs.inject(headers);
  });
  assert.deepEqual(calls, ['extract:00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01', 'inject']);
  assert.equal(headers.traceparent, 'injected-by-the-propagator');
});

test('the factory builds the telemetry on the global providers', async () => {
  const sink = metricsOf();
  const { provider } = spansOf();
  metrics.setGlobalMeterProvider(sink.provider);
  trace.setGlobalTracerProvider(provider);
  const telemetry = observability();
  assert.ok(telemetry instanceof Observability);
  telemetry.requestDone('command', 'orders.PlaceOrder', 'ok', 0.01);
  const metricsByName = await collect(sink);
  const duration = metricsByName.get('snodra.hub.client.request.duration');
  assert.equal(duration.dataPoints[0].value.count, 1);
  assert.deepEqual(propagation.fields(), [], 'this package installs no global propagator');
});

test('a supplied propagator parents the span from what it extracts', async () => {
  const sink = metricsOf();
  const { exporter, provider } = spansOf();
  const parent = '00-11111111111111111111111111111111-2222222222222222-01';
  const propagator = {
    fields: () => ['traceparent'],
    inject() {},
    extract(current, carrier) {
      const match = /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/.exec(carrier.traceparent);
      if (match === null) {
        return current;
      }
      return trace.setSpanContext(current, {
        traceId: match[1],
        spanId: match[2],
        traceFlags: Number.parseInt(match[3], 16),
        isRemote: true,
      });
    },
  };
  const obs = new Observability({ meterProvider: sink.provider, tracerProvider: provider, propagator });
  await obs.handle(
    { type: 'orders.PlaceOrder', kind: 'command', traceparent: parent, tracestate: undefined },
    () => {},
  );
  const [span] = exporter.getFinishedSpans();
  assert.equal(span.spanContext().traceId, '11111111111111111111111111111111');
  assert.equal(span.parentSpanContext.spanId, '2222222222222222');
  assert.equal(span.parentSpanContext.isRemote, true);
});

test('a globally installed propagator is honoured', async () => {
  const sink = metricsOf();
  const { exporter, provider } = spansOf();
  const calls = [];
  const global = {
    fields: () => ['traceparent', 'x-global'],
    inject(_current, carrier) {
      calls.push('inject');
      carrier['x-global'] = 'yes';
    },
    extract(current, carrier) {
      calls.push(`extract:${carrier.traceparent}`);
      const match = /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/.exec(carrier.traceparent);
      if (match === null) {
        return current;
      }
      return trace.setSpanContext(current, {
        traceId: match[1],
        spanId: match[2],
        traceFlags: Number.parseInt(match[3], 16),
        isRemote: true,
      });
    },
  };
  assert.equal(propagation.setGlobalPropagator(global), true);
  try {
    const obs = new Observability({ meterProvider: sink.provider, tracerProvider: provider });
    const headers = {};
    await obs.handle(
      { type: 'orders.PlaceOrder', kind: 'command', traceparent: INCOMING, tracestate: undefined },
      () => {
        obs.inject(headers);
      },
    );
    assert.deepEqual(calls, [`extract:${INCOMING}`, 'inject']);
    assert.equal(headers['x-global'], 'yes');
    const [span] = exporter.getFinishedSpans();
    assert.equal(span.spanContext().traceId, TRACE_ID);
    assert.equal(span.parentSpanContext.spanId, PARENT_ID);
  } finally {
    propagation.disable();
  }
});

test('a traceparent of another version or with a zero id is not a parent', async () => {
  for (const traceparent of [
    '01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
    'ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
    '00-00000000000000000000000000000000-00f067aa0ba902b7-01',
    '00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01',
    'not-a-traceparent',
  ]) {
    const sink = metricsOf();
    const { exporter, provider } = spansOf();
    const obs = new Observability({ meterProvider: sink.provider, tracerProvider: provider });
    await obs.handle({ type: 'orders.PlaceOrder', kind: 'command', traceparent, tracestate: 'v=1' }, () => {});
    const [span] = exporter.getFinishedSpans();
    assert.equal(span.parentSpanContext, undefined, traceparent);
    assert.notEqual(span.spanContext().traceId, TRACE_ID, traceparent);
    assert.equal(span.spanContext().traceState, undefined, traceparent);
  }
});

test('the three processor instruments carry the state, the lag and the sampled letters', async () => {
  const sink = metricsOf();
  const obs = new Observability({ meterProvider: sink.provider });
  const none = {
    handlersInFlight: 0,
    connectedHubs: 0,
    outboxCounted: false,
    outboxPending: 0,
    outboxOldestAgeSeconds: 0,
  };
  let processors = [
    {
      processor: 'default',
      state: 'running',
      lag: new Map([
        ['0', 3],
        ['1', -1],
      ]),
      deadLetters: 2,
    },
    { processor: 'billing', state: 'paused', lag: new Map(), deadLetters: 0 },
  ];
  obs.observeGauges(() => ({ ...none, processors }));

  let metricsByName = await collect(sink);

  const state = metricsByName.get('snodra.processor.state');
  assert.equal(state.descriptor.description, "1 for the processor's current state");
  assert.equal(state.descriptor.unit, '');
  assert.equal(state.dataPoints.length, 10, 'five states for each of the two processors');
  const states = new Map(
    state.dataPoints.map((point) => [`${point.attributes.processor}/${point.attributes.state}`, point.value]),
  );
  assert.equal(states.get('default/running'), 1);
  for (const name of ['starting', 'paused', 'failing', 'stopped']) {
    assert.equal(states.get(`default/${name}`), 0, name);
  }
  assert.equal(states.get('billing/paused'), 1);
  assert.equal(states.get('billing/running'), 0);

  const lag = metricsByName.get('snodra.processor.lag');
  assert.equal(lag.descriptor.description, 'Records behind the head per assigned segment');
  const lags = (byName) =>
    Object.fromEntries(
      byName
        .get('snodra.processor.lag')
        .dataPoints.map((point) => [`${point.attributes.processor}/${point.attributes.segment}`, point.value]),
    );
  assert.deepEqual(lags(metricsByName), { 'default/0': 3 }, 'a segment whose lag is unknown has no series');

  const letters = metricsByName.get('snodra.dead.letters');
  assert.equal(letters.descriptor.description, 'Dead letters of the processor (mode collection)');
  assert.deepEqual(Object.fromEntries(letters.dataPoints.map((point) => [point.attributes.processor, point.value])), {
    default: 2,
    billing: 0,
  });

  // The instance stopped holding segment 0 and knows segment 1's lag now: 0 for the departed one
  // in this collection, then no series for it.
  processors = [{ processor: 'default', state: 'running', lag: new Map([['1', 4]]), deadLetters: 2 }];
  metricsByName = await collect(sink);
  assert.deepEqual(lags(metricsByName), { 'default/0': 0, 'default/1': 4 }, 'a departed segment reads 0 once');
  assert.equal(
    metricsByName.get('snodra.processor.state').dataPoints.length,
    5,
    'the billing processor left the gauges',
  );

  metricsByName = await collect(sink);
  assert.deepEqual(lags(metricsByName), { 'default/1': 4 }, 'the departed series ended');
});

test('the dead-letter gauge reads 0 outside mode collection and for an app with no processor', async () => {
  const sink = metricsOf();
  const obs = new Observability({ meterProvider: sink.provider });
  const none = {
    handlersInFlight: 0,
    connectedHubs: 0,
    outboxCounted: false,
    outboxPending: 0,
    outboxOldestAgeSeconds: 0,
  };
  obs.observeGauges(() => ({ ...none, processors: [] }));

  let metricsByName = await collect(sink);
  assert.equal(metricsByName.has('snodra.processor.state'), false, 'no series before a processor runs');
  assert.equal(metricsByName.has('snodra.processor.lag'), false);
  assert.equal(metricsByName.has('snodra.dead.letters'), false);

  obs.observeGauges(() => ({
    ...none,
    processors: [{ processor: 'default', state: 'stopped', lag: new Map(), deadLetters: 0 }],
  }));
  metricsByName = await collect(sink);
  assert.deepEqual(
    metricsByName.get('snodra.dead.letters').dataPoints.map((point) => point.value),
    [0],
    '0 outside mode collection',
  );
  assert.equal(metricsByName.get('snodra.processor.state').dataPoints[0].attributes.state, 'starting');
});

// Level 4: the saga, deadline and external-call instruments, through a real App on the in-memory
// stores, so the app's telemetry guard is on the path.

const level4Test = (name, body) => test(name, { timeout: 10_000 }, body);

const Placed = message('orders.OrderPlaced', { shape: t.object({ id: t.string() }) });
const Paid = message('orders.OrderPaid', { shape: t.object({ id: t.string() }) });
const Refund = message('billing.Refund', { shape: t.object({}) });
const Charge = message('billing.Charge', { shape: t.object({ id: t.string() }) });
const Receipt = message('billing.Receipt', { shape: t.object({ number: t.integer() }) });
const PAYMENT = 'orders.Payment';

function paymentSaga() {
  return saga(PAYMENT, { state: t.object({ id: t.string() }) })
    .initial(() => ({ id: '' }))
    .start(Placed, { association: 'id' }, (state, event, ctx) => {
      state.id = event.id;
      if (event.id === 'one') ctx.send(Refund({}));
      if (event.id === 'late') ctx.deadlines.schedule('expire', { afterMs: 1000 });
    })
    .on(Paid, { association: 'id', end: true }, () => {})
    .deadline('expire', { end: true }, () => {});
}

function sagaApp(context, telemetry, { store = new MemoryStore(), settings = {}, defs = [paymentSaga()] } = {}) {
  const clock = fakeClock(0);
  const eventStore = new MemoryEventStore();
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'orders-1',
      hubEnabled: false,
      outboxEnabled: false,
      consumerEnabled: true,
      sagasMaxAttempts: 1,
      ...settings,
    },
    { clock, store, eventStore, telemetry, random: () => 0.5 },
  );
  for (const def of defs) app.saga(def);
  context.after(async () => {
    const stopping = app.shutdown();
    await setImmediate();
    clock.advance(5000);
    await stopping;
    assert.equal(clock.pendingTimers(), 0, 'the app left no timer behind');
  });
  return { app, clock, store, eventStore };
}

let eventSeq = 0;
function publish(eventStore, definition, value) {
  eventSeq += 1;
  const id = `event-${eventSeq}`;
  return eventStore.publish({
    source: 'snodra.events',
    id,
    type: definition.type,
    headers: { type: definition.type, id, correlationId: id },
    payload: new TextEncoder().encode(JSON.stringify(value)),
  });
}

async function until(read, label) {
  for (let tries = 0; tries < 200; tries += 1) {
    if (await read()) return;
    await setImmediate();
  }
  assert.fail(label);
}

const valuesOf = (metric, ...keys) =>
  metric === undefined
    ? {}
    : Object.fromEntries(
        metric.dataPoints.map((point) => [keys.map((key) => point.attributes[key]).join('/'), point.value]),
      );

level4Test('the saga, deadline and external-call counters record through a real App', async (context) => {
  const sink = metricsOf(AggregationTemporality.CUMULATIVE);
  const obs = new Observability({ meterProvider: sink.provider });
  const { app, clock, store, eventStore } = sagaApp(context, obs);
  const insert = store.sagas.sagas.insert.bind(store.sagas.sagas);
  context.mock.method(store.sagas.sagas, 'insert', (document, tx) => {
    if (JSON.parse(document.state).id === 'contested') {
      throw new MessageStoreConflictError('another instance started it');
    }
    return insert(document, tx);
  });
  let runs = 0;
  function charge() {
    return { number: ++runs };
  }
  app.idempotentCommandHandler(Charge, Receipt, charge);
  await app.start();

  await publish(eventStore, Placed, { id: 'one' });
  await publish(eventStore, Paid, { id: 'nobody' });
  await publish(eventStore, Placed, { id: 'late' });
  await publish(eventStore, Placed, { id: 'contested' });
  await until(async () => (await store.sagas.sagas.countLiveByType())[PAYMENT] === 2, 'the starts committed');
  await publish(eventStore, Paid, { id: 'one' });
  let byName;
  await until(async () => {
    clock.advance(500);
    byName = await collect(sink);
    return (
      valuesOf(byName.get('snodra.saga.command.failures'), 'type', 'reason')['billing.Refund/NO_HANDLER'] === 1 &&
      valuesOf(byName.get('snodra.deadlines.fired'), 'name').expire === 1 &&
      valuesOf(byName.get('snodra.sagas.ended'), 'type')[PAYMENT] === 2 &&
      valuesOf(byName.get('snodra.saga.events'), 'type', 'outcome')[`${PAYMENT}/parked`] === 1
    );
  }, 'every saga instrument recorded');

  assert.deepEqual(await app.commands.send(Charge({ id: 'x' }), Receipt, { headers: { 'idempotency-key': 'k' } }), {
    number: 1,
  });
  assert.deepEqual(await app.commands.send(Charge({ id: 'x' }), Receipt, { headers: { 'idempotency-key': 'k' } }), {
    number: 1,
  });
  byName = await collect(sink);

  assert.deepEqual(valuesOf(byName.get('snodra.sagas.started'), 'type'), { [PAYMENT]: 2 });
  assert.deepEqual(valuesOf(byName.get('snodra.sagas.ended'), 'type'), { [PAYMENT]: 2 });
  assert.deepEqual(valuesOf(byName.get('snodra.saga.events'), 'type', 'outcome'), {
    [`${PAYMENT}/handled`]: 3,
    [`${PAYMENT}/no_match`]: 1,
    [`${PAYMENT}/conflict`]: 1,
    [`${PAYMENT}/parked`]: 1,
  });
  assert.deepEqual(valuesOf(byName.get('snodra.saga.command.failures'), 'type', 'reason'), {
    'billing.Refund/NO_HANDLER': 1,
  });
  assert.deepEqual(valuesOf(byName.get('snodra.deadlines.fired'), 'name'), { expire: 1 });
  assert.deepEqual(valuesOf(byName.get('snodra.external.calls'), 'handler', 'outcome'), {
    'charge/succeeded': 1,
    'charge/replayed': 1,
  });
  for (const name of [
    'snodra.sagas.started',
    'snodra.sagas.ended',
    'snodra.saga.events',
    'snodra.saga.command.failures',
    'snodra.deadlines.fired',
    'snodra.external.calls',
  ]) {
    const metric = byName.get(name);
    assert.equal(metric.descriptor.type, 'COUNTER', name);
    assert.equal(metric.descriptor.unit, '', name);
    assert.equal(metric.isMonotonic, true, name);
  }
});

level4Test('the saga gauges exist at zero from the start, before the first sample', async (context) => {
  const sink = metricsOf(AggregationTemporality.CUMULATIVE);
  const obs = new Observability({ meterProvider: sink.provider });
  assert.equal(obs.countsSagas, true, 'the package asks the app for the saga gauges');
  const store = new MemoryStore();
  const ready = Promise.withResolvers();
  const count = store.sagas.sagas.countLiveByType.bind(store.sagas.sagas);
  let samples = 0;
  context.mock.method(store.sagas.sagas, 'countLiveByType', async () => {
    samples += 1;
    if (samples === 1) {
      await ready.promise;
      throw new Error('the store is not reachable yet');
    }
    return count();
  });
  const overdue = Promise.withResolvers();
  // Registered before sagaApp's hook (after hooks run in order): release the held store calls
  // whatever assertion failed, or the app's stop would wait on them forever.
  context.after(() => {
    ready.resolve();
    overdue.resolve();
  });
  const countOverdue = store.sagas.deadlines.countOverdueByName.bind(store.sagas.deadlines);
  let overdueCounts = 0;
  context.mock.method(store.sagas.deadlines, 'countOverdueByName', async (now) => {
    overdueCounts += 1;
    if (overdueCounts === 1) await overdue.promise;
    return countOverdue(now);
  });
  const shipping = saga('orders.Shipping', { state: t.object({}) })
    .initial(() => ({}))
    .start(Paid, { association: 'id' }, () => {});
  const { app, clock } = sagaApp(context, obs, { store, defs: [paymentSaga(), shipping] });
  await store.sagas.deadlines.insert({
    id: 'due',
    sagaId: 'elsewhere',
    sagaType: PAYMENT,
    name: 'expire',
    status: 'SCHEDULED',
    dueAtMs: 0,
    claimedBy: 'peer',
    claimedUntilMs: 1_000_000,
  });
  await app.start();
  await setImmediate();

  const sagaSeries = (byName) =>
    ['snodra.sagas.active', 'snodra.saga.dispatch.pending', 'snodra.deadlines.due'].filter((name) => byName.has(name));
  let byName = await collect(sink);
  assert.deepEqual(
    sagaSeries(byName),
    ['snodra.sagas.active', 'snodra.saga.dispatch.pending'],
    'the registered saga types and pending dispatch exist at zero before the first sample',
  );
  assert.deepEqual(valuesOf(byName.get('snodra.sagas.active'), 'type'), { [PAYMENT]: 0, 'orders.Shipping': 0 });
  assert.equal(byName.get('snodra.saga.dispatch.pending').dataPoints[0].value, 0);

  ready.resolve();
  overdue.resolve();
  await until(() => overdueCounts === 1 && samples === 1, 'the first counts ran');
  await setImmediate();
  byName = await collect(sink);
  assert.deepEqual(sagaSeries(byName), ['snodra.sagas.active', 'snodra.saga.dispatch.pending', 'snodra.deadlines.due']);
  assert.deepEqual(valuesOf(byName.get('snodra.sagas.active'), 'type'), { [PAYMENT]: 0, 'orders.Shipping': 0 });
  assert.equal(byName.get('snodra.saga.dispatch.pending').dataPoints[0].value, 0, 'a failed sample keeps the zeros');
  assert.deepEqual(valuesOf(byName.get('snodra.deadlines.due'), 'name'), { expire: 1 });

  clock.advance(15_000);
  await until(() => samples === 2, 'the second sample ran');
  await setImmediate();
  byName = await collect(sink);
  const active = byName.get('snodra.sagas.active');
  assert.equal(active.descriptor.description, 'Live (not ended) saga instances');
  assert.deepEqual(valuesOf(active, 'type'), { [PAYMENT]: 0, 'orders.Shipping': 0 });
  const pending = byName.get('snodra.saga.dispatch.pending');
  assert.equal(
    pending.descriptor.description,
    'Commands and events saga handlers recorded that the relay has not dispatched yet (and not given up on)',
  );
  assert.deepEqual(
    pending.dataPoints.map((point) => [point.attributes, point.value]),
    [[{}, 0]],
  );
  assert.equal(byName.get('snodra.deadlines.due').descriptor.description, 'Scheduled deadlines past their due time');
  for (const name of ['snodra.sagas.active', 'snodra.saga.dispatch.pending', 'snodra.deadlines.due']) {
    assert.equal(byName.get(name).descriptor.type, 'OBSERVABLE_GAUGE', name);
    assert.equal(byName.get(name).descriptor.unit, '', name);
  }
});

level4Test('without countsSagas no saga gauge series exists', async (context) => {
  const sink = metricsOf(AggregationTemporality.CUMULATIVE);
  class Uncounted extends Observability {
    countsSagas = false;
  }
  const obs = new Uncounted({ meterProvider: sink.provider });
  const store = new MemoryStore();
  const live = context.mock.method(store.sagas.sagas, 'countLiveByType');
  const { app, clock } = sagaApp(context, obs, { store });
  await app.start();
  await setImmediate();
  clock.advance(15_000);
  await setImmediate();
  const byName = await collect(sink);
  assert.equal(live.mock.callCount(), 0, 'the app did not count');
  for (const name of ['snodra.sagas.active', 'snodra.saga.dispatch.pending', 'snodra.deadlines.due']) {
    assert.equal(byName.has(name), false, name);
  }
  assert.ok(byName.has('snodra.hub.client.handlers.in.flight'), 'the other gauges are observed');
});

level4Test('a saga gauge read that lies about being sampled is not observed when the package did not ask', async () => {
  const sink = metricsOf(AggregationTemporality.CUMULATIVE);
  class Uncounted extends Observability {
    countsSagas = false;
  }
  const obs = new Uncounted({ meterProvider: sink.provider });
  obs.observeGauges(() => ({
    handlersInFlight: 0,
    connectedHubs: 0,
    outboxCounted: false,
    outboxPending: 0,
    outboxOldestAgeSeconds: 0,
    sagasSampled: true,
    sagasActive: new Map([[PAYMENT, 3]]),
    sagaDispatchPending: 2,
    deadlinesDue: new Map([['expire', 1]]),
    processors: [],
  }));
  const byName = await collect(sink);
  for (const name of ['snodra.sagas.active', 'snodra.saga.dispatch.pending', 'snodra.deadlines.due']) {
    assert.equal(byName.has(name), false, name);
  }
});

level4Test('a level-4 hook never throws into the app, whatever the meter or the attribute does', async (context) => {
  const failing = () => {
    throw new Error('the meter is broken');
  };
  const instrument = { add: failing, record: failing };
  const sink = metricsOf(AggregationTemporality.CUMULATIVE);
  const real = sink.provider.getMeter(SCOPE_NAME);
  const level4 = /^snodra\.(sagas?|deadlines|external)\./;
  const meter = new Proxy(real, {
    get(target, key) {
      if (key === 'createCounter') {
        return (name, options) => (level4.test(name) ? instrument : target.createCounter(name, options));
      }
      const value = target[key];
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  const obs = new Observability({ meterProvider: { getMeter: () => meter } });
  const hooks = [
    ['sagaStarted', PAYMENT],
    ['sagaEnded', PAYMENT],
    ['sagaEvent', PAYMENT, 'handled'],
    ['deadlineFired', 'expire'],
    ['externalCall', 'billing.Charge', 'succeeded'],
    ['sagaCommandFailure', 'billing.Refund', 'NO_HANDLER'],
  ];
  for (const [hook, ...args] of hooks) {
    assert.doesNotThrow(() => obs[hook](...args), hook);
  }
  // Defensive only: the SDK stringifies nothing here today. The throwing meter above is what
  // protects the hooks' try/catch.
  const hostile = {
    toString: failing,
    [Symbol.toPrimitive]: failing,
  };
  const healthy = new Observability({ meterProvider: sink.provider });
  for (const [hook, ...args] of hooks) {
    assert.doesNotThrow(() => healthy[hook](...args.map(() => hostile)), `${hook} with a hostile attribute`);
  }

  const warnings = [];
  const emit = process.emitWarning;
  process.emitWarning = (warning, options) => warnings.push([String(warning), options?.code]);
  context.after(() => {
    process.emitWarning = emit;
  });
  const { app, clock, store, eventStore } = sagaApp(context, obs);
  await app.start();
  await publish(eventStore, Placed, { id: 'late' });
  await until(async () => (await store.sagas.sagas.countLiveByType())[PAYMENT] === 1, 'the saga started');
  await until(async () => {
    clock.advance(500);
    return (await store.sagas.sagas.countLiveByType())[PAYMENT] === undefined;
  }, 'the deadline ended the saga');
  assert.deepEqual(
    warnings.filter(([, code]) => code === 'SNODRA_TELEMETRY'),
    [],
    'the package caught its own failures',
  );
});

level4Test('a stopped app reports no saga gauge series', async (context) => {
  // Delta: a cumulative reader keeps reporting a gauge series it has seen once, whatever the
  // callback observes since.
  const sink = metricsOf();
  const obs = new Observability({ meterProvider: sink.provider });
  const { app, store, clock, eventStore } = sagaApp(context, obs);
  await store.sagas.deadlines.insert({
    id: 'due',
    sagaId: 'elsewhere',
    sagaType: PAYMENT,
    name: 'expire',
    status: 'SCHEDULED',
    dueAtMs: 0,
    claimedBy: 'peer',
    claimedUntilMs: 1_000_000,
  });
  await app.start();
  await publish(eventStore, Placed, { id: 'two' });
  await until(async () => (await store.sagas.sagas.countLiveByType())[PAYMENT] === 1, 'the saga started');
  clock.advance(15_000);
  let byName;
  await until(async () => {
    byName = await collect(sink);
    return valuesOf(byName.get('snodra.sagas.active'), 'type')[PAYMENT] === 1;
  }, 'the sample counted the live saga');
  assert.deepEqual(valuesOf(byName.get('snodra.deadlines.due'), 'name'), { expire: 1 });
  assert.equal(byName.has('snodra.saga.dispatch.pending'), true);

  const stopping = app.shutdown();
  await setImmediate();
  clock.advance(5000);
  await stopping;
  byName = await collect(sink);
  for (const name of ['snodra.sagas.active', 'snodra.saga.dispatch.pending', 'snodra.deadlines.due']) {
    assert.equal(byName.has(name), false, `${name} after stop`);
  }
  assert.equal(byName.get('snodra.hub.client.handlers.in.flight').dataPoints[0].value, 0);
});

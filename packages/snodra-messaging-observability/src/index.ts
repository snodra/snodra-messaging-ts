/**
 * OpenTelemetry instrumentation for Snodra Messaging for TypeScript: the seven `snodra.hub.client.*`
 * instruments, the five outbox and event instruments, the three processor instruments, the nine
 * saga, deadline and external-call instruments, and a server span for every request a handler
 * serves, on the OpenTelemetry API only. The application installs the SDK and its
 * exporters; this package creates no provider, reads no configuration and opens no socket.
 *
 * One `Observability` serves one app: the gauges it observes are that app's, and it stops reading
 * them when the app is shut down: from then on the callback observes the hub-client gauges at zero
 * and no outbox or saga series. A cumulative metric reader may keep exporting a gauge's last
 * observed value after that, so the service's liveness, not the gauge alone, tells a stopped app.
 *
 * The outbox and event instruments are the released libraries': `snodra.outbox.published` per send
 * attempt, `snodra.events.consumed` and `snodra.event.handler.duration` per consumed record, and
 * the `snodra.outbox.pending` and `snodra.outbox.oldest.age` gauges. It asks the relay for the
 * outbox gauges (`countsOutbox`): both send outcomes exist at 0 from the relay's first count, and
 * the outbox gauges do not exist before it, so an uncounted outbox never reads as an empty one.
 *
 * The saga instruments are the released libraries' too: six counters moved by the app's hooks
 * (`snodra.sagas.started`, `snodra.sagas.ended`, `snodra.saga.events`,
 * `snodra.saga.command.failures`, `snodra.deadlines.fired`, `snodra.external.calls`), each series
 * from its first count, and three gauges the app samples when asked (`countsSagas`):
 * `snodra.sagas.active` (one series per registered saga type, at 0 from the start) and
 * `snodra.saga.dispatch.pending` (at 0 from the start) exist before the first sample,
 * `snodra.deadlines.due` per name from its scheduler's first count. The package starts no timer:
 * the app's own sampler counts in the store, and a collection reads its last sample from memory.
 *
 * A request a handler serves gets a server span named after the message type, a child of the
 * request's valid `traceparent` header (with its `tracestate`). The requests the handler sends
 * carry the span's trace context as their `traceparent` and `tracestate` (`inject`).
 */

import {
  type BatchObservableResult,
  type Counter,
  context,
  createTraceState,
  defaultTextMapGetter,
  defaultTextMapSetter,
  type Histogram,
  isSpanContextValid,
  type Meter,
  type MeterProvider,
  metrics,
  type ObservableGauge,
  propagation,
  type SpanContext,
  SpanKind,
  SpanStatusCode,
  type TextMapPropagator,
  type Tracer,
  type TracerProvider,
  type TraceState,
  trace,
} from '@opentelemetry/api';
import {
  type CallKind,
  type CallOutcome,
  type EventConsumeOutcome,
  type ExternalCallOutcome,
  type Gauges,
  type Handling,
  NoTelemetry,
  type NoticeKind,
  type ProcessorGauges,
  type SagaCommandFailedReason,
  type SagaEventOutcome,
  type Telemetry,
  type TokenResult,
} from 'snodra-messaging';

/** The instrumentation scope of the instruments and the spans. */
export const SCOPE_NAME = 'snodra';

const REQUEST_DURATION = 'snodra.hub.client.request.duration';
const HANDLERS_IN_FLIGHT = 'snodra.hub.client.handlers.in.flight';
const CONNECTED_HUBS = 'snodra.hub.client.connected.hubs';
const TOKEN_FETCHES = 'snodra.hub.client.token.fetches';
const CERTIFICATE_ROTATIONS = 'snodra.hub.client.certificate.rotations';
const CREDENTIALS_REFRESHES = 'snodra.hub.client.credentials.refreshes.sent';
const NOTICES = 'snodra.hub.client.notices';
const OUTBOX_PUBLISHED = 'snodra.outbox.published';
const OUTBOX_PENDING = 'snodra.outbox.pending';
const OUTBOX_OLDEST_AGE = 'snodra.outbox.oldest.age';
const EVENTS_CONSUMED = 'snodra.events.consumed';
const EVENT_HANDLER_DURATION = 'snodra.event.handler.duration';
const PROCESSOR_STATE = 'snodra.processor.state';
const PROCESSOR_LAG = 'snodra.processor.lag';
const DEAD_LETTERS = 'snodra.dead.letters';
const SAGAS_STARTED = 'snodra.sagas.started';
const SAGAS_ENDED = 'snodra.sagas.ended';
const SAGA_EVENTS = 'snodra.saga.events';
const SAGA_COMMAND_FAILURES = 'snodra.saga.command.failures';
const DEADLINES_FIRED = 'snodra.deadlines.fired';
const EXTERNAL_CALLS = 'snodra.external.calls';
const SAGAS_ACTIVE = 'snodra.sagas.active';
const SAGA_DISPATCH_PENDING = 'snodra.saga.dispatch.pending';
const DEADLINES_DUE = 'snodra.deadlines.due';

/** The five states of `snodra.processor.state`: one value each, at 0 or 1, per processor. */
const PROCESSOR_STATES = ['starting', 'running', 'paused', 'failing', 'stopped'] as const;

/** The bucket boundaries of the request duration, in seconds: the hub's own. */
const DURATION_BOUNDARIES = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60];

/** The five results of an access token fetch, so every counter series exists at 0 from the start. */
const TOKEN_RESULTS = ['ok', 'http_error', 'oauth_error', 'io_error', 'bad_response'] as const;

const TRACEPARENT = /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/;

/** What `Observability` records on, and reads and writes trace context with. */
export interface ObservabilityOptions {
  /** The meter provider; the global one (`metrics.getMeterProvider()`) by default. */
  readonly meterProvider?: MeterProvider;
  /** The tracer provider; the global one (`trace.getTracerProvider()`) by default. */
  readonly tracerProvider?: TracerProvider;
  /**
   * The propagator that reads a handled request's trace context and writes a sent request's; the
   * W3C trace context (`traceparent` and `tracestate`) by default, on the API alone.
   */
  readonly propagator?: TextMapPropagator;
}

/**
 * The `Telemetry` of the core on OpenTelemetry: the seven `snodra.hub.client.*` instruments, the
 * five outbox and event instruments, the three processor instruments, the nine saga instruments,
 * and a server span per handled request, on the API only. The SDK and its exporters are the
 * application's to install, before the app is built.
 *
 * Every counter series of the hub client exists at 0 from the start, so a rate or an increase sees
 * the first event, but `snodra.hub.client.notices`, whose series start with their first notice (its
 * `type` is a contract this instance uses). Both send outcomes of the outbox exist at 0 from the relay's first count, and
 * the outbox gauges exist from it too: until then the outbox is unknown, not empty. The gauges are
 * read at each collection from what the app samples in memory, so an export never waits for a
 * connection. The saga gauges exist at zero from the start, before the first sample (the
 * registered saga types and the dispatch pending count); a saga hook that fails is dropped, never
 * thrown into the app.
 */
export class Observability extends NoTelemetry {
  /** The outbox gauges are wanted: the relay counts the outbox for them. */
  override readonly countsOutbox = true;
  /**
   * The saga gauges are wanted: an app with enabled sagas counts its live instances and pending
   * dispatch entries every 15 s, and its overdue deadlines after each scheduler poll, for them.
   */
  override readonly countsSagas: boolean = true;
  private readonly meter: Meter;
  private readonly tracer: Tracer;
  private readonly given: TextMapPropagator | undefined;
  private resolved: TextMapPropagator | undefined;
  private readonly duration: Histogram;
  private readonly tokens: Counter;
  private readonly rotations: Counter;
  private readonly refreshes: Counter;
  private readonly notices: Counter;
  private readonly published: Counter;
  private readonly consumed: Counter;
  private readonly handled: Histogram;
  private readonly sagasStarted: Counter;
  private readonly sagasEnded: Counter;
  private readonly sagaEvents: Counter;
  private readonly commandFailures: Counter;
  private readonly deadlinesFired: Counter;
  private readonly externalCalls: Counter;
  private read: (() => Gauges) | undefined;
  private registered = false;
  private outboxZeroed = false;
  /** The `(processor, segment)` lag series the last collection observed. */
  private assigned = new Map<string, { processor: string; segment: string }>();

  constructor(options: ObservabilityOptions = {}) {
    super();
    this.meter = (options.meterProvider ?? metrics.getMeterProvider()).getMeter(SCOPE_NAME);
    this.tracer = (options.tracerProvider ?? trace.getTracerProvider()).getTracer(SCOPE_NAME);
    this.given = options.propagator;

    this.duration = this.meter.createHistogram(REQUEST_DURATION, {
      unit: 's',
      description:
        'Commands and queries sent through the hub, from the call to its result (retries included), per kind, type and outcome',
      advice: { explicitBucketBoundaries: DURATION_BOUNDARIES },
    });
    this.tokens = this.meter.createCounter(TOKEN_FETCHES, {
      description: 'Access token fetches by result',
    });
    this.rotations = this.meter.createCounter(CERTIFICATE_ROTATIONS, {
      description: 'Client certificate pairs adopted from the files',
    });
    this.refreshes = this.meter.createCounter(CREDENTIALS_REFRESHES, {
      description: 'ClientMessage.credentials written to the hubs',
    });
    // Its series start with their first notice: the types are the contracts this instance uses.
    this.notices = this.meter.createCounter(NOTICES, {
      description:
        'Notices received from the hubs about a contract this instance uses, per kind (deprecated, incompatible, unknown) and type',
    });
    this.published = this.meter.createCounter(OUTBOX_PUBLISHED, {
      description: 'Outbox send attempts by outcome',
    });
    this.consumed = this.meter.createCounter(EVENTS_CONSUMED, {
      description: 'Records consumed per event processor, by final outcome',
    });
    this.handled = this.meter.createHistogram(EVENT_HANDLER_DURATION, {
      unit: 's',
      description: 'Stage-1 handling time of a consumed record',
      advice: { explicitBucketBoundaries: DURATION_BOUNDARIES },
    });
    // The saga counters have no description, as in the released libraries; each series starts with
    // its first count.
    this.sagasStarted = this.meter.createCounter(SAGAS_STARTED);
    this.sagasEnded = this.meter.createCounter(SAGAS_ENDED);
    this.sagaEvents = this.meter.createCounter(SAGA_EVENTS);
    this.commandFailures = this.meter.createCounter(SAGA_COMMAND_FAILURES);
    this.deadlinesFired = this.meter.createCounter(DEADLINES_FIRED);
    this.externalCalls = this.meter.createCounter(EXTERNAL_CALLS);

    for (const result of TOKEN_RESULTS) {
      this.tokens.add(0, { result });
    }
    this.rotations.add(0);
    this.refreshes.add(0);
  }

  override requestDone(kind: CallKind, type: string, outcome: CallOutcome, seconds: number): void {
    this.duration.record(seconds, { kind, type, outcome });
  }

  override tokenFetched(result: TokenResult): void {
    this.tokens.add(1, { result });
  }

  override certificateRotated(): void {
    this.rotations.add(1);
  }

  override credentialsRefreshSent(): void {
    this.refreshes.add(1);
  }

  override noticeReceived(kind: NoticeKind, type: string): void {
    count(this.notices, () => ({ kind, type }));
  }

  override outboxPublished(outcome: 'ok' | 'failed'): void {
    this.published.add(1, { outcome });
  }

  override eventConsumed(processor: string, type: string, outcome: EventConsumeOutcome): void {
    this.consumed.add(1, { processor, type, outcome });
  }

  override eventHandled(processor: string, type: string, seconds: number): void {
    this.handled.record(seconds, { processor, type });
  }

  override sagaStarted(sagaType: string): void {
    count(this.sagasStarted, () => ({ type: sagaType }));
  }

  override sagaEnded(sagaType: string): void {
    count(this.sagasEnded, () => ({ type: sagaType }));
  }

  override sagaEvent(sagaType: string, outcome: SagaEventOutcome): void {
    count(this.sagaEvents, () => ({ type: sagaType, outcome }));
  }

  override sagaCommandFailure(commandType: string, reason: SagaCommandFailedReason): void {
    count(this.commandFailures, () => ({ type: commandType, reason }));
  }

  override deadlineFired(name: string): void {
    count(this.deadlinesFired, () => ({ name }));
  }

  override externalCall(handler: string, outcome: ExternalCallOutcome): void {
    count(this.externalCalls, () => ({ handler, outcome }));
  }

  override observeGauges(read: () => Gauges): void {
    this.read = read;
    if (this.registered) {
      return;
    }
    this.registered = true;
    const handlers = this.meter.createObservableGauge(HANDLERS_IN_FLIGHT, {
      description: 'Incoming hub requests being handled or waiting for a handler permit',
    });
    const hubs = this.meter.createObservableGauge(CONNECTED_HUBS, {
      description: 'Hubs with an acknowledged stream',
    });
    const pending = this.meter.createObservableGauge(OUTBOX_PENDING, {
      description: 'Outbox documents not yet published (and not given up on)',
    });
    const oldest = this.meter.createObservableGauge(OUTBOX_OLDEST_AGE, {
      unit: 's',
      description: 'Age of the oldest unpublished outbox document, 0 when none',
    });
    const state = this.meter.createObservableGauge(PROCESSOR_STATE, {
      description: "1 for the processor's current state",
    });
    const lag = this.meter.createObservableGauge(PROCESSOR_LAG, {
      description: 'Records behind the head per assigned segment',
    });
    const letters = this.meter.createObservableGauge(DEAD_LETTERS, {
      description: 'Dead letters of the processor (mode collection)',
    });
    const active = this.meter.createObservableGauge(SAGAS_ACTIVE, {
      description: 'Live (not ended) saga instances',
    });
    const dispatch = this.meter.createObservableGauge(SAGA_DISPATCH_PENDING, {
      description:
        'Commands and events saga handlers recorded that the relay has not dispatched yet (and not given up on)',
    });
    const due = this.meter.createObservableGauge(DEADLINES_DUE, {
      description: 'Scheduled deadlines past their due time',
    });
    this.meter.addBatchObservableCallback(
      (observer) => {
        const gauges = this.gauges();
        observer.observe(handlers, gauges.handlersInFlight);
        observer.observe(hubs, gauges.connectedHubs);
        if (gauges.outboxCounted) {
          observer.observe(pending, gauges.outboxPending);
          observer.observe(oldest, Math.max(0, gauges.outboxOldestAgeSeconds));
          if (!this.outboxZeroed) {
            this.outboxZeroed = true;
            // Both send outcomes exist from the relay's first count, at 0 until a send, so a rate or
            // an increase sees the first one. A synchronous measurement from an observable callback
            // is recorded by the SDK before it collects the counters of the same collection.
            this.published.add(0, { outcome: 'ok' });
            this.published.add(0, { outcome: 'failed' });
          }
        }
        this.observeProcessors(observer, state, lag, letters, gauges.processors ?? []);
        if (this.countsSagas === true) {
          observeSagas(observer, active, dispatch, due, gauges);
        }
      },
      [handlers, hubs, pending, oldest, state, lag, letters, active, dispatch, due],
    );
  }

  /**
   * The three processor instruments of one collection: every state at 0 or 1 per processor, each
   * assigned segment's lag (a segment whose lag is unknown has no series), the sampled letters. A
   * segment an instance stopped holding reads 0 once, then its series ends: a series that stopped at
   * its last value would read, next to its new owner's, as a lag nobody has.
   */
  private observeProcessors(
    observer: BatchObservableResult,
    state: ObservableGauge,
    lag: ObservableGauge,
    letters: ObservableGauge,
    processors: readonly ProcessorGauges[],
  ): void {
    const assigned = new Map<string, { processor: string; segment: string }>();
    for (const processor of processors) {
      for (const name of PROCESSOR_STATES) {
        observer.observe(state, processor.state === name ? 1 : 0, { processor: processor.processor, state: name });
      }
      observer.observe(letters, Math.max(0, processor.deadLetters), { processor: processor.processor });
      for (const [segment, value] of processor.lag) {
        assigned.set(lagKey(processor.processor, segment), { processor: processor.processor, segment });
        if (value >= 0) {
          observer.observe(lag, value, { processor: processor.processor, segment });
        }
      }
    }
    const departed = this.assigned;
    this.assigned = assigned;
    for (const [key, entry] of departed) {
      if (!assigned.has(key)) {
        observer.observe(lag, 0, { processor: entry.processor, segment: entry.segment });
      }
    }
  }

  override async handle<Result>(handling: Handling, run: () => Result | PromiseLike<Result>): Promise<Result> {
    const carrier = {
      traceparent: handling.traceparent as string,
      ...(handling.tracestate === undefined ? {} : { tracestate: handling.tracestate }),
    };
    const parent =
      handling.traceparent === undefined
        ? context.active()
        : this.propagator().extract(context.active(), carrier, defaultTextMapGetter);
    const span = this.tracer.startSpan(handling.type, { kind: SpanKind.SERVER }, parent);
    try {
      return await context.with(trace.setSpan(context.active(), span), run);
    } catch (error) {
      span.recordException(error instanceof Error ? error : String(error));
      span.setStatus({ code: SpanStatusCode.ERROR, message: error instanceof Error ? error.message : String(error) });
      throw error;
    } finally {
      span.end();
    }
  }

  override inject(headers: Record<string, string>): void {
    this.propagator().inject(context.active(), headers, defaultTextMapSetter);
  }

  /**
   * The propagator to read and write the trace context with: the one passed in, else the one
   * installed globally, else the W3C trace context this package carries. Resolved once, at the
   * first handled or sent request, as the released libraries resolve theirs.
   */
  private propagator(): TextMapPropagator {
    this.resolved ??= this.given ?? (propagation.fields().length > 0 ? propagation : W3C_TRACE_CONTEXT);
    return this.resolved;
  }

  /** The app's gauges now; a read that throws reads zeros, as a collection must not fail. */
  private gauges(): Gauges {
    const read = this.read;
    // The fallback reports nothing counted: the outbox gauges stay absent until the relay counts
    // it, as in an app without a relay.
    const none: Gauges = {
      handlersInFlight: 0,
      connectedHubs: 0,
      outboxCounted: false,
      outboxPending: 0,
      outboxOldestAgeSeconds: 0,
      sagasSampled: false,
      sagasActive: new Map(),
      sagaDispatchPending: 0,
      deadlinesDue: new Map(),
      processors: [],
    };
    if (read === undefined) {
      return none;
    }
    try {
      return read();
    } catch {
      return none;
    }
  }
}

/**
 * The W3C trace context, on the API's primitives: `traceparent` version `00` only, lower-case hex,
 * neither id all zeros (`library-authors/messages.md`, "Trace context"); `tracestate` rides along
 * only with a valid `traceparent`. Used when no propagator was passed in and none is installed
 * globally.
 */
const W3C_TRACE_CONTEXT: TextMapPropagator = {
  fields: () => ['traceparent', 'tracestate'],
  inject: (current, carrier, setter = defaultTextMapSetter) => {
    const spanContext = trace.getSpanContext(current);
    if (spanContext === undefined || !isSpanContextValid(spanContext)) {
      return;
    }
    setter.set(carrier, 'traceparent', formatTraceparent(spanContext));
    const traceState = spanContext.traceState?.serialize();
    if (traceState !== undefined && traceState !== '') {
      setter.set(carrier, 'tracestate', traceState);
    }
  },
  extract: (current, carrier, getter = defaultTextMapGetter) => {
    const traceparent = getter.get(carrier, 'traceparent');
    const value = Array.isArray(traceparent) ? traceparent[0] : traceparent;
    if (value === undefined) {
      return current;
    }
    const tracestate = getter.get(carrier, 'tracestate');
    const spanContext = spanContextOf(value, Array.isArray(tracestate) ? tracestate[0] : tracestate);
    return spanContext === undefined ? current : trace.setSpanContext(current, spanContext);
  },
};

/** `00-<trace id>-<span id>-<flags>`, the W3C `traceparent` of a span context. */ function formatTraceparent(
  spanContext: SpanContext,
): string {
  const flags = spanContext.traceFlags.toString(16).padStart(2, '0');
  return `00-${spanContext.traceId}-${spanContext.spanId}-${flags}`;
}

/** The W3C span context of an incoming header pair, or undefined when it is not a valid one. */
function spanContextOf(traceparent: string, tracestate: string | undefined): SpanContext | undefined {
  const match = TRACEPARENT.exec(traceparent);
  if (match === null) {
    return undefined;
  }
  let traceState: TraceState | undefined;
  if (tracestate !== undefined && tracestate !== '') {
    try {
      traceState = createTraceState(tracestate);
    } catch {
      return undefined;
    }
  }
  const spanContext: SpanContext = {
    traceId: match[1] as string,
    spanId: match[2] as string,
    traceFlags: Number.parseInt(match[3] as string, 16),
    isRemote: true,
    ...(traceState === undefined ? {} : { traceState }),
  };
  return isSpanContextValid(spanContext) ? spanContext : undefined;
}

/** The OpenTelemetry telemetry of an app: `new Observability(options)`, as the API's example reads. */
export function observability(options: ObservabilityOptions = {}): Telemetry {
  return new Observability(options);
}

/**
 * One count of a saga counter. The attributes are built inside the guard, and a failing meter or a
 * value the SDK cannot take is dropped: a saga hook runs inside the app's saga, relay and handler
 * paths and must never throw into them.
 */
function count(counter: Counter, attributes: () => Record<string, string>): void {
  try {
    counter.add(1, attributes());
  } catch {
    // Dropped: a measurement is never worth failing the app's work.
  }
}

/**
 * The three saga gauges of one collection: the live instances per registered type and the pending
 * dispatch entries from the start (at zero before the first sample; none after stop, when the app
 * reports no saga gauges), and the overdue deadlines per name the scheduler counted (a name once
 * counted stays, at 0).
 */
function observeSagas(
  observer: BatchObservableResult,
  active: ObservableGauge,
  dispatch: ObservableGauge,
  due: ObservableGauge,
  gauges: Gauges,
): void {
  if (gauges.sagasSampled === true) {
    observer.observe(dispatch, Math.max(0, gauges.sagaDispatchPending));
    for (const [type, value] of gauges.sagasActive ?? []) {
      observer.observe(active, Math.max(0, value), { type });
    }
  }
  for (const [name, value] of gauges.deadlinesDue ?? []) {
    observer.observe(due, Math.max(0, value), { name });
  }
}

/** One `(processor, segment)` lag series, as a map key. */
function lagKey(processor: string, segment: string): string {
  return JSON.stringify([processor, segment]);
}

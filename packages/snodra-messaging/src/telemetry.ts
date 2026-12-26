/**
 * Where the library reports what it does: one call's outcome, the access token fetches, the
 * client certificate rotations, the credentials refreshes, the gauges, the handling of a request
 * and the trace context of the requests it sends. The default is `NoTelemetry`, which reports
 * nothing.
 *
 * The names and outcomes are the released libraries': an instrument or a label added here is
 * added to every library in the same phase (`library-authors/messages.md`, "Trace context"; the
 * observability package implements this interface on OpenTelemetry). Every label value comes from
 * a bounded set (a kind, a registered type, an outcome), never an id.
 *
 * Every method runs on a hot path of the library: an implementation must return quickly and never
 * throw. A method that throws is not retried and its exception reaches the caller of the library
 * method that reported it, so an implementation that can fail should catch its own failures.
 */

import type { NoticeKind } from './notice.js';
import type { SagaCommandFailedReason } from './saga.js';

/** The kind of a call: a command or a query (`Request.kind`). */
export type CallKind = 'command' | 'query';

/**
 * How one call through the hubs ended, the `outcome` label of `requestDone`:
 *
 * - `ok`: the reply arrived and decoded;
 * - `no_handler`: no instance took the request (`NO_HANDLER`);
 * - `timeout`: the hub's `TIMEOUT` for the request, or the call's own deadline;
 * - `handler_disconnected`: the instance handling it went away (`HANDLER_DISCONNECTED`);
 * - `resource_exhausted`: the instance had no room for it (`RESOURCE_EXHAUSTED`);
 * - `handler_error`: the handler failed, or answered with an error of its own;
 * - `denied`: `UNAUTHENTICATED` or `PERMISSION_DENIED`;
 * - `invalid_request`: `INVALID_REQUEST`, including an answer that does not decode;
 * - `cancelled`: the hub cancelled the request (`CANCELLED`);
 * - `unavailable`: no hub took the request, or its stream broke before the answer
 *   (`NEVER_SENT`, `OUTCOME_UNKNOWN`);
 * - `error`: anything else.
 *
 * A call its caller cancelled, a call whose options refuse and a call answered in-process report
 * nothing (`requestDone`).
 */
export type CallOutcome =
  | 'ok'
  | 'no_handler'
  | 'timeout'
  | 'handler_disconnected'
  | 'resource_exhausted'
  | 'handler_error'
  | 'denied'
  | 'invalid_request'
  | 'cancelled'
  | 'unavailable'
  | 'error';

/**
 * How one access token fetch by client credentials ended, the `result` label of `tokenFetched`:
 * `ok`; `http_error` for a non-success answer without an OAuth2 error body; `oauth_error` for an
 * OAuth2 error body; `io_error` when the exchange did not complete or the client secret could not
 * be read; `bad_response` for a success answer that is no usable token response.
 */
export type TokenResult = 'ok' | 'http_error' | 'oauth_error' | 'io_error' | 'bad_response';

/**
 * How one consumed event ended, the `outcome` label of `eventConsumed`: `handled` when its handlers
 * ran, `duplicate` when its processed-event marker was recorded already, `skipped` when no handler
 * of its type (or of its version) is registered, `failed` when its handlers failed every attempt
 * and the dead-letter mode is `log`, and `parked` when the record was handed to the dead letters
 * (parked in the message store, published to the event store's dead-letter source, or found there
 * already as `duplicate`).
 */
export type EventConsumeOutcome = 'handled' | 'duplicate' | 'skipped' | 'failed' | 'parked';

/**
 * One event processor's gauges: its state, its assigned segments' lag and the letters as the app
 * last sampled them. Read from memory only, as the status is.
 */
export interface ProcessorGauges {
  readonly processor: string;
  readonly state: 'starting' | 'running' | 'paused' | 'failing' | 'stopped';
  /** Every segment assigned to this instance and its lag: the records not acknowledged yet; -1 when unknown. */
  readonly lag: ReadonlyMap<string, number>;
  /** The processor's letters as last sampled (mode collection; 0 in the other modes). */
  readonly deadLetters: number;
}

/** The gauges of an app at one moment, read from memory only. */
export interface Gauges {
  /** Incoming requests from the hubs being handled or waiting for a handler permit. */
  readonly handlersInFlight: number;
  /** Hubs with an acknowledged stream. */
  readonly connectedHubs: number;
  /** Whether the outbox relay has counted the outbox (only for a telemetry whose `countsOutbox` is true). */
  readonly outboxCounted: boolean;
  /** The outbox entries neither sent nor given up, as the relay last counted them. */
  readonly outboxPending: number;
  /** The age in seconds of the oldest pending entry now; 0 when none. */
  readonly outboxOldestAgeSeconds: number;
  /**
   * Whether the app has its saga gauges: true from the start to the shutdown when the telemetry
   * counts sagas, before the first sample too; false when it does not count them, is not started
   * or has stopped.
   */
  readonly sagasSampled: boolean;
  /** Live instances per registered saga type, including zeroes (zeroes before the first sample). */
  readonly sagasActive: ReadonlyMap<string, number>;
  /** Commands and events recorded by saga handlers not dispatched yet (0 before the first sample). */
  readonly sagaDispatchPending: number;
  /** Deadlines due by name; a known name stays at zero when none are due. */
  readonly deadlinesDue: ReadonlyMap<string, number>;
  /** One entry per event processor this instance started. */
  readonly processors: readonly ProcessorGauges[];
}

/** Describes a request a handler is about to handle. */
export interface Handling {
  /** The message type, for example `orders.PlaceOrder`. */
  readonly type: string;
  /** `command` or `query`. */
  readonly kind: CallKind;
  /** The request's incoming `traceparent` header when it is a valid W3C one, else undefined. */
  readonly traceparent: string | undefined;
  /** The request's incoming `tracestate` header, only with a valid `traceparent`. */
  readonly tracestate: string | undefined;
}

export type SagaEventOutcome = 'handled' | 'no_match' | 'conflict' | 'parked';
export type ExternalCallOutcome = 'succeeded' | 'replayed' | 'failed' | 'retryable' | 'unknown';

/** Hooks that legacy telemetry implementations may omit. */
export interface SagaTelemetryHooks {
  sagaStarted(sagaType: string): void;
  sagaEnded(sagaType: string): void;
  sagaEvent(sagaType: string, outcome: SagaEventOutcome): void;
  deadlineFired(name: string): void;
  externalCall(handler: string, outcome: ExternalCallOutcome): void;
  sagaCommandFailure(commandType: string, reason: SagaCommandFailedReason): void;
}

/**
 * Where the library reports what it does, for metrics and traces. See the module comment for the
 * rules an implementation must keep; subclass `NoTelemetry` to implement only some methods.
 */
export interface Telemetry extends Partial<SagaTelemetryHooks> {
  /**
   * One call through the hubs: from the call to its result, with every retry, every hop and the
   * wait for a live hub included. `seconds` is how long it took. A call that cannot reach a hub
   * is reported too — `no_handler` for a hubless app, `unavailable` for a stopped or not-started
   * one and for a wait that ran out. Not reported for a call answered in-process, a call whose
   * options refuse (a reserved header, a timeout out of range, an unencodable payload), or a call
   * its caller cancelled.
   */
  requestDone(kind: CallKind, type: string, outcome: CallOutcome, seconds: number): void;

  /** One access token fetch by client credentials, by result (`TokenResult`). */
  tokenFetched(result: TokenResult): void;

  /** A client certificate pair presented to a hub after another one before it. */
  certificateRotated(): void;

  /** A credentials refresh frame written to a hub stream. */
  credentialsRefreshSent(): void;

  /**
   * A hub sent a notice about a contract this instance uses (`ServerMessage.notice`): `kind` is
   * `deprecated`, `incompatible`, or `unknown` for a kind a later hub added; `type` is the
   * contract's message type. Every notice is reported, also the ones the log skips. Optional: an
   * implementation written before it counts nothing (`snodra-messaging-observability` exports it
   * as `snodra.hub.client.notices`).
   */
  noticeReceived?(kind: NoticeKind, type: string): void;

  /**
   * Called once by `App.start`, under no library lock: `read` returns the app's gauges as they are
   * now, from memory. Call it whenever the gauges are collected; it stays valid until the app is
   * shut down. It must not call `App.shutdown`.
   */
  observeGauges(read: () => Gauges): void;

  /**
   * Runs one handler's work with the request's span active: `handling` describes the request, and
   * the requests the handler sends carry the span's trace context to `inject`. The returned
   * promise settles as `run` does; an error that escapes `run` is recorded before it is rethrown.
   */
  handle<Result>(handling: Handling, run: () => Result | PromiseLike<Result>): Promise<Result>;

  /**
   * Injects the trace context of the current span into headers about to be sent: it may set
   * `traceparent` and `tracestate`. The library takes back only a `traceparent` that is a valid
   * W3C one, with its `tracestate`; every other key, and an invalid `traceparent`, is ignored.
   */
  inject(headers: Record<string, string>): void;

  /** One send of an outbox entry to the event store, by outcome: `ok` or `failed`. */
  outboxPublished(outcome: 'ok' | 'failed'): void;

  /**
   * One consumed event, once per record: its processor, its type and the outcome (`handled`,
   * `duplicate`, `skipped`, `failed` or `parked`).
   */
  eventConsumed(processor: string, type: string, outcome: EventConsumeOutcome): void;

  /**
   * One stage-1 attempt of one consumed event, and how long it took in seconds: the handlers that
   * ran, failed or found the marker, or the decode that a payload no handler's message can hold
   * failed.
   */
  eventHandled(processor: string, type: string, seconds: number): void;

  /**
   * Whether the app should count the outbox for the `outboxPending` and `outboxOldestAgeSeconds`
   * gauges. Read once, when the relay starts; `false` or absent means the relay never counts.
   */
  readonly countsOutbox?: boolean;
  /** Whether the app should sample saga gauges for enabled saga registrations. Read once at startup. */
  readonly countsSagas?: boolean;
}

/**
 * The default `Telemetry`: reports nothing, reads no clock and allocates nothing but the promise
 * `handle` returns with the body's own.
 *
 * Subclass it to implement only some methods: the ones left out do nothing.
 */
export class NoTelemetry implements Telemetry {
  /** The default counts nothing: the outbox gauges are off unless an implementation asks for them. */
  readonly countsOutbox: boolean = false;
  readonly countsSagas: boolean = false;

  requestDone(_kind: CallKind, _type: string, _outcome: CallOutcome, _seconds: number): void {}

  tokenFetched(_result: TokenResult): void {}

  certificateRotated(): void {}

  credentialsRefreshSent(): void {}

  noticeReceived(_kind: NoticeKind, _type: string): void {}

  observeGauges(_read: () => Gauges): void {}

  async handle<Result>(_handling: Handling, run: () => Result | PromiseLike<Result>): Promise<Result> {
    return run();
  }

  inject(_headers: Record<string, string>): void {}

  outboxPublished(_outcome: 'ok' | 'failed'): void {}

  eventConsumed(_processor: string, _type: string, _outcome: EventConsumeOutcome): void {}

  eventHandled(_processor: string, _type: string, _seconds: number): void {}

  sagaStarted(_sagaType: string): void {}

  sagaEnded(_sagaType: string): void {}

  sagaEvent(_sagaType: string, _outcome: SagaEventOutcome): void {}

  deadlineFired(_name: string): void {}

  externalCall(_handler: string, _outcome: ExternalCallOutcome): void {}

  sagaCommandFailure(_commandType: string, _reason: SagaCommandFailedReason): void {}
}

/** @internal The default telemetry of an app: the one instance every app without its own shares. */
export const noTelemetry: NoTelemetry = new NoTelemetry();

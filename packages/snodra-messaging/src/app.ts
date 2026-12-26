import { randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
import { type ELDHistogram, monitorEventLoopDelay } from 'node:perf_hooks';
import { status } from '@grpc/grpc-js';
import type { AuthStatus } from './auth.js';
import type { Caller, HandlerContext } from './context.js';
import { type Contracts, type Declared, declareContracts } from './contracts.js';
import {
  CancelledError,
  ConfigurationError,
  ContractRejected,
  HandlerBusyError,
  HandlerDisconnectedError,
  HandlerError,
  InvalidRequestError,
  MessageTimeoutError,
  NeverSentError,
  NoHandlerError,
  OutcomeUnknownError,
  PermissionDeniedError,
  RegistrationClosedError,
  Rejected,
  type Rejection,
  RemoteHandlerError,
  ReservedHeaderError,
  type SnodraError,
  UnauthenticatedError,
} from './errors.js';
import type { EventHandlerOptions, PublishOptions, ResetContext } from './events.js';
import type { EventStore } from './eventstore.js';
import type { ExternalSourceProvider, ExternalTranslator, IdempotencyOptions, IngressResult } from './external.js';
import type { Guard } from './guards.js';
import {
  Cancel,
  ClientMessage,
  HubClient,
  ProcessorState,
  type ProcessorStatus,
  type RegisterAck,
  ReplyEnd,
  ReplyPart,
  Request,
  RequestKind,
  RequestMode,
  type ServerMessage,
  Error as WireError,
  ErrorCode as WireErrorCode,
  type Notice as WireNotice,
  Reply as WireReply,
} from './hubpb/hub.js';
import { type Clock, type ClockTimer, scheduleDelay, systemClock } from './internal/clock.js';
import type { RegisteredConnection, RegisterInput, RegisterRejection } from './internal/connection.js';
import { DEFAULT_EVENT_BACKOFF, EventConsumer } from './internal/consumer.js';
import { ProcessorControl as ProcessorControlPlane } from './internal/control.js';
import { buildCredentials, type CredentialProvider, type TokenHttp } from './internal/credentials.js';
import { StreamCredit } from './internal/credit.js';
import { durationText } from './internal/duration.js';
import { errorFromWire, errorToWire } from './internal/error-wire.js';
import { outboxEntry } from './internal/event-build.js';
import { EventRegistry } from './internal/event-registry.js';
import { type ExternalSource, ExternalSources, validateExternalSource } from './internal/external-source.js';
import { DEFAULT_HEARTBEAT_INTERVAL_MS } from './internal/heartbeat.js';
import { IdempotentWork, idempotent } from './internal/idempotent.js';
import { type CallerVerifier, type IdentityResolver, identityResolver } from './internal/identity.js';
import { ExternalIngress, validateIngressKey } from './internal/ingress.js';
import { type JwksHttp, jwksVerifier } from './internal/jwks.js';
import { DeadLetterAdmin } from './internal/letters.js';
import { LocalDispatcher } from './internal/local-dispatch.js';
import {
  NOTICE_DRAIN_TIMEOUT_MS,
  NoticeLane,
  noticeKey,
  noticeLine,
  noticeOf,
  noticeWarning,
} from './internal/notice.js';
import { OutboundStream, type StreamEvent } from './internal/outbound-stream.js';
import { OutboxRelay } from './internal/outbox.js';
import { HubPool, MAX_UNWRITTEN_MOVES, ROLLOVER_MAX_DELAY_MS, ROLLOVER_RECONNECT_MS } from './internal/pool.js';
import { ResetRegistry } from './internal/reset-registry.js';
import { SagaDeadlineScheduler } from './internal/saga-deadline.js';
import { type RawSagaRoute, SagaDispatchRelay } from './internal/saga-dispatch.js';
import { type SagaFailures, sagaFailureAdministration } from './internal/saga-failures.js';
import { SagaGaugeSampler } from './internal/saga-gauges.js';
import { SagaRegistry } from './internal/saga-registry.js';
import { inSagaHandler } from './internal/saga-scope.js';
import { SagaStage } from './internal/saga-stage.js';
import { currentAuthorization, currentHandlerContext, runInHandlerContext } from './internal/scope.js';
import { guardedTelemetry } from './internal/telemetry-guard.js';
import { buildHubTransport, CERTIFICATE_CHECK_INTERVAL_MS, type HubTransport, type TlsSeams } from './internal/tls.js';
import { validTraceparent } from './internal/trace.js';
import { trackStorePortCall } from './internal/transaction.js';
import type { HubStream } from './internal/transport.js';
import { PAYLOAD_VERSION_HEADER, RESPONSE_VERSION_HEADER } from './internal/versions.js';
import {
  decodeMessageValue,
  definitionOfValue,
  encodeMessageValue,
  type MessageDefinition,
  type MessageDefinitionLike,
} from './message.js';
import type { Notice } from './notice.js';
import {
  RETRY_MIN_REMAINING_MS,
  type RetryPolicy,
  type RetryPolicyOptions,
  retryable,
  retryBudgetMs,
  retryPolicyOf,
} from './retry.js';
import { type SagaDefinition, SagaError } from './saga.js';
import { type AppSettingsInput, checkStoreRetentions, type ResolvedSettings, resolveSettings } from './settings.js';
import type { t } from './shape.js';
import { type ExternalCallStore, isStoreLifecycle, type MessageStore, MessageStoreUnsupportedError } from './store.js';
import {
  type CallKind,
  type CallOutcome,
  type Gauges,
  type Handling,
  noTelemetry,
  type ProcessorGauges,
  type Telemetry,
} from './telemetry.js';

const nodeRequire = createRequire(import.meta.url);
const { version: PACKAGE_VERSION } = nodeRequire('../package.json') as { version: string };

/**
 * The identity the library announces in `Register.client_version`: the package's name and version,
 * which a test may replace with its own to pin the derivation.
 */
function clientVersionOf(packageVersion: string): string {
  return `snodra-messaging/${packageVersion}`;
}

/** How long a call waits for a hub to acknowledge the registration before it gives up. */
const READY_TIMEOUT_MS = 5000;

/**
 * How long a processor pause or resume waits for the message store to keep it (the references'
 * bound; `snodra.INVALID`'s store write is bounded the same way).
 */
const PROCESSOR_PAUSE_BOUND_MS = 5000;

/** The deadline of a call that chose no timeout and has no configured default (`protocol.md`, Timeouts). */
const DEFAULT_CALL_DEADLINE_MS = 5000;

/** Room after the hub's own bound for a request before the local guard gives up (references: 1 s). */
const LOCAL_GUARD_MARGIN_MS = 1000;

/** The hub's maximum request timeout when its ack names none (a hub always does; defensive). */
const FALLBACK_MAX_TIMEOUT_MS = 60_000;

/** The credit window of a stream or subscription that chose none (`Request.initial_credit` reads 0 as 64). */
const DEFAULT_INITIAL_CREDIT = 64;

/** How long the shutdown waits for the handlers in flight before it aborts what remains. */
const HANDLER_DRAIN_MS = 5000;

/** How long the shutdown waits for the store's own background work before it goes on. */
const BACKGROUND_DRAIN_MS = 5000;

/** How often the event-loop watch reads its histogram. */
const EVENT_LOOP_CHECK_MS = 1000;

/** The histogram's resolution: fine enough to see a delay a heartbeat interval cares about. */
const EVENT_LOOP_RESOLUTION_MS = 10;

/**
 * The request header names the library sets itself, in lower case: a caller may not give them
 * through `SendOptions.headers` (library-authors/messages.md, Request headers; L1-PROPAGATION).
 */
const RESERVED_HEADERS: ReadonlySet<string> = new Set([
  'authorization',
  'traceparent',
  'tracestate',
  'correlationid',
  'correlation-id',
  PAYLOAD_VERSION_HEADER,
  RESPONSE_VERSION_HEADER,
]);

/** Options a handler registration accepts. */
export interface HandlerOptions {
  /** Registers a query type as shared (`Register.shared_query_types`); commands are never shared. */
  readonly shared?: boolean;
  /**
   * Who may call the handler (`authenticated()`, `role()`, `callerMatches()`, `messageMatches()`),
   * or several guards, every one of which must allow. A guard needs a JWKS: without one `start()`
   * fails with a `ConfigurationError` naming the handler.
   */
  readonly guard?: Guard | readonly Guard[];
}

/** What a command handler accepts: `shared` is a query's, and `true` is refused at the call site. */
export interface CommandHandlerOptions {
  /** Commands are never shared, so the only accepted value is `false` (or leaving it out). */
  readonly shared?: false;
  /** The handler's guard(s); see `HandlerOptions.guard`. */
  readonly guard?: Guard | readonly Guard[];
}

/** What a send or a query may choose. */
export interface SendOptions {
  /** `Request.routing_key`: requests with the same key for the type reach the same instance. */
  readonly routingKey?: string;
  /**
   * `Request.priority`: higher first when the hub queues requests for a busy, flow-controlled handler.
   * Absent uses the app's `priorities` setting for the type (`SNODRA_SERVER_PRIORITIES`), else 0.
   */
  readonly priority?: number;
  /** The request's timeout in milliseconds; absent uses the app's setting. */
  readonly timeoutMs?: number;
  /** Aborts the call; the hub is sent a `Cancel` for the request. */
  readonly signal?: AbortSignal;
  /**
   * Extra request headers the handler sees. The names the library sets itself (`authorization`,
   * `traceparent`, `tracestate`, `correlationId`, `correlation-id` and the two schema-version
   * headers, in any letter case) are refused with `InvalidRequestError` before anything is sent.
   */
  readonly headers?: Readonly<Record<string, string>>;
  /**
   * The credit window of a streaming query or a subscription (`Request.initial_credit`): the parts
   * the hub may relay before the first refill. `0` or absent reads as the protocol's 64. A gather,
   * a command and a point query ignore it.
   */
  readonly initialCredit?: number;
  /**
   * `Request.max_results` for a gather, a stream or a subscription: the hub ends the request after
   * that many successful parts (a subscription's initial result does not count). `0` or absent
   * means no limit. A command and a point query ignore it.
   */
  readonly maxResults?: number;
  /**
   * This call's retry policy (a `RetryPolicy` or its options), or `false` for no retry whatever
   * the app's policy. Absent uses the app's policy (`SNODRA_SERVER_RETRY_*`), which is none by
   * default. Only a unary call is retried: a gather, a stream and a subscription are bound to the
   * hub they were written to and are never replayed.
   */
  readonly retry?: RetryPolicy | RetryPolicyOptions | false;
}

/**
 * One target's answer to a gather: the service and instance that answered, and the decoded value
 * or the target's failure. A target's failure is the protocol `Error` it answered with (its
 * handler's error, or a hub failure for that target such as `HANDLER_DISCONNECTED`); an answer that
 * does not decode as the reply type is a local `Error`, because the target did answer.
 */
export interface GatherPart<T> {
  /** The service that answered (`ReplyPart.responder_service`). */
  readonly service: string;
  /** The instance that answered (`ReplyPart.responder_instance`). */
  readonly instance: string;
  /** The decoded answer; `undefined` when `error` is set. */
  readonly value: T | undefined;
  /** The target's failure; `undefined` when the answer decoded. */
  readonly error: Error | undefined;
}

/** Everything a gather received by the hub's `ReplyEnd`: partial answers are answers. */
export interface Gathered<T> {
  /** One entry per answer, in arrival order, failed ones included. */
  readonly parts: readonly GatherPart<T>[];
  /** The targets that answered plus those that timed out (`ReplyEnd.parts + timedOut`). */
  readonly targets: number;
  /** How many parts carry an error. */
  readonly failed: number;
  /** Targets that had not answered by the deadline (no part was sent for them). */
  readonly timedOut: number;
}

/** The options of an app besides its settings. */
export interface AppOptions {
  /**
   * Where the app reports its calls, credentials, gauges and handling, for metrics and traces.
   * `NoTelemetry` (nothing) by default; `snodra-messaging-observability` implements it on
   * OpenTelemetry.
   */
  readonly telemetry?: Telemetry;
  /**
   * The message store the service's own database provides (`MemoryStore` runs the in-memory one,
   * not durable). An event handler needs it; publishing needs it; a service of commands, queries
   * and subscriptions alone needs none.
   */
  readonly store?: MessageStore;
  /**
   * The event store a service's events go to (`MemoryEventStore` runs the in-memory one, not
   * durable). Publishing and consuming need it.
   */
  readonly eventStore?: EventStore;
  /**
   * Hears every notice a hub sends about a contract this instance uses: one a hub with the
   * snodra-catalog add-on sends when such a contract is deprecated or breaks its type's
   * compatibility policy. Each notice is also warned about (`process.emitWarning`, code
   * `SNODRA_NOTICE`, once per kind and contract per hub stream) and counted
   * (`Telemetry.noticeReceived`), with or without a callback. The callback runs off the hub
   * stream's read path, one notice at a time in arrival order; one that throws, or returns a
   * promise that rejects, is reported and the next notice is delivered as usual. `shutdown()`
   * waits at most 1 s for the notices still queued, then drops them. A notice never stops the
   * instance.
   */
  readonly onNotice?: (notice: Notice) => void;
}

/** @internal The seams a test supplies instead of a real hub and the real clock. */
interface InternalAppOptions extends AppOptions {
  /** Opens one stream to a target; a test supplies the in-memory pair's client. */
  readonly dial?: (target: string) => HubStream;
  readonly clock?: Clock;
  readonly random?: () => number;
  /** How a `dns:///` name is resolved; a test answers without the network. */
  readonly resolve?: (name: string, port: number) => Promise<readonly string[]>;
  /** The package version `client_version` is derived from; the manifest's unless a test says otherwise. */
  readonly packageVersion?: string;
  /** The token endpoint seam; the production one POSTs, a test answers without the network. */
  readonly tokenHttp?: TokenHttp;
  /**
   * Verifies a forwarded token. The app installs the JWKS verifier from `jwksUrl`/`issuer`;
   * without one the caller is anonymous and the token is only checked for its JWS shape.
   */
  readonly identity?: CallerVerifier;
  /** The JWKS fetch seam; a test answers from a local fixture instead of the network. */
  readonly jwksHttp?: JwksHttp;
  /** The gRPC TLS credential constructors; a test records what each connection presents. */
  readonly tlsSeams?: TlsSeams;
}

type HandlerKind = 'command' | 'query' | 'stream' | 'subscription';

interface HandlerEntry {
  readonly kind: HandlerKind;
  readonly shared: boolean;
  readonly request: MessageDefinition;
  /** The reply, the stream item, or the subscription's initial type. */
  readonly reply: MessageDefinition;
  /** The subscription's update type; undefined for every other kind. */
  readonly update: MessageDefinition | undefined;
  /** A unary or initial handler. */
  readonly handler: (payload: unknown, context: HandlerContext) => unknown;
  /** A streaming handler: an async iterable or iterator of the items. */
  readonly stream:
    | ((payload: unknown, context: HandlerContext) => AsyncIterable<unknown> | AsyncIterator<unknown>)
    | undefined;
  readonly guards: readonly Guard[];
  /** Idempotent commands prepare their wire reply before recording success. */
  readonly idempotent: boolean;
}

/** What one hop of a unary call received from its hub: a Reply or an Error frame. */
type HopAnswer =
  | { readonly kind: 'reply'; readonly reply: WireReply }
  | { readonly kind: 'error'; readonly error: WireError };

/** One unary request waiting for its answer on the stream it was written to. */
interface PendingCall {
  readonly id: string;
  readonly type: string;
  /** A saga command waits for the reply but does not read it. */
  readonly reply: MessageDefinition | undefined;
  readonly connection: RegisteredConnection;
  /** Resolves the hop with the hub's frame (decoded by the route). */
  readonly resolve: (answer: HopAnswer) => void;
  readonly reject: (error: unknown) => void;
  cancelGuard: (() => void) | undefined;
  readonly signal: AbortSignal | undefined;
  onAbort: (() => void) | undefined;
}

interface ActiveHandler {
  readonly requestId: string;
  readonly controller: AbortController;
  /** The stream the request arrived on: the handler runs on its hub's behalf. */
  readonly connection: RegisteredConnection;
}

type Admission =
  | {
      readonly ok: true;
      readonly entry: HandlerEntry;
      readonly caller: Caller | undefined;
      readonly authorization: string | undefined;
    }
  | { readonly ok: false; readonly refusal: Refusal };

/**
 * One streaming request this instance serves: its parts numbered from 1 under the caller's credit,
 * and its one `ReplyEnd`. Nothing is written after the hub cancelled it or its stream is gone.
 */
class ServedStream {
  private seq = 0;
  private ended = false;

  constructor(
    readonly id: string,
    readonly connection: RegisteredConnection,
    readonly credit: StreamCredit,
  ) {}

  /** Writes one part; false when the stream is over (a `Cancel`, or its hub stream is gone). */
  part(payload: Uint8Array): boolean {
    if (this.ended) {
      return false;
    }
    this.seq += 1;
    try {
      this.connection.send(
        ClientMessage.create({
          message: { $case: 'part', part: ReplyPart.create({ requestId: this.id, seq: BigInt(this.seq), payload }) },
        }),
      );
    } catch {
      this.ended = true;
      return false;
    }
    return true;
  }

  /** Writes the one `ReplyEnd`, with `error` when the handler failed; false when it was over. */
  end(error?: WireError): boolean {
    if (this.ended) {
      return false;
    }
    this.ended = true;
    try {
      this.connection.send(
        ClientMessage.create({
          message: {
            $case: 'end',
            end: ReplyEnd.create({ requestId: this.id, parts: this.seq, ...(error === undefined ? {} : { error }) }),
          },
        }),
      );
      return true;
    } catch {
      return false;
    }
  }

  /** The hub cancelled the stream (or its stream is gone): nothing more is written. */
  cancel(): void {
    this.ended = true;
  }
}

type SubscriptionMatch = (query: unknown) => boolean;

type HeldUpdate =
  | { readonly match: SubscriptionMatch | undefined; readonly payload: Uint8Array }
  | { readonly end: WireError | undefined };

/**
 * One subscription target (`<id>#n`) this instance serves: its arrival stream, the query it
 * matches (decoded when the request was read, so an emitter never waits for it), the `seq` of its
 * next part, and what it got until its admission was decided.
 *
 * A target is registered when the request is read, before its admission: the hub writes `<id>#n`
 * before the subscription's initial request `<id>#0` to the same instance, so an update emitted
 * after the initial result was read is never lost. An update emitted before the admission is held,
 * then written first (or dropped when it is refused, the hub cancelled it, or its match rejects it).
 */
class ServedSubscription {
  private seq = 0;
  private admitted = false;
  /** Nothing more may be written: refused, cancelled, its stream gone, or its end was written. */
  private over = false;
  /** An end waits in `held` for the admission; no update and no second end is accepted meanwhile. */
  private endQueued = false;
  private held: HeldUpdate[] = [];
  query: unknown;

  constructor(
    readonly id: string,
    readonly type: string,
    readonly connection: RegisteredConnection,
    query: unknown,
    readonly decoded: boolean,
  ) {
    this.query = query;
  }

  /** One update for this target; false when it is over or its match rejects it. Held until admitted. */
  offer(match: SubscriptionMatch | undefined, payload: Uint8Array): boolean {
    if (this.over || this.endQueued || !this.matches(match)) {
      return false;
    }
    if (!this.admitted) {
      this.held.push({ match, payload });
      return true;
    }
    return this.part(payload);
  }

  /**
   * The admission succeeded: what was held goes out first, in order. An end queued before the
   * admission is written here, after the updates held before it (Go `writeLocked`/`admit`, Rust's
   * pump queueing `Outgoing::End`).
   */
  admit(): void {
    if (this.over) {
      return;
    }
    this.admitted = true;
    const held = this.held;
    this.held = [];
    for (const entry of held) {
      if ('end' in entry) {
        this.endQueued = false;
        this.writeEnd(entry.end);
        return;
      }
      if (this.matches(entry.match)) {
        this.part(entry.payload);
      }
      if (this.over) {
        return;
      }
    }
  }

  /** The admission failed: the refusal is the one `ReplyEnd`, and what was held is dropped. */
  refuse(error: WireError): void {
    if (this.over) {
      return;
    }
    this.over = true;
    this.endQueued = false;
    this.held = [];
    this.writeEnd(error);
  }

  /**
   * Ends the subscription with a clean `ReplyEnd` (the emitter completed) or a failure. Before the
   * admission the end is queued, not written, and the subscription stays open to no more updates;
   * `admit` writes it. After the admission it is the one terminal message.
   */
  end(error?: WireError): boolean {
    if (this.over || this.endQueued) {
      return false;
    }
    if (!this.admitted) {
      this.endQueued = true;
      this.held.push({ end: error });
      return true;
    }
    this.over = true;
    this.held = [];
    return this.writeEnd(error);
  }

  /** The hub cancelled it, or its stream is gone: nothing more is written, whatever is held. */
  cancel(): void {
    this.over = true;
    this.endQueued = false;
    this.held = [];
  }

  private matches(match: SubscriptionMatch | undefined): boolean {
    if (match === undefined) {
      return true;
    }
    try {
      return Boolean(match(this.query));
    } catch {
      return false;
    }
  }

  private part(payload: Uint8Array): boolean {
    if (this.over) {
      return false;
    }
    this.seq += 1;
    try {
      this.connection.send(
        ClientMessage.create({
          message: { $case: 'part', part: ReplyPart.create({ requestId: this.id, seq: BigInt(this.seq), payload }) },
        }),
      );
      return true;
    } catch {
      this.over = true;
      return false;
    }
  }

  private writeEnd(error: WireError | undefined): boolean {
    this.over = true;
    this.endQueued = false;
    this.held = [];
    try {
      this.connection.send(
        ClientMessage.create({
          message: {
            $case: 'end',
            end: ReplyEnd.create({ requestId: this.id, parts: this.seq, ...(error === undefined ? {} : { error }) }),
          },
        }),
      );
      return true;
    } catch {
      return false;
    }
  }
}

/** The subscriptions one instance serves, over every hub stream, up to the instance's limit. */
class ServedSubscriptions {
  private readonly byId = new Map<string, ServedSubscription>();

  constructor(
    private readonly max: number,
    private readonly changed: () => void = () => {},
  ) {}

  get size(): number {
    return this.byId.size;
  }

  /** Registers a target when its request is read: the duplicate id and the limit are decided here. */
  register(
    id: string,
    type: string,
    connection: RegisteredConnection,
    query: unknown,
    decoded: boolean,
  ): { readonly subscription: ServedSubscription } | { readonly refusal: Refusal } {
    if (this.byId.has(id)) {
      return { refusal: { code: WireErrorCode.INVALID_REQUEST, message: `subscription ${id} is already open` } };
    }
    if (this.byId.size >= this.max) {
      return {
        refusal: {
          code: WireErrorCode.RESOURCE_EXHAUSTED,
          message: `subscription limit (${this.max}) reached`,
        },
      };
    }
    const subscription = new ServedSubscription(id, type, connection, query, decoded);
    this.byId.set(id, subscription);
    this.changed();
    return { subscription };
  }

  /** True while any open subscription target sits on `connection`: the stream carries in-flight work. */
  busyOn(connection: RegisteredConnection): boolean {
    for (const subscription of this.byId.values()) {
      if (subscription.connection === connection) {
        return true;
      }
    }
    return false;
  }

  /** One update for every open subscription of `type` its match accepts; the number it reached. */
  offer(type: string, match: SubscriptionMatch | undefined, payload: Uint8Array): number {
    let reached = 0;
    for (const subscription of [...this.byId.values()]) {
      if (subscription.type === type && subscription.offer(match, payload)) {
        reached += 1;
      }
    }
    return reached;
  }

  /** Ends every open subscription of `type` its match accepts with a clean `ReplyEnd`. */
  endMatching(type: string, match: SubscriptionMatch | undefined): number {
    let ended = 0;
    for (const subscription of [...this.byId.values()]) {
      if (subscription.type !== type || !matchesSubscription(subscription, match)) {
        continue;
      }
      this.byId.delete(subscription.id);
      subscription.end();
      this.changed();
      ended += 1;
    }
    return ended;
  }

  /** Ends every open subscription of `type` its match accepts with the failure `error`. */
  failMatching(type: string, match: SubscriptionMatch | undefined, error: unknown): number {
    let ended = 0;
    for (const subscription of [...this.byId.values()]) {
      if (subscription.type !== type || !matchesSubscription(subscription, match)) {
        continue;
      }
      this.byId.delete(subscription.id);
      subscription.end(subscriptionFailure(subscription.id, error));
      this.changed();
      ended += 1;
    }
    return ended;
  }

  /**
   * Ends a target with the refusal its admission decided. The subscription object is passed, not
   * looked up by id: an end queued before the admission removes it from the map, and the admission
   * still has to answer (a refusal wins over the queued clean end; a cancelled target is silent).
   */
  refuse(subscription: ServedSubscription, error: WireError): boolean {
    this.byId.delete(subscription.id);
    subscription.refuse(error);
    this.changed();
    return true;
  }

  /** The hub cancelled a target: nothing more is written for it. False when there is none. */
  cancel(id: string): boolean {
    const subscription = this.byId.get(id);
    if (subscription === undefined) {
      return false;
    }
    this.byId.delete(id);
    subscription.cancel();
    this.changed();
    return true;
  }

  /** The stream a target arrived on is gone (the hub forgot it with the session): drop them all. */
  streamLost(connection: RegisteredConnection): number {
    let dropped = 0;
    for (const subscription of [...this.byId.values()]) {
      if (subscription.connection !== connection) {
        continue;
      }
      this.byId.delete(subscription.id);
      subscription.cancel();
      this.changed();
      dropped += 1;
    }
    return dropped;
  }

  /** Completes every subscription cleanly (the shutdown) before the stream half-closes. */
  endAll(): number {
    const all = [...this.byId.values()];
    this.byId.clear();
    for (const subscription of all) {
      subscription.end();
    }
    if (all.length > 0) {
      this.changed();
    }
    return all.length;
  }
}

/** True when a subscription's query passes `match`; a throwing match accepts none. */
function matchesSubscription(subscription: ServedSubscription, match: SubscriptionMatch | undefined): boolean {
  if (match === undefined) {
    return true;
  }
  try {
    return Boolean(match(subscription.query));
  } catch {
    return false;
  }
}

/**
 * The `Error` a subscription's `fail` ends one target with: always `HANDLER_ERROR` (the protocol's
 * code for an emitter's failure), with the target's id, its message on one line and, when the
 * failure was a `HANDLER_ERROR`, its details.
 */
function subscriptionFailure(id: string, error: unknown): WireError {
  const failure = errorToWire(id, error);
  if (failure.code !== WireErrorCode.HANDLER_ERROR) {
    failure.code = WireErrorCode.HANDLER_ERROR;
    failure.details = new Uint8Array();
  }
  return failure;
}

/**
 * The handle a subscription handler returns (`app.subscriptionQueryHandler()`): `emit` pushes one update
 * to every served subscription of its type whose query the match accepts, `complete` ends them with
 * a clean `ReplyEnd`, and `fail` ends them with a failure (always `HANDLER_ERROR`). Each returns how
 * many subscriptions it reached. A match that throws skips that subscription.
 */
export interface Updates<Query, Update> {
  /** Pushes one update; the value is encoded as the handler's update type, which a bad value refuses. */
  emit(match: ((query: Query) => boolean) | undefined, update: Update): number;
  /** Ends every matching subscription with a clean `ReplyEnd`. */
  complete(match?: (query: Query) => boolean): number;
  /** Ends every matching subscription with `HANDLER_ERROR` and the error's message. */
  fail(match: ((query: Query) => boolean) | undefined, error: unknown): number;
}

class SubscriptionUpdates implements Updates<unknown, unknown> {
  constructor(
    private readonly type: string,
    private readonly encodeUpdate: (update: unknown) => Uint8Array,
    private readonly offerUpdate: (type: string, match: SubscriptionMatch | undefined, payload: Uint8Array) => number,
    private readonly completeAll: (type: string, match: SubscriptionMatch | undefined) => number,
    private readonly failAll: (type: string, match: SubscriptionMatch | undefined, error: unknown) => number,
  ) {}

  emit(match: SubscriptionMatch | undefined, update: unknown): number {
    const payload = this.encodeUpdate(update);
    return this.offerUpdate(this.type, match, payload);
  }

  complete(match?: SubscriptionMatch): number {
    return this.completeAll(this.type, match);
  }

  fail(match: SubscriptionMatch | undefined, error: unknown): number {
    return this.failAll(this.type, match, error);
  }
}

interface PendingGather {
  readonly id: string;
  readonly type: string;
  readonly connection: RegisteredConnection;
  timer: ClockTimer | undefined;
  readonly signal: AbortSignal | undefined;
  onAbort: (() => void) | undefined;
  /** One part arrived, in order. */
  readonly push: (part: ReplyPart) => void;
  /** The gather ended cleanly. */
  readonly end: (end: ReplyEnd) => void;
  /** The gather failed as a whole (a hub error, a timeout, an abort or a lost stream). */
  readonly fail: (error: unknown) => void;
}

/** One opened streaming query: its frame queue, its local guards and how a part decodes. */
interface StreamHandle {
  readonly stream: OutboundStream;
  /** The guard of the wait for the first part: twice the hub's bound plus the margin. */
  readonly firstGuard: number;
  /** The guard of the wait for every later part: the hub's bound plus the margin. */
  readonly guard: number;
  readonly decode: (part: ReplyPart) => unknown;
  /** Forgets the stream in the app: nothing more is routed to it. */
  close(): void;
  /** A first frame already read before the handle was returned (the retry stops at the first part). */
  first?: StreamEvent;
}

/**
 * The async iterable `app.queries.stream()` returns: nothing is sent until the first `next()`, the items
 * come under the credit this library grants, and leaving the loop (a `break`, `return()`, an abort
 * or `await using`) cancels the stream at the hub when it has not ended.
 */
class ReplyStream<T> implements AsyncIterableIterator<T> {
  private handle: StreamHandle | undefined;
  private started = false;
  private finished = false;
  private received = 0;
  private onAbort: (() => void) | undefined;
  /** Cancels the opening attempt when the caller stops the stream before its first part. */
  private readonly opening = new AbortController();

  constructor(
    private readonly type: string,
    private readonly signal: AbortSignal | undefined,
    private readonly open: (signal: AbortSignal) => Promise<StreamHandle>,
  ) {}

  [Symbol.asyncIterator](): AsyncIterableIterator<T> {
    return this;
  }

  async next(): Promise<IteratorResult<T>> {
    if (this.finished) {
      return { done: true, value: undefined };
    }
    try {
      if (!this.started) {
        this.started = true;
        const openSignal =
          this.signal === undefined ? this.opening.signal : AbortSignal.any([this.signal, this.opening.signal]);
        this.handle = await this.open(openSignal);
        if (this.signal !== undefined) {
          const onAbort = () => this.handle?.stream.cancel('collector cancelled');
          this.onAbort = onAbort;
          this.signal.addEventListener('abort', onAbort, { once: true });
        }
      }
      const handle = this.handle as StreamHandle;
      for (;;) {
        let event: StreamEvent | 'timeout';
        if (this.received === 0 && handle.first !== undefined) {
          event = handle.first;
          handle.first = undefined;
        } else {
          event = await handle.stream.next(this.received === 0 ? handle.firstGuard : handle.guard, this.signal);
        }
        if (event === 'timeout') {
          handle.stream.cancel('no part within the local guard');
          throw new MessageTimeoutError(this.type);
        }
        switch (event.kind) {
          case 'aborted':
            handle.stream.cancel('collector cancelled');
            throw new CancelledError('the stream was cancelled');
          case 'lost':
            throw new OutcomeUnknownError(`the hub stream ended before '${this.type}' ended`);
          case 'error':
            throw errorFromWire(this.type, event.error);
          case 'part': {
            const seq = Number(event.part.seq);
            const expected = this.received + 1;
            if (seq !== expected) {
              const reason =
                seq > expected
                  ? `stream ${this.type} lost ${seq - expected} part(s)`
                  : `stream ${this.type} part seq ${seq} out of order (expected ${expected})`;
              handle.stream.cancel(reason);
              throw new InvalidRequestError(reason);
            }
            if (event.part.error !== undefined) {
              throw errorFromWire(this.type, event.part.error);
            }
            let value: T;
            try {
              value = handle.decode(event.part) as T;
            } catch (error) {
              handle.stream.cancel(`collector failed: ${messageOf(error)}`);
              throw error;
            }
            this.received = seq;
            handle.stream.consumed();
            return { done: false, value };
          }
          case 'end':
            handle.stream.markEnded();
            if (event.end.error !== undefined) {
              throw errorFromWire(this.type, event.end.error);
            }
            if (event.end.parts > this.received) {
              // The stream ended cleanly short of the parts it counts: a loss the seq check could
              // not see. The hub already ended it, so no Cancel is written (as Go and Python).
              throw new InvalidRequestError(`stream ${this.type} lost ${event.end.parts - this.received} part(s)`);
            }
            this.finish();
            return { done: true, value: undefined };
        }
      }
    } catch (error) {
      this.finish();
      throw error;
    }
  }

  async return(): Promise<IteratorResult<T>> {
    if (this.handle !== undefined && !this.finished) {
      this.handle.stream.cancel('collector cancelled');
    }
    this.opening.abort(new CancelledError('the stream was cancelled'));
    this.finish();
    return { done: true, value: undefined };
  }

  async throw(error?: unknown): Promise<IteratorResult<T>> {
    this.handle?.stream.cancel('collector cancelled');
    this.opening.abort(new CancelledError('the stream was cancelled'));
    this.finish();
    throw error;
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.return();
  }

  private finish(): void {
    this.finished = true;
    if (this.signal !== undefined && this.onAbort !== undefined) {
      this.signal.removeEventListener('abort', this.onAbort);
      this.onAbort = undefined;
    }
    this.handle?.close();
    this.handle?.stream.dispose();
  }
}

/**
 * An open subscription (`app.queries.subscribe()`): the initial result the hub delivered, then an async
 * iterator of the updates. Breaking out of the loop, `return()`, `cancel()`, an abort or
 * `await using` cancels the subscription at the hub when it has not ended.
 */
export interface Subscription<Initial, Update> extends AsyncIterableIterator<Update> {
  /** The initial result, decoded as the initial type. */
  readonly initial: Initial;
  /** Cancels the subscription at the hub at once; safe more than once. */
  cancel(): void;
}

/**
 * The updates of one subscription: the hub numbers its parts 1, 2, 3, ... (1 is the initial
 * result), so a gap is a part the hub dropped. There is no idle timeout after the initial result:
 * a quiet subscription is not a broken one.
 */
class UpdateSubscription<Initial, Update> implements Subscription<Initial, Update> {
  private finished = false;
  private received = 1;
  private onAbort: (() => void) | undefined;

  constructor(
    readonly initial: Initial,
    private readonly type: string,
    private readonly stream: OutboundStream,
    private readonly decode: (part: ReplyPart) => Update,
    private readonly signal: AbortSignal | undefined,
    private readonly close: () => void,
  ) {
    if (signal !== undefined) {
      const onAbort = () => {
        this.stream.cancel('subscriber cancelled');
        this.stream.push({ kind: 'aborted' });
      };
      this.onAbort = onAbort;
      signal.addEventListener('abort', onAbort, { once: true });
    }
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<Update> {
    return this;
  }

  async next(): Promise<IteratorResult<Update>> {
    if (this.finished) {
      return { done: true, value: undefined };
    }
    try {
      for (;;) {
        const event = await this.stream.next(undefined, this.signal);
        if (event === 'timeout') {
          // No idle guard exists for a subscription; this is unreachable.
          throw new MessageTimeoutError(this.type);
        }
        switch (event.kind) {
          case 'aborted':
            this.stream.cancel('subscriber cancelled');
            throw new CancelledError('the subscription was cancelled');
          case 'lost':
            throw new OutcomeUnknownError(`the hub stream ended before the subscription to '${this.type}' ended`);
          case 'error':
            throw errorFromWire(this.type, event.error);
          case 'part': {
            const seq = Number(event.part.seq);
            const expected = this.received + 1;
            if (seq !== expected) {
              const reason =
                seq > expected
                  ? `subscription ${this.type} lost ${seq - expected} part(s)`
                  : `subscription ${this.type} part seq ${seq} out of order (expected ${expected})`;
              this.stream.cancel(reason);
              throw new InvalidRequestError(reason);
            }
            if (event.part.error !== undefined) {
              throw errorFromWire(this.type, event.part.error);
            }
            let update: Update;
            try {
              update = this.decode(event.part);
            } catch (error) {
              this.stream.cancel(`subscriber failed: ${messageOf(error)}`);
              throw error;
            }
            this.received = seq;
            this.stream.consumed();
            return { done: false, value: update };
          }
          case 'end':
            this.stream.markEnded();
            if (event.end.error !== undefined) {
              throw errorFromWire(this.type, event.end.error);
            }
            if (event.end.parts > this.received) {
              // A clean end short of the parts it counts: a loss, and no Cancel (the hub ended it).
              throw new InvalidRequestError(
                `subscription ${this.type} lost ${event.end.parts - this.received} part(s)`,
              );
            }
            this.finish();
            return { done: true, value: undefined };
        }
      }
    } catch (error) {
      this.finish();
      throw error;
    }
  }

  async return(): Promise<IteratorResult<Update>> {
    this.cancel();
    return { done: true, value: undefined };
  }

  async throw(error?: unknown): Promise<IteratorResult<Update>> {
    this.cancel();
    throw error;
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.cancel();
  }

  /** Cancels the subscription at the hub when it has not ended; safe more than once. */
  cancel(): void {
    if (this.finished) {
      return;
    }
    this.stream.cancel('subscriber cancelled');
    this.finish();
  }

  private finish(): void {
    this.finished = true;
    if (this.signal !== undefined && this.onAbort !== undefined) {
      this.signal.removeEventListener('abort', this.onAbort);
      this.onAbort = undefined;
    }
    this.close();
    this.stream.dispose();
  }
}

type AppState = 'new' | 'starting' | 'started' | 'stopping' | 'stopped';

type HandlerPayload<Definition extends MessageDefinitionLike> = t.InferShape<Definition['shape']>;

/**
 * Watches the event loop for a block longer than one heartbeat interval and warns once, naming the
 * measured delay. A handler that blocks the loop starves the heartbeat and the event consumer
 * (Review Focus 5); the warning is the operator's sign that a handler is doing synchronous work.
 *
 * The histogram is read on a `Clock` timer so a test drives it without real time, and it is
 * disabled on `stop`: no timer and no histogram outlives the app. The threshold is the smallest
 * heartbeat interval among the live hubs, and the protocol's default when none is connected. It
 * runs for every app with a hub, and for a hubless app that consumes events: a hubless service
 * with neither a heartbeat nor a consumer has nothing for a block to starve, so it does not watch.
 */
class EventLoopWatch {
  private readonly clock: Clock;
  private readonly thresholdMs: () => number;
  private histogram: ELDHistogram | undefined;
  private timer: ClockTimer | undefined;
  private warned = false;

  constructor(clock: Clock, thresholdMs: () => number) {
    this.clock = clock;
    this.thresholdMs = thresholdMs;
  }

  start(): void {
    if (this.histogram !== undefined) {
      return;
    }
    this.histogram = monitorEventLoopDelay({ resolution: EVENT_LOOP_RESOLUTION_MS });
    this.histogram.enable();
    this.schedule();
  }

  stop(): void {
    const histogram = this.histogram;
    this.histogram = undefined;
    if (this.timer !== undefined) {
      this.clock.clearTimeout(this.timer);
      this.timer = undefined;
    }
    histogram?.disable();
  }

  private schedule(): void {
    try {
      this.timer = this.clock.setTimeout(() => {
        this.timer = undefined;
        this.check();
        if (this.histogram !== undefined) {
          this.schedule();
        }
      }, EVENT_LOOP_CHECK_MS);
    } catch {
      // A diagnostic must not fail the app: a clock seam that refuses the timer turns the watch off.
      this.stop();
    }
  }

  private check(): void {
    const histogram = this.histogram;
    if (histogram === undefined) {
      return;
    }
    const delayMs = histogram.max / 1e6;
    histogram.reset();
    const threshold = this.thresholdMs();
    if (this.warned || !Number.isFinite(delayMs) || !(delayMs > threshold)) {
      return;
    }
    this.warned = true;
    process.emitWarning(
      `the event loop was blocked for ${durationText(delayMs)}, longer than the ${durationText(threshold)} heartbeat interval: a handler that blocks this long starves the heartbeat and the event consumer`,
      { code: 'SNODRA_EVENT_LOOP' },
    );
  }
}

class Slots {
  private available: number;
  private readonly waiters: (() => void)[] = [];

  constructor(count: number) {
    this.available = count;
  }

  async acquire(): Promise<void> {
    if (this.available > 0) {
      this.available -= 1;
      return;
    }
    await new Promise<void>((resolve) => {
      this.waiters.push(resolve);
    });
  }

  release(): void {
    const next = this.waiters.shift();
    if (next === undefined) {
      this.available += 1;
    } else {
      next();
    }
  }
}

/** Options `processorControl.pause` and `processorControl.resume` accept. */
export interface ProcessorPauseOptions {
  /**
   * Aborts the wait. An already-aborted signal refuses the call before anything is written; an
   * abort while the store write is in flight ends the wait, and the write may still be kept (the
   * store port takes no signal).
   */
  readonly signal?: AbortSignal;
  /** How long the message store's write may take before the call gives up (default 5 s). */
  readonly timeoutMs?: number;
}

let prepareFixtureStage: (app: App) => SagaStage;

/**
 * @internal The saga fixture's seam (`snodra-messaging/testing`): a hubless app that registers
 * `definition` as `app.saga` does and returns the production saga stage it would run, over `store`
 * and `clock`, with one attempt per step. The app is never started: no hub, no consumer, no relay,
 * no scheduler and no timer. The package's entry point does not export it.
 */
export function sagaFixtureStage(
  definition: SagaDefinition<unknown>,
  stores: { readonly store: MessageStore; readonly eventStore: EventStore },
  clock: Clock,
): SagaStage {
  const app = new App(
    { serviceName: 'saga-fixture', hubAddress: '', sagasEnabled: true, sagasMaxAttempts: 1 },
    { store: stores.store, eventStore: stores.eventStore, clock },
  );
  app.saga(definition);
  // What `start()` would hand the store before anything reads or writes it.
  if (isStoreLifecycle(stores.store)) stores.store.useClock(() => clock.now());
  return prepareFixtureStage(app);
}

/**
 * One service instance on one hub: it registers the command and query types it handles, serves
 * the requests the hub forwards, and sends commands and queries through the same stream.
 *
 * Handlers receive the decoded payload and a `HandlerContext`; a send made inside a handler
 * carries the handled request's correlation id through `AsyncLocalStorage`. The app reconnects
 * with the protocol's jittered backoff and returns one flow-control permit to the hub for every
 * request it finishes. `shutdown()` follows the reference order: the empty `Register` and its ack wait
 * first, then the handlers in flight finish with their replies still going out (aborted at the
 * 5 s bound), then the heartbeat stops and the stream is half-closed, and only then do the calls
 * still waiting fail.
 */
export class App {
  static {
    prepareFixtureStage = (app) => {
      app.prepareSagaStage();
      if (app.sagaStage === undefined) throw new SagaError('the saga fixture could not build the saga stage');
      return app.sagaStage;
    };
  }

  private readonly settings: ResolvedSettings;
  private readonly clock: Clock;
  private readonly telemetry: ReturnType<typeof guardedTelemetry>;
  private readonly store: MessageStore | undefined;
  private readonly eventStore: EventStore | undefined;
  private readonly random: (() => number) | undefined;
  private readonly dial: (target: string) => HubStream;
  private readonly resolve: ((name: string, port: number) => Promise<readonly string[]>) | undefined;
  private readonly clientVersion: string;
  private readonly credentials: CredentialProvider;
  private readonly transport: HubTransport;
  private readonly identities: IdentityResolver;
  /** True when forwarded tokens are verified (a JWKS or a test verifier is configured). */
  private readonly verifies: boolean;
  private readonly clients = new Set<HubClient>();
  private readonly slots: Slots;
  private readonly notices: NoticeLane;

  private readonly handlers = new Map<string, HandlerEntry>();
  private hasIdempotentHandlers = false;
  private externalCalls: ExternalCallStore | undefined;
  private readonly idempotentWork = new IdempotentWork();
  private readonly sagas: SagaRegistry;
  private readonly eventRegistry: EventRegistry;
  /** The reset handlers by processor (level 3); the control plane's reset execute reads them. */
  private readonly resets: ResetRegistry;
  private readonly commandTypes: string[] = [];
  private readonly queryTypes: string[] = [];
  private readonly sharedQueryTypes: string[] = [];
  private readonly subscriptionQueryTypes: string[] = [];
  private readonly pending = new Map<string, PendingCall>();
  private readonly gathers = new Map<string, PendingGather>();
  private readonly outboundStreams = new Map<string, OutboundStream>();
  private readonly servedStreams = new Map<string, ServedStream>();
  private readonly subscriptions: ServedSubscriptions;
  private readonly active = new Map<string, ActiveHandler>();
  private readonly inflight = new Set<Promise<void>>();
  private readonly stopWaiters = new Set<() => void>();
  private certTimer: ClockTimer | undefined;
  private readonly certStop = new AbortController();
  private certDelayedGeneration: number | undefined;
  private certAbandonedGeneration: number | undefined;
  private certCheckProblem: string | undefined;

  private pool: HubPool | undefined;
  private controlPlane: ProcessorControlPlane | undefined;
  private sagaStage: SagaStage | undefined;
  private sagaRelay: SagaDispatchRelay | undefined;
  private sagaDeadlines: SagaDeadlineScheduler | undefined;
  /** Kept after stop, so a deadline handler still running then cannot stop its own app. */
  private readonly deadlineSchedulers: SagaDeadlineScheduler[] = [];
  private sagaGauges: SagaGaugeSampler | undefined;
  private readonly sagaStop = new AbortController();
  private ingress: ExternalIngress | undefined;
  private readonly externalSources: ExternalSource[] = [];
  private sourceReaders: ExternalSources | undefined;

  private readonly sagaAdmin = sagaFailureAdministration(
    () => {
      if (this.store === undefined) throw new ConfigurationError('saga failure administration needs a message store');
      const failures = this.store.sagas.failures;
      this.requireStartedForSagaFailures();
      return failures;
    },
    async (failure, signal, abandon) => {
      if (this.sagaStage === undefined) {
        throw new InvalidRequestError(`saga type '${failure.sagaType}' does not run in this app`);
      }
      return this.sagaStage.reapply(failure, signal, abandon);
    },
    () => this.requireStartedForSagaFailures(),
    () => this.clock,
  );

  /** The administration of parked saga events. Its operations require a started app. */
  readonly sagaFailures: SagaFailures = this.sagaAdmin.api;

  /** Commands: `send`. */
  readonly commands: CommandBus;
  /** Queries: `send`, `scatterGather`, `scatterGatherStream`, `stream` and `subscribe`. */
  readonly queries: QueryBus;
  /** Events: `publish` through the outbox. */
  readonly events: EventBus;
  /** The administration of the instance's dead letters: `list`, `get`, `count`, `retry`, `retryAll`, `discard`. */
  readonly deadLetters: DeadLetterAdmin;
  /** Pauses and resumes the service's event processors from code. */
  readonly processorControl: ProcessorControl;
  private relay: OutboxRelay | undefined;
  private relayStop: AbortController | undefined;
  private relayTask: Promise<void> | undefined;
  private readonly consumers: EventConsumer[] = [];
  private backgroundStop: AbortController | undefined;
  private backgroundTask: Promise<void> | undefined;
  private delayWatch: EventLoopWatch | undefined;
  private outboxSeq = 0;
  private state: AppState = 'new';
  private startPromise: Promise<void> | undefined;
  private stopPromise: Promise<void> | undefined;
  private refreshesSent = 0;
  private unsubscribeCredentials: (() => void) | undefined;

  constructor(settings: AppSettingsInput);
  /** @internal */
  constructor(settings: AppSettingsInput, options: InternalAppOptions);
  constructor(settings: AppSettingsInput, options: AppOptions);
  constructor(settings: AppSettingsInput, options: AppOptions | InternalAppOptions = {}) {
    this.settings = resolveSettings(settings);
    if (options.store !== undefined) {
      checkStoreRetentions(this.settings, options.store);
    }
    this.sagas = new SagaRegistry(this.settings.sagasEnabled);
    this.eventRegistry = new EventRegistry(this.sagas);
    this.resets = new ResetRegistry(this.eventRegistry);
    this.clock = (options as InternalAppOptions).clock ?? systemClock;
    // A telemetry implementation that throws must not fail a call, a handler or a send: every
    // method is isolated, and the first failure is warned about once (`guardedTelemetry`).
    this.telemetry = guardedTelemetry(options.telemetry ?? noTelemetry);
    this.store = options.store;
    this.eventStore = options.eventStore;
    const seams = options as InternalAppOptions;
    this.random = seams.random;
    this.resolve = seams.resolve;
    this.clientVersion = clientVersionOf(seams.packageVersion ?? PACKAGE_VERSION);
    this.slots = new Slots(this.settings.maxConcurrentHandlers);
    if (options.onNotice !== undefined && typeof options.onNotice !== 'function') {
      throw new ConfigurationError('onNotice must be a function taking a Notice');
    }
    this.notices = new NoticeLane(options.onNotice, { clock: this.clock });
    this.subscriptions = new ServedSubscriptions(this.settings.maxSubscriptions, () => {
      this.pool?.inFlightChanged();
    });
    // The credential's files are checked here, before anything dials: a configured secret that is
    // not there is a deployment error, not a stream of failed fetches.
    this.credentials = buildCredentials(
      this.settings,
      this.clock,
      this.random ?? Math.random,
      seams.tokenHttp,
      (result) => this.telemetry.tokenFetched(result),
    );
    // The TLS material is checked here too: a client certificate that cannot be used is a
    // deployment error before any dial.
    this.transport = buildHubTransport(
      this.settings,
      () => this.clock.now(),
      seams.tlsSeams,
      () => this.telemetry.certificateRotated(),
    );
    const verifier =
      seams.identity ??
      (this.settings.jwksUrl === undefined || this.settings.issuer === undefined
        ? undefined
        : jwksVerifier({
            url: this.settings.jwksUrl,
            issuer: this.settings.issuer,
            rolesClaim: this.settings.rolesClaim,
            now: () => this.clock.now(),
            ...(seams.jwksHttp === undefined ? {} : { http: seams.jwksHttp }),
          }));
    this.verifies = verifier !== undefined;
    this.identities = identityResolver(verifier);
    this.dial = seams.dial ?? ((target) => this.dialHub(target));
    this.commands = new CommandBus(this);
    this.queries = new QueryBus(this);
    this.events = new EventBus(this);
    this.deadLetters = new DeadLetterAdmin({
      store: this.store,
      registry: this.eventRegistry,
      clock: this.clock,
      decode: decodeMessageValue,
      deadLetterMode: this.settings.deadLetterMode,
      requireStarted: () => {
        if (this.state !== 'started') {
          throw new InvalidRequestError(`dead letter administration requires a started app; the app is ${this.state}`);
        }
      },
    });
    this.processorControl = {
      pause: (processor, options = {}) => this.setProcessorPaused('processorControl.pause', processor, true, options),
      resume: (processor, options = {}) =>
        this.setProcessorPaused('processorControl.resume', processor, false, options),
    };
  }

  /**
   * The production dial: one fresh channel per attempt and per hub, with the TLS material read now
   * (a renewed client certificate is also rolled over on the heartbeat tick). The channel is closed
   * when its stream ends.
   */
  private dialHub(target: string): HubStream {
    const channelCredentials = this.transport.channelCredentials();
    const channelOptions = this.transport.channelOptions();
    const client =
      channelOptions === undefined
        ? new HubClient(target, channelCredentials)
        : new HubClient(target, channelCredentials, channelOptions);
    this.clients.add(client);
    const stream = client.connect();
    stream.once('close', () => {
      this.clients.delete(client);
      client.close();
    });
    return stream;
  }

  private closeClients(): void {
    for (const client of this.clients) {
      client.close();
    }
    this.clients.clear();
  }

  /**
   * Registers the handler of a command type. The handler receives the decoded payload and its
   * context and returns the reply value. Registration is closed once `start()` is called.
   */
  commandHandler<RequestDefinition extends MessageDefinitionLike, ReplyDefinition extends MessageDefinitionLike>(
    request: RequestDefinition,
    reply: ReplyDefinition,
    handler: (payload: HandlerPayload<RequestDefinition>, context: HandlerContext) => unknown,
    options: CommandHandlerOptions = {},
  ): void {
    this.registerCommand(request, reply, handler, options, false);
  }

  /** Registers a command adapter whose external call is recorded and replayed by key. */
  idempotentCommandHandler<
    RequestDefinition extends MessageDefinitionLike,
    ReplyDefinition extends MessageDefinitionLike,
  >(
    request: RequestDefinition,
    reply: ReplyDefinition,
    handler: (payload: HandlerPayload<RequestDefinition>, context: HandlerContext) => unknown,
    options: CommandHandlerOptions & IdempotencyOptions<HandlerPayload<RequestDefinition>> = {},
  ): void {
    if (this.state !== 'new') throw new RegistrationClosedError();
    if (typeof handler !== 'function') throw new TypeError('an idempotent command handler must be a function');
    this.registerCommand(
      request,
      reply,
      this.externalAdapter(request.type, handler, options, reply as unknown as MessageDefinition),
      options,
      true,
    );
    this.hasIdempotentHandlers = true;
  }

  private registerCommand<
    RequestDefinition extends MessageDefinitionLike,
    ReplyDefinition extends MessageDefinitionLike,
  >(
    request: RequestDefinition,
    reply: ReplyDefinition,
    handler: (payload: HandlerPayload<RequestDefinition>, context: HandlerContext) => unknown,
    options: CommandHandlerOptions,
    idempotentCommand: boolean,
  ): void {
    // A JavaScript caller can still pass `true`; the type refuses it at the call site.
    if ((options as HandlerOptions).shared === true) {
      throw new TypeError('commands are never shared: shared applies to a query');
    }
    this.register(
      'command',
      request as unknown as MessageDefinition,
      reply as unknown as MessageDefinition,
      handler as unknown as (payload: unknown, context: HandlerContext) => unknown,
      false,
      guardsOf(options.guard),
      { idempotent: idempotentCommand },
    );
  }

  /** Registers the handler of a point query type, as `commandHandler` does for a command. */
  queryHandler<RequestDefinition extends MessageDefinitionLike, ReplyDefinition extends MessageDefinitionLike>(
    request: RequestDefinition,
    reply: ReplyDefinition,
    handler: (payload: HandlerPayload<RequestDefinition>, context: HandlerContext) => unknown,
    options: HandlerOptions = {},
  ): void {
    this.register(
      'query',
      request as unknown as MessageDefinition,
      reply as unknown as MessageDefinition,
      handler as unknown as (payload: unknown, context: HandlerContext) => unknown,
      options.shared === true,
      guardsOf(options.guard),
    );
  }

  /**
   * Registers the handler of a streaming query type: an async generator (or iterator) whose items
   * are written as the request's `ReplyPart`s, numbered 1, 2, 3, ..., under the caller's credit,
   * then one `ReplyEnd`. The request holds its handler slot and its permit until the stream ends.
   * A unary request of the type is answered `INVALID_REQUEST` naming the mode to use.
   */
  streamingQueryHandler<RequestDefinition extends MessageDefinitionLike, ItemDefinition extends MessageDefinitionLike>(
    request: RequestDefinition,
    item: ItemDefinition,
    handler: (
      payload: HandlerPayload<RequestDefinition>,
      context: HandlerContext,
    ) => AsyncIterable<unknown> | AsyncIterator<unknown>,
    options: HandlerOptions = {},
  ): void {
    this.register(
      'stream',
      request as unknown as MessageDefinition,
      item as unknown as MessageDefinition,
      () => undefined,
      options.shared === true,
      guardsOf(options.guard),
      {
        stream: handler as unknown as (
          payload: unknown,
          context: HandlerContext,
        ) => AsyncIterable<unknown> | AsyncIterator<unknown>,
      },
    );
  }

  /**
   * Registers the handler of a subscription query type: `handler` answers the initial result
   * (`<id>#0`, an ordinary unary request) and the returned `Updates` pushes the updates to every
   * subscription this instance serves. The type is declared in `Register.subscription_query_types`
   * on every `Register`, so the hub serves it in mode `SUBSCRIPTION` only. A subscription takes no
   * permit and no handler slot; it ends with a clean `ReplyEnd` when `complete` runs, when the hub
   * cancels it, or at the shutdown, which completes every one before the half-close.
   */
  subscriptionQueryHandler<
    RequestDefinition extends MessageDefinitionLike,
    InitialDefinition extends MessageDefinitionLike,
    UpdateDefinition extends MessageDefinitionLike,
  >(
    request: RequestDefinition,
    types: { readonly initial: InitialDefinition; readonly update: UpdateDefinition },
    handler: (
      payload: HandlerPayload<RequestDefinition>,
      context: HandlerContext,
    ) => HandlerPayload<InitialDefinition> | Promise<HandlerPayload<InitialDefinition>>,
    options: HandlerOptions = {},
  ): Updates<HandlerPayload<RequestDefinition>, HandlerPayload<UpdateDefinition>> {
    if (types === null || typeof types !== 'object' || types.initial === undefined || types.update === undefined) {
      throw new TypeError('a subscription handler needs its initial and update message definitions');
    }
    this.register(
      'subscription',
      request as unknown as MessageDefinition,
      types.initial as unknown as MessageDefinition,
      handler as unknown as (payload: unknown, context: HandlerContext) => unknown,
      options.shared === true,
      guardsOf(options.guard),
      { update: types.update as unknown as MessageDefinition },
    );
    const updates = new SubscriptionUpdates(
      request.type,
      (update) => encodeMessageValue(types.update as unknown as MessageDefinition, update),
      (type, match, payload) => this.subscriptions.offer(type, match, payload),
      (type, match) => this.subscriptions.endMatching(type, match),
      (type, match, error) => this.subscriptions.failMatching(type, match, error),
    );
    return updates as unknown as Updates<HandlerPayload<RequestDefinition>, HandlerPayload<UpdateDefinition>>;
  }

  /**
   * Registers the handler of one event type in one processor. The handler receives the decoded
   * event and the level-1 `HandlerContext`, filled from the delivered event: its correlation id
   * and headers, no caller (an event carries a `userId`, never a token), and a signal aborted at
   * shutdown. Registration is closed once `start()` is called.
   */
  eventHandler<Shape extends t.Shape>(
    definition: MessageDefinition<Shape>,
    handler: (payload: t.InferShape<Shape>, context: HandlerContext) => unknown,
    options: EventHandlerOptions = {},
  ): void {
    if (this.state !== 'new') {
      throw new RegistrationClosedError();
    }
    this.eventRegistry.add(
      definition as unknown as MessageDefinition,
      handler as unknown as (payload: unknown, context: HandlerContext) => unknown,
      options,
    );
  }

  /** Registers an event adapter in its processor, using an external-call record independent of stage 1. */
  idempotentEventHandler<Shape extends t.Shape>(
    definition: MessageDefinition<Shape>,
    handler: (payload: t.InferShape<Shape>, context: HandlerContext) => unknown,
    options: EventHandlerOptions & IdempotencyOptions<t.InferShape<Shape>> = {},
  ): void {
    if (this.state !== 'new') throw new RegistrationClosedError();
    if (typeof handler !== 'function') throw new TypeError('an idempotent event handler must be a function');
    this.eventHandler(definition, this.externalAdapter(definition.type, handler, options), options);
    this.hasIdempotentHandlers = true;
  }

  private externalAdapter<Value>(
    type: string,
    handler: (payload: Value, context: HandlerContext) => unknown,
    options: IdempotencyOptions<Value>,
    reply?: MessageDefinition,
  ): (payload: Value, context: HandlerContext) => Promise<Uint8Array> {
    return idempotent(
      {
        calls: () => {
          if (this.externalCalls === undefined)
            throw new ConfigurationError('idempotent handlers need a message store with external calls');
          return this.externalCalls;
        },
        clock: this.clock,
        leaseMs: this.settings.externalCallsLease,
        telemetry: this.telemetry,
        work: this.idempotentWork,
      },
      type,
      handler,
      options,
      reply,
    );
  }

  /**
   * Registers the partner source `name`: from `start()` to `shutdown()` one reader joins the provider's
   * subscription, translates each record and dispatches the event locally as `acceptExternal` does,
   * whatever `consumerEnabled` says. `name` is stable: it prefixes the dedupe ids
   * (`<name>:<dedupeKey>`, else `<name>:<segment>:<position>`). A blank name, surrounding spaces, a
   * reserved name (`processor`, `saga`, `ingress`, `failed`), a name registered twice, a provider
   * whose `name` differs and an app without a message store are refused with `ConfigurationError`.
   * Registration closes at `start()`.
   */
  externalSource(name: string, provider: ExternalSourceProvider, translator: ExternalTranslator): void {
    if (this.state !== 'new') throw new RegistrationClosedError();
    validateExternalSource(name, provider, translator, this.externalSources);
    if (this.store === undefined) {
      throw new ConfigurationError(
        `external source '${name}' needs a message store, which keeps its markers: pass store in AppOptions`,
      );
    }
    this.externalSources.push({ name, provider, translate: translator });
  }

  /**
   * The partner sources whose reader an error outside the translator and the handlers ended, sorted:
   * nothing reads them until the app is started again.
   */
  stoppedSources(): readonly string[] {
    return this.sourceReaders?.stoppedSources() ?? [];
  }

  /** Registers a saga in the default event processor. Registration closes at `start()`. */
  saga<State>(definition: SagaDefinition<State>): void {
    if (this.state !== 'new') throw new RegistrationClosedError();
    this.sagas.add(definition);
  }

  /**
   * Registers a reset handler: what a reset of one processor clears before its replay rebuilds the
   * rest. The handler runs before any marker or position moves, in registration order with the
   * processor's other reset handlers; it may fail, and the reset then stops with nothing moved.
   *
   * A reset handler exists to clear what a replay rebuilds, so its processor needs an event handler
   * (`ConfigurationError` otherwise, and for a name outside `[a-z0-9][a-z0-9-]{0,47}`).
   * `options.processingGroup` names the processor, as it does for `eventHandler`; absent is
   * `default`. Registration closes when the app starts, as every registration does.
   */
  resetHandler(handler: (reset: ResetContext) => unknown, options: { readonly processingGroup?: string } = {}): void {
    this.resets.add(options.processingGroup ?? 'default', handler);
  }

  /**
   * Pauses the event processor `processor` on every instance of the service: the pause is kept in
   * the message store (paused by `'local'`), this instance's consumer stops delivering at once
   * without leaving the processor's subscription, and the other instances follow within their
   * control poll. Idempotent.
   *
   * It is a runtime call: before `start()` and after `shutdown()` it refuses with an
   * `InvalidRequestError` naming the state, as `send` does, and a processor this instance does not
   * run (or has not started) refuses with an `InvalidRequestError` naming the processor. The store
   * write is bounded (`timeoutMs`, 5 s by default); a signal already aborted refuses before
   * anything is written, and one aborted during the write ends the wait (the pause may still be
   * kept — the port takes no signal, so the outcome is unknown, never sent-safe as a call is).
   */

  /**
   * Resumes the event processor `processor`: the stored pause is cleared and this instance
   * delivers again from where the pause stopped it; the other instances follow within their
   * control poll. Idempotent; refused as `processorControl.pause` is.
   */

  /**
   * Opens the connection and starts serving. It returns at once; the stream registers and
   * reconnects on its own. A second call returns the same promise; a call after `shutdown()` fails.
   */
  start(): Promise<void> {
    switch (this.state) {
      case 'new':
        this.state = 'starting';
        this.startPromise = this.doStart();
        return this.startPromise;
      case 'starting':
      case 'started':
        return this.startPromise as Promise<void>;
      case 'stopping':
        return Promise.reject(new RegistrationClosedError('the app is stopping'));
      case 'stopped':
        return Promise.reject(new RegistrationClosedError('the app was shut down'));
    }
  }

  /**
   * Stops serving and shuts the stream down in the reference order. A second call returns the same
   * promise. The empty `Register` is sent first (the hub stops routing here); handlers in flight
   * finish for at most 5 s and their replies still go out, then whatever remains is aborted through
   * its `signal`; the heartbeat stops and the stream half-closes; calls still waiting for an answer
   * then fail with `OutcomeUnknownError`.
   */
  shutdown(): Promise<void> {
    if (this.ingress?.inDelivery()) {
      return Promise.reject(new InvalidRequestError('stop the app outside its active ingress delivery'));
    }
    if (this.sagaAdmin.inRetryHandler()) {
      return Promise.reject(new SagaError('stop the app outside its saga failure retry handler'));
    }
    if (this.deadlineSchedulers.some((scheduler) => scheduler.inHandler())) {
      return Promise.reject(new SagaError('stop the app outside its saga deadline handler'));
    }
    switch (this.state) {
      case 'stopped':
        return Promise.resolve();
      case 'stopping':
        return this.stopPromise as Promise<void>;
      case 'new':
        this.state = 'stopped';
        this.credentials.close();
        this.closeClients();
        this.notifyStopped();
        return Promise.resolve();
      case 'starting':
      case 'started': {
        this.state = 'stopping';
        // Publish the shared promise before abort listeners or adapters can reenter shutdown().
        const stopping = Promise.withResolvers<void>();
        this.stopPromise = stopping.promise;
        void this.doStop().then(stopping.resolve, stopping.reject);
        return this.stopPromise;
      }
    }
  }

  /** Starts, serves until SIGTERM or SIGINT (or another `shutdown()`), then stops. */
  async run(): Promise<void> {
    await this.start();
    if (this.state === 'stopped') {
      return;
    }
    await new Promise<void>((resolve) => {
      const finish = () => {
        process.off('SIGTERM', onSignal);
        process.off('SIGINT', onSignal);
        this.stopWaiters.delete(finish);
        resolve();
      };
      function onSignal() {
        finish();
      }
      process.once('SIGTERM', onSignal);
      process.once('SIGINT', onSignal);
      this.stopWaiters.add(finish);
    });
    await this.shutdown();
  }

  /**
   * Sends a command built by its message definition and returns the decoded reply. The request
   * type is the definition that built `request`.
   */
  /** @internal */
  sendCommand<ReplyShape extends t.Shape>(
    request: unknown,
    reply: MessageDefinition<ReplyShape>,
    options: SendOptions = {},
  ): Promise<t.InferShape<ReplyShape>> {
    refuseInSaga('app.commands.send', 'send');
    const definition = definitionOfValue(request);
    if (definition === undefined) {
      throw new TypeError('the request must be a value built by its message definition');
    }
    return this.call(
      RequestKind.COMMAND,
      definition,
      request,
      reply as unknown as MessageDefinition,
      options,
    ) as Promise<t.InferShape<ReplyShape>>;
  }

  /** Sends a point query, as `send` sends a command. */
  /** @internal */
  sendQuery<ReplyShape extends t.Shape>(
    request: unknown,
    reply: MessageDefinition<ReplyShape>,
    options: SendOptions = {},
  ): Promise<t.InferShape<ReplyShape>> {
    refuseInSaga('app.queries.send', 'send');
    const definition = definitionOfValue(request);
    if (definition === undefined) {
      throw new TypeError('the request must be a value built by its message definition');
    }
    return this.call(RequestKind.QUERY, definition, request, reply as unknown as MessageDefinition, options) as Promise<
      t.InferShape<ReplyShape>
    >;
  }

  /**
   * Builds an event and appends it to the service's outbox, in the transaction bound to the current
   * context (a handler's, a `store.transaction()`'s) or its own when none is bound, so a handler's
   * publish commits with its rows or not at all. Every instance's relay publishes it to the event
   * store afterwards, at least once.
   *
   * The type is the definition's, the id a fresh UUID, the key `options.key`, the timestamp its
   * creation time, and the headers of `library-authors/messages.md` (Event headers): `type`, `id`,
   * `correlationId`, `timestamp`, `source`, `userId`, `traceparent` when the work that publishes
   * carries one, and `snodra-schema-version`. An event published while handling another message
   * carries that message's correlation id and trace context; outside any handling the correlation
   * id is a fresh UUID and there is no trace context.
   *
   * Publishing needs the message store and the event store: without either it fails with
   * `ConfigurationError` naming the missing add-on. A value not built by its `message()` definition
   * is refused too, because the event type cannot be recovered from it.
   */
  /** @internal */
  async publishEvent(value: unknown, options: PublishOptions = {}): Promise<void> {
    refuseInSaga('app.events.publish', 'publish');
    if (this.store === undefined) {
      throw new ConfigurationError(
        'publishing an event needs a message store: pass store in AppOptions (MemoryStore runs the in-memory one, not durable: tests and local runs)',
      );
    }
    if (this.eventStore === undefined) {
      throw new ConfigurationError(
        'publishing an event needs an event store: pass eventStore in AppOptions (MemoryEventStore runs the in-memory one, not durable: tests and local runs)',
      );
    }
    if (options.signal?.aborted) {
      throw new NeverSentError('the event was cancelled before it was published');
    }
    const definition = definitionOfValue(value);
    if (definition === undefined) {
      throw new ConfigurationError(
        'publish needs a value built by its message definition (message(...)): the event type cannot be recovered from it',
      );
    }
    this.outboxSeq += 1;
    const entry = outboxEntry(definition, value, {
      ...(options.key === undefined ? {} : { key: options.key }),
      seq: this.outboxSeq,
      createdAtMs: this.clock.now(),
      telemetry: this.telemetry,
    });
    const outbox = this.store.outbox;
    await trackStorePortCall(outbox, (port) => port.append(entry));
  }

  /** Applies a partner event locally, then records its source and delivery key for deduplication. */
  async acceptExternal(
    source: string,
    dedupeKey: string,
    event: unknown,
    options: { readonly headers?: Readonly<Record<string, string>>; readonly signal?: AbortSignal } = {},
  ): Promise<IngressResult> {
    if (inSagaHandler()) {
      throw new SagaError(
        'app.acceptExternal cannot be used in a saga handler; deliver external events outside the saga',
      );
    }
    validateIngressKey(source, dedupeKey);
    if (this.state !== 'started') {
      throw new InvalidRequestError(`acceptExternal requires a started app; the app is ${this.state}`);
    }
    const store = this.store;
    if (store === undefined) {
      throw new ConfigurationError('acceptExternal needs a message store: pass store in AppOptions');
    }
    this.ingress ??= new ExternalIngress(this.localDispatcher(store), store.processed, this.clock);
    return this.ingress.accept(source, dedupeKey, event, options);
  }

  /**
   * Sends a scatter-gather query (`RequestMode.SCATTER_GATHER`) and collects every target's answer
   * until the hub's `ReplyEnd`. Partial answers are answers: a gather where some targets failed or
   * timed out still succeeds, and `Gathered` says what was missing. A failure of the whole request
   * (no live target, a command type, a subscription type, a hub timeout) rejects with its stable
   * error. The local guard is the hub's bound for the request plus 1 s; a timeout or an abort after
   * the request was written sends the hub a `Cancel`.
   */
  /** @internal */
  async scatterGatherQuery<ReplyShape extends t.Shape>(
    request: unknown,
    reply: MessageDefinition<ReplyShape>,
    options: SendOptions = {},
  ): Promise<Gathered<t.InferShape<ReplyShape>>> {
    refuseInSaga('app.queries.scatterGather', 'send');
    const definition = definitionOfValue(request);
    if (definition === undefined) {
      throw new TypeError('the request must be a value built by its message definition');
    }
    const maxResults = maxResultsOf(options.maxResults);
    const replyDefinition = reply as unknown as MessageDefinition;
    const prepared = await this.prepareCall(definition, replyDefinition, request, options, 'multi');
    const policy = retryPolicyOf(options.retry, this.settings.retry);
    return this.retryAttempts(
      RequestKind.QUERY,
      definition.type,
      prepared.timeoutMs,
      options,
      policy,
      false,
      async (timeoutMs) => {
        const id = randomUUID();
        const wire = Request.create({
          id,
          kind: RequestKind.QUERY,
          type: definition.type,
          routingKey: options.routingKey ?? '',
          payload: prepared.payload,
          headers: prepared.headers,
          timeoutMs,
          priority: prepared.priority,
          mode: RequestMode.SCATTER_GATHER,
          maxResults,
        });
        const connection = await this.writeRequest(wire, definition.type, timeoutMs, options.signal);
        return new Promise<Gathered<t.InferShape<ReplyShape>>>((resolve, reject) => {
          const parts: ReplyPart[] = [];
          const gather: PendingGather = {
            id,
            type: definition.type,
            connection,
            timer: undefined,
            signal: options.signal,
            onAbort: undefined,
            push: (part) => {
              parts.push(part);
            },
            end: (end) =>
              resolve(
                assembleGather(definition.type, replyDefinition, parts, end) as Gathered<t.InferShape<ReplyShape>>,
              ),
            fail: reject,
          };
          this.gathers.set(id, gather);
          gather.timer = this.clock.setTimeout(
            () => this.cancelGather(id, new MessageTimeoutError(definition.type)),
            guardMs(connection.ack, definition.type, timeoutMs),
          );
          if (options.signal !== undefined) {
            const onAbort = () => this.cancelGather(id, new CancelledError('the gather was cancelled'));
            gather.onAbort = onAbort;
            options.signal.addEventListener('abort', onAbort, { once: true });
            if (options.signal.aborted) {
              onAbort();
            }
          }
        });
      },
      undefined,
    );
  }

  /**
   * A scatter-gather read as the parts arrive: an async iterable of every target's answer, in
   * arrival order, until the hub's `ReplyEnd`. Nothing is sent until the first `next()`. A failure
   * of the whole gather is raised after the parts that came before it. Leaving the loop early drops
   * the later parts without sending a `Cancel`.
   */
  /** @internal */
  scatterGatherStreamQuery<ReplyShape extends t.Shape>(
    request: unknown,
    reply: MessageDefinition<ReplyShape>,
    options: SendOptions = {},
  ): AsyncIterableIterator<GatherPart<t.InferShape<ReplyShape>>> {
    refuseInSaga('app.queries.scatterGatherStream', 'send');
    const definition = definitionOfValue(request);
    if (definition === undefined) {
      throw new TypeError('the request must be a value built by its message definition');
    }
    const replyDefinition = reply as unknown as MessageDefinition;
    return new GatherStream<t.InferShape<ReplyShape>>(async (stream) => {
      const maxResults = maxResultsOf(options.maxResults);
      const prepared = await this.prepareCall(definition, replyDefinition, request, options, 'multi');
      const policy = retryPolicyOf(options.retry, this.settings.retry);
      const abandon = new AbortController();
      const signal = options.signal === undefined ? abandon.signal : AbortSignal.any([options.signal, abandon.signal]);
      const attemptOptions: SendOptions = { ...options, signal };
      let abandoned = false;
      let currentId: string | undefined;
      let rejectCurrent: ((error: unknown) => void) | undefined;
      let arrived = false;
      const run = async (): Promise<void> => {
        try {
          await this.retryAttempts(
            RequestKind.QUERY,
            definition.type,
            prepared.timeoutMs,
            attemptOptions,
            policy,
            false,
            async (timeoutMs) => {
              const id = randomUUID();
              const wire = Request.create({
                id,
                kind: RequestKind.QUERY,
                type: definition.type,
                routingKey: options.routingKey ?? '',
                payload: prepared.payload,
                headers: prepared.headers,
                timeoutMs,
                priority: prepared.priority,
                mode: RequestMode.SCATTER_GATHER,
                maxResults,
              });
              const connection = await this.writeRequest(wire, definition.type, timeoutMs, signal);
              try {
                await new Promise<void>((resolve, reject) => {
                  const gather: PendingGather = {
                    id,
                    type: definition.type,
                    connection,
                    timer: undefined,
                    signal,
                    onAbort: undefined,
                    push: (part) => {
                      arrived = true;
                      stream.push(decodeGatherPart(definition.type, replyDefinition, part));
                    },
                    end: () => resolve(),
                    fail: reject,
                  };
                  currentId = id;
                  rejectCurrent = reject;
                  this.gathers.set(id, gather);
                  gather.timer = this.clock.setTimeout(
                    () => this.cancelGather(id, new MessageTimeoutError(definition.type)),
                    guardMs(connection.ack, definition.type, timeoutMs),
                  );
                  const onAbort = () => this.cancelGather(id, new CancelledError('the gather was cancelled'));
                  gather.onAbort = onAbort;
                  signal.addEventListener('abort', onAbort, { once: true });
                  if (signal.aborted) {
                    onAbort();
                  }
                });
              } finally {
                currentId = undefined;
                rejectCurrent = undefined;
              }
            },
            () => !arrived,
          );
          if (!abandoned) {
            stream.end();
          }
        } catch (error) {
          if (!abandoned) {
            stream.fail(error);
          }
        }
      };
      void run();
      return () => {
        abandoned = true;
        const id = currentId;
        if (id !== undefined) {
          this.abandonGather(id);
        }
        const reject = rejectCurrent;
        reject?.(new CancelledError('the gather was abandoned'));
        abandon.abort();
      };
    });
  }

  /**
   * A streaming query (`RequestMode.STREAMING`): an async iterable of the handler's items, decoded
   * as `item`. Nothing is sent until the first `next()`; the parts come under the credit this
   * library grants (`initialCredit`, 64 by default, refilled by half the window as the caller
   * consumes), and a break, `return()` or abort sends the hub a `Cancel`. A gap in the parts'
   * numbers cancels the stream and is `INVALID_REQUEST`; a clean `ReplyEnd` that counts more parts than
   * arrived is `INVALID_REQUEST` too but writes no `Cancel` (the hub already ended it). The local guard
   * waits the hub's bound plus 1 s between parts (twice that for the first), then answers `TIMEOUT`
   * and cancels.
   */
  /** @internal */
  streamQuery<ItemShape extends t.Shape>(
    request: unknown,
    item: MessageDefinition<ItemShape>,
    options: SendOptions = {},
  ): AsyncIterableIterator<t.InferShape<ItemShape>> {
    refuseInSaga('app.queries.stream', 'send');
    const definition = definitionOfValue(request);
    if (definition === undefined) {
      throw new TypeError('the request must be a value built by its message definition');
    }
    return new ReplyStream<t.InferShape<ItemShape>>(definition.type, options.signal, (signal) =>
      this.openStream(
        definition,
        item as unknown as MessageDefinition,
        request,
        signal === options.signal ? options : { ...options, signal },
      ),
    );
  }

  /**
   * A subscription query (`RequestMode.SUBSCRIPTION`): waits for the initial result, then returns
   * it with an async iterator of the updates. The initial result takes one credit; the library
   * refills half the window as the caller consumes (the initial part included), and a break,
   * `cancel()`, `return()` or abort sends the hub a `Cancel`. There is no idle timeout after the
   * initial result; a lost stream is `OUTCOME_UNKNOWN`, and a gap in the parts is `INVALID_REQUEST`.
   */
  /** @internal */
  async subscribeQuery<InitialShape extends t.Shape, UpdateShape extends t.Shape>(
    request: unknown,
    initial: MessageDefinition<InitialShape>,
    update: MessageDefinition<UpdateShape>,
    options: SendOptions = {},
  ): Promise<Subscription<t.InferShape<InitialShape>, t.InferShape<UpdateShape>>> {
    refuseInSaga('app.queries.subscribe', 'send');
    const definition = definitionOfValue(request);
    if (definition === undefined) {
      throw new TypeError('the request must be a value built by its message definition');
    }
    const credit = initialCreditOf(options.initialCredit);
    const maxResults = maxResultsOf(options.maxResults);
    const prepared = await this.prepareCall(
      definition,
      initial as unknown as MessageDefinition,
      request,
      options,
      'multi',
    );
    const policy = retryPolicyOf(options.retry, this.settings.retry);
    return this.retryAttempts(
      RequestKind.QUERY,
      definition.type,
      prepared.timeoutMs,
      options,
      policy,
      false,
      async (timeoutMs) => {
        const id = randomUUID();
        const wire = Request.create({
          id,
          kind: RequestKind.QUERY,
          type: definition.type,
          routingKey: options.routingKey ?? '',
          payload: prepared.payload,
          headers: prepared.headers,
          timeoutMs,
          priority: prepared.priority,
          mode: RequestMode.SUBSCRIPTION,
          initialCredit: credit,
          maxResults,
        });
        // A subscription is bound to the hub it was written to; only an unwritten one moves.
        const connection = await this.writeRequest(wire, definition.type, timeoutMs, options.signal);
        const guard = guardMs(connection.ack, definition.type, timeoutMs);
        const stream = new OutboundStream(id, definition.type, connection, this.clock, credit);
        this.outboundStreams.set(id, stream);
        const close = (): void => {
          this.outboundStreams.delete(id);
          this.pool?.inFlightChanged();
        };
        const cleanup = (): void => {
          close();
          stream.dispose();
        };
        for (;;) {
          const event = await stream.next(guard, options.signal);
          if (event === 'timeout') {
            stream.cancel('no initial result within the local guard');
            cleanup();
            throw new MessageTimeoutError(definition.type);
          }
          switch (event.kind) {
            case 'aborted':
              stream.cancel('subscriber cancelled');
              cleanup();
              throw new CancelledError('the subscription was cancelled');
            case 'lost':
              cleanup();
              throw new OutcomeUnknownError(
                `the hub stream ended before the subscription to '${definition.type}' opened`,
              );
            case 'error':
              cleanup();
              throw errorFromWire(definition.type, event.error);
            case 'end':
              stream.markEnded();
              cleanup();
              if (event.end.error !== undefined) {
                throw errorFromWire(definition.type, event.end.error);
              }
              throw new InvalidRequestError(`subscription ${definition.type} ended before its initial result`);
            case 'part': {
              if (Number(event.part.seq) !== 1) {
                const seq = Number(event.part.seq);
                const reason =
                  seq > 1
                    ? `subscription ${definition.type} lost ${seq - 1} part(s)`
                    : `subscription ${definition.type} part seq ${seq} out of order (expected 1)`;
                stream.cancel(reason);
                cleanup();
                throw new InvalidRequestError(reason);
              }
              if (event.part.error !== undefined) {
                stream.cancel('initial result unusable');
                cleanup();
                throw errorFromWire(definition.type, event.part.error);
              }
              let initialValue: unknown;
              try {
                initialValue = decodeMessageValue(initial as unknown as MessageDefinition, event.part.payload);
              } catch (error) {
                stream.cancel(`initial result unusable: ${messageOf(error)}`);
                cleanup();
                throw error;
              }
              stream.consumed();
              return new UpdateSubscription(
                initialValue as t.InferShape<InitialShape>,
                definition.type,
                stream,
                (part) =>
                  decodeMessageValue(update as unknown as MessageDefinition, part.payload) as t.InferShape<UpdateShape>,
                options.signal,
                close,
              );
            }
          }
        }
      },
      undefined,
    );
  }

  /**
   * The message contracts this app declares to a hub, sorted by type: one per handled command or
   * query type, carrying the versions and the schema bytes as they are sent. It works before
   * `start()` (what would be declared) and after it (what is), as the released libraries'
   * `contracts()` does. A version below 1 or a schema outside the hub's limits raises
   * `InvalidContractError` naming the type, before any connection.
   */
  contracts(): Contracts {
    return this.declared().view;
  }

  /**
   * How this instance authenticates to the hub and the health of its credential: the kind, an
   * access token's expiry, the last fetch failure, the fetch and refresh counts, and the client
   * certificate with its rotations. Cheap and safe at any time, before or after `start()`.
   */
  authStatus(): AuthStatus {
    const status = this.credentials.status();
    const certificate = this.transport.certificate();
    return {
      kind: this.settings.clientCert !== undefined ? 'certificate' : this.credentials.kind,
      tokenExpiresAt: status.tokenExpiresAt,
      lastTokenError: status.lastTokenError,
      tokenFetches: status.tokenFetches,
      credentialsRefreshesSent: this.refreshesSent,
      certificateFingerprint: certificate?.fingerprint,
      certificateNotAfter: certificate?.notAfter,
      certificateRotations: this.transport.rotations(),
    };
  }

  /**
   * Resolves `true` once every kept hub acknowledged this instance's registration, `false` after
   * `timeoutMs` (5 s by default) otherwise — also before `start()`, after `shutdown()` and for a
   * hubless app. A refusal of the registration is reported here at once as
   * `Rejected`/`ContractRejected` while the connection keeps retrying it at the cap (the released
   * libraries' `Ready` ends the wait on a refusal too, without stopping the loop). An invalid
   * `timeoutMs` is a `ConfigurationError`.
   */
  async ready(timeoutMs?: number): Promise<boolean> {
    if (timeoutMs !== undefined && (!Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 0x7fffffff)) {
      throw new ConfigurationError(
        `ready(timeoutMs) must be an integer from 1 to 2147483647, got ${String(timeoutMs)}`,
      );
    }
    const bound = timeoutMs ?? READY_TIMEOUT_MS;
    let timer: ClockTimer | undefined;
    const timedOut = new Promise<false>((resolve) => {
      timer = this.clock.setTimeout(() => resolve(false), bound);
    });
    try {
      const pool = this.pool;
      if ((this.state !== 'starting' && this.state !== 'started') || this.hubless() || pool === undefined) {
        return await timedOut;
      }
      for (;;) {
        const refusal = pool.currentRejection;
        if (refusal !== undefined) {
          throw refusalError(refusal.hub, refusal.rejection, refusal.hubId);
        }
        if (pool.allRegistered()) {
          return true;
        }
        if (this.state !== 'starting' && this.state !== 'started') {
          return await timedOut;
        }
        const live = pool.waitForLive();
        const refused = pool.waitForRejection();
        const outcome = await Promise.race([
          live.promise.then(() => ({ kind: 'changed' as const })),
          refused.promise.then((rejection) => ({ kind: 'refused' as const, rejection })),
          timedOut.then((ready) => ({ kind: 'timeout' as const, ready })),
        ]);
        live.cancel();
        refused.cancel();
        if (outcome.kind === 'timeout') {
          return outcome.ready;
        }
        if (outcome.kind === 'changed') {
          continue;
        }
        if ((this.state !== 'starting' && this.state !== 'started') || pool.currentRejection === undefined) {
          continue;
        }
        throw refusalError(outcome.rejection.hub, outcome.rejection.rejection, outcome.rejection.hubId);
      }
    } finally {
      if (timer !== undefined) {
        this.clock.clearTimeout(timer);
      }
    }
  }

  /**
   * The hub ids this instance holds an acknowledged stream to, in target order, without repeats:
   * `RegisterAck.hub_id` of every hub that acknowledged the registration now (an empty id reads as
   * the configured `host:port`). A hub still connecting, refused or parked is not listed. Empty
   * before `start()` and after `shutdown()`.
   */
  hubIds(): string[] {
    return this.pool?.liveIds() ?? [];
  }

  /** The subscriptions this instance serves now (its own limit is `maxSubscriptions`). */
  get subscriptionsServed(): number {
    return this.subscriptions.size;
  }

  /**
   * The latest refusal of this instance's registration by a hub, or undefined while none ever
   * refused it; a later acceptance does not clear it, as the released libraries keep it. Every
   * refusal is retried at the backoff cap and the registration attempt stays alive; this surface
   * (and `ready()`'s `Rejected`/`ContractRejected`) is how the reason stays readable.
   */
  rejection(): Rejection | undefined {
    const rejection = this.pool?.lastRejection;
    return rejection === undefined ? undefined : rejectionOf(rejection.hub, rejection.rejection, rejection.hubId);
  }

  private declared(): Declared {
    return declareContracts(
      [...this.handlers.values()].map((entry) => ({
        kind: entry.kind,
        shared: entry.shared,
        request: entry.request,
        reply: entry.reply,
        ...(entry.update === undefined ? {} : { update: entry.update }),
      })),
      [...this.eventRegistry.consumers(), ...this.sagas.consumers()],
    );
  }

  private register(
    kind: HandlerKind,
    request: MessageDefinition,
    reply: MessageDefinition,
    handler: (payload: unknown, context: HandlerContext) => unknown,
    shared: boolean,
    guards: readonly Guard[],
    extra: {
      readonly update?: MessageDefinition;
      readonly stream?: (payload: unknown, context: HandlerContext) => AsyncIterable<unknown> | AsyncIterator<unknown>;
      readonly idempotent?: boolean;
    } = {},
  ): void {
    if (this.state !== 'new') {
      throw new RegistrationClosedError();
    }
    if (!isDefinition(request) || !isDefinition(reply)) {
      throw new TypeError('a handler needs two message definitions: the request and the reply');
    }
    if (extra.update !== undefined && !isDefinition(extra.update)) {
      throw new TypeError('a subscription handler needs its update message definition');
    }
    if (this.handlers.has(request.type)) {
      throw new TypeError(`a handler for ${request.type} is already registered`);
    }
    this.handlers.set(request.type, {
      kind,
      shared,
      request,
      reply,
      update: extra.update,
      handler,
      stream: extra.stream,
      guards,
      idempotent: extra.idempotent ?? false,
    });
    if (kind === 'command') {
      this.commandTypes.push(request.type);
    } else if (shared) {
      this.sharedQueryTypes.push(request.type);
    } else {
      this.queryTypes.push(request.type);
    }
    if (kind === 'subscription') {
      this.subscriptionQueryTypes.push(request.type);
    }
  }

  private async doStart(): Promise<void> {
    this.eventRegistry.close();
    this.resets.close();
    // A guarded handler without a JWKS could only ever refuse its callers, or act on claims
    // nobody verified: that is a deployment error, named at startup (library-authors/messages.md,
    // Forwarded identity; Kotlin `RequiresAuthenticationGuard`, Rust `app.rs`, Go `identity.go`,
    // Python `_app.py`).
    if (!this.verifies) {
      const guarded = [...this.handlers.values()]
        .filter((entry) => entry.guards.length > 0)
        .map((entry) => entry.request.type)
        .sort();
      if (guarded.length > 0) {
        throw new ConfigurationError(
          `${guarded.join(', ')} ${guarded.length === 1 ? 'requires' : 'require'} an authenticated caller (a guard) but no JWKS is configured to verify forwarded tokens: set jwksUrl (SNODRA_JWKS_URL) and issuer (SNODRA_ISSUER); without them every caller is anonymous`,
        );
      }
    }
    if (this.hasIdempotentHandlers) this.prepareExternalCalls();
    // B12: a reset handler whose processor runs nothing would never run, named at startup.
    this.resets.validate((processor) => this.eventRegistry.hasHandlers(processor), this.sagas.size > 0);
    // L2-NO-ADD-ON: an event handler needs the two stores it runs on, named before anything dials.
    this.checkEventStores();
    // C4: a store without the processor-control port, or without the dead-letter port in mode
    // collection, fails the startup naming the port and the store.
    this.checkStorePorts();
    // The contracts are built and checked before anything connects: a bad version or schema fails
    // start locally, naming the type, rather than as a hub refusal after the stream opened.
    const declared = this.declared();
    this.prepareSagaStage();
    // Nothing that reads or writes the store starts before its clock and schema are ready.
    await this.prepareStore();
    if (this.state !== 'starting') return;
    const countsSagas = this.telemetry.countsSagas === true;
    if (this.state !== 'starting') return;
    if (this.hubless()) {
      this.state = 'started';
      this.telemetry.observeGauges(() => this.gauges());
      // Telemetry can synchronously stop the app before any workers have been installed.
      if (this.state !== 'started') return;
      this.startRelay(countsSagas);
      if (this.state !== 'started') return;
      this.startBackground();
      if (this.state !== 'started') return;
      // A hubless service still consumes events, so a handler that blocks its loop is still
      // reported: with no hub the threshold is the protocol's default heartbeat interval.
      this.startDelayWatch();
      await this.startConsumers();
      this.startSources();
      return;
    }
    const input: RegisterInput = {
      serviceName: this.settings.serviceName,
      instanceId: this.settings.instanceId,
      commandTypes: [...this.commandTypes].sort(),
      queryTypes: [...this.queryTypes].sort(),
      sharedQueryTypes: [...this.sharedQueryTypes].sort(),
      subscriptionQueryTypes: [...this.subscriptionQueryTypes].sort(),
      clientVersion: this.clientVersion,
      contracts: declared.declared.contracts,
      eventContracts: declared.declared.eventContracts,
      loadFactor: this.settings.loadFactor,
      tags: this.settings.tags,
    };
    this.pool = new HubPool({
      address: this.settings.hubAddress,
      targets: this.settings.hubs,
      ...(this.settings.dnsTarget === undefined ? {} : { dnsTarget: this.settings.dnsTarget }),
      dial: this.dial,
      clock: this.clock,
      credentials: this.credentials,
      presentsCertificate: this.settings.clientCert !== undefined,
      ...(this.random === undefined ? {} : { random: this.random }),
      backoffMinMs: this.settings.reconnectBackoffMin,
      backoffMaxMs: this.settings.reconnectBackoffMax,
      statusIntervalMs: this.settings.statusInterval,
      maxConcurrentHandlers: this.settings.maxConcurrentHandlers,
      register: (initialPermits) => ({ ...input, initialPermits }),
      onMessage: (message, connection) => this.route(message, connection),
      onNotice: (notice, hubId, logged) => this.notice(notice, hubId, logged),
      onConnect: (connection) => this.connected(connection),
      onEnd: (connection) => this.streamEnded(connection),
      onTick: () => this.refreshCredentials(),
      handlersInFlight: () => this.active.size,
      inFlight: (connection) => this.connectionBusy(connection),
      rollInFlight: (connection) => this.connectionRollBusy(connection),
      ...(this.settings.clientCert === undefined
        ? {}
        : {
            certificate: () => {
              this.transport.refresh();
              const info = this.transport.certificate();
              if (info === undefined) {
                return undefined;
              }
              return { generation: this.transport.generation(), info, expired: this.transport.expired() };
            },
          }),
      processors: () => this.processorStatuses(),
      ...(this.resolve === undefined ? {} : { resolve: this.resolve }),
    });
    this.state = 'started';
    // The gauges are registered before the first stream opens, under no library lock: the
    // implementation reads them whenever it collects (`observeGauges`).
    this.telemetry.observeGauges(() => this.gauges());
    if (this.state !== 'started') return;
    this.pool.start();
    if (this.state !== 'started') return;
    this.startCertificateWatch();
    // A renewed access token (or a changed token file, read on the heartbeat tick) reaches the live
    // stream as `ClientMessage.credentials`; between attempts it simply rides the next Register.
    this.unsubscribeCredentials = this.credentials.follow(() => this.refreshCredentials());
    this.startRelay(countsSagas);
    if (this.state !== 'started') return;
    this.startBackground();
    if (this.state !== 'started') return;
    this.startDelayWatch();
    await this.startConsumers();
    this.startSources();
  }

  /** Starts one reader per partner source after the consumers, whatever `consumerEnabled` says. */
  private startSources(): void {
    const store = this.store;
    if (this.state !== 'started' || store === undefined || this.externalSources.length === 0) return;
    const readers = new ExternalSources({
      sources: this.externalSources,
      dispatcher: this.localDispatcher(store),
      clock: this.clock,
      maxAttempts: this.settings.consumerMaxAttempts,
      backoff: DEFAULT_EVENT_BACKOFF,
    });
    this.sourceReaders = readers;
    readers.start();
  }

  private prepareExternalCalls(): void {
    try {
      this.externalCalls = this.store?.external;
    } catch (error) {
      if (!(error instanceof MessageStoreUnsupportedError)) throw error;
    }
    if (this.externalCalls === undefined) {
      throw new ConfigurationError('idempotent handlers need a message store with the external calls port');
    }
  }

  /**
   * L2-NO-ADD-ON: refuses an event handler without the message store and the event store it runs
   * on, naming the missing add-on and the first event type, before anything dials. A service that
   * only publishes is not visible here: its first `publish` fails the same way.
   */
  private checkEventStores(): void {
    const processors = this.eventRegistry.processors();
    if (processors.length === 0) {
      return;
    }
    let first: string | undefined;
    for (const processor of processors) {
      for (const type of this.eventRegistry.types(processor)) {
        if (first === undefined || type < first) {
          first = type;
        }
      }
    }
    const requirement =
      this.sagas.size > 0 ? 'registered sagas need' : `the event handler for ${first ?? '<unknown>'} needs`;
    if (this.store === undefined) {
      throw new ConfigurationError(
        `${requirement} a message store: pass store in AppOptions (MemoryStore runs the in-memory one, not durable: tests and local runs)`,
      );
    }
    if (this.eventStore === undefined) {
      throw new ConfigurationError(
        `${requirement} an event store: pass eventStore in AppOptions (MemoryEventStore runs the in-memory one, not durable: tests and local runs)`,
      );
    }
    // The event-store dead-letter mode needs an event store that takes its records into a
    // dead-letter source; the startup names the capability the store lacks before anything dials.
    if (
      this.settings.deadLetterMode === 'event-store' &&
      this.eventStore !== undefined &&
      !this.eventStore.supports('native-dead-letter')
    ) {
      throw new ConfigurationError(
        `the dead-letter mode event-store (SNODRA_EVENTS_DEAD_LETTER_MODE) needs an event store with the capability native-dead-letter: ${this.eventStore.name} does not declare it`,
      );
    }
  }

  /**
   * C4: a service running event processors needs the store's processor-control port, and in
   * dead-letter mode `collection` its dead-letter port: a store whose port is missing or throws
   * fails the startup naming the port and the store, never falling back.
   */
  private checkStorePorts(): void {
    const store = this.store;
    if (store === undefined || !this.settings.consumerEnabled) {
      return;
    }
    const runsProcessors = this.eventRegistry
      .processors()
      .some((processor) => this.eventRegistry.types(processor).length > 0);
    if (!runsProcessors) {
      return;
    }
    const probe = (port: string, read: () => unknown, why: string): void => {
      try {
        if (read() === undefined || read() === null) {
          throw new Error('the port is absent');
        }
      } catch (error) {
        throw new ConfigurationError(
          `the message store '${store.name}' has no ${port} port (${messageOf(error)}); ${why}`,
          { cause: error },
        );
      }
    };
    probe(
      'processor-control',
      () => store.control,
      "the event processors' pause, resume and reset need it: use a store that has it",
    );
    if (this.settings.deadLetterMode === 'collection') {
      probe(
        'dead-letter',
        () => store.deadLetters,
        'SNODRA_EVENTS_DEAD_LETTER_MODE=collection (the default) needs it: use a store that has it, or the mode event-store or log',
      );
    }
  }

  private prepareSagaStage(): void {
    if (this.sagas.size === 0 || this.store === undefined) return;
    try {
      this.sagaStage = new SagaStage({
        store: this.store,
        registry: this.sagas,
        clock: this.clock,
        telemetry: this.telemetry,
        maxAttempts: this.settings.sagasMaxAttempts,
        signal: this.sagaStop.signal,
        ...(this.random === undefined ? {} : { random: this.random }),
        replyVersion: (type) => {
          const entry = this.handlers.get(type);
          return entry?.kind === 'command' ? entry.reply.version : undefined;
        },
      });
    } catch (error) {
      if (!(error instanceof MessageStoreUnsupportedError)) throw error;
      throw new ConfigurationError(`the ${this.store.name} message store does not support sagas`, { cause: error });
    }
  }

  private requireStartedForSagaFailures(): void {
    if (this.state !== 'started') {
      throw new InvalidRequestError(`saga failure administration requires a started app; the app is ${this.state}`);
    }
  }

  private localDispatcher(store: MessageStore): LocalDispatcher {
    return new LocalDispatcher({ store, registry: this.eventRegistry, sagaStage: this.sagaStage, clock: this.clock });
  }

  /** Hands the store its clock, then prepares or checks its schema, when it implements the lifecycle. */
  private async prepareStore(): Promise<void> {
    const store = this.store;
    if (store === undefined || !isStoreLifecycle(store)) {
      return;
    }
    store.useClock(() => this.clock.now());
    const prepare = this.settings.storeInitSchema;
    try {
      if (prepare) {
        await store.initSchema();
      } else {
        await store.checkSchema();
      }
    } catch (error) {
      throw new ConfigurationError(
        `the message store ${store.name} could not ${prepare ? 'prepare' : 'check'} its schema: ${messageOf(error)}`,
        { cause: error },
      );
    }
  }

  /**
   * Starts one consumer per processor, `default` first, unless consuming is off or a store is
   * missing. The control plane owns the consumers from then on: it reads every control document
   * before the consumers start, starts each as its document says, and rebuilds a stopped consumer
   * after a reset (a stopped one never reads again).
   */
  private async startConsumers(): Promise<void> {
    const store = this.store;
    const eventStore = this.eventStore;
    if (this.state !== 'started' || !this.settings.consumerEnabled || store === undefined || eventStore === undefined) {
      return;
    }
    const consumers = this.eventRegistry
      .processors()
      .filter((processor) => this.eventRegistry.types(processor).length > 0)
      .map((processor) => this.buildConsumer(processor));
    if (consumers.length === 0) {
      return;
    }
    const plane = new ProcessorControlPlane({
      store,
      events: eventStore,
      resets: this.resets,
      clock: this.clock,
      buildConsumer: (processor) => this.buildConsumer(processor),
      deadLetterMode: this.settings.deadLetterMode,
      registry: this.eventRegistry,
      decode: decodeMessageValue,
    });
    this.controlPlane = plane;
    try {
      await plane.attach(consumers);
    } catch (error) {
      this.controlPlane = undefined;
      await Promise.allSettled(consumers.map((consumer) => consumer.stop()));
      await this.shutdown();
      throw error;
    }
    if (this.state !== 'started') {
      plane.detach();
      await Promise.allSettled(consumers.map((consumer) => consumer.stop()));
      return;
    }
    this.consumers.push(...consumers);
  }

  /** Builds one processor's consumer; the control plane builds fresh ones after a reset. */
  private buildConsumer(processor: string): EventConsumer {
    const store = this.store;
    const eventStore = this.eventStore;
    if (store === undefined || eventStore === undefined) {
      throw new ConfigurationError(
        `the event handler in processor ${processor} needs a message store and an event store to run`,
      );
    }
    return new EventConsumer({
      processor,
      prefix: this.settings.subscriptionPrefix ?? this.settings.serviceName,
      source: this.settings.eventsSource,
      store,
      events: eventStore,
      registry: this.eventRegistry,
      ...(this.sagaStage === undefined ? {} : { sagaStage: this.sagaStage }),
      maxAttempts: this.settings.consumerMaxAttempts,
      deadLetterMode: this.settings.deadLetterMode,
      deadLetterRetentionMs: this.settings.deadLetterRetention,
      backoff: DEFAULT_EVENT_BACKOFF,
      clock: this.clock,
      telemetry: this.telemetry,
      decode: decodeMessageValue,
    });
  }

  /** Runs the store's own background work in a task of its own; a failure is reported and does not stop the app. */
  private startBackground(): void {
    const store = this.store;
    if (store === undefined || !isStoreLifecycle(store)) {
      return;
    }
    const stop = new AbortController();
    this.backgroundStop = stop;
    this.backgroundTask = store.background(stop.signal).catch((error: unknown) => {
      process.emitWarning(`the message store ${store.name} background work failed`, {
        code: 'SNODRA_STORE',
        detail: messageOf(error),
      });
    });
  }

  /** Stops the store's background work: the signal is aborted, and its task is waited for, bounded. */
  private async stopBackground(): Promise<void> {
    const task = this.backgroundTask;
    this.backgroundStop?.abort();
    this.backgroundStop = undefined;
    this.backgroundTask = undefined;
    if (task === undefined) {
      return;
    }
    await new Promise<void>((resolve) => {
      let settled = false;
      let timer: ClockTimer | undefined;
      const finish = () => {
        if (settled) {
          return;
        }
        settled = true;
        if (timer !== undefined) {
          this.clock.clearTimeout(timer);
        }
        resolve();
      };
      timer = this.clock.setTimeout(finish, BACKGROUND_DRAIN_MS);
      void task.then(finish, finish);
    });
  }

  /** Starts the event-loop watch of the hubs' heartbeat cadence, once the pool runs. */
  private startDelayWatch(): void {
    if (this.hubless() && this.consumers.length === 0) {
      return;
    }
    const watch = new EventLoopWatch(this.clock, () => this.heartbeatIntervalMs());
    this.delayWatch = watch;
    watch.start();
  }

  /** The smallest heartbeat interval among the live hubs, else the protocol default. */
  private heartbeatIntervalMs(): number {
    const pool = this.pool;
    if (pool === undefined) {
      return DEFAULT_HEARTBEAT_INTERVAL_MS;
    }
    let smallest: number | undefined;
    for (const connection of pool.connections()) {
      const interval = connection.heartbeat.intervalMs;
      if (Number.isFinite(interval) && interval > 0 && (smallest === undefined || interval < smallest)) {
        smallest = interval;
      }
    }
    return smallest ?? DEFAULT_HEARTBEAT_INTERVAL_MS;
  }

  /** True when this app opens no stream: the hub is turned off or no address was configured. */
  private hubless(): boolean {
    return !this.settings.hubEnabled || (this.settings.hubs.length === 0 && this.settings.dnsTarget === undefined);
  }

  /** The gauges of this app now, read from memory: what `observeGauges` reads at each collection. */
  private gauges(): Gauges {
    const count = this.relay?.outboxCount;
    const oldest = count?.oldestMs;
    const sagas = this.sagaGauges?.sample;
    return {
      handlersInFlight: this.active.size,
      connectedHubs: this.pool?.liveIds().length ?? 0,
      outboxCounted: count !== undefined,
      outboxPending: count?.pending ?? 0,
      outboxOldestAgeSeconds: oldest === undefined ? 0 : Math.max(0, this.clock.now() - oldest) / 1000,
      sagasSampled: sagas !== undefined,
      sagasActive: sagas?.active ?? new Map(),
      sagaDispatchPending: sagas?.pending ?? 0,
      deadlinesDue: this.sagaDeadlines?.deadlinesDue ?? new Map(),
      processors: processorGaugesOf(this.processorStatuses()),
    };
  }

  /**
   * The started event processors' statuses, read from the control plane's live consumers: an app
   * with consumers always has its plane (it is built with them), and a reset's rebuilt consumer is
   * only in the plane's slot, never in the app's first-consumer list.
   */
  private processorStatuses(): readonly ProcessorStatus[] {
    return this.controlPlane?.statuses() ?? [];
  }

  /**
   * The pause or resume of one processor: the state guard, then the plane's local path — the store
   * write bounded by `options.timeoutMs` (5 s default), the consumer paused or resumed at once. A
   * signal already aborted refuses before anything is written, as a never-sent call does; one that
   * aborts during the write ends the wait, and whether the store kept the pause is unknown to the
   * caller (the port takes no signal), so the refusal names the outcome unknown.
   */
  private async setProcessorPaused(
    what: string,
    processor: string,
    paused: boolean,
    options: ProcessorPauseOptions,
  ): Promise<void> {
    if (this.state === 'stopped') {
      throw new InvalidRequestError(`${what}: the app was shut down`);
    }
    if (this.state !== 'started') {
      throw new InvalidRequestError(`${what}: the app is not started`);
    }
    if (options.signal?.aborted === true) {
      throw new NeverSentError(`${what}: the request was cancelled before it was sent`);
    }
    if (options.timeoutMs !== undefined && (!Number.isInteger(options.timeoutMs) || options.timeoutMs < 1)) {
      throw new ConfigurationError(`${what}: timeoutMs must be a positive integer, got ${String(options.timeoutMs)}`);
    }
    const plane = this.controlPlane;
    if (plane === undefined) {
      throw new InvalidRequestError(
        `${what}: processor '${processor}' does not run on this instance (the app runs no event processors)`,
      );
    }
    const boundMs = options.timeoutMs ?? PROCESSOR_PAUSE_BOUND_MS;
    const write = paused ? plane.pause(processor) : plane.resume(processor);
    const outcome = await new Promise<'done' | 'timeout' | 'cancelled'>((resolve, reject) => {
      // The plane's refusal (a processor this instance does not run) is the caller's answer,
      // never behind the bound: it rejects this promise at once.
      const timer = this.clock.setTimeout(() => resolve('timeout'), boundMs);
      const clear = () => this.clock.clearTimeout(timer);
      let onAbort: (() => void) | undefined;
      if (options.signal !== undefined) {
        onAbort = () => {
          clear();
          resolve('cancelled');
        };
        options.signal.addEventListener('abort', onAbort, { once: true });
      }
      const settle = () => {
        clear();
        if (onAbort !== undefined) {
          options.signal?.removeEventListener('abort', onAbort);
        }
      };
      write.then(
        () => {
          settle();
          resolve('done');
        },
        (error: unknown) => {
          settle();
          reject(error);
        },
      );
    });
    if (outcome === 'done') {
      return;
    }
    if (outcome === 'timeout') {
      const boundWord = durationText(options.timeoutMs === undefined ? PROCESSOR_PAUSE_BOUND_MS : boundMs);
      throw new OutcomeUnknownError(
        `${what}: the message store did not answer within ${boundWord}; the pause may still be kept`,
      );
    }
    throw new CancelledError(`${what}: the request was cancelled; whether the store kept it is unknown`);
  }

  /** Starts the outbox relay, when both stores are there and the setting is on. */
  private startRelay(countsSagas: boolean): void {
    const store = this.store;
    const eventStore = this.eventStore;
    if (store === undefined || eventStore === undefined) return;
    if (this.settings.outboxEnabled) {
      const relay = new OutboxRelay(
        store.outbox,
        eventStore,
        {
          source: this.settings.eventsSource,
          service: this.settings.serviceName,
          pollIntervalMs: this.settings.outboxPollInterval,
          batchSize: this.settings.outboxBatchSize,
          maxAttempts: this.settings.outboxMaxAttempts,
          leaseMs: this.settings.outboxLease,
        },
        { clock: this.clock, telemetry: this.telemetry },
      );
      this.relay = relay;
      this.relayStop = new AbortController();
      this.relayTask = relay.run(this.relayStop.signal);
    }
    if (this.state !== 'started' || this.sagaStage === undefined) return;
    this.sagaRelay = new SagaDispatchRelay({
      store,
      clock: this.clock,
      telemetry: this.telemetry,
      settings: this.settings,
      ...(this.random === undefined ? {} : { random: this.random }),
      local: this.localDispatcher(store),
      command: (type) => this.rawSagaRoute(type),
      nextOutboxSeq: () => ++this.outboxSeq,
    });
    if (this.state !== 'started') return;
    const ports = store.sagas;
    this.sagaDeadlines = new SagaDeadlineScheduler({
      deadlines: ports.deadlines,
      stage: this.sagaStage,
      clock: this.clock,
      telemetry: { countsSagas },
      settings: this.settings,
    });
    this.deadlineSchedulers.push(this.sagaDeadlines);
    if (countsSagas) this.sagaGauges = new SagaGaugeSampler(ports, this.sagas.types(), this.clock);
    if (this.state !== 'started') return;
    this.sagaRelay.start();
    this.sagaDeadlines.start();
    this.sagaGauges?.start();
  }

  /** Stops the outbox relay: an in-flight send is abandoned, its entry stays pending. */
  private async stopRelay(): Promise<void> {
    const task = this.relayTask;
    this.relayStop?.abort();
    this.relay = undefined;
    this.relayStop = undefined;
    this.relayTask = undefined;
    if (task !== undefined) {
      await task;
    }
  }

  /**
   * The headers of a request about to be sent: the caller's own, the correlation id, the caller's
   * token and the forwarded trace context, then the trace context the telemetry injects for the
   * current span. Only a valid W3C `traceparent`, with its `tracestate`, is taken back
   * (`library-authors/messages.md`, "Trace context").
   */
  private outgoingHeaders(
    definition: MessageDefinition,
    reply: MessageDefinition,
    own: Readonly<Record<string, string>>,
  ): Record<string, string> {
    const headers = outgoingHeaders(definition, reply, own, this.settings.forwardJwt);
    if (this.telemetry === noTelemetry) {
      return headers;
    }
    const scratch: Record<string, string> = {};
    if (headers.traceparent !== undefined) {
      scratch.traceparent = headers.traceparent;
    }
    if (headers.tracestate !== undefined) {
      scratch.tracestate = headers.tracestate;
    }
    this.telemetry.inject(scratch);
    const traceparent = validTraceparent(scratch.traceparent);
    if (traceparent === undefined) {
      return headers;
    }
    headers.traceparent = traceparent;
    const tracestate = scratch.tracestate;
    if (tracestate !== undefined && tracestate.trim() !== '') {
      headers.tracestate = tracestate;
    }
    return headers;
  }

  private connected(connection: RegisteredConnection): void {
    // A credential renewed between this stream's Register and its ack (the reference libraries
    // refresh at the ack for exactly that window).
    if (connection.refreshCredentials(this.credentials.latest())) {
      this.refreshesSent += 1;
      this.telemetry.credentialsRefreshSent();
    }
  }

  /**
   * What a certificate rollover waits for on `connection`: requests this instance sent with a
   * bounded answer (unary calls and gathers) and incoming handlers running (or waiting for a
   * slot). Outgoing streams and subscriptions this instance consumes have no end of their own
   * and passive served subscription targets are not handlers: the close cuts them.
   */
  private connectionRollBusy(connection: RegisteredConnection): boolean {
    for (const pending of this.pending.values()) {
      if (pending.connection === connection) {
        return true;
      }
    }
    for (const gather of this.gathers.values()) {
      if (gather.connection === connection) {
        return true;
      }
    }
    for (const active of this.active.values()) {
      if (active.connection === connection) {
        return true;
      }
    }
    return false;
  }

  /** Starts reading the client certificate files every 3 s and rolling the hubs over to a renewed pair. */
  private startCertificateWatch(): void {
    if (this.settings.clientCert === undefined) {
      return;
    }
    const tick = (): void => {
      this.certTimer = undefined;
      if (this.state !== 'started' || this.certStop.signal.aborted) {
        return;
      }
      void this.certificateCheck()
        .then(() => {
          this.certCheckProblem = undefined;
        })
        .catch((error: unknown) => {
          const problem = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
          if (problem !== this.certCheckProblem) {
            this.certCheckProblem = problem;
            console.error(`the client certificate check failed, rotation continues at the next check: ${problem}`);
          }
        })
        .finally(() => {
          if (this.state === 'started' && !this.certStop.signal.aborted) {
            this.certTimer = this.clock.setTimeout(tick, CERTIFICATE_CHECK_INTERVAL_MS);
          }
        });
    };
    this.certTimer = this.clock.setTimeout(tick, CERTIFICATE_CHECK_INTERVAL_MS);
  }

  private stopCertificateWatch(): void {
    if (this.certTimer !== undefined) {
      this.clock.clearTimeout(this.certTimer);
      this.certTimer = undefined;
    }
    if (!this.certStop.signal.aborted) {
      this.certStop.abort();
    }
  }

  /**
   * One certificate check: reads the files, then rolls the hubs whose live stream presents an
   * older pair over to the current one, one at a time in target order. Before the first roll to a
   * pair it waits once, a random delay in `[0, min(30 s, a tenth of the lifetime the presented
   * certificate has left)]`; when the delay ends the files are read again, so a pair renewed again
   * meanwhile is the one rolled to. A roll that does not complete abandons that pair until the
   * files change again.
   */
  private async certificateCheck(): Promise<void> {
    this.transport.refresh();
    let generation = this.transport.generation();
    if (this.certStop.signal.aborted || generation === this.certAbandonedGeneration) {
      return;
    }
    const pool = this.pool;
    if (pool === undefined) {
      return;
    }
    const stale = pool.certificatePresentations().filter((presented) => presented.generation < generation);
    if (stale.length === 0) {
      return;
    }
    if (generation !== this.certDelayedGeneration) {
      const left = Math.min(...stale.map((presented) => presented.info.notAfter)) - this.clock.now();
      const bound = Math.max(0, Math.min(ROLLOVER_MAX_DELAY_MS, left / 10));
      const unit = Math.min(1, Math.max(0, this.random?.() ?? Math.random()));
      const wait = Math.floor(bound * unit);
      if (wait > 0) {
        const woken = await this.waitCertificateDelay(wait);
        if (!woken || this.certStop.signal.aborted) {
          return;
        }
        this.transport.refresh();
        generation = this.transport.generation();
        if (generation === this.certAbandonedGeneration) {
          return;
        }
      }
      this.certDelayedGeneration = generation;
    }
    for (const presented of pool.certificatePresentations()) {
      if (this.certStop.signal.aborted) {
        return;
      }
      if (presented.generation >= generation) {
        continue;
      }
      const rolled = await pool.rollOver(presented.connection);
      if (this.certStop.signal.aborted) {
        return;
      }
      if (!rolled) {
        this.certAbandonedGeneration = generation;
        const fingerprint = this.transport.certificate()?.fingerprint ?? '';
        console.error(
          `the roll of a hub over to the renewed client certificate ${fingerprint} did not complete within ${durationText(ROLLOVER_RECONNECT_MS)}; the other hubs keep the old pair until the files change again`,
        );
        return;
      }
    }
  }

  /** Waits the rollover delay on the injected clock, or less when the app stops. */
  private waitCertificateDelay(ms: number): Promise<boolean> {
    return new Promise<boolean>((resolve) => {
      if (this.certStop.signal.aborted) {
        resolve(false);
        return;
      }
      let done = false;
      let timer: ClockTimer | undefined;
      const onAbort = (): void => finish(false);
      const finish = (waited: boolean): void => {
        if (done) {
          return;
        }
        done = true;
        if (timer !== undefined) {
          this.clock.clearTimeout(timer);
        }
        this.certStop.signal.removeEventListener('abort', onAbort);
        resolve(waited);
      };
      timer = this.clock.setTimeout(() => finish(true), ms);
      this.certStop.signal.addEventListener('abort', onAbort, { once: true });
    });
  }

  /** Gives every live stream the newest credential when it differs from what its hub was told. */
  private refreshCredentials(): void {
    if (this.pool === undefined) {
      return;
    }
    for (const connection of this.pool.connections()) {
      if (connection.refreshCredentials(this.credentials.latest())) {
        this.refreshesSent += 1;
        this.telemetry.credentialsRefreshSent();
      }
    }
  }

  private streamEnded(connection: RegisteredConnection): void {
    // The stream is gone: its permits go with it, and no flush timer may outlive it.
    connection.permits.stop();
    this.failPending(connection);
  }

  /**
   * True while anything of the instance is in flight on `connection`: a request pending its
   * answer, a gather, an outbound stream or subscription, a served stream or subscription, or a
   * handler running (or waiting for a handler slot). A drained DNS address waits for this to be
   * false before it closes its stream.
   */
  private connectionBusy(connection: RegisteredConnection): boolean {
    for (const pending of this.pending.values()) {
      if (pending.connection === connection) {
        return true;
      }
    }
    for (const gather of this.gathers.values()) {
      if (gather.connection === connection) {
        return true;
      }
    }
    for (const stream of this.outboundStreams.values()) {
      if (stream.connection === connection) {
        return true;
      }
    }
    for (const stream of this.servedStreams.values()) {
      if (stream.connection === connection) {
        return true;
      }
    }
    for (const active of this.active.values()) {
      if (active.connection === connection) {
        return true;
      }
    }
    return this.subscriptions.busyOn(connection);
  }

  /** @internal The plane a test reads (the route test drives it through `routeForTest`). */
  controlPlaneForTest(): ProcessorControlPlane | undefined {
    return this.controlPlane;
  }

  /** @internal `route`, exposed for the tests that drive it with a fake frame. */
  routeForTest(message: ServerMessage, connection: RegisteredConnection): void {
    this.route(message, connection);
  }

  /**
   * A `Notice` of a hub stream, on its read path, before the ack as after it: warned about once
   * per (kind, type, payload version, response version, event) on that stream (`logged`), counted,
   * and queued for the callback. Nothing here may stop the stream: a failure is reported and the
   * notice dropped.
   */
  private notice(frame: WireNotice, hubId: string, logged: Set<string>): void {
    try {
      const notice = noticeOf(frame, hubId);
      const key = noticeKey(notice);
      if (!logged.has(key)) {
        logged.add(key);
        noticeWarning(noticeLine(notice));
      }
      this.telemetry.noticeReceived(notice.kind, notice.type);
      this.notices.received(notice);
    } catch (error) {
      noticeWarning(
        `a Notice from hub ${hubId} could not be handled; dropped`,
        error instanceof Error ? (error.stack ?? error.message) : String(error),
      );
    }
  }

  private route(message: ServerMessage, connection: RegisteredConnection): void {
    switch (message.message?.$case) {
      case 'request': {
        const request = message.message.request;
        // A subscription request is passive at the hub: it spent no permit and gets none back.
        if (request.mode !== RequestMode.SUBSCRIPTION) {
          connection.permits.arrived();
        }
        const task = this.serve(request, connection);
        this.inflight.add(task);
        void task.then(
          () => this.inflight.delete(task),
          () => this.inflight.delete(task),
        );
        break;
      }
      case 'reply':
        this.settle(message.message.reply, connection);
        break;
      case 'error':
        this.fail(message.message.error, connection);
        break;
      case 'part':
        this.part(message.message.part, connection);
        break;
      case 'end':
        this.end(message.message.end, connection);
        break;
      case 'flow':
        this.servedStreams.get(message.message.flow.requestId)?.credit.add(message.message.flow.credits);
        break;
      case 'cancel':
        this.cancel(message.message.cancel.requestId);
        break;
      case 'control':
        this.controlPlane?.handle(message.message.control, connection);
        break;
      default:
        // Heartbeats and acks belong to later slices; controls are handled above.
        break;
    }
  }

  /** Serves one forwarded request in the mode its handler serves: unary, streaming or subscription. */
  private serve(request: Request, connection: RegisteredConnection): Promise<void> {
    if (request.mode === RequestMode.STREAMING) {
      return this.serveStream(request, connection);
    }
    if (request.mode === RequestMode.SUBSCRIPTION) {
      this.serveSubscription(request, connection);
      return Promise.resolve();
    }
    return this.serveUnary(request, connection);
  }

  /**
   * Registers a subscription target synchronously, when its request is read (before the token
   * check, so the limit and an id already open are decided first), then decides its admission off
   * the read loop. The decoded query is kept for the emitters' matches even before the admission;
   * a query that does not decode simply matches nothing, and the admission answers the refusal.
   */
  private serveSubscription(request: Request, connection: RegisteredConnection): void {
    const entry = this.handlers.get(request.type);
    let query: unknown;
    let decoded = false;
    if (entry !== undefined && entry.kind === 'subscription') {
      try {
        query = decodeMessageValue(entry.request, request.payload);
        decoded = true;
      } catch {
        // The admission decodes again and answers INVALID_REQUEST.
      }
    }
    const registered = this.subscriptions.register(request.id, request.type, connection, query, decoded);
    if ('refusal' in registered) {
      this.sendEnd(connection, request.id, registered.refusal.code, registered.refusal.message);
      return;
    }
    void this.admitSubscription(registered.subscription, request);
  }

  private async admitSubscription(subscription: ServedSubscription, request: Request): Promise<void> {
    const admission = await this.lookupAdmission(request);
    if (!admission.ok) {
      this.subscriptions.refuse(
        subscription,
        WireError.create({
          requestId: subscription.id,
          code: admission.refusal.code,
          message: admission.refusal.message,
        }),
      );
      return;
    }
    const entry = admission.entry;
    let payload = subscription.query;
    if (!subscription.decoded) {
      try {
        payload = decodeMessageValue(entry.request, request.payload);
      } catch (error) {
        this.subscriptions.refuse(
          subscription,
          WireError.create({
            requestId: subscription.id,
            code: WireErrorCode.INVALID_REQUEST,
            message: messageOf(error),
          }),
        );
        return;
      }
    }
    if (!allowsGuards(entry.guards, admission.caller, payload)) {
      this.subscriptions.refuse(
        subscription,
        WireError.create({
          requestId: subscription.id,
          code: WireErrorCode.PERMISSION_DENIED,
          message: 'access denied',
        }),
      );
      return;
    }
    subscription.query = payload;
    subscription.admit();
  }

  /**
   * The admission every mode shares: the forwarded token first (a token that fails is
   * `UNAUTHENTICATED`, never `NO_HANDLER`, for a type this instance does not serve too), then the
   * lookup and the mode/kind table, then the anonymous refusal of a guarded handler before its
   * payload is decoded (library-authors/messages.md, Forwarded identity; L1-IDENTITY).
   */
  private async lookupAdmission(request: Request): Promise<Admission> {
    const authorization = request.headers.authorization;
    let caller: Caller | undefined;
    try {
      caller = await this.identities.resolve(authorization);
    } catch (error) {
      return { ok: false, refusal: { code: WireErrorCode.UNAUTHENTICATED, message: messageOf(error) } };
    }
    const entry = this.handlers.get(request.type);
    if (entry === undefined) {
      return { ok: false, refusal: unservedRefusal(request) };
    }
    const refusal = refusalFor(entry, request);
    if (refusal !== undefined) {
      return { ok: false, refusal };
    }
    if (entry.guards.length > 0 && caller === undefined) {
      return {
        ok: false,
        refusal: { code: WireErrorCode.UNAUTHENTICATED, message: 'handler requires authentication' },
      };
    }
    return { ok: true, entry, caller, authorization };
  }

  private async serveUnary(request: Request, connection: RegisteredConnection): Promise<void> {
    // The hub spent one of this stream's permits on a non-subscription request; its grant goes back
    // whatever the outcome, refused or answered (protocol.md, Flow control: L1-PERMITS).
    const counted = request.mode !== RequestMode.SUBSCRIPTION;
    try {
      const admission = await this.lookupAdmission(request);
      if (!admission.ok) {
        this.replyError(connection, request.id, admission.refusal.code, admission.refusal.message);
        return;
      }
      const { entry, caller, authorization } = admission;
      const controller = new AbortController();
      this.active.set(request.id, { requestId: request.id, controller, connection });
      // The local capacity, announced as `Register.initial_permits`: no more handlers run at once,
      // so a hub that ignores flow control still cannot overrun the instance.
      await this.slots.acquire();
      try {
        if (controller.signal.aborted) {
          return;
        }
        // The request's `snodra-schema-version` names this definition's version (the hub routed by
        // it), so the payload is decoded against it; the reply is encoded against `entry.reply`,
        // the definition whose version the caller named in `snodra-response-schema-version`.
        let payload: unknown;
        try {
          payload = decodeMessageValue(entry.request, request.payload);
        } catch (error) {
          this.replyError(connection, request.id, WireErrorCode.INVALID_REQUEST, messageOf(error));
          return;
        }
        // The guard's rule runs once the payload decoded, so a message rule can read it: a
        // caller it refuses is PERMISSION_DENIED and the handler never runs (a payload that does
        // not decode was INVALID_REQUEST for any authenticated caller).
        if (!allowsGuards(entry.guards, caller, payload)) {
          this.replyError(connection, request.id, WireErrorCode.PERMISSION_DENIED, 'access denied');
          return;
        }
        const context: HandlerContext = {
          signal: controller.signal,
          correlationId: correlationOf(request),
          caller,
          headers: { ...request.headers },
        };
        let result: unknown;
        try {
          result = await this.telemetry.handle(handlingOf(request), () =>
            runInHandlerContext(context, authorization, () => entry.handler(payload, context)),
          );
        } catch (error) {
          if (!controller.signal.aborted) {
            this.replyFailure(connection, request.id, error);
          }
          return;
        }
        if (controller.signal.aborted) {
          return;
        }
        let bytes: Uint8Array;
        try {
          bytes = entry.idempotent ? (result as Uint8Array) : encodeMessageValue(entry.reply, result);
        } catch (error) {
          this.replyFailure(connection, request.id, new HandlerError(messageOf(error), { cause: error }));
          return;
        }
        this.sendReply(connection, request.id, { $case: 'payload', payload: bytes });
      } finally {
        this.active.delete(request.id);
        this.pool?.inFlightChanged();
        this.slots.release();
      }
    } finally {
      if (counted) {
        connection.permits.finished();
      }
    }
  }

  /**
   * Serves a streaming request: the handler's items as numbered `ReplyPart`s under the caller's
   * credit, then one `ReplyEnd` (with the handler's failure when it threw). A refusal before the
   * handler ran is that one `ReplyEnd` and no part. A hub `Cancel` ends it with nothing more
   * written; the permit goes back when the handler returns.
   */
  private async serveStream(request: Request, connection: RegisteredConnection): Promise<void> {
    try {
      const admission = await this.lookupAdmission(request);
      if (!admission.ok) {
        this.sendEnd(connection, request.id, admission.refusal.code, admission.refusal.message);
        return;
      }
      const { entry, caller, authorization } = admission;
      const controller = new AbortController();
      this.active.set(request.id, { requestId: request.id, controller, connection });
      const credit = new StreamCredit(request.initialCredit === 0 ? DEFAULT_INITIAL_CREDIT : request.initialCredit);
      const served = new ServedStream(request.id, connection, credit);
      this.servedStreams.set(request.id, served);
      try {
        await this.slots.acquire();
        try {
          if (controller.signal.aborted) {
            return;
          }
          let payload: unknown;
          try {
            payload = decodeMessageValue(entry.request, request.payload);
          } catch (error) {
            this.sendEnd(connection, request.id, WireErrorCode.INVALID_REQUEST, messageOf(error));
            return;
          }
          if (!allowsGuards(entry.guards, caller, payload)) {
            this.sendEnd(connection, request.id, WireErrorCode.PERMISSION_DENIED, 'access denied');
            return;
          }
          const context: HandlerContext = {
            signal: controller.signal,
            correlationId: correlationOf(request),
            caller,
            headers: { ...request.headers },
          };
          const stream = entry.stream;
          if (stream === undefined) {
            this.sendEnd(
              connection,
              request.id,
              WireErrorCode.INVALID_REQUEST,
              `${request.type} is not a streaming query handler`,
            );
            return;
          }
          // The handler's span covers its items too: the stream is pumped inside the handling
          // context, so a request the handler sends from its generator carries the same trace.
          await this.telemetry.handle(handlingOf(request), () =>
            runInHandlerContext(context, authorization, async () => {
              let iterable: AsyncIterable<unknown> | AsyncIterator<unknown>;
              try {
                iterable = await stream(payload, context);
              } catch (error) {
                if (!controller.signal.aborted) {
                  served.end(errorToWire(request.id, error));
                }
                return;
              }
              await this.pumpStream(served, iterable, entry.reply, controller);
            }),
          );
        } finally {
          this.slots.release();
        }
      } finally {
        this.active.delete(request.id);
        this.servedStreams.delete(request.id);
        this.pool?.inFlightChanged();
      }
    } finally {
      connection.permits.finished();
    }
  }

  /** Pulls one item at a time from a streaming handler, writing it once the caller's credit allows. */
  private async pumpStream(
    served: ServedStream,
    iterable: AsyncIterable<unknown> | AsyncIterator<unknown>,
    item: MessageDefinition,
    controller: AbortController,
  ): Promise<void> {
    const iterator = asAsyncIterator(iterable);
    let failure: unknown;
    try {
      for (;;) {
        let next: IteratorResult<unknown>;
        try {
          next = await iterator.next();
        } catch (error) {
          failure = error;
          break;
        }
        if (next.done === true) {
          break;
        }
        if (controller.signal.aborted) {
          await closeIterator(iterator);
          return;
        }
        let bytes: Uint8Array;
        try {
          bytes = encodeMessageValue(item, next.value);
        } catch (error) {
          failure = new HandlerError(messageOf(error), { cause: error });
          break;
        }
        const outcome = await served.credit.take(controller.signal, this.settings.streamCreditTimeout, this.clock);
        if (outcome === 'closed') {
          await closeIterator(iterator);
          return;
        }
        if (outcome === 'timeout') {
          const message = `no credit within ${durationText(this.settings.streamCreditTimeout)}`;
          served.end(WireError.create({ requestId: served.id, code: WireErrorCode.TIMEOUT, message }));
          controller.abort();
          await closeIterator(iterator);
          return;
        }
        if (!served.part(bytes)) {
          await closeIterator(iterator);
          return;
        }
      }
    } finally {
      if (failure !== undefined || controller.signal.aborted) {
        await closeIterator(iterator);
      }
    }
    if (controller.signal.aborted) {
      return;
    }
    served.end(failure === undefined ? undefined : errorToWire(served.id, failure));
  }

  /** The one `ReplyEnd` of a streaming request refused before its handler produced anything. */
  private sendEnd(connection: RegisteredConnection, requestId: string, code: WireErrorCode, message: string): void {
    const end = ReplyEnd.create({
      requestId,
      error: WireError.create({ requestId, code, message }),
    });
    try {
      connection.send(ClientMessage.create({ message: { $case: 'end', end } }));
    } catch {
      // The stream the request arrived on is gone; the hub has already forgotten the request.
    }
  }

  private replyError(connection: RegisteredConnection, requestId: string, code: WireErrorCode, message: string): void {
    this.sendReply(connection, requestId, {
      $case: 'error',
      error: WireError.create({ requestId, code, message }),
    });
  }

  private replyFailure(connection: RegisteredConnection, requestId: string, error: unknown): void {
    this.sendReply(connection, requestId, { $case: 'error', error: errorToWire(requestId, error) });
  }

  private sendReply(connection: RegisteredConnection, requestId: string, result: WireReply['result']): void {
    const reply = WireReply.create({ requestId, result });
    try {
      connection.send(ClientMessage.create({ message: { $case: 'reply', reply } }));
    } catch {
      // The stream the request arrived on is gone; the hub has already forgotten the request.
    }
  }

  private cancel(requestId: string): void {
    // A streaming request writes nothing more once the hub cancelled it; a unary one is aborted
    // through its signal and answers nothing; a subscription target is removed.
    this.servedStreams.get(requestId)?.cancel();
    if (this.subscriptions.cancel(requestId)) {
      return;
    }
    const active = this.active.get(requestId);
    if (active !== undefined) {
      active.controller.abort();
    }
  }

  private settle(reply: WireReply, connection: RegisteredConnection): void {
    const pending = this.pending.get(reply.requestId);
    if (pending === undefined || pending.connection !== connection) {
      return;
    }
    this.pending.delete(reply.requestId);
    this.clearPending(pending);
    this.pool?.inFlightChanged();
    pending.resolve({ kind: 'reply', reply });
  }

  /**
   * A hub `Error` for a request this instance sent: a gather rejects, a unary call rejects, and a
   * streaming query or subscription fails at once with the hub's code (it is answered before any
   * part when the hub refuses the request as a whole). Routing it through the outbound stream keeps
   * the one frame order: parts already queued are read first.
   */
  private fail(error: WireError, connection: RegisteredConnection): void {
    const gather = this.gathers.get(error.requestId);
    if (gather !== undefined) {
      if (gather.connection !== connection) {
        return;
      }
      this.gathers.delete(error.requestId);
      this.clearGather(gather);
      this.pool?.inFlightChanged();
      gather.fail(errorFromWire(gather.type, error));
      return;
    }
    const stream = this.outboundStreams.get(error.requestId);
    if (stream !== undefined) {
      if (stream.connection === connection) {
        stream.push({ kind: 'error', error });
      }
      return;
    }
    const pending = this.pending.get(error.requestId);
    if (pending === undefined || pending.connection !== connection) {
      return;
    }
    this.pending.delete(error.requestId);
    this.clearPending(pending);
    this.pool?.inFlightChanged();
    pending.resolve({ kind: 'error', error });
  }

  /** One part: a gather target's answer, or an item of a streaming query this instance sent. */
  private part(part: ReplyPart, connection: RegisteredConnection): void {
    const gather = this.gathers.get(part.requestId);
    if (gather !== undefined) {
      if (gather.connection === connection) {
        gather.push(part);
      }
      return;
    }
    const stream = this.outboundStreams.get(part.requestId);
    if (stream !== undefined && stream.connection === connection) {
      stream.push({ kind: 'part', part });
    }
  }

  /** The `ReplyEnd` of a gather (every target answered, or the deadline passed) or of a stream. */
  private end(end: ReplyEnd, connection: RegisteredConnection): void {
    const gather = this.gathers.get(end.requestId);
    if (gather !== undefined) {
      if (gather.connection !== connection) {
        return;
      }
      this.gathers.delete(end.requestId);
      this.clearGather(gather);
      this.pool?.inFlightChanged();
      if (end.error !== undefined) {
        gather.fail(errorFromWire(gather.type, end.error));
        return;
      }
      gather.end(end);
      return;
    }
    const stream = this.outboundStreams.get(end.requestId);
    if (stream !== undefined && stream.connection === connection) {
      stream.push({ kind: 'end', end });
    }
  }

  private cancelGather(id: string, error: SnodraError): void {
    const gather = this.gathers.get(id);
    if (gather === undefined) {
      return;
    }
    this.gathers.delete(id);
    this.clearGather(gather);
    this.pool?.inFlightChanged();
    try {
      gather.connection.send(
        ClientMessage.create({
          message: { $case: 'cancel', cancel: Cancel.create({ requestId: id, reason: error.message }) },
        }),
      );
    } catch {
      // The stream is gone; the hub has already forgotten the gather and its targets.
    }
    gather.fail(error);
  }

  private abandonGather(id: string): void {
    const gather = this.gathers.get(id);
    if (gather === undefined) {
      return;
    }
    this.gathers.delete(id);
    this.clearGather(gather);
    this.pool?.inFlightChanged();
  }

  private clearGather(gather: PendingGather): void {
    if (gather.timer !== undefined) {
      this.clock.clearTimeout(gather.timer);
      gather.timer = undefined;
    }
    if (gather.signal !== undefined && gather.onAbort !== undefined) {
      gather.signal.removeEventListener('abort', gather.onAbort);
      gather.onAbort = undefined;
    }
  }

  private failPending(connection: RegisteredConnection): void {
    for (const [id, gather] of this.gathers) {
      if (gather.connection !== connection) {
        continue;
      }
      this.gathers.delete(id);
      this.clearGather(gather);
      this.pool?.inFlightChanged();
      gather.fail(new OutcomeUnknownError(`the hub stream ended before the gather of '${gather.type}' answered`));
    }
    for (const [id, stream] of this.outboundStreams) {
      if (stream.connection !== connection) {
        continue;
      }
      this.outboundStreams.delete(id);
      this.pool?.inFlightChanged();
      stream.lost();
    }
    // A streaming request served here held its permit for a stream the hub has forgotten: cancel
    // it and its handler, so neither waits for credit that will never come.
    for (const [id, served] of this.servedStreams) {
      if (served.connection !== connection) {
        continue;
      }
      this.servedStreams.delete(id);
      this.pool?.inFlightChanged();
      served.cancel();
      this.active.get(id)?.controller.abort();
    }
    this.subscriptions.streamLost(connection);
    for (const [id, pending] of this.pending) {
      if (pending.connection !== connection) {
        continue;
      }
      this.pending.delete(id);
      this.clearPending(pending);
      this.pool?.inFlightChanged();
      pending.reject(new OutcomeUnknownError(`the hub stream ended before '${pending.type}' answered`));
    }
  }

  private rejectAllPending(error: OutcomeUnknownError): void {
    for (const [id, gather] of this.gathers) {
      this.gathers.delete(id);
      this.clearGather(gather);
      gather.fail(error);
    }
    for (const [id, stream] of this.outboundStreams) {
      this.outboundStreams.delete(id);
      stream.lost();
    }
    for (const [id, pending] of this.pending) {
      this.pending.delete(id);
      this.clearPending(pending);
      pending.reject(error);
    }
    this.pool?.inFlightChanged();
  }

  private clearPending(pending: PendingCall): void {
    pending.cancelGuard?.();
    pending.cancelGuard = undefined;
    if (pending.signal !== undefined && pending.onAbort !== undefined) {
      pending.signal.removeEventListener('abort', pending.onAbort);
      pending.onAbort = undefined;
    }
  }

  private cancelPending(id: string, error: SnodraError): void {
    const pending = this.pending.get(id);
    if (pending === undefined) {
      return;
    }
    this.pending.delete(id);
    this.clearPending(pending);
    this.pool?.inFlightChanged();
    try {
      pending.connection.send(
        ClientMessage.create({
          message: { $case: 'cancel', cancel: Cancel.create({ requestId: id, reason: error.message }) },
        }),
      );
    } catch {
      // The stream is gone; the hub has already forgotten the request.
    }
    pending.reject(error);
  }

  /**
   * The caller's own part of a call, before anything waits: the reserved-header refusal, the
   * timeout rule, the payload and the headers. A call refused here reports no outcome
   * (`Telemetry.requestDone`), as the references exclude a refused call; it also never waits for
   * a hub, so it is the part of a call that stays out of the clock.
   */
  private prepareRequest(
    definition: MessageDefinition,
    reply: MessageDefinition,
    value: unknown,
    options: SendOptions,
  ): {
    readonly timeoutMs: number;
    readonly payload: Uint8Array;
    readonly headers: Record<string, string>;
    readonly priority: number;
  } {
    // A reserved header is the caller's mistake: refused before anything is sent, never silently
    // overwritten (library-authors/messages.md, Request headers).
    const own = options.headers ?? {};
    for (const name of Object.keys(own)) {
      if (RESERVED_HEADERS.has(name.toLowerCase())) {
        throw new ReservedHeaderError(
          `header '${name}' is set by the library and cannot be given in SendOptions.headers`,
        );
      }
    }
    const timeoutMs = options.timeoutMs ?? this.settings.requestTimeout ?? 0;
    if (!Number.isInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0xffffffff) {
      throw new ConfigurationError(
        `timeoutMs must be an integer from 0 to 4294967295, got ${String(options.timeoutMs)}`,
      );
    }
    // The caller cancelled it before anything was built: refused before the payload is encoded and
    // before the trace context is injected, and never reported (`requestDone`).
    if (options.signal?.aborted) {
      throw new NeverSentError('the request was cancelled before it was sent');
    }
    return {
      timeoutMs,
      payload: encodeMessageValue(definition, value),
      headers: this.outgoingHeaders(definition, reply, own),
      priority: this.priorityOf(definition.type, options),
    };
  }

  /** `Request.priority`: the per-call choice, else the app's priority for the type, else 0. */
  private priorityOf(type: string, options: SendOptions): number {
    const value = options.priority;
    if (value === undefined) {
      if (!Object.hasOwn(this.settings.priorities, type)) {
        return 0;
      }
      return this.settings.priorities[type] ?? 0;
    }
    if (!Number.isInteger(value) || value < -2_147_483_648 || value > 2_147_483_647) {
      throw new ConfigurationError(`priority must be an integer from -2147483648 to 2147483647, got ${String(value)}`);
    }
    return value;
  }

  /**
   * Whether a call may start now: before `start()` it is the registration-closed refusal; once
   * shutdown began (or ended) a call outside a handler still draining is never sent with the
   * protocol's shutdown text (a handler being drained may still send while the streams stay open).
   */
  private refuseCallOutsideStartup(type: string): void {
    if (this.state === 'new' || this.state === 'starting') {
      throw new RegistrationClosedError('the app is not started');
    }
    if (this.state === 'stopped' || (this.state === 'stopping' && currentHandlerContext() === undefined)) {
      throw new NeverSentError(`'${type}' not sent: the app is shutting down`);
    }
  }

  /**
   * Everything a multi-part call shares before it is written: the caller's part (`prepareRequest`)
   * and the state checks; the hubs are chosen live at every hop when it is written (`writeRequest`).
   */
  private async prepareCall(
    definition: MessageDefinition,
    reply: MessageDefinition,
    value: unknown,
    options: SendOptions,
    mode: 'unary' | 'multi' = 'unary',
  ): Promise<{
    readonly timeoutMs: number;
    readonly payload: Uint8Array;
    readonly headers: Record<string, string>;
    readonly priority: number;
  }> {
    const prepared = this.prepareRequest(definition, reply, value, options);
    this.refuseCallOutsideStartup(definition.type);
    if (this.hubless()) {
      throw mode === 'multi'
        ? new NeverSentError(`the app connects to no hub (sending ${definition.type})`)
        : new NoHandlerError(definition.type);
    }
    return prepared;
  }

  /**
   * Writes one streaming query and returns its frame queue once it is open: its first part arrived
   * (or it ended cleanly with none). The retry policy applies until that first part, each attempt
   * sending the caller's chosen idle timeout whole with a fresh id; the shared budget bounds only
   * when an attempt may start (`protocol.md`, Never sent or outcome unknown). The first part is
   * guarded at twice the hub's bound plus the margin, because the hub bounds a queue wait by the
   * timeout and starts its idle clock at the forward; every later part at the bound plus the margin.
   */
  private async openStream(
    definition: MessageDefinition,
    item: MessageDefinition,
    value: unknown,
    options: SendOptions,
  ): Promise<StreamHandle> {
    const credit = initialCreditOf(options.initialCredit);
    const maxResults = maxResultsOf(options.maxResults);
    const prepared = await this.prepareCall(definition, item, value, options, 'multi');
    const policy = retryPolicyOf(options.retry, this.settings.retry);
    return this.retryAttempts(
      RequestKind.QUERY,
      definition.type,
      prepared.timeoutMs,
      options,
      policy,
      true,
      (timeoutMs) => this.openStreamAttempt(definition, item, options, prepared, credit, maxResults, timeoutMs),
      undefined,
    );
  }

  /** One streaming-query attempt: a fresh id written to a live hub, then its first frame awaited. */
  private async openStreamAttempt(
    definition: MessageDefinition,
    item: MessageDefinition,
    options: SendOptions,
    prepared: {
      readonly timeoutMs: number;
      readonly payload: Uint8Array;
      readonly headers: Record<string, string>;
      readonly priority: number;
    },
    credit: number,
    maxResults: number,
    timeoutMs: number,
  ): Promise<StreamHandle> {
    const id = randomUUID();
    const wire = Request.create({
      id,
      kind: RequestKind.QUERY,
      type: definition.type,
      routingKey: options.routingKey ?? '',
      payload: prepared.payload,
      headers: prepared.headers,
      timeoutMs,
      priority: prepared.priority,
      mode: RequestMode.STREAMING,
      initialCredit: credit,
      maxResults,
    });
    // A stream is bound to the hub it was written to; only an unwritten one moves.
    const connection = await this.writeRequest(wire, definition.type, timeoutMs, options.signal);
    const guard = guardMs(connection.ack, definition.type, timeoutMs);
    const firstGuard = Math.min(guard + Math.max(guard - LOCAL_GUARD_MARGIN_MS, 0), 0x7fffffff);
    const stream = new OutboundStream(id, definition.type, connection, this.clock, credit);
    this.outboundStreams.set(id, stream);
    const close = (): void => {
      this.outboundStreams.delete(id);
      this.pool?.inFlightChanged();
    };
    const cleanup = (cancel?: string): void => {
      if (cancel !== undefined) {
        stream.cancel(cancel);
      }
      stream.dispose();
      close();
    };
    const event = await stream.next(firstGuard, options.signal);
    if (event === 'timeout') {
      cleanup('no part within the local guard');
      throw new MessageTimeoutError(definition.type);
    }
    switch (event.kind) {
      case 'aborted':
        cleanup('collector cancelled');
        throw new CancelledError('the stream was cancelled');
      case 'lost':
        cleanup();
        throw new OutcomeUnknownError(`the hub stream ended before '${definition.type}' ended`);
      case 'error':
        cleanup();
        throw errorFromWire(definition.type, event.error);
      case 'part': {
        const seq = Number(event.part.seq);
        if (seq !== 1) {
          const reason =
            seq > 1
              ? `stream ${definition.type} lost ${seq - 1} part(s)`
              : `stream ${definition.type} part seq ${seq} out of order (expected 1)`;
          cleanup(reason);
          throw new InvalidRequestError(reason);
        }
        if (event.part.error !== undefined) {
          cleanup();
          throw errorFromWire(definition.type, event.part.error);
        }
        return {
          stream,
          firstGuard,
          guard,
          decode: (part) => decodeMessageValue(item, part.payload),
          close,
          first: event,
        };
      }
      case 'end':
        if (event.end.error !== undefined) {
          cleanup();
          throw errorFromWire(definition.type, event.end.error);
        }
        if (event.end.parts > 0) {
          cleanup();
          throw new InvalidRequestError(`stream ${definition.type} lost ${event.end.parts} part(s)`);
        }
        return {
          stream,
          firstGuard,
          guard,
          decode: (part) => decodeMessageValue(item, part.payload),
          close,
          first: event,
        };
    }
  }

  private async call(
    kind: RequestKind,
    definition: MessageDefinition,
    value: unknown,
    reply: MessageDefinition,
    options: SendOptions,
  ): Promise<unknown> {
    const local = this.localEntry(kind, definition.type);
    if (local !== undefined) {
      return this.callLocally(local, kind, definition, value, reply, options);
    }
    // The caller's own part first: a refused option (a reserved header, a timeout out of range, an
    // impossible retry policy) or an unencodable payload reports no outcome, as the references
    // exclude a refused call.
    const prepared = this.prepareRequest(definition, reply, value, options);
    const policy = retryPolicyOf(options.retry, this.settings.retry);
    // One outcome per call, from here to its result: the lifecycle checks, the wait for a live hub
    // and every hop and retry are inside, so a call that cannot reach a hub is reported too, with
    // the wait in its duration. A call the caller cancelled reports nothing (its own cancellation
    // is not an outcome).
    const started = this.clock.now();
    let cancelledByCaller = false;
    const onCallerAbort = () => {
      cancelledByCaller = true;
    };
    let failure: unknown;
    let answered = false;
    try {
      const result =
        policy !== undefined && policy.maxAttempts > 1
          ? await this.retrying(kind, definition, reply, prepared, options, policy, onCallerAbort)
          : await this.attemptCall(kind, definition.type, reply, prepared, options, prepared.timeoutMs, onCallerAbort);
      answered = true;
      return result;
    } catch (error) {
      // A `NEVER_SENT` refusal with the caller's signal aborted is that cancellation, before the
      // request was written or while it waited for a hub; the abort listener sets the flag for a
      // call that was already pending.
      if (!cancelledByCaller && options.signal?.aborted === true && error instanceof NeverSentError) {
        cancelledByCaller = true;
      }
      failure = error;
      throw error;
    } finally {
      if (!cancelledByCaller) {
        this.telemetry.requestDone(
          kindLabel(kind),
          definition.type,
          answered ? 'ok' : outcomeOf(failure),
          (this.clock.now() - started) / 1000,
        );
      }
    }
  }

  /**
   * One attempt of a unary call: a fresh id, then the live hubs tried one by one, read again at
   * every hop, within one deadline (`protocol.md`, Several hubs, L1-HUB-FAILOVER). A request not
   * written (its stream refused the write) moves with the same id; a `NO_HANDLER` walks the
   * remaining live hubs. A hub is tried once per call; when no live untried hub is left and none
   * declined, a change of the live hubs starts over with them, within the deadline.
   */
  private async attemptCall(
    kind: RequestKind,
    type: string,
    reply: MessageDefinition | undefined,
    prepared: { readonly payload: Uint8Array; readonly headers: Record<string, string>; readonly priority: number },
    options: SendOptions,
    timeoutMs: number,
    onCallerAbort: () => void,
  ): Promise<unknown> {
    if (options.signal?.aborted) {
      throw new NeverSentError('the request was cancelled before it was sent');
    }
    this.refuseCallOutsideStartup(type);
    if (this.hubless()) {
      throw new NoHandlerError(type);
    }
    const request = Request.create({
      id: randomUUID(),
      kind,
      type,
      routingKey: options.routingKey ?? '',
      payload: prepared.payload,
      headers: prepared.headers,
      timeoutMs,
      priority: prepared.priority,
    });
    const waitBound = timeoutMs > 0 ? timeoutMs : DEFAULT_CALL_DEADLINE_MS;
    const pool = this.pool;
    if (pool === undefined) {
      throw new NoHandlerError(type);
    }
    const deadline = this.clock.now() + waitBound;
    const tried = new Set<RegisteredConnection>();
    let moves = 0;
    let declined: unknown;
    for (;;) {
      const connection = pool.pick(request.routingKey, tried);
      if (connection === undefined && declined !== undefined) {
        throw declined;
      }
      const left = deadline - this.clock.now();
      if (connection === undefined || left <= 0) {
        if (connection === undefined && left > 0) {
          const outcome = await this.waitPoolChange(pool, left, options.signal, onCallerAbort);
          if (outcome === 'changed') {
            tried.clear();
            continue;
          }
          if (outcome === 'aborted') {
            throw new NeverSentError('the request was cancelled before it was sent');
          }
          if (outcome === 'stopped') {
            throw new NeverSentError(`'${type}' not sent: the app is shutting down`);
          }
        }
        if (declined !== undefined) {
          throw new NeverSentError(`no hub took '${type}' within its deadline`);
        }
        if (tried.size === 0) {
          throw new NeverSentError(`no hub took '${type}' within ${durationText(waitBound)}`);
        }
        throw new NeverSentError(`no hub took '${type}' within its deadline`);
      }
      const hop = await this.sendUnaryHop(request, type, reply, connection, timeoutMs, options.signal, onCallerAbort);
      if (hop.kind === 'not-taken') {
        tried.add(connection);
        moves += 1;
        if (moves > MAX_UNWRITTEN_MOVES) {
          throw new NeverSentError(`'${type}' not written: ${moves} hub streams lost before it was`);
        }
        continue;
      }
      if (hop.kind === 'declined') {
        tried.add(connection);
        declined = hop.error;
        continue;
      }
      return hop.value;
    }
  }

  /** Sends one hop of a unary call on `connection`; resolves with the decoded answer or what came of it. */
  private sendUnaryHop(
    request: Request,
    type: string,
    reply: MessageDefinition | undefined,
    connection: RegisteredConnection,
    timeoutMs: number,
    signal: AbortSignal | undefined,
    onCallerAbort: () => void,
  ): Promise<
    | { readonly kind: 'value'; readonly value: unknown }
    | { readonly kind: 'not-taken' }
    | { readonly kind: 'declined'; readonly error: unknown }
  > {
    return new Promise((resolve, reject) => {
      try {
        connection.send(ClientMessage.create({ message: { $case: 'request', request } }));
      } catch {
        resolve({ kind: 'not-taken' });
        return;
      }
      const pending: PendingCall = {
        id: request.id,
        type,
        reply,
        connection,
        resolve: (answer) => {
          if (answer.kind === 'error') {
            if (answer.error.code === WireErrorCode.NO_HANDLER) {
              resolve({ kind: 'declined', error: errorFromWire(type, answer.error) });
            } else {
              reject(errorFromWire(type, answer.error));
            }
            return;
          }
          const result = answer.reply.result;
          if (result?.$case === 'payload') {
            try {
              resolve({
                kind: 'value',
                value: reply === undefined ? undefined : decodeMessageValue(reply, result.payload),
              });
            } catch (error) {
              reject(error);
            }
          } else if (result?.$case === 'error') {
            reject(errorFromWire(type, result.error));
          } else {
            reject(new InvalidRequestError('the reply carries no result'));
          }
        },
        reject,
        cancelGuard: undefined,
        signal,
        onAbort: undefined,
      };
      this.pending.set(request.id, pending);
      // The local guard is the hub's bound for the request plus 1 s: the hub answers TIMEOUT
      // itself normally, this covers a hub that never answers.
      const guard = reply === undefined ? hubGuardMs : guardMs;
      pending.cancelGuard = scheduleDelay(this.clock, guard(connection.ack, type, timeoutMs), () =>
        this.cancelPending(request.id, new MessageTimeoutError(type)),
      );
      if (signal !== undefined) {
        const onAbort = () => {
          onCallerAbort();
          this.cancelPending(request.id, new CancelledError('the request was cancelled'));
        };
        pending.onAbort = onAbort;
        signal.addEventListener('abort', onAbort, { once: true });
      }
    });
  }

  /**
   * Waits for the pool's live hubs to change, the call's remaining time or its cancellation.
   * Resolves `changed`, `timeout`, `aborted` or `stopped`.
   */
  private waitPoolChange(
    pool: HubPool,
    leftMs: number,
    signal: AbortSignal | undefined,
    onCallerAbort: () => void,
  ): Promise<'changed' | 'timeout' | 'aborted' | 'stopped'> {
    return new Promise((resolve) => {
      let done = false;
      let timer: ClockTimer | undefined;
      let onAbort: (() => void) | undefined;
      const live = pool.waitForLive();
      const closed = pool.waitForClose();
      const finish = (outcome: 'changed' | 'timeout' | 'aborted' | 'stopped'): void => {
        if (done) {
          return;
        }
        done = true;
        live.cancel();
        closed.cancel();
        if (timer !== undefined) {
          this.clock.clearTimeout(timer);
        }
        if (signal !== undefined && onAbort !== undefined) {
          signal.removeEventListener('abort', onAbort);
        }
        resolve(outcome);
      };
      live.promise.then(() => finish('changed'));
      closed.promise.then(() => finish('stopped'));
      pool.done.then(() => finish('stopped'));
      timer = this.clock.setTimeout(() => finish('timeout'), Math.max(0, leftMs));
      if (signal !== undefined) {
        onAbort = () => {
          onCallerAbort();
          finish('aborted');
        };
        signal.addEventListener('abort', onAbort, { once: true });
        if (signal.aborted) {
          onAbort();
        }
      }
    });
  }

  /** One command attempt by wire type, without inheriting the caller or the app's retry policy. */
  private rawSagaRoute(type: string): RawSagaRoute {
    const local = this.localEntry(RequestKind.COMMAND, type);
    const configured = this.settings.sagasRelaySendTimeout;
    if (local !== undefined) {
      return {
        throughHub: false,
        timeoutMs: configured,
        send: async (raw, signal) => {
          const request = Request.create({
            id: randomUUID(),
            kind: RequestKind.COMMAND,
            priority: this.priorityOf(type, {}),
            ...raw,
          });
          await this.invokeLocally(local, request, undefined, undefined, signal, true);
        },
      };
    }
    if (this.hubless()) {
      return {
        throughHub: false,
        timeoutMs: configured,
        send: async () => {
          throw new NoHandlerError(type);
        },
      };
    }
    const timeoutMs = this.settings.requestTimeout ?? 0;
    // A hop can start just before the failover deadline. A newly acknowledged hub can name
    // any uint32 bound, so allow that full guard; the call's actual per-hop guard still ends it.
    const guard = (timeoutMs || 0xffffffff) + LOCAL_GUARD_MARGIN_MS;
    const callBound = READY_TIMEOUT_MS + (timeoutMs || DEFAULT_CALL_DEADLINE_MS) + guard;
    return {
      throughHub: true,
      timeoutMs: Math.max(configured, callBound + 10_000),
      send: async (raw, signal) => {
        await this.attemptCall(
          RequestKind.COMMAND,
          type,
          undefined,
          { ...raw, priority: this.priorityOf(type, {}) },
          { ...(raw.routingKey === undefined ? {} : { routingKey: raw.routingKey }), signal },
          timeoutMs,
          () => {},
        );
      },
    };
  }

  /**
   * A call under a retry policy (`policy.maxAttempts` > 1): the budget is the caller's timeout,
   * else the hub's timeout for the type, else 5 s; every attempt sends what is left of it, and a
   * retry starts only with at least `max(initial backoff, 250 ms)` left after its jittered wait.
   * The failure that is not retried is the call's answer.
   */
  private retrying(
    kind: RequestKind,
    definition: MessageDefinition,
    reply: MessageDefinition,
    prepared: {
      readonly timeoutMs: number;
      readonly payload: Uint8Array;
      readonly headers: Record<string, string>;
      readonly priority: number;
    },
    options: SendOptions,
    policy: RetryPolicy,
    onCallerAbort: () => void,
  ): Promise<unknown> {
    return this.retryAttempts(
      kind,
      definition.type,
      prepared.timeoutMs,
      options,
      policy,
      false,
      (timeoutMs) => this.attemptCall(kind, definition.type, reply, prepared, options, timeoutMs, onCallerAbort),
      undefined,
      onCallerAbort,
    );
  }

  /**
   * Runs one call kind's attempts under `policy`: each attempt gets a fresh request id and sends
   * its timeout as `wholeTimeout` says (the caller's chosen timeout as it is for a streaming query,
   * else what is left of the budget, at least 1 ms), all sharing one budget: the caller's timeout,
   * else the hub's per-type override or default, else 5 s. A retry starts only with at least
   * `max(initial backoff, 250 ms)` left after its jittered wait. `canRetry` lets an attempt that
   * already delivered a part refuse further retries. Nothing is retried in a hubless app.
   */
  private async retryAttempts<T>(
    kind: RequestKind,
    type: string,
    chosenTimeoutMs: number,
    options: SendOptions,
    policy: RetryPolicy | undefined,
    wholeTimeout: boolean,
    run: (timeoutMs: number) => Promise<T>,
    canRetry: (() => boolean) | undefined,
    onCallerAbort: () => void = () => {},
  ): Promise<T> {
    // A hubless app answers its own types in-process; a type it does not serve is `NO_HANDLER` at
    // once, because no hub will bring an owner. Nothing to retry (Python `with_retry`'s hubless
    // guard, Go `localRefusal`, Rust `no_handler_without_hub`).
    if (this.hubless() || policy === undefined || policy.maxAttempts <= 1) {
      return run(chosenTimeoutMs);
    }
    const ack = this.pool?.connections()[0]?.ack;
    const budget = retryBudgetMs(ack, type, chosenTimeoutMs, DEFAULT_CALL_DEADLINE_MS);
    const deadline = this.clock.now() + budget;
    const minLeft = Math.max(policy.initialBackoffMs, RETRY_MIN_REMAINING_MS);
    for (let attempt = 1; ; attempt += 1) {
      const remaining = Math.max(deadline - this.clock.now(), 1);
      try {
        return await run(wholeTimeout ? chosenTimeoutMs : remaining);
      } catch (error) {
        if (
          attempt >= policy.maxAttempts ||
          !retryable(kind, error) ||
          (canRetry !== undefined && !canRetry()) ||
          this.state !== 'started'
        ) {
          throw error;
        }
        const wait = policy.waitMs(attempt + 1, this.random?.() ?? Math.random());
        // Too little of the budget left after the wait for a useful attempt: this error is the
        // answer, now.
        if (deadline - this.clock.now() - wait < minLeft) {
          throw error;
        }
        await this.waitForRetry(wait, options.signal, onCallerAbort);
        if (this.state !== 'started') {
          throw error;
        }
      }
    }
  }

  /** The jittered wait before a retry, on the injected clock; the caller's abort ends it at once. */
  private waitForRetry(delayMs: number, signal: AbortSignal | undefined, onCallerAbort: () => void): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      let onAbort: (() => void) | undefined;
      const timer = this.clock.setTimeout(() => {
        if (signal !== undefined && onAbort !== undefined) {
          signal.removeEventListener('abort', onAbort);
        }
        resolve();
      }, delayMs);
      if (signal !== undefined) {
        if (signal.aborted) {
          this.clock.clearTimeout(timer);
          onCallerAbort();
          reject(new CancelledError('the request was cancelled'));
          return;
        }
        onAbort = () => {
          this.clock.clearTimeout(timer);
          onCallerAbort();
          reject(new CancelledError('the request was cancelled'));
        };
        signal.addEventListener('abort', onAbort, { once: true });
      }
    });
  }

  /**
   * The request a call of this instance answers itself, in-process (`protocol.md`, "Requests a service
   * answers itself"; the owner's D-29):
   *
   * - `alwaysRouteThroughHub` on: nothing, whatever the hub (D-29 rule 3).
   * - a command of a type this instance has a command handler for: local, with or without a hub.
   * - a point query of a type it has a query, streaming or subscription handler for: local, except a
   *   shared query type while a hub exists (the hub spreads it over every owner; D-29 rule 3). Without
   *   a hub a shared query is answered here too (D-29 rule 2).
   *
   * A kind the type is not served in is undefined, so the hub path (or `NO_HANDLER` without one)
   * decides; a streaming or subscription type is returned so the mode table answers
   * `INVALID_REQUEST`.
   */
  private localEntry(kind: RequestKind, type: string): HandlerEntry | undefined {
    if (this.settings.alwaysRouteThroughHub) {
      return undefined;
    }
    const entry = this.handlers.get(type);
    if (entry === undefined) {
      return undefined;
    }
    if (kind === RequestKind.COMMAND) {
      return entry.kind === 'command' ? entry : undefined;
    }
    // A point query: a command handler is NO_HANDLER (no local entry), while a streaming or
    // subscription handler is returned so the mode table answers INVALID_REQUEST.
    if (entry.kind === 'command') {
      return undefined;
    }
    if (entry.shared && !this.hubless()) {
      return undefined;
    }
    return entry;
  }

  /**
   * Answers a call in-process, as a forwarded request of the same type would be: the same checks
   * (the mode table, the decoding, the guards, the error mapping), the caller the hub path would
   * carry, and the headers a request through the hub would carry. Nothing goes on the wire: no
   * permit, no routing key, no timeout of the library's own and no retry.
   */
  private async callLocally(
    entry: HandlerEntry,
    kind: RequestKind,
    definition: MessageDefinition,
    value: unknown,
    reply: MessageDefinition,
    options: SendOptions,
  ): Promise<unknown> {
    const own = options.headers ?? {};
    for (const name of Object.keys(own)) {
      if (RESERVED_HEADERS.has(name.toLowerCase())) {
        throw new ReservedHeaderError(
          `header '${name}' is set by the library and cannot be given in SendOptions.headers`,
        );
      }
    }
    this.refuseCallOutsideStartup(definition.type);
    if (options.timeoutMs !== undefined) {
      const timeoutMs = options.timeoutMs;
      if (!Number.isInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0xffffffff) {
        throw new ConfigurationError(
          `timeoutMs must be an integer from 0 to 4294967295, got ${String(options.timeoutMs)}`,
        );
      }
    }
    if (options.signal?.aborted) {
      throw new NeverSentError('the request was cancelled before it was sent');
    }
    const id = randomUUID();
    const request = Request.create({
      id,
      kind,
      type: definition.type,
      routingKey: options.routingKey ?? '',
      payload: encodeMessageValue(definition, value),
      headers: this.outgoingHeaders(definition, reply, own),
      priority: this.priorityOf(definition.type, options),
    });
    // The local path sees the same forwarded caller the hub path would carry.
    const caller = this.settings.forwardJwt ? currentHandlerContext()?.caller : undefined;
    const authorization = this.settings.forwardJwt ? currentAuthorization() : undefined;
    const result = await this.invokeLocally(entry, request, caller, authorization, options.signal);
    return decodeMessageValue(reply, result);
  }

  private async invokeLocally(
    entry: HandlerEntry,
    request: Request,
    caller: Caller | undefined,
    authorization: string | undefined,
    signal?: AbortSignal,
    recordedTrace = false,
  ): Promise<Uint8Array> {
    const { id, type, kind } = request;
    const refusal = refusalFor(entry, request);
    if (refusal !== undefined) {
      throw errorFromWire(type, WireError.create({ requestId: id, code: refusal.code, message: refusal.message }));
    }
    // An anonymous caller of a guarded handler is refused before the payload is decoded, so it
    // cannot probe payload shapes (messages.md, Forwarded identity; L1-IDENTITY) — the hub path's
    // order (`lookupAdmission`), and Go `local.go` `serveLocally` and Python `_dispatch.py` too.
    if (entry.guards.length > 0 && caller === undefined) {
      throw errorFromWire(
        type,
        WireError.create({
          requestId: id,
          code: WireErrorCode.UNAUTHENTICATED,
          message: 'handler requires authentication',
        }),
      );
    }
    let payload: unknown;
    try {
      payload = decodeMessageValue(entry.request, request.payload);
    } catch (error) {
      throw errorFromWire(
        type,
        WireError.create({ requestId: id, code: WireErrorCode.INVALID_REQUEST, message: messageOf(error) }),
      );
    }
    if (!allowsGuards(entry.guards, caller, payload)) {
      throw errorFromWire(
        type,
        WireError.create({ requestId: id, code: WireErrorCode.PERMISSION_DENIED, message: 'access denied' }),
      );
    }
    const context: HandlerContext = {
      signal: entry.idempotent
        ? signal === undefined
          ? this.sagaStop.signal
          : AbortSignal.any([signal, this.sagaStop.signal])
        : (signal ?? new AbortController().signal),
      correlationId: correlationOf(request),
      caller,
      headers: { ...request.headers },
    };
    let result: unknown;
    try {
      // An in-process call has no incoming traceparent: its handling span is a child of the
      // request being handled, when one is (the report's telemetry note: "a local call ... should
      // start one from the handled context").
      result = await this.telemetry.handle(
        recordedTrace
          ? handlingOf(request)
          : { type, kind: kindLabel(kind), traceparent: undefined, tracestate: undefined },
        () => runInHandlerContext(context, authorization, () => entry.handler(payload, context)),
      );
    } catch (error) {
      throw errorFromWire(type, errorToWire(id, error));
    }
    try {
      return entry.idempotent ? (result as Uint8Array) : encodeMessageValue(entry.reply, result);
    } catch (error) {
      throw errorFromWire(type, errorToWire(id, new HandlerError(messageOf(error), { cause: error })));
    }
  }

  /**
   * Writes a request that may still move to a live hub, read again at every hop: the request keeps
   * its id across the hubs and its full timeout (`protocol.md`, Several hubs, L1-HUB-FAILOVER). A
   * stream that refused the write is tried once, at most 8 losses fail the call as never sent; a
   * hub that went down is skipped; no live untried hub waits for the live hubs to change within
   * the deadline.
   */
  private async writeRequest(
    request: Request,
    type: string,
    chosenTimeoutMs: number,
    signal: AbortSignal | undefined,
  ): Promise<RegisteredConnection> {
    const pool = this.pool;
    if (pool === undefined) {
      throw new NeverSentError(`the app connects to no hub (sending ${type})`);
    }
    const waitBound = chosenTimeoutMs > 0 ? chosenTimeoutMs : DEFAULT_CALL_DEADLINE_MS;
    const deadline = this.clock.now() + waitBound;
    const tried = new Set<RegisteredConnection>();
    let moves = 0;
    for (;;) {
      const connection = pool.pick(request.routingKey, tried);
      const left = deadline - this.clock.now();
      if (connection === undefined || left <= 0) {
        if (connection === undefined && left > 0) {
          const outcome = await this.waitPoolChange(pool, left, signal, () => {});
          if (outcome === 'changed') {
            tried.clear();
            continue;
          }
          if (outcome === 'aborted') {
            throw new NeverSentError('the request was cancelled before it was sent');
          }
          if (outcome === 'stopped') {
            throw new NeverSentError(`'${type}' not sent: the app is shutting down`);
          }
        }
        if (tried.size === 0) {
          throw new NeverSentError(`no hub took '${type}' within ${durationText(waitBound)}`);
        }
        throw new NeverSentError(`no hub took '${type}' within its deadline`);
      }
      try {
        connection.send(ClientMessage.create({ message: { $case: 'request', request } }));
        return connection;
      } catch {
        tried.add(connection);
        moves += 1;
        if (moves > MAX_UNWRITTEN_MOVES) {
          throw new NeverSentError(`'${type}' not written: ${moves} hub streams lost before it was`);
        }
      }
    }
  }

  /**
   * The reference shutdown order (protocol.md, "Shutting down"): the empty `Register` first, so the
   * hub stops routing here; then the handlers in flight finish, their replies still going out; then
   * the stream is closed (heartbeat stopped, half-close) and only then do the calls still waiting
   * fail. Whatever is still running at the drain bound is aborted; there are no subscriptions yet.
   */
  private async doStop(): Promise<void> {
    const pool = this.pool;
    this.stopCertificateWatch();
    pool?.stopRolls();
    // Stop taking new saga work immediately, while already-sent commands keep their reply path.
    const sagaDrain = Promise.allSettled([
      this.sagaAdmin.stop(),
      this.sagaRelay?.stop(),
      this.sagaDeadlines?.stop(),
      this.sagaGauges?.stop(),
    ]);
    // A stopped app reports no saga gauges, as it reports no outbox gauges: a restart samples anew.
    this.sagaDeadlines = undefined;
    this.sagaGauges = undefined;
    const ingressDrain = this.ingress?.stop();
    let failure: unknown;
    try {
      await pool?.deregister();
    } catch (error) {
      // A failed deregistration (a Clock seam that threw) must not skip the drain, the abort or
      // the close below: the stream would stay open and the loop alive while the app reported
      // itself stopped.
      failure = error;
    }
    // The served subscriptions end first, with their `ReplyEnd` written before the half-close, so
    // their subscribers hear at once rather than after a slow handler (protocol.md, Shutting down).
    this.subscriptions.endAll();
    try {
      await this.waitForHandlers();
      for (const active of this.active.values()) {
        active.controller.abort();
      }
    } catch (error) {
      failure ??= error;
    }
    for (const result of await sagaDrain) {
      if (result.status === 'rejected') failure ??= result.reason;
    }
    // The event phase, after the hub leave: the control plane detaches first (its poll timer and
    // its queues), then the consumers finish (or abandon) the record in hand and close their
    // subscriptions, the relay stops (their handlers may still have published through it), and the
    // store's own background work ends — each bounded — before the connection closes.
    const plane = this.controlPlane;
    this.controlPlane = undefined;
    // The sources stop reading before the saga stage refuses work, so a record whose saga stage is
    // cut short is left unacknowledged rather than given up.
    const sourcesStopping = this.sourceReaders?.stop();
    this.sagaStop.abort();
    const planeConsumers = plane?.detach() ?? [];
    const stopping = new Set<EventConsumer>([...this.consumers, ...planeConsumers]);
    for (const consumer of stopping) {
      try {
        await consumer.stop();
      } catch (error) {
        failure ??= error;
      }
    }
    this.consumers.length = 0;
    try {
      await sourcesStopping;
    } catch (error) {
      failure ??= error;
    }
    await ingressDrain;
    // Late handler continuations can no longer begin bookkeeping. Keep the store available
    // for the bounded settlement chains already admitted, including their follow-up writes.
    await this.idempotentWork.stop();
    try {
      await this.stopRelay();
    } catch (error) {
      failure ??= error;
    }
    try {
      await this.stopBackground();
    } catch (error) {
      failure ??= error;
    }
    this.delayWatch?.stop();
    this.delayWatch = undefined;
    try {
      await pool?.shutdown();
    } catch (error) {
      failure ??= error;
    }
    // The streams are gone: no notice comes any more.
    try {
      await this.notices.close(NOTICE_DRAIN_TIMEOUT_MS);
    } catch (error) {
      failure ??= error;
    }
    try {
      this.rejectAllPending(new OutcomeUnknownError('the app was stopped before the reply arrived'));
    } catch (error) {
      failure ??= error;
    }
    this.unsubscribeCredentials?.();
    this.unsubscribeCredentials = undefined;
    this.credentials.close();
    this.closeClients();
    this.pool = undefined;
    this.state = 'stopped';
    this.notifyStopped();
    if (failure !== undefined) {
      throw failure;
    }
  }

  private waitForHandlers(): Promise<void> {
    if (this.inflight.size === 0) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      let timer: ClockTimer | undefined;
      const finish = () => {
        if (timer !== undefined) {
          this.clock.clearTimeout(timer);
        }
        resolve();
      };
      timer = this.clock.setTimeout(finish, HANDLER_DRAIN_MS);
      void Promise.allSettled([...this.inflight]).then(finish, finish);
    });
  }

  private notifyStopped(): void {
    for (const waiter of this.stopWaiters) {
      waiter();
    }
    this.stopWaiters.clear();
  }
}

/** Commands: `send`. Get it as `app.commands`. */
export class CommandBus {
  constructor(private readonly app: App) {}

  /** Sends a command built by its message definition and returns the decoded reply. */
  send<ReplyShape extends t.Shape>(
    request: unknown,
    reply: MessageDefinition<ReplyShape>,
    options: SendOptions = {},
  ): Promise<t.InferShape<ReplyShape>> {
    return this.app.sendCommand(request, reply, options);
  }
}

/** Queries: `send`, `scatterGather`, `scatterGatherStream`, `stream` and `subscribe`. Get it as `app.queries`. */
export class QueryBus {
  constructor(private readonly app: App) {}

  /** Sends a point query and returns the decoded answer. */
  send<ReplyShape extends t.Shape>(
    request: unknown,
    reply: MessageDefinition<ReplyShape>,
    options: SendOptions = {},
  ): Promise<t.InferShape<ReplyShape>> {
    return this.app.sendQuery(request, reply, options);
  }

  /** Sends a scatter-gather query and collects every target's answer until the hub's `ReplyEnd`. */
  scatterGather<ReplyShape extends t.Shape>(
    request: unknown,
    reply: MessageDefinition<ReplyShape>,
    options: SendOptions = {},
  ): Promise<Gathered<t.InferShape<ReplyShape>>> {
    return this.app.scatterGatherQuery(request, reply, options);
  }

  /** A scatter-gather read as the parts arrive. */
  scatterGatherStream<ReplyShape extends t.Shape>(
    request: unknown,
    reply: MessageDefinition<ReplyShape>,
    options: SendOptions = {},
  ): AsyncIterableIterator<GatherPart<t.InferShape<ReplyShape>>> {
    return this.app.scatterGatherStreamQuery(request, reply, options);
  }

  /** A streaming query: an async iterable of the handler's items. */
  stream<ItemShape extends t.Shape>(
    request: unknown,
    item: MessageDefinition<ItemShape>,
    options: SendOptions = {},
  ): AsyncIterableIterator<t.InferShape<ItemShape>> {
    return this.app.streamQuery(request, item, options);
  }

  /** A subscription query: the initial result and an async iterator of the updates. */
  subscribe<InitialShape extends t.Shape, UpdateShape extends t.Shape>(
    request: unknown,
    initial: MessageDefinition<InitialShape>,
    update: MessageDefinition<UpdateShape>,
    options: SendOptions = {},
  ): Promise<Subscription<t.InferShape<InitialShape>, t.InferShape<UpdateShape>>> {
    return this.app.subscribeQuery(request, initial, update, options);
  }
}

/** Events: `publish` through the outbox. Get it as `app.events`. */
export class EventBus {
  constructor(private readonly app: App) {}

  /** Builds an event and appends it to the service's outbox. */
  publish(value: unknown, options: PublishOptions = {}): Promise<void> {
    return this.app.publishEvent(value, options);
  }
}

/** Processor control from code: pause and resume an event processor on every instance. */
export interface ProcessorControl {
  pause(processor: string, options?: ProcessorPauseOptions): Promise<void>;
  resume(processor: string, options?: ProcessorPauseOptions): Promise<void>;
}

/** One gather target's answer, decoded as the reply type; a failure is the part's error. */
function decodeGatherPart(type: string, reply: MessageDefinition, part: ReplyPart): GatherPart<unknown> {
  const service = part.responderService;
  const instance = part.responderInstance;
  let value: unknown;
  let error: Error | undefined;
  if (part.error !== undefined) {
    error = errorFromWire(type, part.error);
  } else {
    try {
      value = decodeMessageValue(reply, part.payload);
    } catch (cause) {
      error = new Error(`cannot decode the answer of ${service}/${instance}: ${messageOf(cause)}`, { cause });
    }
  }
  return { service, instance, value, error };
}

/**
 * A gather's result from its parts, in arrival order, and its `ReplyEnd`. `failed` is counted from
 * the parts, so a part that does not decode counts; `targets` is the end's own count plus the
 * targets it says timed out (the hub cancels targets still working when `max_results` ends a
 * gather, and counts them nowhere).
 */
function assembleGather(
  type: string,
  reply: MessageDefinition,
  rawParts: readonly ReplyPart[],
  end: ReplyEnd,
): Gathered<unknown> {
  const parts: GatherPart<unknown>[] = [];
  let failed = 0;
  for (const part of rawParts) {
    const decoded = decodeGatherPart(type, reply, part);
    if (decoded.error !== undefined) {
      failed += 1;
    }
    parts.push(decoded);
  }
  return { parts, targets: end.parts + end.timedOut, failed, timedOut: end.timedOut };
}

/**
 * The async iterable of a scatter-gather stream: yields each target's answer in arrival order,
 * raises a failure of the whole gather after the parts before it, and drops later parts without a
 * Cancel when the caller leaves early.
 */
class GatherStream<T> implements AsyncIterableIterator<GatherPart<T>> {
  private readonly queue: (
    | { readonly kind: 'part'; readonly part: GatherPart<T> }
    | { readonly kind: 'error'; readonly error: unknown }
  )[] = [];
  private waiter: (() => void) | undefined;
  private ended = false;
  private started = false;
  private abandon: (() => void) | undefined;

  constructor(private readonly open: (stream: GatherStream<T>) => Promise<() => void>) {}

  [Symbol.asyncIterator](): AsyncIterableIterator<GatherPart<T>> {
    return this;
  }

  push(part: GatherPart<unknown>): void {
    this.queue.push({ kind: 'part', part: part as GatherPart<T> });
    this.wake();
  }

  end(): void {
    this.ended = true;
    this.wake();
  }

  fail(error: unknown): void {
    this.queue.push({ kind: 'error', error });
    this.ended = true;
    this.wake();
  }

  private wake(): void {
    const waiter = this.waiter;
    this.waiter = undefined;
    waiter?.();
  }

  async next(): Promise<IteratorResult<GatherPart<T>>> {
    if (!this.started) {
      this.started = true;
      this.abandon = await this.open(this);
    }
    for (;;) {
      const item = this.queue.shift();
      if (item !== undefined) {
        if (item.kind === 'error') {
          this.ended = true;
          this.release();
          throw item.error;
        }
        return { value: item.part, done: false };
      }
      if (this.ended) {
        this.release();
        return { value: undefined, done: true };
      }
      await new Promise<void>((resolve) => {
        this.waiter = resolve;
      });
    }
  }

  async return(): Promise<IteratorResult<GatherPart<T>>> {
    this.ended = true;
    this.release();
    this.wake();
    return { value: undefined, done: true };
  }

  async throw(error?: unknown): Promise<IteratorResult<GatherPart<T>>> {
    await this.return();
    throw error;
  }

  private release(): void {
    const abandon = this.abandon;
    this.abandon = undefined;
    abandon?.();
  }
}

/**
 * The error a refusal is reported as: `ContractRejected` for `FAILED_PRECONDITION` (the hub's
 * catalogue refusing a contract that is live with another schema), `Rejected` for the other four.
 * The connection keeps retrying either way.
 */
function refusalError(address: string, rejection: RegisterRejection, hubId: string | undefined): SnodraError {
  const view = rejectionOf(address, rejection, hubId);
  return rejection.code === status.FAILED_PRECONDITION ? new ContractRejected(view) : new Rejected(view);
}

/**
 * The public view of one hub refusal, from the structured rejection the stream carried. The hub is
 * its `RegisterAck.hub_id` once an attempt was acknowledged (the reference libraries name the hub
 * by id), else the configured address.
 */
function rejectionOf(address: string, rejection: RegisterRejection, hubId: string | undefined): Rejection {
  return {
    hub: hubId ?? address,
    code: status[rejection.code] ?? String(rejection.code),
    message: rejection.details || rejection.message,
  };
}

interface Refusal {
  readonly code: WireErrorCode;
  readonly message: string;
}

/**
 * The protocol's answer for a request of a type this instance does not serve at all, which is the
 * table's "type not served" column (protocol.md, "A request in a mode its handler does not serve"):
 * a subscription request for a type with no subscription handler is `INVALID_REQUEST` with the
 * reference's own text (Rust `dispatcher.rs`, "a command, or not served at all"); every other mode
 * is `NO_HANDLER`.
 */
function unservedRefusal(request: Request): Refusal {
  if (request.mode === RequestMode.SUBSCRIPTION) {
    return {
      code: WireErrorCode.INVALID_REQUEST,
      message: `no subscription handler for ${request.type} on this instance`,
    };
  }
  return { code: WireErrorCode.NO_HANDLER, message: noHandlerText(request.type) };
}

/**
 * The protocol's answer for a request whose kind or mode the handler does not serve, or undefined
 * when it may run. The table is the one the base implementation applies: the wrong unary kind is
 * `NO_HANDLER` (no instance serves that type in that kind), while a mode a unary handler cannot
 * answer is `INVALID_REQUEST` (the caller used the wrong call). Any mode value other than
 * `STREAMING` or `SUBSCRIPTION` is served as unary, as the protocol says and as Kotlin's
 * `HubConnection.dispatch` and Rust's dispatcher branch only on those two.
 */
function refusalFor(entry: HandlerEntry, request: Request): Refusal | undefined {
  switch (request.mode) {
    case RequestMode.UNARY:
    case RequestMode.SCATTER_GATHER:
      break;
    case RequestMode.STREAMING:
      switch (entry.kind) {
        case 'stream':
          return undefined;
        case 'command':
          return { code: WireErrorCode.NO_HANDLER, message: noHandlerText(request.type) };
        case 'query':
          return {
            code: WireErrorCode.INVALID_REQUEST,
            message: `${request.type} is not a streaming query handler (it answers mode UNARY)`,
          };
        case 'subscription':
          return {
            code: WireErrorCode.INVALID_REQUEST,
            message: `${request.type} is not a streaming query handler (it answers mode SUBSCRIPTION)`,
          };
      }
      return undefined;
    case RequestMode.SUBSCRIPTION:
      switch (entry.kind) {
        case 'subscription':
          return undefined;
        case 'command':
        case 'query':
        case 'stream':
          return {
            code: WireErrorCode.INVALID_REQUEST,
            message:
              entry.kind === 'query'
                ? `${request.type} is not a subscription query handler (it answers mode UNARY)`
                : entry.kind === 'stream'
                  ? `${request.type} is not a subscription query handler (it answers mode STREAMING)`
                  : `no subscription handler for ${request.type} on this instance`,
          };
      }
      return undefined;
  }
  switch (request.kind) {
    case RequestKind.COMMAND:
      return entry.kind === 'command'
        ? undefined
        : { code: WireErrorCode.NO_HANDLER, message: noHandlerText(request.type) };
    case RequestKind.QUERY:
      switch (entry.kind) {
        case 'query':
          return undefined;
        case 'command':
          return { code: WireErrorCode.NO_HANDLER, message: noHandlerText(request.type) };
        case 'stream':
          return {
            code: WireErrorCode.INVALID_REQUEST,
            message: `${request.type} is a streaming query: send it with app.queries.stream (mode STREAMING)`,
          };
        case 'subscription':
          return request.id.endsWith('#0')
            ? undefined
            : {
                code: WireErrorCode.INVALID_REQUEST,
                message: `${request.type} is a subscription query: send it with app.queries.subscribe (mode SUBSCRIPTION)`,
              };
      }
      return undefined;
    default:
      return {
        code: WireErrorCode.INVALID_REQUEST,
        message: `unsupported request kind ${kindName(request.kind)}`,
      };
  }
}

function noHandlerText(type: string): string {
  return `no handler for type ${type}`;
}

/**
 * The local guard of one call: the hub's bound for the request plus `LOCAL_GUARD_MARGIN_MS`. The
 * bound is the ack's per-type override when it names a positive one, else its maximum (or the
 * reference fallback of 60 s), and a chosen timeout is bounded by it. The hub answers `TIMEOUT`
 * first normally; the guard only catches a hub that never answers.
 */
function guardMs(ack: RegisterAck, type: string, chosen: number): number {
  return Math.min(hubGuardMs(ack, type, chosen), 0x7fffffff);
}

function hubGuardMs(ack: RegisterAck, type: string, chosen: number): number {
  const max = ack.maxTimeoutMs > 0 ? ack.maxTimeoutMs : FALLBACK_MAX_TIMEOUT_MS;
  const override = ack.typeTimeoutsMs[type];
  const limit = override !== undefined && override > 0 ? override : max;
  const bound = chosen > 0 ? Math.min(chosen, limit) : limit;
  return bound + LOCAL_GUARD_MARGIN_MS;
}

/** A streaming handler's value as its iterator: an async iterable or an iterator it already is. */
function asAsyncIterator(value: AsyncIterable<unknown> | AsyncIterator<unknown>): AsyncIterator<unknown> {
  const iterable = value as AsyncIterable<unknown>;
  if (typeof iterable[Symbol.asyncIterator] === 'function') {
    return iterable[Symbol.asyncIterator]();
  }
  return value as AsyncIterator<unknown>;
}

/** Closes a streaming handler's iterator, so its `finally` runs; a failure there is dropped. */
async function closeIterator(iterator: AsyncIterator<unknown>): Promise<void> {
  try {
    await iterator.return?.();
  } catch {
    // The handler's own cleanup failed after the stream was over; nothing can be answered.
  }
}

/** The credit window a stream or subscription sends: absent or 0 is the protocol's 64. */
function initialCreditOf(value: number | undefined): number {
  if (value === undefined || value === 0) {
    return DEFAULT_INITIAL_CREDIT;
  }
  if (!Number.isInteger(value) || value < 0 || value > 0xffffffff) {
    throw new ConfigurationError(`initialCredit must be an integer from 0 to 4294967295, got ${String(value)}`);
  }
  return value;
}

/** `Request.max_results`: absent or 0 means no limit; a gather, stream or subscription may choose one. */
function maxResultsOf(value: number | undefined): number {
  if (value === undefined) {
    return 0;
  }
  if (!Number.isInteger(value) || value < 0 || value > 0xffffffff) {
    throw new ConfigurationError(`maxResults must be an integer from 0 to 4294967295, got ${String(value)}`);
  }
  return value;
}

function kindName(kind: number): string {
  switch (kind) {
    case RequestKind.COMMAND:
      return 'COMMAND';
    case RequestKind.QUERY:
      return 'QUERY';
    case RequestKind.REQUEST_KIND_UNSPECIFIED:
      return 'REQUEST_KIND_UNSPECIFIED';
    default:
      return 'UNRECOGNIZED';
  }
}

/**
 * The headers of a request: the caller's own first (already checked), then both schema versions,
 * always explicit also for version 1 (`library-authors/contracts.md`, Request headers), the
 * handled request's correlation id, its valid `traceparent` (with its `tracestate`) and, when
 * `forwardJwt` is on, its `authorization` (`library-authors/messages.md`, Forwarded identity and
 * Trace context; a saga's recorded commands and events carry no token).
 */
function outgoingHeaders(
  request: MessageDefinition,
  reply: MessageDefinition,
  own: Readonly<Record<string, string>>,
  forwardJwt: boolean,
): Record<string, string> {
  const headers: Record<string, string> = {
    ...own,
    [PAYLOAD_VERSION_HEADER]: String(request.version),
    [RESPONSE_VERSION_HEADER]: String(reply.version),
  };
  const context = currentHandlerContext();
  if (context !== undefined) {
    if (context.correlationId !== '') {
      headers.correlationId = context.correlationId;
    }
    const traceparent = validTraceparent(context.headers.traceparent);
    if (traceparent !== undefined) {
      headers.traceparent = traceparent;
      const tracestate = context.headers.tracestate;
      if (tracestate !== undefined && tracestate.trim() !== '') {
        headers.tracestate = tracestate;
      }
    }
  }
  if (forwardJwt) {
    const authorization = currentAuthorization();
    if (authorization !== undefined) {
      headers.authorization = authorization;
    }
  }
  return headers;
}

function correlationOf(request: Request): string {
  if (!Object.hasOwn(request.headers, 'correlationId')) {
    return request.id;
  }
  const value = request.headers.correlationId;
  return typeof value === 'string' && value !== '' ? value : request.id;
}

/** The `kind` label of a call (`requestDone`): `command` or `query`. */
function kindLabel(kind: RequestKind): CallKind {
  return kind === RequestKind.COMMAND ? 'command' : 'query';
}

/**
 * What the telemetry hears of a request a handler is about to serve (`Telemetry.handle`): its
 * type, its kind and its incoming W3C trace context, only when the `traceparent` is valid
 * (`library-authors/messages.md`, "Trace context").
 */
function handlingOf(request: Request): Handling {
  const traceparent = validTraceparent(request.headers.traceparent);
  return {
    type: request.type,
    kind: kindLabel(request.kind),
    traceparent,
    tracestate: traceparent === undefined ? undefined : request.headers.tracestate,
  };
}

/**
 * The `outcome` label of a call that failed with `error` (`requestDone`): the hub's own outcome
 * names for the errors it answered with, `unavailable` for a call no hub took or whose stream
 * broke before the answer, and `error` for anything else. A call its caller cancelled is not an
 * outcome: the caller records nothing for it, before this is asked.
 *
 * @internal Exported for the tests that pin the whole mapping; the package's entry point does not
 * export it.
 */
export function outcomeOf(error: unknown): CallOutcome {
  if (error instanceof NoHandlerError) {
    return 'no_handler';
  }
  if (error instanceof MessageTimeoutError) {
    return 'timeout';
  }
  if (error instanceof HandlerDisconnectedError) {
    return 'handler_disconnected';
  }
  if (error instanceof HandlerBusyError) {
    return 'resource_exhausted';
  }
  if (error instanceof RemoteHandlerError || error instanceof HandlerError) {
    return 'handler_error';
  }
  if (error instanceof UnauthenticatedError || error instanceof PermissionDeniedError) {
    return 'denied';
  }
  if (error instanceof InvalidRequestError) {
    return 'invalid_request';
  }
  if (error instanceof CancelledError) {
    return 'cancelled';
  }
  if (error instanceof NeverSentError || error instanceof OutcomeUnknownError) {
    return 'unavailable';
  }
  // A call of an app that was shut down, or was never started: no hub could be asked (`unavailable`).
  if (error instanceof RegistrationClosedError) {
    return 'unavailable';
  }
  return 'error';
}

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** The guards a registration named: none, one, or several that must all allow. */
function guardsOf(guard: Guard | readonly Guard[] | undefined): readonly Guard[] {
  if (guard === undefined) {
    return [];
  }
  const guards = Array.isArray(guard) ? guard : [guard];
  for (const entry of guards) {
    if (
      typeof entry !== 'object' ||
      entry === null ||
      typeof (entry as Guard).allows !== 'function' ||
      typeof (entry as Guard).describe !== 'string'
    ) {
      throw new TypeError('a guard must be made by authenticated(), role(), callerMatches() or messageMatches()');
    }
  }
  return guards;
}

/** True when every guard allows the caller (and the decoded message); a guard that throws refuses. */
function allowsGuards(guards: readonly Guard[], caller: Caller | undefined, message: unknown): boolean {
  if (guards.length === 0) {
    return true;
  }
  if (caller === undefined) {
    return false;
  }
  for (const guard of guards) {
    try {
      if (guard.allows(caller, message) !== true) {
        return false;
      }
    } catch {
      return false;
    }
  }
  return true;
}

function isDefinition(value: unknown): value is MessageDefinition {
  return (
    typeof value === 'function' &&
    typeof (value as { type?: unknown }).type === 'string' &&
    typeof (value as { schema?: unknown }).schema === 'string'
  );
}

/** One processor's gauges from the wire status a consumer built: the state, the segments' lag and the letters. */
function processorGaugesOf(statuses: readonly ProcessorStatus[]): ProcessorGauges[] {
  return statuses.map((status) => ({
    processor: status.name,
    state: processorStateOf(status.state),
    lag: new Map(status.segments.map((segment) => [segment.segment, Number(segment.lag)])),
    deadLetters: Number(status.deadLetters),
  }));
}

/** The gauges' name for a wire state; the consumer never reports one the five do not cover. */
function processorStateOf(state: ProcessorState): ProcessorGauges['state'] {
  switch (state) {
    case ProcessorState.PROCESSOR_STARTING:
      return 'starting';
    case ProcessorState.PROCESSOR_PAUSED:
      return 'paused';
    case ProcessorState.PROCESSOR_FAILING:
      return 'failing';
    case ProcessorState.PROCESSOR_STOPPED:
      return 'stopped';
    case ProcessorState.PROCESSOR_RUNNING:
      return 'running';
    default:
      return 'stopped';
  }
}

function refuseInSaga(
  operation:
    | 'app.commands.send'
    | 'app.queries.send'
    | 'app.events.publish'
    | 'app.queries.scatterGather'
    | 'app.queries.scatterGatherStream'
    | 'app.queries.stream'
    | 'app.queries.subscribe',
  contextMethod: 'send' | 'publish',
): void {
  if (inSagaHandler()) {
    throw new SagaError(
      `${operation} cannot be used in a saga handler; use SagaContext.${contextMethod} to record an effect`,
    );
  }
}

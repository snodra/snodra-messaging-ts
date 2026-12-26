import { type Metadata, type ServiceError, status } from '@grpc/grpc-js';
import {
  ClientMessage,
  type Credentials,
  type EventContract,
  Heartbeat,
  type MessageContract,
  type Notice,
  Register,
  RegisterAck,
  type ServerMessage,
} from '../hubpb/hub.js';
import type { Clock, ClockTimer } from './clock.js';
import { durationText } from './duration.js';
import { type HeartbeatMonitor, startHeartbeat } from './heartbeat.js';
import { failureText, noticeWarning } from './notice.js';
import { StreamPermits } from './permits.js';
import { type StreamReader, startReader } from './reader.js';
import { type HubDial, type HubDuplex, type HubStreamEnd, openDuplex } from './transport.js';

/**
 * The `Register` the handshake sends, field by field as the caller supplies it. Nothing is
 * inferred: an absent repeated field is the proto's empty list, an absent scalar keeps the proto
 * default (0 or ""), and `contracts`/`eventContracts` are forwarded untouched (the contracts
 * slice supplies and validates them). `credentials` is the credential of this attempt, supplied
 * by the app's credential provider (a token file re-read or an access token fetched per attempt).
 */
export interface RegisterInput {
  readonly serviceName: string;
  readonly instanceId: string;
  readonly commandTypes?: readonly string[];
  readonly queryTypes?: readonly string[];
  readonly sharedQueryTypes?: readonly string[];
  readonly subscriptionQueryTypes?: readonly string[];
  readonly credentials?: Credentials;
  readonly initialPermits?: number;
  readonly loadFactor?: number;
  readonly tags?: Readonly<Record<string, string>>;
  readonly clientVersion?: string;
  readonly contracts?: readonly MessageContract[];
  readonly eventContracts?: readonly EventContract[];
}

export interface ConnectRegisterOptions {
  /** Opens one `Hub.Connect` stream; a test supplies the in-memory pair's client. */
  readonly dial: HubDial;
  /** The seam the handshake and the heartbeat loop read and schedule on (`sent_at_ms`, cadence). */
  readonly clock: Clock;
  readonly input: RegisterInput;
  /**
   * Where the stream's one reader hands each message, in arrival order, the messages read before
   * the ack first. This is the consumer seam of the connection; no handler or routing lives here.
   */
  readonly onMessage?: (message: ServerMessage) => void;
  /**
   * A request, `Cancel` or `Flow` the hub wrote before the `RegisterAck` (L1-EARLY-REQUESTS): it is
   * served at once on the stream it arrived on, through a provisional connection whose ack carries
   * the protocol's defaults (the `Register`'s permits are real). The same permits ledger is the
   * acknowledged connection's, so a permit returned before the ack is not returned twice.
   */
  readonly onPreAck?: (message: ServerMessage, connection: RegisteredConnection) => void;
  /** Called once when the stream's reader stops, with how the stream ended: the reconnect end hook. */
  readonly onEnd?: (end: HubStreamEnd) => void;
  /**
   * Every `Notice` of the stream, before the ack as after it, at once and never through
   * `onMessage` or `onPreAck`: `ackHubId` is the ack's `hub_id`, undefined before the ack, and
   * `logged` is this stream's set of the notice keys already warned about (a new stream starts with
   * an empty one). A hook that throws is ignored: a notice never ends the stream.
   */
  readonly onNotice?: NoticeHook;
  /**
   * Called when the hub did not acknowledge the empty `Register` within
   * `DEREGISTER_ACK_TIMEOUT_MS`; the shutdown then goes on with the half-close. A diagnostic seam
   * for the next slices, which add logging.
   */
  readonly onDeregisterTimeout?: (timeoutMs: number) => void;
  /**
   * Called after every heartbeat this stream writes, once it is acknowledged: the app re-reads a
   * token file there, so a rotated static token reaches the hub without a reconnect (Kotlin's
   * `refreshCredentials` on the heartbeat tick).
   */
  readonly onTick?: () => void;
}

/** Where a stream hands its notices (`ConnectRegisterOptions.onNotice`). */
export type NoticeHook = (notice: Notice, ackHubId: string | undefined, logged: Set<string>) => void;

/**
 * The acknowledged stream the caller keeps: the ack values, the reader that owns the stream, the
 * heartbeat loop, an ordered `shutdown()` and an abrupt `abort()`.
 */
export interface RegisteredConnection {
  /** The first `RegisterAck`: hub id, heartbeat cadence and the request timeout rules. */
  readonly ack: RegisterAck;
  /**
   * The single reader of the open stream. It has already delivered every message received before
   * the ack, in order, then reads the rest; feed nothing else to the duplex.
   */
  readonly reader: StreamReader;
  /** The heartbeat loop, started from the ack's cadence and eviction threshold. */
  readonly heartbeat: HeartbeatMonitor;
  /**
   * The flow control of this stream (`L1-PERMITS`): `arrived()` for every forwarded request, then
   * `finished()` when it is done, which writes the permit back on this stream. Its flush timer is
   * stopped with the stream.
   */
  readonly permits: StreamPermits;
  /** The credential the hub was last told: the first `Register`'s, or the latest refresh. */
  readonly credentials: Credentials | undefined;
  /**
   * Writes `ClientMessage.credentials` when `next` differs from what the hub was told, and reports
   * whether it wrote. A renewal of an access token and a changed token file go out this way
   * (protocol.md, "Credentials"; Kotlin `refreshCredentials`); a failed write (the stream ended)
   * reports false and leaves the last credential.
   */
  refreshCredentials(next: Credentials | undefined): boolean;
  /**
   * Writes one message on the live stream. Throws `HubStreamClosedError` after a half-close or an
   * end, so a caller can tell a reply that was never written from one that may have been.
   */
  send(message: ClientMessage): void;
  /**
   * The first half of the shutdown (protocol.md, "Shutting down"): sends the empty `Register` (the
   * hub stops routing new work here and hands what it queued to the other instances), writes the
   * `Heartbeat` that must follow it, and waits at most `DEREGISTER_ACK_TIMEOUT_MS` for its
   * `RegisterAck`. The stream stays open and the heartbeat keeps running, so a handler still in
   * flight can reply; a missed ack is reported to `onDeregisterTimeout` and the caller goes on.
   * Idempotent and safe after an end or a drop.
   */
  deregister(): Promise<void>;
  /**
   * The second half: stops the heartbeat loop and the permits' flush timer, half-closes, and
   * resolves once the stream ends or `SHUTDOWN_CLOSE_TIMEOUT_MS` passes (then it closes the stream
   * locally). Nothing more can be written after it. Idempotent.
   */
  close(): Promise<void>;
  /** `deregister()` then `close()`: the ordered shutdown for a caller with nothing to drain. Idempotent. */
  shutdown(): Promise<void>;
  /** Abrupt local close: stops the loop and cancels the stream, with no empty Register or half-close. Idempotent. */
  abort(): void;
}

/**
 * The handshake failed because the stream settled before the first `RegisterAck`. `end` keeps
 * the wrapper's reason, so a clean end, a transport failure and a local close stay distinct.
 * `rejection` is set only for a hub refusal (see `RegisterRejectedError`); another non-OK code is
 * an ordinary closure for the reconnect slice.
 */
export class RegisterHandshakeError extends Error {
  readonly end: HubStreamEnd;
  /** The hub's refusal, structured, or undefined for an ordinary closure. */
  readonly rejection: RegisterRejection | undefined;

  constructor(end: HubStreamEnd) {
    super(
      end.kind === 'transport-error'
        ? `the hub stream failed before the RegisterAck: ${end.error.details}`
        : 'the hub stream ended before the RegisterAck',
    );
    this.name = 'RegisterHandshakeError';
    this.end = end;
    this.rejection =
      end.kind === 'transport-error' && isRegisterRefusal(end.error.code) ? rejectionFrom(end.error) : undefined;
  }
}

/**
 * The hub refused this `Register` with one of the five refusal codes: not a transport failure to
 * retry blindly. The gRPC code, the hub's details/message and the metadata are kept whole. The
 * reconnect loop retries every one of them at 80-100 % of the cap and keeps the latest in
 * `lastRejection`.
 */
export class RegisterRejectedError extends RegisterHandshakeError {
  declare readonly rejection: RegisterRejection;

  constructor(error: ServiceError) {
    super({ kind: 'transport-error', error });
    this.name = 'RegisterRejectedError';
    this.message = `the hub refused the Register (${status[error.code] ?? error.code}): ${error.details}`;
  }
}

/** The five gRPC statuses with which a hub refuses a `Register` (protocol.md, Refusals). */
const REFUSAL_CODES: ReadonlySet<ServiceError['code']> = new Set([
  status.INVALID_ARGUMENT,
  status.FAILED_PRECONDITION,
  status.ALREADY_EXISTS,
  status.UNAUTHENTICATED,
  status.PERMISSION_DENIED,
]);

/**
 * True when a stream that failed before the ack carries the hub's refusal of the `Register`.
 * `UNAVAILABLE` and `DEADLINE_EXCEEDED` are ordinary closures, not refusals (protocol.md,
 * Refusals): 6c reconnects them at the ordinary backoff.
 */
export function isRegisterRefusal(code: ServiceError['code']): boolean {
  return REFUSAL_CODES.has(code);
}

/** The hub's refusal of the `Register`, as the gRPC status carried it. */
export interface RegisterRejection {
  /** One of the five refusal codes; see `isRegisterRefusal`. */
  readonly code: ServiceError['code'];
  /** The status details: the hub's reason, for example "type orders.PlaceOrder is owned by ...". */
  readonly details: string;
  /** The status error's message, preserved verbatim (normally the same text as `details`). */
  readonly message: string;
  /** The metadata the hub attached to the refusal. */
  readonly metadata: Metadata;
}

/** The structured refusal a hub's status carries, kept whole (code, details, message, metadata). */
export function rejectionFrom(error: ServiceError): RegisterRejection {
  return { code: error.code, details: error.details, message: error.message, metadata: error.metadata };
}

function handshakeFailure(end: HubStreamEnd): RegisterHandshakeError {
  return end.kind === 'transport-error' && isRegisterRefusal(end.error.code)
    ? new RegisterRejectedError(end.error)
    : new RegisterHandshakeError(end);
}

/**
 * `L1-HANDSHAKE-ACK`: the protocol's 10 s from opening the stream to the `RegisterAck`
 * (library-authors/protocol, "The ack"; the official libraries use 10 s). A stream with no ack in
 * that window is closed and the attempt fails with `HandshakeTimeoutError`.
 */
export const HANDSHAKE_TIMEOUT_MS = 10_000;

/** The hub did not confirm the `Register` within `HANDSHAKE_TIMEOUT_MS` (L1-HANDSHAKE-ACK). */
export class HandshakeTimeoutError extends Error {
  readonly timeoutMs: number;

  constructor(timeoutMs: number) {
    super(`the hub did not send a RegisterAck within ${durationText(timeoutMs)} (L1-HANDSHAKE-ACK)`);
    this.name = 'HandshakeTimeoutError';
    this.timeoutMs = timeoutMs;
  }
}

/**
 * How long `shutdown()` waits for the hub to acknowledge the empty `Register`, from
 * library-authors/protocol, "Shutting down": the official libraries wait at most 1 s for the acks
 * of the empty `Register`. On expiry the shutdown proceeds with the half-close and reports it
 * through `onDeregisterTimeout`.
 */
export const DEREGISTER_ACK_TIMEOUT_MS = 1000;

/**
 * How long `shutdown()` waits for the hub to finish a stream it half-closed, from
 * library-authors/protocol, "Shutting down": the official libraries wait at most 2 s. On expiry
 * the stream is closed locally and the shutdown still resolves.
 */
export const SHUTDOWN_CLOSE_TIMEOUT_MS = 2000;

function registerFrom(input: RegisterInput): Register {
  return Register.create({
    serviceName: input.serviceName,
    instanceId: input.instanceId,
    commandTypes: [...(input.commandTypes ?? [])],
    queryTypes: [...(input.queryTypes ?? [])],
    sharedQueryTypes: [...(input.sharedQueryTypes ?? [])],
    subscriptionQueryTypes: [...(input.subscriptionQueryTypes ?? [])],
    credentials: input.credentials,
    initialPermits: input.initialPermits,
    loadFactor: input.loadFactor,
    tags: { ...(input.tags ?? {}) },
    clientVersion: input.clientVersion,
    contracts: [...(input.contracts ?? [])],
    eventContracts: [...(input.eventContracts ?? [])],
  });
}

/** Two credentials name the same kind and value (the proto has one scalar per kind). */
function sameCredentials(left: Credentials | undefined, right: Credentials | undefined): boolean {
  if (left === right) {
    return true;
  }
  if (left === undefined || right === undefined) {
    return false;
  }
  switch (left.kind?.$case) {
    case 'token':
      return right.kind?.$case === 'token' && right.kind.token === left.kind.token;
    case 'jwt':
      return right.kind?.$case === 'jwt' && right.kind.jwt === left.kind.jwt;
    default:
      return right.kind === undefined;
  }
}

function heartbeatMessage(now: number): ClientMessage {
  return ClientMessage.create({
    message: { $case: 'heartbeat', heartbeat: Heartbeat.create({ sentAtMs: BigInt(now) }) },
  });
}

/**
 * Opens one stream through the dial seam, sends one `Register` followed immediately by the
 * `Heartbeat` the protocol requires (L1-REGISTER-FIRST), and waits for the first `RegisterAck`,
 * which may not be the first message: the hub may route a request before it. Such messages are
 * retained in `preAck`, in arrival order, rather than dropped (serving them belongs to the
 * routing slice). After the ack the stream has a single reader, which drains `preAck` to
 * `onMessage` first and then delivers the live messages, feeding `heartbeat.noteServerMessage` for
 * every one of them; the caller iterates nothing itself. Only after the ack is the heartbeat loop
 * started, on the cadence and eviction threshold the ack announced. The wait for the ack is bounded
 * at `HANDSHAKE_TIMEOUT_MS` (10 s, L1-HANDSHAKE-ACK): a stream that brings none is closed and the
 * early messages are discarded. A hub refusal is classified here; the reconnect loop retries
 * every one of them at the cap.
 */
export async function connectRegister(options: ConnectRegisterOptions): Promise<RegisteredConnection> {
  const duplex = openDuplex(options.dial);
  try {
    duplex.send(ClientMessage.create({ message: { $case: 'register', register: registerFrom(options.input) } }));
    // The hub writes the ack before echoing this Heartbeat. It is written before the loop exists,
    // so this slice owns it; the loop starts only at the ack.
    duplex.send(heartbeatMessage(options.clock.now()));
  } catch {
    // A stream that settled between the dial and a write (the wrapper only throws after an end or
    // a half-close); report the same typed failure and leave nothing open.
    duplex.close();
    throw handshakeFailure(await duplex.ended);
  }

  // One permits ledger for the whole stream: a request served before the ack returns its permit
  // through the same ledger the acknowledged connection uses.
  const permits = new StreamPermits(options.input.initialPermits ?? 0, options.clock, (message) =>
    duplex.send(message),
  );
  const provisional = preAckConnection(duplex, permits, options.input.credentials);
  // The notices warned about on this stream: a new stream warns about each one again.
  const noticesLogged = new Set<string>();
  let ackHubId: string | undefined;
  const notice = (message: Notice): void => {
    try {
      options.onNotice?.(message, ackHubId, noticesLogged);
    } catch (error) {
      // A notice is informational: nothing about it stops the stream, but the failure is reported.
      noticeWarning('a Notice frame could not be handled; dropped', failureText(error));
    }
  };
  let handshake: AckWait;
  try {
    handshake = await firstAck(duplex, options.clock, (message) => {
      if (message.message?.$case === 'notice') {
        notice(message.message.notice);
        return;
      }
      options.onPreAck?.(message, provisional);
    });
  } catch (error) {
    // A timeout or a broken Clock seam leaves a stream open that nothing will use; an ended stream
    // ignores close(). The typed error is not rewritten. A request served before the failure keeps
    // its handler running, but its reply can no longer be written.
    permits.stop();
    duplex.close();
    throw error;
  }
  const { ack, preAck } = handshake;
  ackHubId = ack.hubId;
  // The ack is the first sign of life and starts the silence watch at zero, as the reference
  // libraries do: the Heartbeat above was written before the ack and is not counted. A later
  // Register's Heartbeat is written after the ack and is reported through noteHeartbeatSent().
  let heartbeat: HeartbeatMonitor;
  try {
    heartbeat = startHeartbeat({
      duplex,
      clock: options.clock,
      intervalMs: ack.heartbeatIntervalMs,
      timeoutMs: ack.heartbeatTimeoutMs,
      ...(options.onTick === undefined ? {} : { onTick: options.onTick }),
    });
  } catch (error) {
    // A Clock seam that throws is a programming error; leave no stream open while it surfaces.
    duplex.close();
    throw error;
  }
  let reader: StreamReader;
  try {
    reader = startReader({
      duplex,
      heartbeat,
      preAck,
      onMessage: (message) => {
        if (message.message?.$case === 'notice') {
          notice(message.message.notice);
          return;
        }
        options.onMessage?.(message);
      },
      onEnd: options.onEnd,
    });
  } catch (error) {
    // A dial that handed back a stream that already has a consumer is a programming error: leave
    // no heartbeat loop and no stream open while it surfaces.
    heartbeat.stop();
    duplex.close();
    throw error;
  }
  // The empty Register that takes this instance out of the hub's routing: the caller's Register
  // with every type list and contract cleared, as the reference libraries send at shutdown. It is
  // built at the deregistration, so it carries the credential the hub was told last (a refreshed
  // access token included), as every reference's empty Register does.
  let credentials = options.input.credentials;
  const emptyRegister = (): Register =>
    registerFrom({
      ...options.input,
      credentials,
      commandTypes: [],
      queryTypes: [],
      sharedQueryTypes: [],
      subscriptionQueryTypes: [],
      contracts: [],
      eventContracts: [],
    });
  let deregistered: Promise<void> | undefined;
  let closed: Promise<void> | undefined;
  let shutdown: Promise<void> | undefined;
  const deregister = (): Promise<void> =>
    (deregistered ??= announceDeregistration(
      duplex,
      options.clock,
      heartbeat,
      reader,
      emptyRegister,
      options.onDeregisterTimeout,
    ));
  const close = (): Promise<void> => (closed ??= finishClose(duplex, options.clock, heartbeat, permits));
  return {
    ack,
    reader,
    heartbeat,
    permits,
    get credentials() {
      return credentials;
    },
    refreshCredentials(next) {
      if (next === undefined || sameCredentials(credentials, next)) {
        return false;
      }
      try {
        duplex.send(ClientMessage.create({ message: { $case: 'credentials', credentials: next } }));
      } catch {
        // The stream ended: the hub forgets the session with it, and the next one registers anew.
        return false;
      }
      credentials = next;
      return true;
    },
    send(message) {
      duplex.send(message);
    },
    deregister,
    close,
    shutdown() {
      shutdown ??= (async () => {
        try {
          await deregister();
        } finally {
          // The close always runs: a deregistration that failed (a Clock seam that threw) must
          // still stop the heartbeat and half-close, never leave the stream open.
          await close();
        }
      })();
      return shutdown;
    },
    abort() {
      permits.stop();
      heartbeat.stop();
      reader.stop();
    },
  };
}

/**
 * The deregistration half of the shutdown: write the empty `Register` and its `Heartbeat`, then
 * wait at most `DEREGISTER_ACK_TIMEOUT_MS` for the ack. Nothing is ended here, so a handler that is
 * still running can reply on the stream while the caller drains it.
 */
async function announceDeregistration(
  duplex: HubDuplex,
  clock: Clock,
  heartbeat: HeartbeatMonitor,
  reader: StreamReader,
  emptyRegister: () => Register,
  onDeregisterTimeout: ((timeoutMs: number) => void) | undefined,
): Promise<void> {
  // Armed before the write, as the reference libraries arm their ack future before sending, so a
  // waiter exists before the hub can answer. Belt-and-braces under Node's microtask delivery: no
  // microtask can run inside this synchronous block, so arming after the sends is equivalent here
  // (review M-2); kept as the reference shape. It settles at once if the stream already ended.
  const acknowledged = reader.waitForAck();
  try {
    // L1-REGISTER-FIRST applies to every Register, the shutdown one included.
    duplex.send(ClientMessage.create({ message: { $case: 'register', register: emptyRegister() } }));
    duplex.send(heartbeatMessage(clock.now()));
    heartbeat.noteHeartbeatSent();
  } catch {
    // The stream already ended or was half-closed: there is nothing to announce, and the ack wait
    // below settles at once.
  }
  // The references take the instance out of routing before ending anything else and drain the
  // handlers only once the hub answered; this ack is therefore the point after which the caller may
  // drain, and the half-close stays in `finishClose`.
  if (!(await waitForDeregisterAck(acknowledged, clock))) {
    try {
      onDeregisterTimeout?.(DEREGISTER_ACK_TIMEOUT_MS);
    } catch {
      // A diagnostic hook must not break the ordered shutdown.
    }
  }
}

/** The closing half of the shutdown: no more heartbeat or permits, half-close, bounded wait for the hub. */
async function finishClose(
  duplex: HubDuplex,
  clock: Clock,
  heartbeat: HeartbeatMonitor,
  permits: StreamPermits,
): Promise<void> {
  permits.stop();
  heartbeat.stop();
  duplex.halfClose();
  await waitForStreamEnd(duplex, clock);
}

/**
 * True when an event that settles the ack wait arrived within `DEREGISTER_ACK_TIMEOUT_MS`: the next
 * `RegisterAck`, or the stream's end. An end is not a missed ack, so the shutdown goes on without
 * reporting a timeout in that case.
 */
async function waitForDeregisterAck(acknowledged: Promise<void>, clock: Clock): Promise<boolean> {
  let timer: ClockTimer | undefined;
  const bound = new Promise<false>((resolve) => {
    timer = clock.setTimeout(() => resolve(false), DEREGISTER_ACK_TIMEOUT_MS);
  });
  try {
    return await Promise.race([acknowledged.then(() => true as const), bound]);
  } finally {
    if (timer !== undefined) {
      clock.clearTimeout(timer);
    }
  }
}

async function waitForStreamEnd(duplex: HubDuplex, clock: Clock): Promise<void> {
  let timer: ClockTimer | undefined;
  const deadline = new Promise<'timeout'>((resolve) => {
    timer = clock.setTimeout(() => resolve('timeout'), SHUTDOWN_CLOSE_TIMEOUT_MS);
  });
  try {
    const outcome = await Promise.race([duplex.ended.then(() => 'ended' as const), deadline]);
    if (outcome === 'timeout') {
      duplex.close();
    }
  } finally {
    if (timer !== undefined) {
      clock.clearTimeout(timer);
    }
  }
}

interface AckWait {
  readonly ack: RegisterAck;
  /** Messages received before the ack that are not served early, oldest first. */
  readonly preAck: ServerMessage[];
}

/**
 * The connection a request served before the `RegisterAck` writes its reply on: the stream's real
 * permits ledger, the protocol's default ack values (the reply and the permit do not read them), and
 * no heartbeat or reader of its own. The acknowledged connection replaces it for every later
 * message; both write on the same duplex.
 */
function preAckConnection(
  duplex: HubDuplex,
  permits: StreamPermits,
  credentials: Credentials | undefined,
): RegisteredConnection {
  const reader: StreamReader = {
    ended: duplex.ended,
    waitForAck: () => Promise.resolve(),
    stop: () => duplex.close(),
  };
  const heartbeat: HeartbeatMonitor = {
    stopped: Promise.resolve({ kind: 'stopped' } as const),
    intervalMs: 3000,
    timeoutMs: 10_000,
    noteServerMessage: () => {},
    noteHeartbeatSent: () => {},
    stop: () => {},
  };
  return {
    ack: RegisterAck.create({
      hubId: '',
      heartbeatIntervalMs: 3000,
      heartbeatTimeoutMs: 10_000,
      defaultTimeoutMs: 5000,
      maxTimeoutMs: 60_000,
      typeTimeoutsMs: {},
    }),
    reader,
    heartbeat,
    permits,
    credentials,
    refreshCredentials: () => false,
    send: (message) => duplex.send(message),
    deregister: () => Promise.resolve(),
    close: () => Promise.resolve(),
    shutdown: () => Promise.resolve(),
    abort: () => permits.stop(),
  };
}

async function firstAck(duplex: HubDuplex, clock: Clock, onPreAck: (message: ServerMessage) => void): Promise<AckWait> {
  const preAck: ServerMessage[] = [];
  const iterator = duplex[Symbol.asyncIterator]();
  let timer: ClockTimer | undefined;
  const deadline = new Promise<never>((_, reject) => {
    timer = clock.setTimeout(() => reject(new HandshakeTimeoutError(HANDSHAKE_TIMEOUT_MS)), HANDSHAKE_TIMEOUT_MS);
  });
  try {
    for (;;) {
      const next = await Promise.race([iterator.next(), deadline]);
      if (next.done) {
        throw handshakeFailure(await duplex.ended);
      }
      const message = next.value;
      if (message.message?.$case === 'registerAck') {
        return { ack: message.message.registerAck, preAck };
      }
      // A request, a Cancel or a Flow before the ack is served at once, on the stream it arrived on
      // (L1-EARLY-REQUESTS), and a Notice is handled at once too. Any other message (a Heartbeat
      // echo, say) waits for the reader; the handshake only completes on an actual RegisterAck,
      // never on the first message.
      switch (message.message?.$case) {
        case 'request':
        case 'cancel':
        case 'flow':
        case 'notice':
          onPreAck(message);
          break;
        default:
          preAck.push(message);
      }
    }
  } finally {
    if (timer !== undefined) {
      clock.clearTimeout(timer);
    }
  }
}

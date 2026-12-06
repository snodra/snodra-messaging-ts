import { type Metadata, type ServiceError, status } from '@grpc/grpc-js';
import {
  ClientMessage,
  type Credentials,
  type EventContract,
  Heartbeat,
  type MessageContract,
  Register,
  type RegisterAck,
  type ServerMessage,
} from '../hubpb/hub.js';
import type { Clock, ClockTimer } from './clock.js';
import { type HeartbeatMonitor, startHeartbeat } from './heartbeat.js';
import { type StreamReader, startReader } from './reader.js';
import { type HubDial, type HubDuplex, type HubStreamEnd, openDuplex } from './transport.js';

/**
 * The `Register` the handshake sends, field by field as the caller supplies it. Nothing is
 * inferred: an absent repeated field is the proto's empty list, an absent scalar keeps the proto
 * default (0 or ""), and `contracts`/`eventContracts` are forwarded untouched (the contracts
 * slice supplies and validates them). `credentials` is forwarded too; the auth slice owns it.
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
  /** Called once when the stream's reader stops, with how the stream ended: the reconnect end hook. */
  readonly onEnd?: (end: HubStreamEnd) => void;
  /**
   * Called when the hub did not acknowledge the empty `Register` within
   * `DEREGISTER_ACK_TIMEOUT_MS`; the shutdown then goes on with the half-close. A diagnostic seam
   * for the next slices, which add logging.
   */
  readonly onDeregisterTimeout?: (timeoutMs: number) => void;
}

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
   * Writes one message on the live stream. Throws `HubStreamClosedError` after a half-close or an
   * end, so a caller can tell a reply that was never written from one that may have been.
   */
  send(message: ClientMessage): void;
  /**
   * Ordered shutdown: sends the empty `Register` (the hub stops routing new work here), writes the
   * `Heartbeat` that must follow it, waits at most `DEREGISTER_ACK_TIMEOUT_MS` for its
   * `RegisterAck`, stops the heartbeat loop, half-closes, and resolves once the stream ends or
   * `SHUTDOWN_CLOSE_TIMEOUT_MS` passes (then it closes the stream locally). A missed ack is
   * reported to `onDeregisterTimeout` and the half-close goes on after the bound.
   * Idempotent and safe after an end or a drop.
   */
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
 * The hub refused this `Register` with one of the five refusal codes: a terminal rejection of the
 * attempt, not a transport failure to retry blindly. The gRPC code, the hub's details/message and
 * the metadata are kept whole. The reference libraries retry a refusal at 80-100 % of the backoff
 * cap; this library's reconnect loop stops instead and keeps the rejection as the connection's last
 * one. No retry happens here; the public slice decides whether to retry.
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
    super(`the hub did not send a RegisterAck within ${timeoutMs} ms (L1-HANDSHAKE-ACK)`);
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
 * early messages are discarded. A hub refusal is classified here; the reconnect loop stops on it
 * and the public slice decides whether to retry.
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

  let handshake: AckWait;
  try {
    handshake = await firstAck(duplex, options.clock);
  } catch (error) {
    // A timeout or a broken Clock seam leaves a stream open that nothing will use; an ended stream
    // ignores close(). The typed error is not rewritten.
    duplex.close();
    throw error;
  }
  const { ack, preAck } = handshake;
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
      onMessage: options.onMessage,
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
  // with every type list and contract cleared, as the reference libraries send at shutdown.
  const emptyRegister = registerFrom({
    ...options.input,
    commandTypes: [],
    queryTypes: [],
    sharedQueryTypes: [],
    subscriptionQueryTypes: [],
    contracts: [],
    eventContracts: [],
  });
  let shutdown: Promise<void> | undefined;
  return {
    ack,
    reader,
    heartbeat,
    send(message) {
      duplex.send(message);
    },
    shutdown() {
      shutdown ??= finishShutdown(duplex, options.clock, heartbeat, reader, emptyRegister, options.onDeregisterTimeout);
      return shutdown;
    },
    abort() {
      heartbeat.stop();
      reader.stop();
    },
  };
}

async function finishShutdown(
  duplex: HubDuplex,
  clock: Clock,
  heartbeat: HeartbeatMonitor,
  reader: StreamReader,
  emptyRegister: Register,
  onDeregisterTimeout: ((timeoutMs: number) => void) | undefined,
): Promise<void> {
  // Armed before the write, as the reference libraries arm their ack future before sending, so a
  // waiter exists before the hub can answer. Belt-and-braces under Node's microtask delivery: no
  // microtask can run inside this synchronous block, so arming after the sends is equivalent here
  // (review M-2); kept as the reference shape. It settles at once if the stream already ended.
  const acknowledged = reader.waitForAck();
  try {
    // L1-REGISTER-FIRST applies to every Register, the shutdown one included.
    duplex.send(ClientMessage.create({ message: { $case: 'register', register: emptyRegister } }));
    duplex.send(heartbeatMessage(clock.now()));
    heartbeat.noteHeartbeatSent();
  } catch {
    // The stream already ended or was half-closed: there is nothing to announce, and the ack wait
    // and the close wait below settle at once.
  }
  // The references take the instance out of routing before ending anything else and drain the
  // handlers only once the hub answered; this slice has neither step, but the ack still gates the
  // half-close, so the hub has stopped routing to this stream before its reads are ended.
  if (!(await waitForDeregisterAck(acknowledged, clock))) {
    try {
      onDeregisterTimeout?.(DEREGISTER_ACK_TIMEOUT_MS);
    } catch {
      // A diagnostic hook must not break the ordered shutdown.
    }
  }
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
  /** Messages received before the ack, oldest first; the routing slice serves them first. */
  readonly preAck: ServerMessage[];
}

async function firstAck(duplex: HubDuplex, clock: Clock): Promise<AckWait> {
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
      // A request (or any other message) before the ack: keep it, in order, for the routing slice;
      // the handshake only completes on an actual RegisterAck, never on the first message.
      preAck.push(message);
    }
  } finally {
    if (timer !== undefined) {
      clock.clearTimeout(timer);
    }
  }
}

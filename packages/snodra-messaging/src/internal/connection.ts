import { Metadata, type ServiceError, status } from '@grpc/grpc-js';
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
import type { Clock } from './clock.js';
import { type HeartbeatMonitor, startHeartbeat } from './heartbeat.js';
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
}

/** The acknowledged stream the caller keeps: the ack values, the open duplex and an abrupt stop. */
export interface RegisteredConnection {
  /** The first `RegisterAck`: hub id, heartbeat cadence and the request timeout rules. */
  readonly ack: RegisterAck;
  /** The open stream; the pre-ack messages and the ack are consumed, so iterate it for the rest. */
  readonly duplex: HubDuplex;
  /**
   * Every `ServerMessage` received before the ack, in arrival order. The hub may route a request
   * to a new instance before the ack (L1-EARLY-REQUESTS); this slice keeps those messages here for
   * the routing slice to serve before it reads the duplex. Empty when the ack arrived first.
   */
  readonly preAck: readonly ServerMessage[];
  /** The heartbeat loop, started from the ack's cadence and eviction threshold. */
  readonly heartbeat: HeartbeatMonitor;
  /** Stops the connection abruptly: stops the heartbeat loop, cancels the stream, leaves nothing running. Idempotent. */
  stop(): void;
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
      end.kind === 'transport-error' && isRegisterRefusal(end.error.code) ? toRejection(end.error) : undefined;
  }
}

/**
 * The hub refused this `Register` with one of the five refusal codes: a terminal rejection of the
 * attempt, not a transport failure to retry blindly. The gRPC code, the hub's details/message and
 * the metadata are kept whole; 6c decides when to try again (a refusal waits 80-100 % of the
 * backoff cap) and keeps the rejection as the connection's last one. No retry happens here.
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

function toRejection(error: ServiceError): RegisterRejection {
  return { code: error.code, details: error.details, message: error.message, metadata: error.metadata };
}

function handshakeFailure(end: HubStreamEnd): RegisterHandshakeError {
  return end.kind === 'transport-error' && isRegisterRefusal(end.error.code)
    ? new RegisterRejectedError(end.error)
    : new RegisterHandshakeError(end);
}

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
 * routing slice). Every `ServerMessage` after the ack reaches the caller through the returned
 * duplex, and the caller must feed each one to `heartbeat.noteServerMessage` so echoes count as
 * liveness. Only after the ack is the heartbeat loop started, on the cadence and eviction
 * threshold the ack announced. A refusal, a handshake timeout, the post-ack reader, reconnect and
 * ordered shutdown belong to the connection slices after this one.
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

  const { ack, preAck } = await firstAck(duplex);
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
  return {
    ack,
    duplex,
    preAck,
    heartbeat,
    stop() {
      heartbeat.stop();
      duplex.close();
    },
  };
}

interface AckWait {
  readonly ack: RegisterAck;
  /** Messages received before the ack, oldest first; the routing slice serves them first. */
  readonly preAck: ServerMessage[];
}

async function firstAck(duplex: HubDuplex): Promise<AckWait> {
  const preAck: ServerMessage[] = [];
  const iterator = duplex[Symbol.asyncIterator]();
  for (;;) {
    const next = await iterator.next();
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
}

import {
  ClientMessage,
  type Credentials,
  type EventContract,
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
  /** The seam the heartbeat loop reads and schedules on; the handshake itself does not read time. */
  readonly clock: Clock;
  readonly input: RegisterInput;
}

/** The acknowledged stream the caller keeps: the ack values, the open duplex and a clean stop. */
export interface RegisteredConnection {
  /** The first `RegisterAck`: hub id, heartbeat cadence and the request timeout rules. */
  readonly ack: RegisterAck;
  /** The open stream whose first message (the ack) is already consumed; iterate it for the rest. */
  readonly duplex: HubDuplex;
  /**
   * Every `ServerMessage` received before the ack, in arrival order. The hub may route a request
   * to a new instance before the ack (L1-EARLY-REQUESTS); this slice keeps those messages here for
   * the routing slice to serve before it reads the duplex. Empty when the ack arrived first.
   */
  readonly preAck: readonly ServerMessage[];
  /** The heartbeat loop, started from the ack's cadence and eviction threshold. */
  readonly heartbeat: HeartbeatMonitor;
  /** Stops the connection: stops the heartbeat loop, closes the stream and leaves nothing running. Idempotent. */
  stop(): void;
}

/**
 * The handshake failed because the stream settled before the first `RegisterAck`. `end` keeps
 * the wrapper's reason, so a clean end, a transport failure and a local close stay distinct. A
 * refusal is a `transport-error` whose code is one of `INVALID_ARGUMENT`, `FAILED_PRECONDITION`,
 * `ALREADY_EXISTS`, `UNAUTHENTICATED` or `PERMISSION_DENIED`; another non-OK code (`UNAVAILABLE`,
 * `DEADLINE_EXCEEDED`) is an ordinary closure, not a refusal. The refusal slice classifies them.
 */
export class RegisterHandshakeError extends Error {
  readonly end: HubStreamEnd;

  constructor(end: HubStreamEnd) {
    super(
      end.kind === 'transport-error'
        ? `the hub stream failed before the RegisterAck: ${end.error.details}`
        : 'the hub stream ended before the RegisterAck',
    );
    this.name = 'RegisterHandshakeError';
    this.end = end;
  }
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

/**
 * Opens one stream through the dial seam, sends one `Register`, and waits for the first
 * `RegisterAck`, which may not be the first message: the hub may route a request before it. Such
 * messages are retained in `preAck`, in arrival order, rather than dropped (serving them belongs
 * to the routing slice). Every `ServerMessage` after the ack reaches the caller through the
 * returned duplex, and the caller must feed each one to `heartbeat.noteServerMessage` so echoes
 * count as liveness. Only after the ack is the heartbeat loop started, on the cadence and
 * eviction threshold the ack announced. A refusal, a handshake timeout, the post-ack reader,
 * reconnect and ordered shutdown belong to the connection slices after this one.
 */
export async function connectRegister(options: ConnectRegisterOptions): Promise<RegisteredConnection> {
  const duplex = openDuplex(options.dial);
  try {
    duplex.send(ClientMessage.create({ message: { $case: 'register', register: registerFrom(options.input) } }));
  } catch {
    // A stream that settled between the dial and the write (the wrapper only throws after an
    // end or a half-close); report the same typed failure and leave nothing open.
    duplex.close();
    throw new RegisterHandshakeError(await duplex.ended);
  }

  const { ack, preAck } = await firstAck(duplex);
  // The ack is the first sign of life: only now does the loop start, on the cadence the hub
  // announced. The heartbeat that follows a Register is registration's, not this loop's.
  const heartbeat = startHeartbeat({
    duplex,
    clock: options.clock,
    intervalMs: ack.heartbeatIntervalMs,
    timeoutMs: ack.heartbeatTimeoutMs,
  });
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
  /** Messages received before the ack, oldest first; the router serves them first. */
  readonly preAck: ServerMessage[];
}

async function firstAck(duplex: HubDuplex): Promise<AckWait> {
  const preAck: ServerMessage[] = [];
  const iterator = duplex[Symbol.asyncIterator]();
  for (;;) {
    const next = await iterator.next();
    if (next.done) {
      throw new RegisterHandshakeError(await duplex.ended);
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

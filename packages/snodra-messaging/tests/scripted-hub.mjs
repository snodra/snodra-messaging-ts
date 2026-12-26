import { Metadata, status } from '@grpc/grpc-js';
import { Heartbeat, Notice, RegisterAck, ServerMessage } from '../dist/hubpb/hub.js';
import { memoryDuplexPair } from './memory-duplex.mjs';

function statusFailure(code, details) {
  return Object.assign(new Error(details), { code, details, metadata: new Metadata() });
}

/**
 * A deterministic, scripted stand-in for the hub, on the in-memory duplex pair. It answers every
 * accepted `Register` with a `RegisterAck` (all fields the proto has, with the reference defaults
 * and per-test overrides), echoes `Heartbeat.sent_at_ms` unchanged, and records what it received.
 * A script can mark a type taken (`takeType`), refuse the next Register (`refuseNextRegister`),
 * hold or release the answers to later Registers (`holdRegisters`, `releaseRegisters`), go silent
 * (`silence`), or end/drop/abort the stream on demand.
 *
 * Scope: this is a handshake oracle, not a registry. `takeType` models an exclusive type owned by
 * another service only; it refuses every Register naming that type, whatever service sent it.
 * Same-service multi-instance ownership and shared query types are not modelled. Empty service and
 * instance names are checked on every Register here, while the reference checks them only on a
 * stream's first Register. The `INVALID_ARGUMENT` detail copies the reference server's wording, but
 * tests should assert status codes and their own scripted details, not hub detail strings. `drop`
 * needs a `ServiceError` or a status code; a bare `drop()` is a scripting error.
 *
 * Messages are handled in order in microtasks; the hub itself uses no timers. It does not route
 * requests, validate permits or contracts, enforce one session per instance, or model retries,
 * heartbeat expiry or shutdown. `received` holds every ClientMessage the wrapper wrote; `registers`
 * and `acks` hold accepted ones; `heartbeats` records every Heartbeat, including while silent.
 * `send(message)` pushes an arbitrary ServerMessage to the wrapper (a pre-ack request, for example);
 * `notify(fields)` pushes a `Notice` built from the given fields, as a hub with the snodra-catalog
 * add-on does (this hub sends none by itself).
 * `echoHeartbeats: false` keeps the hub online (acks still work) while it stops echoing; the real
 * hub drops an echo when its outbound buffer is full, which is not modelled.
 */
export function scriptedHub({
  hubId = 'hub-1',
  heartbeatIntervalMs = 3000,
  heartbeatTimeoutMs = 10_000,
  defaultTimeoutMs = 5000,
  maxTimeoutMs = 60_000,
  typeTimeoutsMs = {},
  silent = false,
  echoHeartbeats = true,
} = {}) {
  const pair = memoryDuplexPair();
  const takenTypes = new Map();
  const registers = [];
  const acks = [];
  const heartbeats = [];
  const credentials = [];
  let refusal;
  let isSilent = silent;
  let holdingRegisters = false;
  const heldRegisters = [];
  let closed = false;

  const registerAck = () =>
    RegisterAck.create({
      hubId,
      heartbeatIntervalMs,
      heartbeatTimeoutMs,
      defaultTimeoutMs,
      maxTimeoutMs,
      context: 'default',
      typeTimeoutsMs: { ...typeTimeoutsMs },
    });

  const endStream = () => {
    if (closed) {
      return;
    }
    closed = true;
    pair.end();
  };

  const abortStream = () => {
    if (closed) {
      return;
    }
    closed = true;
    pair.abort();
  };

  const failStream = (reason, details = 'refused') => {
    if (reason === undefined) {
      throw new TypeError('drop needs a status code or an Error');
    }
    if (closed) {
      return;
    }
    closed = true;
    pair.drop(reason instanceof Error ? reason : statusFailure(reason, details));
  };

  const answerRegister = (register) => {
    if (holdingRegisters) {
      heldRegisters.push(register);
      return;
    }
    if (refusal !== undefined) {
      const { code, details } = refusal;
      refusal = undefined;
      failStream(code, details);
      return;
    }
    if (register.serviceName === '' || register.instanceId === '') {
      failStream(status.INVALID_ARGUMENT, 'Register.instance_id and Register.service_name must not be empty');
      return;
    }
    for (const type of [...register.commandTypes, ...register.queryTypes, ...register.sharedQueryTypes]) {
      const owner = takenTypes.get(type);
      if (owner !== undefined) {
        failStream(status.ALREADY_EXISTS, `type ${type} is owned by service ${owner}`);
        return;
      }
    }
    registers.push(register);
    const ack = registerAck();
    acks.push(ack);
    pair.send(ServerMessage.create({ message: { $case: 'registerAck', registerAck: ack } }));
  };

  const handle = (message) => {
    if (closed) {
      return;
    }
    if (message.message?.$case === 'credentials') {
      // A refresh is accepted like the hub's own access control would read it: recorded, and it
      // does not change the session's registration here.
      credentials.push(message.message.credentials);
      return;
    }
    if (message.message?.$case === 'heartbeat') {
      const heartbeat = message.message.heartbeat;
      heartbeats.push(heartbeat);
      if (!isSilent && echoHeartbeats) {
        pair.send(
          ServerMessage.create({
            message: { $case: 'heartbeat', heartbeat: Heartbeat.create({ sentAtMs: heartbeat.sentAtMs }) },
          }),
        );
      }
      return;
    }
    if (isSilent) {
      return;
    }
    if (message.message?.$case === 'register') {
      answerRegister(message.message.register);
    }
  };

  pair.onReceive((message) => {
    queueMicrotask(() => handle(message));
  });

  const hub = {
    client: pair.client,
    received: pair.sent,
    halfClosed: pair.halfClosed,
    registers,
    acks,
    heartbeats,
    credentials,
    /** Pushes one ServerMessage to the wrapper, for example a request before the ack. */
    send(message) {
      if (!closed) {
        pair.send(message);
      }
      return hub;
    },
    /** Pushes one `Notice` (its fields as `Notice.fromPartial` takes them) to the wrapper. */
    notify(fields) {
      return hub.send(ServerMessage.create({ message: { $case: 'notice', notice: Notice.fromPartial(fields) } }));
    },
    takeType(type, owner = 'other-service') {
      // Exclusive ownership by another service only; the registering service and shared types are ignored.
      takenTypes.set(type, owner);
      return hub;
    },
    refuseNextRegister(code, details = 'refused') {
      refusal = { code, details };
      return hub;
    },
    silence() {
      isSilent = true;
      return hub;
    },
    answer() {
      isSilent = false;
      return hub;
    },
    /** Holds every later Register unanswered (heartbeats still echo) until releaseRegisters(). */
    holdRegisters() {
      holdingRegisters = true;
      return hub;
    },
    /** Answers the held Registers in arrival order, as if the hub had read them now. */
    releaseRegisters() {
      holdingRegisters = false;
      for (const register of heldRegisters.splice(0)) {
        answerRegister(register);
      }
      return hub;
    },
    end: endStream,
    drop: failStream,
    abort: abortStream,
  };
  return hub;
}

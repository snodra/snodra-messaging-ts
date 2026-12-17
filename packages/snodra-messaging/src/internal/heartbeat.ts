import { ClientMessage, Heartbeat, type ServerMessage } from '../hubpb/hub.js';
import type { Clock, ClockTimer } from './clock.js';
import type { HubDuplex, HubStreamEnd } from './transport.js';

/** Heartbeat intervals without an echo, and unanswered heartbeats, that make an acknowledged hub silent. */
export const SILENT_HEARTBEATS = 3;

/** The cadence when the `RegisterAck` announces none, as the reference libraries use. */
export const DEFAULT_HEARTBEAT_INTERVAL_MS = 3000;

/** The state a silent-hub decision saw, for logs and the next connection attempt. */
export interface HeartbeatSilence {
  readonly sinceLastEchoMs: number;
  readonly unanswered: number;
  readonly intervalMs: number;
}

export type HeartbeatStop =
  | { readonly kind: 'silent'; readonly silence: HeartbeatSilence }
  | { readonly kind: 'stream-end'; readonly end: HubStreamEnd }
  | { readonly kind: 'stopped' };

export interface HeartbeatOptions {
  readonly duplex: HubDuplex;
  readonly clock: Clock;
  /**
   * `RegisterAck.heartbeat_interval_ms`: how often a Heartbeat is written. 0 (unset) or a
   * non-positive/non-finite value reads as the protocol default of 3000 ms.
   */
  readonly intervalMs: number;
  /**
   * `RegisterAck.heartbeat_timeout_ms`: how long the hub waits for a Heartbeat before evicting
   * this session. It is exposed for the caller as given; the client-side silent-hub rule below is
   * the protocol's three intervals, not this value.
   */
  readonly timeoutMs: number;
  /** Called once when a tick decides the hub is silent, before the duplex is closed. */
  readonly onSilent?: (silence: HeartbeatSilence) => void;
  /**
   * Called after every heartbeat written (and after the silent check): the connection re-reads a
   * token file there. A hook that throws does not stop the loop.
   */
  readonly onTick?: () => void;
}

export interface HeartbeatMonitor {
  /** Resolves once, when the loop stops, with why. */
  readonly stopped: Promise<HeartbeatStop>;
  readonly intervalMs: number;
  /** `RegisterAck.heartbeat_timeout_ms`, kept for the caller; not the silence threshold. */
  readonly timeoutMs: number;
  /**
   * Feeds one ServerMessage from the stream's single reader. A `ServerMessage.heartbeat` (a
   * solicited echo or an unsolicited keep-alive) resets the silence watch; every other message,
   * a later `RegisterAck` included, does not. Call it for every message while the loop runs.
   */
  noteServerMessage(message: ServerMessage): void;
  /**
   * Counts a Heartbeat this layer wrote outside the loop **after** the ack: a later `Register`'s
   * re-registration beat. The first `Register`'s pre-ack Heartbeat is not counted; the ack starts
   * the watch at zero, as the reference libraries do. Call it once per write, before that
   * Heartbeat's echo is fed to `noteServerMessage`.
   */
  noteHeartbeatSent(): void;
  /** Stops the loop and clears its timer; reports `stopped`. Idempotent. */
  stop(): void;
}

/**
 * The heartbeat loop of one acknowledged stream. It starts at the `RegisterAck`: the ack is the
 * first sign of life, and the first Heartbeat is written one interval later. (The Heartbeat that
 * follows a `Register` belongs to registration; this loop adds no registration logic.)
 *
 * On a tick, before that tick's Heartbeat is written, the hub is silent when more than
 * `SILENT_HEARTBEATS` intervals have passed since the last echo **and** at least
 * `SILENT_HEARTBEATS` Heartbeats written since that echo are unanswered. The second condition
 * keeps a late tick from dropping a healthy stream early: the ack starts the count at zero, so
 * with an exact clock the drop comes at four intervals, between three and four as the protocol
 * requires, never before three. A decision that would be silent closes the duplex locally and
 * reports `silent`; the stream-end reason is not used for it.
 *
 * The loop stops with `stream-end` when the wrapper ends for any reason (server end, transport
 * error, local close) and with `stopped` when its owner closes it explicitly. It leaves no timer behind. It
 * does not reconnect, register, read the stream or recover from event-loop delay; the stream's
 * reader must call `noteServerMessage` for every message.
 *
 * Known deviations from the reference libraries, left for the connection slice: the silence
 * interval uses the same wall-clock `Clock.now()` as `sent_at_ms`, while the references measure it
 * on a monotonic clock, so a wall-clock step can advance or delay a silent decision; and a very
 * large interval is passed to `Clock.setTimeout` unchanged, where the platform clamps a delay above
 * its maximum (in Node, above 2^31-1 ms to 1 ms). This loop counts its own writes plus every
 * Heartbeat the caller reports with `noteHeartbeatSent` (a later `Register`'s, written after the
 * ack): a caller that writes a Heartbeat without reporting it is not counted. The pre-ack
 * Heartbeat that follows the first `Register` is not counted; the ack starts the watch.
 */
class HeartbeatLoop implements HeartbeatMonitor {
  readonly stopped: Promise<HeartbeatStop>;
  readonly intervalMs: number;
  readonly timeoutMs: number;
  private readonly duplex: HubDuplex;
  private readonly clock: Clock;
  private readonly onSilent: HeartbeatOptions['onSilent'];
  private readonly onTick: HeartbeatOptions['onTick'];
  private timer: ClockTimer | undefined;
  private lastEchoAt: number;
  private unanswered = 0;
  private finished = false;
  private resolveStopped!: (stop: HeartbeatStop) => void;

  constructor(options: HeartbeatOptions) {
    this.duplex = options.duplex;
    this.clock = options.clock;
    this.intervalMs =
      Number.isFinite(options.intervalMs) && options.intervalMs > 0
        ? options.intervalMs
        : DEFAULT_HEARTBEAT_INTERVAL_MS;
    this.timeoutMs = options.timeoutMs;
    this.onSilent = options.onSilent;
    this.onTick = options.onTick;
    this.lastEchoAt = this.clock.now();
    this.stopped = new Promise((resolve) => {
      this.resolveStopped = resolve;
    });
    void this.duplex.ended.then((end) => {
      this.finish({ kind: 'stream-end', end });
    });
    this.schedule();
  }

  noteServerMessage(message: ServerMessage): void {
    if (this.finished) {
      return;
    }
    if (message.message?.$case === 'heartbeat') {
      this.lastEchoAt = this.clock.now();
      this.unanswered = 0;
    }
  }

  noteHeartbeatSent(): void {
    if (this.finished) {
      return;
    }
    this.unanswered += 1;
  }

  stop(): void {
    this.finish({ kind: 'stopped' });
  }

  private schedule(): void {
    this.timer = this.clock.setTimeout(() => {
      this.timer = undefined;
      this.tick();
    }, this.intervalMs);
  }

  private tick(): void {
    if (this.finished) {
      return;
    }
    const sinceLastEchoMs = this.clock.now() - this.lastEchoAt;
    if (this.unanswered >= SILENT_HEARTBEATS && sinceLastEchoMs > SILENT_HEARTBEATS * this.intervalMs) {
      const silence: HeartbeatSilence = {
        sinceLastEchoMs,
        unanswered: this.unanswered,
        intervalMs: this.intervalMs,
      };
      this.finish({ kind: 'silent', silence });
      this.duplex.close();
      this.onSilent?.(silence);
      return;
    }

    try {
      this.duplex.send(
        ClientMessage.create({
          message: { $case: 'heartbeat', heartbeat: Heartbeat.create({ sentAtMs: BigInt(this.clock.now()) }) },
        }),
      );
    } catch {
      // The stream ended or was half-closed between the tick and the write; its ended promise
      // reports the reason. No next tick is scheduled.
      this.finish({ kind: 'stopped' });
      return;
    }
    this.unanswered += 1;
    try {
      this.onTick?.();
    } catch {
      // A diagnostic hook must not break the loop.
    }
    this.schedule();
  }

  private finish(stop: HeartbeatStop): void {
    if (this.finished) {
      return;
    }
    this.finished = true;
    if (this.timer !== undefined) {
      this.clock.clearTimeout(this.timer);
      this.timer = undefined;
    }
    this.resolveStopped(stop);
  }
}

/** Starts the heartbeat loop of one acknowledged stream. */
export function startHeartbeat(options: HeartbeatOptions): HeartbeatMonitor {
  return new HeartbeatLoop(options);
}

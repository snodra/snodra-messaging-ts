import type { ServerMessage } from '../hubpb/hub.js';
import type { HeartbeatMonitor } from './heartbeat.js';
import type { HubDuplex, HubStreamEnd } from './transport.js';

/** A second reader was started over a duplex that already has one: a stream has one consumer. */
export class StreamReaderBusyError extends Error {
  constructor() {
    super('the duplex already has a reader: one stream has one consumer');
    this.name = 'StreamReaderBusyError';
  }
}

/**
 * What the reader needs of one acknowledged stream. `preAck` holds the messages the handshake read
 * before the ack: they are delivered first, in order, even though the live stream already buffered
 * later ones. The heartbeat monitor is fed every delivered message. `onMessage` is the one place a
 * later slice consumes the connection (no handler is registered here), and `onEnd` is the end hook
 * the reconnect slice needs: it fires once, after the last message, with how the stream ended.
 */
export interface StreamReaderOptions {
  readonly duplex: HubDuplex;
  readonly heartbeat: HeartbeatMonitor;
  readonly preAck?: readonly ServerMessage[];
  readonly onMessage?: (message: ServerMessage) => void;
  readonly onEnd?: (end: HubStreamEnd) => void;
}

/**
 * The single consumer of an acknowledged stream. It drains `preAck` first, then reads the duplex in
 * arrival order, feeds `heartbeat.noteServerMessage` for every message and hands each one to
 * `onMessage`. `ended` settles once when the stream ends, is dropped or is closed; `waitForAck`
 * settles on the next `RegisterAck` or when the stream ends, so a bounded caller can wait for a
 * `Register` it wrote (the shutdown slice) without a second reader or a dangling promise. Closing the
 * reader closes the duplex locally, which releases a pending read at once.
 */
export interface StreamReader {
  /** Settles once, with how the stream ended, after the last message was delivered. */
  readonly ended: Promise<HubStreamEnd>;
  /**
   * Settles when the next `RegisterAck` is read, or when the stream ends first (a `Register` the
   * hub will never acknowledge does not hang the caller). Call it **before** writing the `Register`
   * whose ack it waits for, so the ack cannot be read in between.
   */
  waitForAck(): Promise<void>;
  /** Stops reading and closes the duplex locally; idempotent. The reader then ends with `local-close`. */
  stop(): void;
}

// The duplexes that already have a reader. A fresh duplex (a reconnect) is free; the same one is not,
// and stays claimed after its reader ended, so nothing reads a finished stream again.
const claimed = new WeakSet<HubDuplex>();

class DuplexReader implements StreamReader {
  readonly ended: Promise<HubStreamEnd>;
  private readonly duplex: HubDuplex;
  private readonly heartbeat: HeartbeatMonitor;
  private readonly preAck: readonly ServerMessage[];
  private readonly onMessage: ((message: ServerMessage) => void) | undefined;
  private readonly onEnd: ((end: HubStreamEnd) => void) | undefined;
  private readonly ackWaiters: (() => void)[] = [];
  private finished = false;
  private resolveEnded!: (end: HubStreamEnd) => void;

  constructor(options: StreamReaderOptions) {
    this.duplex = options.duplex;
    this.heartbeat = options.heartbeat;
    this.preAck = options.preAck ?? [];
    this.onMessage = options.onMessage;
    this.onEnd = options.onEnd;
    this.ended = new Promise((resolve) => {
      this.resolveEnded = resolve;
    });
    void this.drain();
  }

  waitForAck(): Promise<void> {
    if (this.finished) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this.ackWaiters.push(resolve);
    });
  }

  stop(): void {
    if (this.finished) {
      return;
    }
    this.duplex.close();
  }

  private async drain(): Promise<void> {
    try {
      for (const message of this.preAck) {
        this.deliver(message);
      }
      const iterator = this.duplex[Symbol.asyncIterator]();
      for (;;) {
        const next = await iterator.next();
        if (next.done) {
          return;
        }
        this.deliver(next.value);
      }
    } catch {
      // A consumer that throws is an internal programming error: end this stream rather than leave
      // the read open, and report the reason the transport kept below.
    } finally {
      // Inert after an end; it releases a read left pending by stop() or by a throwing consumer.
      this.duplex.close();
      await this.finish();
    }
  }

  private deliver(message: ServerMessage): void {
    if (this.finished) {
      return;
    }
    if (message.message?.$case === 'registerAck') {
      this.releaseAckWaiters();
    }
    this.heartbeat.noteServerMessage(message);
    this.onMessage?.(message);
  }

  private releaseAckWaiters(): void {
    for (const resolve of this.ackWaiters.splice(0)) {
      resolve();
    }
  }

  private async finish(): Promise<void> {
    this.finished = true;
    this.releaseAckWaiters();
    const end = await this.duplex.ended;
    this.resolveEnded(end);
    try {
      this.onEnd?.(end);
    } catch {
      // The end hook must not break teardown: the stream is already reported as ended.
    }
  }
}

/**
 * Starts the one reader of an acknowledged stream. It takes a fresh duplex per stream, so a
 * reconnect replaces the reader instead of sharing it; a second reader over the same duplex throws
 * `StreamReaderBusyError`.
 */
export function startReader(options: StreamReaderOptions): StreamReader {
  if (claimed.has(options.duplex)) {
    throw new StreamReaderBusyError();
  }
  claimed.add(options.duplex);
  return new DuplexReader(options);
}

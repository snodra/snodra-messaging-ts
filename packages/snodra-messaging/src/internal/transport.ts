import type { CallOptions, ClientDuplexStream } from '@grpc/grpc-js';
import type { ClientMessage, HubClient, ServerMessage } from '../hubpb/hub.js';

export type HubStream = ClientDuplexStream<ClientMessage, ServerMessage>;

/**
 * The dial seam: opens one `Hub.Connect` stream. A test supplies an in-memory stream; production
 * code supplies `hubDial(client)`. Opening does nothing else: no retry and no registration.
 */
export type HubDial = () => HubStream;

/**
 * Why a stream ended. Exactly one kind settles the wrapper's `ended` promise.
 *
 * - `server-end`: the hub finished the stream cleanly (gRPC status OK).
 * - `transport-error`: the stream failed; `error` is what the transport reported.
 * - `local-close`: the caller closed the wrapper locally with `close()`.
 */
export type HubStreamEnd =
  | { readonly kind: 'server-end' }
  | { readonly kind: 'transport-error'; readonly error: Error }
  | { readonly kind: 'local-close' };

/** A send was refused locally because the stream is half-closed or ended. */
export class HubStreamClosedError extends Error {
  constructor() {
    super('the hub stream is closed: the message was not sent');
    this.name = 'HubStreamClosedError';
  }
}

export interface HubDuplex extends AsyncIterable<ServerMessage> {
  /**
   * Settles once, with how the stream ended, even when nobody iterates. A transport error ends the
   * iterator too; it is reported here rather than thrown, so read it after iteration is done.
   * Messages received before the end are still yielded first.
   */
  readonly ended: Promise<HubStreamEnd>;
  /** Writes one message. Throws `HubStreamClosedError` after a half-close or an end. */
  send(message: ClientMessage): void;
  /** Ends the writable side once and leaves the readable side open for the hub's last messages. */
  halfClose(): void;
  /**
   * Ends both sides locally and reports `local-close`; messages already received stay queued and
   * are yielded before iteration reports done. A close after the stream ended is a no-op.
   */
  close(): void;
}

// One consumer at a time: a second concurrent next() is not supported. Breaking out of a
// `for await` loop calls the iterator's return(), which closes the duplex and settles `ended`.

function asError(value: unknown): Error {
  return value instanceof Error ? value : new Error(String(value));
}

class ClientDuplex implements HubDuplex {
  readonly ended: Promise<HubStreamEnd>;
  private readonly stream: HubStream;
  private readonly buffered: ServerMessage[] = [];
  private wake: (() => void) | undefined;
  private writable = true;
  private finished = false;
  private settled = false;
  private localClose = false;
  private resolveEnded!: (end: HubStreamEnd) => void;

  constructor(stream: HubStream) {
    this.stream = stream;
    this.ended = new Promise((resolve) => {
      this.resolveEnded = resolve;
    });
    stream.on('data', this.onData);
    stream.on('end', this.onEnd);
    stream.on('error', this.onError);
    stream.on('close', this.onClose);
  }

  send(message: ClientMessage): void {
    if (!this.writable) {
      throw new HubStreamClosedError();
    }
    this.stream.write(message);
  }

  halfClose(): void {
    if (!this.writable) {
      return;
    }
    this.writable = false;
    this.stream.end();
  }

  close(): void {
    if (this.settled) {
      return;
    }
    this.localClose = true;
    this.settle({ kind: 'local-close' });
    this.stream.cancel();
    this.stream.destroy();
  }

  [Symbol.asyncIterator](): AsyncIterator<ServerMessage> {
    return {
      next: () => this.next(),
      return: () => {
        this.close();
        return Promise.resolve({ done: true, value: undefined });
      },
    };
  }

  // One consumer: the iterator waits on a single wake-up at a time.
  private async next(): Promise<IteratorResult<ServerMessage>> {
    while (true) {
      const message = this.buffered.shift();
      if (message !== undefined) {
        return { done: false, value: message };
      }
      if (this.finished) {
        return { done: true, value: undefined };
      }
      await new Promise<void>((resolve) => {
        this.wake = resolve;
      });
    }
  }

  private settle(end: HubStreamEnd): void {
    if (this.settled) {
      return;
    }
    this.settled = true;
    this.finished = true;
    this.writable = false;
    this.resolveEnded(end);
    const wake = this.wake;
    this.wake = undefined;
    wake?.();
  }

  private readonly onData = (message: ServerMessage): void => {
    this.buffered.push(message);
    this.wake?.();
  };

  private readonly onEnd = (): void => {
    this.settle({ kind: 'server-end' });
  };

  private readonly onError = (error: unknown): void => {
    this.settle({ kind: 'transport-error', error: asError(error) });
  };

  private readonly onClose = (): void => {
    if (this.settled) {
      return;
    }
    if (this.localClose) {
      this.settle({ kind: 'local-close' });
    } else if (this.stream.readableEnded) {
      this.settle({ kind: 'server-end' });
    } else {
      this.settle({ kind: 'transport-error', error: new Error('the hub stream closed before it ended') });
    }
  };
}

/** Wraps one stream opened through the dial seam. */
export function openDuplex(dial: HubDial): HubDuplex {
  return new ClientDuplex(dial());
}

/** The production dial: calls the generated `HubClient.connect()` with the given call options. */
export function hubDial(client: HubClient, options?: Partial<CallOptions>): HubDial {
  return options === undefined ? () => client.connect() : () => client.connect(options);
}

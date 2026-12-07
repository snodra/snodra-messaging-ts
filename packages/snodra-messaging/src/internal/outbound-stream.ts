import { Cancel, ClientMessage, Flow, type ReplyEnd, type ReplyPart, type Error as WireError } from '../hubpb/hub.js';
import type { Clock, ClockTimer } from './clock.js';
import type { RegisteredConnection } from './connection.js';

/** What came for a streaming query or a subscription this instance sent. */
export type StreamEvent =
  | { readonly kind: 'part'; readonly part: ReplyPart }
  | { readonly kind: 'end'; readonly end: ReplyEnd }
  | { readonly kind: 'error'; readonly error: WireError }
  | { readonly kind: 'lost' }
  | { readonly kind: 'aborted' };

/**
 * One streaming query or subscription this instance sent: its frames in arrival order, the credit
 * it refills as the caller consumes, and the one `Cancel` a break or an abort writes. It keeps no
 * decoded value and no sequence rule; the caller of `next` applies those as it reaches each frame.
 *
 * The hub relays at most the credit ahead of the caller, so the queue never grows past the window
 * the library granted (`Request.initial_credit`, then `Flow`). `Flow` and `Cancel` go on the stream
 * the request was written to, as the protocol requires.
 */
export class OutboundStream {
  private readonly events: StreamEvent[] = [];
  private waiter: (() => void) | undefined;
  private consumedSinceRefill = 0;
  private ended = false;
  private disposed = false;
  /** The credit given back every time this many parts were consumed: `max(1, initial / 2)`. */
  readonly refill: number;

  constructor(
    /** The sender's request id. */
    readonly id: string,
    /** The query's wire type, for the errors that name it. */
    readonly type: string,
    /** The stream the request was written to; `Flow` and `Cancel` go there. */
    readonly connection: RegisteredConnection,
    private readonly clock: Clock,
    initialCredit: number,
  ) {
    this.refill = Math.max(1, Math.floor(initialCredit / 2));
  }

  /** One frame from the hub, in the order it arrived. */
  push(event: StreamEvent): void {
    if (this.disposed) {
      return;
    }
    this.events.push(event);
    this.waiter?.();
  }

  /**
   * The next frame, at most `guardMs` away (`undefined`: no idle guard, as a quiet subscription has
   * none); `'timeout'` when the local guard fired and the caller must cancel. An abort ends the
   * wait at once.
   */
  async next(guardMs: number | undefined, signal: AbortSignal | undefined): Promise<StreamEvent | 'timeout'> {
    const buffered = this.events.shift();
    if (buffered !== undefined) {
      return buffered;
    }
    if (signal?.aborted) {
      return { kind: 'aborted' };
    }
    return new Promise<StreamEvent | 'timeout'>((resolve) => {
      let timer: ClockTimer | undefined;
      let onAbort: (() => void) | undefined;
      const wake = (): void => {
        const event = this.events.shift();
        if (event !== undefined) {
          finish(event);
        }
      };
      const finish = (event: StreamEvent | 'timeout'): void => {
        if (this.waiter === wake) {
          this.waiter = undefined;
        }
        if (timer !== undefined) {
          this.clock.clearTimeout(timer);
        }
        if (signal !== undefined && onAbort !== undefined) {
          signal.removeEventListener('abort', onAbort);
        }
        resolve(event);
      };
      this.waiter = wake;
      if (guardMs !== undefined) {
        timer = this.clock.setTimeout(() => finish('timeout'), guardMs);
      }
      if (signal !== undefined) {
        onAbort = () => finish({ kind: 'aborted' });
        signal.addEventListener('abort', onAbort, { once: true });
      }
    });
  }

  /** One part the caller read: every `refill` parts, the hub is granted that many more. */
  consumed(): void {
    if (this.ended || this.disposed) {
      return;
    }
    this.consumedSinceRefill += 1;
    if (this.consumedSinceRefill < this.refill) {
      return;
    }
    this.consumedSinceRefill = 0;
    try {
      this.connection.send(
        ClientMessage.create({
          message: { $case: 'flow', flow: Flow.create({ requestId: this.id, credits: this.refill }) },
        }),
      );
    } catch {
      // The stream is gone; the hub forgot the request and its credit with the session.
    }
  }

  /** The stream or subscription is over: nothing more is read and no `Cancel` is written. */
  markEnded(): void {
    this.ended = true;
  }

  /** The hub stream that carried the request ended before its `ReplyEnd`. */
  lost(): void {
    this.ended = true;
    this.push({ kind: 'lost' });
  }

  /** Writes the one `Cancel` of a caller that stopped reading or aborted; false when it was over. */
  cancel(reason: string): boolean {
    if (this.ended || this.disposed) {
      return false;
    }
    this.ended = true;
    try {
      this.connection.send(
        ClientMessage.create({
          message: { $case: 'cancel', cancel: Cancel.create({ requestId: this.id, reason }) },
        }),
      );
    } catch {
      // The stream is gone; the hub has already forgotten the request.
    }
    return true;
  }

  /**
   * Drops the queue and settles a pending `next()`: the caller is done with the stream, so a read
   * that is still waiting must not hang (Go's `Close` settles a pending `Next` the same way). The
   * waiter sees `aborted` and answers `CANCELLED`; a later `next()` on the iterator is already
   * `done` and never reaches this stream again.
   */
  dispose(): void {
    if (this.disposed) {
      return;
    }
    this.disposed = true;
    this.events.length = 0;
    const waiter = this.waiter;
    this.waiter = undefined;
    if (waiter !== undefined) {
      this.events.push({ kind: 'aborted' });
      waiter();
    }
  }
}

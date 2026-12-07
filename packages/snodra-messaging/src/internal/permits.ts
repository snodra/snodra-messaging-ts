import { ClientMessage, Permits } from '../hubpb/hub.js';
import type { Clock, ClockTimer } from './clock.js';

/**
 * Pending grants written in one `Permits` message (protocol.md, Flow control). The official
 * libraries all use 16: `HubProtocol.PERMIT_BATCH` (Kotlin), `PERMIT_BATCH` (Rust) and
 * `permitBatch` (Go).
 */
export const PERMIT_BATCH = 16;

/** How long the first unsent grant waits before its batch goes out (the references' 50 ms). */
export const PERMIT_FLUSH_AFTER_MS = 50;

/**
 * The permits of one stream (protocol.md, "Flow control"; `L1-PERMITS`). The hub holds
 * `initial - received + returned` permits for the stream and forwards a request only while it
 * holds one.
 *
 * A finished request gives its permit back on the stream it arrived on: at once when the hub is
 * down to the low-water mark `min(16, initial_permits / 2)` (with one permit: every completion)
 * or when 16 grants are pending, otherwise 50 ms after the first grant not sent yet. The mark is
 * what this stream offered in total: its `Register.initial_permits` plus every top-up, so a
 * survivor of a hub outage is topped up before it is held to a low-water mark of the split
 * (`SG-4`). A stream that ends takes its permits with it; the hub resets a lost session's permits.
 *
 * This mirrors `PermitLedger` in the Kotlin base implementation (`received`, `returned`, `pending`
 * and the same three rules) and `permitLedger` in the Go library.
 */
export class StreamPermits {
  private initial: number;
  private readonly clock: Clock;
  private readonly write: (message: ClientMessage) => void;
  private received = 0;
  private returned = 0;
  private pending = 0;
  private timer: ClockTimer | undefined;
  private stopped = false;

  constructor(initial: number, clock: Clock, write: (message: ClientMessage) => void) {
    this.initial = initial;
    this.clock = clock;
    this.write = write;
  }

  /**
   * The several-hubs top-up (`L1-HUB-PERMITS`): when the hub count shrank, raise this stream's cap
   * to `share` with one `Permits{count = share - offered, grant = share}`. Nothing is ever
   * revoked, and a share at or below what was offered writes nothing. Returns the count written.
   */
  topUp(share: number): number {
    if (this.stopped || share <= this.initial) {
      return 0;
    }
    const count = share - this.initial;
    this.initial = share;
    try {
      this.write(
        ClientMessage.create({
          message: { $case: 'permits', permits: Permits.create({ count, grant: share }) },
        }),
      );
    } catch {
      // The stream is gone; a lost session's permits are reset by the hub.
    }
    return count;
  }

  /** A request the hub forwarded on this stream: it spent one of the stream's permits. */
  arrived(): void {
    this.received += 1;
  }

  /** A forwarded request finished, whatever its outcome: give its permit back now or batched. */
  finished(): void {
    if (this.stopped) {
      return;
    }
    this.pending += 1;
    const held = this.initial - this.received + this.returned;
    const lowWater = Math.min(PERMIT_BATCH, Math.floor(this.initial / 2));
    if (held <= lowWater || this.pending >= PERMIT_BATCH) {
      this.flush();
    } else if (this.timer === undefined) {
      this.timer = this.clock.setTimeout(() => {
        this.timer = undefined;
        this.flush();
      }, PERMIT_FLUSH_AFTER_MS);
    }
  }

  /** Stops the flush timer; a grant not written yet is lost with the stream, as the hub resets it. */
  stop(): void {
    this.stopped = true;
    if (this.timer !== undefined) {
      this.clock.clearTimeout(this.timer);
      this.timer = undefined;
    }
    this.pending = 0;
  }

  /** The permits the hub still holds for this stream: `initial - received + returned`. */
  get heldByHub(): number {
    return this.initial - this.received + this.returned;
  }

  private flush(): void {
    const count = this.pending;
    if (count === 0) {
      return;
    }
    this.pending = 0;
    this.returned += count;
    try {
      this.write(ClientMessage.create({ message: { $case: 'permits', permits: Permits.create({ count }) } }));
    } catch {
      // The stream is gone; a lost session's permits are reset by the hub.
    }
  }
}

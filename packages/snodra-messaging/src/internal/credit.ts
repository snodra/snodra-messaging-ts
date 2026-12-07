import type { Clock, ClockTimer } from './clock.js';

/** Why a credit wait ended: a part may go out, no credit came in time, or the stream was cancelled. */
export type CreditOutcome = 'ok' | 'timeout' | 'closed';

/**
 * The credit a hub granted one streaming request served here: `Request.initial_credit` (0 reads as
 * 64) plus every `Flow{<id>, credits}` for it. `take` spends one, waiting at most the handler's
 * bound: a hub that forgot the stream (a lost `Flow` or `Cancel`) would otherwise hold the handler
 * and its permit for ever.
 *
 * The serving side never exceeds the window: a part is written only after `take` returned `ok`.
 * `timeout` ends the stream with `TIMEOUT` `no credit within <ms> ms`; `closed` means the hub
 * cancelled it or its stream is gone, so nothing more is written.
 */
export class StreamCredit {
  private available: number;
  private readonly waiters = new Set<() => void>();

  constructor(initial: number) {
    this.available = initial;
  }

  /** A `Flow` for the stream; a count of 0 adds nothing, as the hub ignores one. */
  add(credits: number): void {
    if (credits <= 0) {
      return;
    }
    this.available += credits;
    for (const wake of [...this.waiters]) {
      wake();
    }
  }

  /** The parts the hub relays without another `Flow`. */
  get remaining(): number {
    return this.available;
  }

  /** Spends one credit, waiting for one at most `timeoutMs`; an abort ends the wait at once. */
  async take(signal: AbortSignal, timeoutMs: number, clock: Clock): Promise<CreditOutcome> {
    if (signal.aborted) {
      return 'closed';
    }
    if (this.available > 0) {
      this.available -= 1;
      return 'ok';
    }
    return new Promise<CreditOutcome>((resolve) => {
      let timer: ClockTimer | undefined;
      let onAbort: (() => void) | undefined;
      const wake = (): void => {
        if (this.available > 0) {
          this.available -= 1;
          finish('ok');
        }
      };
      const finish = (outcome: CreditOutcome): void => {
        this.waiters.delete(wake);
        if (timer !== undefined) {
          clock.clearTimeout(timer);
        }
        if (onAbort !== undefined) {
          signal.removeEventListener('abort', onAbort);
        }
        resolve(outcome);
      };
      this.waiters.add(wake);
      timer = clock.setTimeout(() => finish('timeout'), timeoutMs);
      onAbort = () => finish('closed');
      signal.addEventListener('abort', onAbort, { once: true });
    });
  }
}

/**
 * The clock seam: every wall-clock read and every scheduled callback in the library goes through
 * a Clock, so a test can replace time without real timers. `now()` is epoch milliseconds, as
 * `Heartbeat.sent_at_ms`; `setTimeout` delays are milliseconds.
 *
 * A Clock owns the timer handles it returns. A fake clock runs the callbacks when the test advances
 * its time and can report its pending timers, which is how a timer leak is detected.
 */
export interface Clock {
  now(): number;
  setTimeout(callback: () => void, delayMs: number): ClockTimer;
  clearTimeout(timer: ClockTimer): void;
}

/** A timer handle owned by the Clock that created it; the library never inspects it. */
export type ClockTimer = unknown;

type NodeTimer = ReturnType<typeof setTimeout>;

export const systemClock: Clock = {
  now: () => Date.now(),
  setTimeout: (callback, delayMs) => setTimeout(callback, delayMs),
  clearTimeout: (timer) => clearTimeout(timer as NodeTimer),
};

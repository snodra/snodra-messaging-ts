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

/** Add a duration without exceeding the latest time shared by JS Date and SQL DATETIME(3). */
export function storedTimeAfter(now: number, delayMs: number): number {
  const maxStoredTime = 253_402_300_799_999; // 9999-12-31T23:59:59.999Z
  return now + Math.min(delayMs, Math.max(0, maxStoredTime - now));
}

/** Schedule a delay without Node turning a wait above its signed 32-bit limit into 1 ms. */
export function scheduleDelay(clock: Clock, delayMs: number, done: () => void): () => void {
  const maxDelay = 0x7fffffff;
  const started = clock.now();
  let timer: ClockTimer;
  const schedule = (remaining: number) => {
    timer = clock.setTimeout(remaining <= maxDelay ? done : resume, Math.min(remaining, maxDelay));
  };
  function resume(): void {
    const remaining = delayMs - (clock.now() - started);
    if (remaining <= 0) done();
    else schedule(remaining);
  }
  schedule(delayMs);
  return () => clock.clearTimeout(timer);
}

/**
 * The clock seam: every wall-clock read in the library goes through a Clock, so a test can
 * replace time without timers. Values are epoch milliseconds, as `Heartbeat.sent_at_ms`.
 */
export interface Clock {
  now(): number;
}

export const systemClock: Clock = { now: () => Date.now() };

/**
 * Jittered exponential backoff for reconnect waits.
 *
 * The formula matches every reference library exactly:
 *
 * - Kotlin  `HubConnection.kt:142-149` (`ReconnectBackoff.next` / `ReconnectBackoff.jittered`)
 * - Rust    `retry.rs:114-122`         (`jittered`)
 * - Go      `internal/backoff/backoff.go:9-27` (`Next` / `Jitter`)
 * - Python  `_backoff.py:9-21`         (`next_wait` / `jitter`)
 *
 * **Schedule (from `protocol.md`, "Reconnect and backoff"):**
 *   - Floor: 500 ms (`RECONNECT_BACKOFF_MIN_MS`).
 *   - Cap: 5 s (`RECONNECT_BACKOFF_MAX_MS`).
 *   - Each wait is jittered by ±20 %, never above the cap.
 *   - At the cap the wait is spread downward only (80–100 % of cap), so a fleet waiting
 *     at the cap does not all land on exactly the maximum together.
 *   - A refused `Register` is retried at 80–100 % of the cap (`jitterMs(cap, cap, unit)`), as the
 *     reference libraries do; the reconnect loop uses it for the access-control refusals and
 *     stops on the catalogue ones (see `reconnect.ts`).
 *   - After a stream that reached the ack the next wait resets to the floor.
 *
 * The `unit` parameter is a uniform value in [0, 1); the caller supplies it so tests can fix it
 * and production code uses `Math.random()`.
 */

/** Reconnect backoff floor, in milliseconds (protocol.md, "Reconnect and backoff"). */
export const RECONNECT_BACKOFF_MIN_MS = 500;

/** Reconnect backoff cap, in milliseconds (protocol.md, "Reconnect and backoff"). */
export const RECONNECT_BACKOFF_MAX_MS = 5000;

/**
 * The wait after `prev`: twice `prev`, at least `minMs`, at most `maxMs`.
 *
 * Matches Kotlin `ReconnectBackoff.next` (`HubConnection.kt:143`), Go `backoff.Next`
 * (`internal/backoff/backoff.go:10-16`), Python `_backoff.next_wait` (`_backoff.py:9-11`), and
 * Rust `(backoff * 2).min(max)` (`hub/connection.rs:1316`).
 */
export function nextBackoff(prev: number, minMs: number, maxMs: number): number {
  return Math.max(Math.min(prev * 2, maxMs), minMs);
}

/**
 * Applies ±20 % jitter to `base`, never above `maxMs`.
 *
 * At the cap (`base >= maxMs`) the wait is jittered downward only, over [0.8, 1.0] × maxMs:
 * clamping a ±20 % wait at the cap would put about half of a reconnecting fleet on exactly the
 * maximum together.
 *
 * Matches Kotlin `ReconnectBackoff.jittered` (`HubConnection.kt:145-148`), Go `backoff.Jitter`
 * (`internal/backoff/backoff.go:22-27`), Rust `jittered` (`retry.rs:114-122`), and Python
 * `_backoff.jitter` (`_backoff.py:14-21`). `unit` is a uniform value in [0, 1); supply
 * `Math.random()` in production and a fixed value in tests.
 */
export function jitterMs(base: number, maxMs: number, unit: number): number {
  // A non-finite unit (a broken random seam) reads as 0 rather than poisoning the wait with NaN.
  const u = Number.isFinite(unit) ? Math.max(0, Math.min(1, unit)) : 0;
  if (base >= maxMs) {
    // At the cap: downward jitter only, [0.8, 1.0] × maxMs.
    return Math.min(maxMs * (0.8 + 0.2 * u), maxMs);
  }
  return Math.min(base * (0.8 + 0.4 * u), maxMs);
}

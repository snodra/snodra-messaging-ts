import assert from 'node:assert/strict';
import test from 'node:test';
import { RECONNECT_BACKOFF_MAX_MS, RECONNECT_BACKOFF_MIN_MS, jitterMs, nextBackoff } from '../dist/internal/backoff.js';

// The schedule every reference library follows (protocol.md, "Reconnect and backoff"):
// 500 ms doubling to 5 s, each wait jittered by ±20 %, and at the cap 80-100 % of it.

test('pins the reference reconnect schedule', () => {
  assert.equal(RECONNECT_BACKOFF_MIN_MS, 500);
  assert.equal(RECONNECT_BACKOFF_MAX_MS, 5000);
});

test('doubles from the floor and stops at the cap', () => {
  assert.equal(nextBackoff(500, 500, 5000), 1000);
  assert.equal(nextBackoff(1000, 500, 5000), 2000);
  assert.equal(nextBackoff(2000, 500, 5000), 4000);
  assert.equal(nextBackoff(4000, 500, 5000), 5000); // 8000 is clamped to the cap
  assert.equal(nextBackoff(5000, 500, 5000), 5000); // stays at the cap
});

test('spreads a wait below the cap by ±20 % and never above it', () => {
  // base x (0.8 + 0.4 x unit), clamped to the cap. The multiplication is floating point, so
  // compare with a tolerance below a microsecond.
  const close = (actual, expected) => assert.ok(Math.abs(actual - expected) < 1e-6, `${actual} != ${expected}`);
  close(jitterMs(1000, 5000, 0), 800);
  close(jitterMs(1000, 5000, 0.5), 1000);
  close(jitterMs(1000, 5000, 1), 1200);
  assert.ok(jitterMs(1000, 5000, 0.999_999) < 1200);
  // A base whose +20 % would pass the cap is clamped to the cap.
  close(jitterMs(4000, 5000, 1), 4800);
  close(jitterMs(4500, 5000, 1), 5000);
  assert.ok(jitterMs(1000, 5000, 0.999_999) <= 5000);
});

test('at the cap jitters downward only, over 80-100 % of it', () => {
  const close = (actual, expected) => assert.ok(Math.abs(actual - expected) < 1e-6, `${actual} != ${expected}`);
  close(jitterMs(5000, 5000, 0), 4000);
  close(jitterMs(5000, 5000, 0.5), 4500);
  close(jitterMs(5000, 5000, 1), 5000);
  assert.ok(jitterMs(5000, 5000, 0.999_999) <= 5000); // never above the cap
});

test('clamps a unit outside [0, 1) rather than producing an out-of-range wait', () => {
  assert.equal(jitterMs(1000, 5000, -3), jitterMs(1000, 5000, 0));
  assert.equal(jitterMs(1000, 5000, 4), jitterMs(1000, 5000, 1));
  assert.ok(jitterMs(1000, 5000, Number.NaN) === jitterMs(1000, 5000, 0)); // NaN clamps to 0
});

test('a refusal wait is 80-100 % of the cap', () => {
  // The references pass the cap as both the base and the maximum.
  assert.equal(jitterMs(RECONNECT_BACKOFF_MAX_MS, RECONNECT_BACKOFF_MAX_MS, 0), 4000);
  assert.equal(jitterMs(RECONNECT_BACKOFF_MAX_MS, RECONNECT_BACKOFF_MAX_MS, 0.5), 4500);
  assert.equal(jitterMs(RECONNECT_BACKOFF_MAX_MS, RECONNECT_BACKOFF_MAX_MS, 1), 5000);
});

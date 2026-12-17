import assert from 'node:assert/strict';
import test from 'node:test';
import { App, ConfigurationError, RetryPolicy } from '../dist/index.js';

/** A wait compared without binary floating-point noise (1.6 s × 1.2 is 1920.0000000000002). */
function close(actual, expected) {
  assert.ok(Math.abs(actual - expected) < 1e-6, `expected ${expected}, got ${actual}`);
}

test('an App refuses an impossible policy given in its settings', () => {
  assert.throws(
    () => new App({ serviceName: 'orders-service', retry: { maxAttempts: 0 } }),
    (error) => error instanceof ConfigurationError && error.message.includes('maxAttempts'),
  );
});

test('the defaults are the references: 3 attempts, 100 ms doubling to 2 s', () => {
  const policy = new RetryPolicy();
  assert.equal(policy.maxAttempts, 3);
  assert.equal(policy.initialBackoffMs, 100);
  assert.equal(policy.multiplier, 2);
  assert.equal(policy.maxBackoffMs, 2000);
});

test('every field may be given and is kept', () => {
  const policy = new RetryPolicy({ maxAttempts: 5, initialBackoffMs: 50, multiplier: 1.5, maxBackoffMs: 400 });
  assert.equal(policy.maxAttempts, 5);
  assert.equal(policy.initialBackoffMs, 50);
  assert.equal(policy.multiplier, 1.5);
  assert.equal(policy.maxBackoffMs, 400);
});

test('an impossible policy is refused, naming its field', () => {
  for (const [options, field] of [
    [{ maxAttempts: 0 }, 'maxAttempts'],
    [{ maxAttempts: 1.5 }, 'maxAttempts'],
    [{ maxAttempts: Number.NaN }, 'maxAttempts'],
    [{ initialBackoffMs: -1 }, 'initialBackoffMs'],
    [{ initialBackoffMs: Number.POSITIVE_INFINITY }, 'initialBackoffMs'],
    [{ maxBackoffMs: -1 }, 'maxBackoffMs'],
    [{ multiplier: 0.5 }, 'multiplier'],
    [{ multiplier: Number.NaN }, 'multiplier'],
    [{ multiplier: Number.POSITIVE_INFINITY }, 'multiplier'],
  ]) {
    assert.throws(
      () => new RetryPolicy(options),
      (error) => error instanceof ConfigurationError && error.message.includes(field),
      JSON.stringify(options),
    );
  }
  // One attempt is a valid policy: it is how a call switches a configured one off.
  assert.equal(new RetryPolicy({ maxAttempts: 1 }).maxAttempts, 1);
  // A backoff of 0 and a multiplier of 1 are valid.
  assert.equal(new RetryPolicy({ initialBackoffMs: 0, multiplier: 1 }).waitMs(2, 0.5), 0);
});

test('the backoff grows by the multiplier up to the cap', () => {
  const policy = new RetryPolicy();
  assert.deepEqual(
    [2, 3, 4, 5, 6, 7].map((attempt) => policy.backoffMs(attempt)),
    [100, 200, 400, 800, 1600, 2000],
  );
  // A multiplier of 1 keeps every wait at the initial backoff.
  assert.deepEqual(
    [2, 3, 4].map((attempt) => new RetryPolicy({ multiplier: 1 }).backoffMs(attempt)),
    [100, 100, 100],
  );
  // Attempt 1 is the first send: it has no wait before it.
  assert.throws(() => policy.backoffMs(1), RangeError);
});

test('a wait below the cap is jittered by 20 percent and never passes it', () => {
  const policy = new RetryPolicy();
  assert.equal(policy.waitMs(2, 0), 80);
  assert.equal(policy.waitMs(2, 0.5), 100);
  close(policy.waitMs(2, 1), 120);
  // The seam clamps a broken random value, and a non-finite one reads as 0.
  close(policy.waitMs(2, 2), 120);
  assert.equal(policy.waitMs(2, Number.NaN), 80);
  // Attempt 4's base is 400 ms: 1.2 × it is 480 ms, still below the 2 s cap.
  close(policy.waitMs(4, 1), 480);
});

test('at the cap a wait is spread downward only, over 80 to 100 percent', () => {
  const policy = new RetryPolicy();
  // Attempt 6's base is 1.6 s, below the cap: still ±20 % (1.28 to 1.92 s).
  close(policy.waitMs(6, 0), 1280);
  close(policy.waitMs(6, 1), 1920);
  // Attempt 7's base is the cap itself: 80, 90 and 100 % of it.
  assert.equal(policy.waitMs(7, 0), 1600);
  assert.equal(policy.waitMs(7, 0.5), 1800);
  assert.equal(policy.waitMs(7, 1), 2000);
  // A base that would pass the cap by 20 % is clamped to it.
  const near = new RetryPolicy({ initialBackoffMs: 900 });
  close(near.waitMs(2, 0), 720);
  close(near.waitMs(2, 1), 1080);
  close(near.waitMs(3, 1), 2000);
  // At the cap the whole spread stays within the cap.
  for (const unit of [0, 0.1, 0.25, 0.5, 0.75, 0.9, 1]) {
    const wait = policy.waitMs(9, unit);
    assert.ok(wait >= 1600 && wait <= 2000, `unit ${unit}: ${wait}`);
  }
});

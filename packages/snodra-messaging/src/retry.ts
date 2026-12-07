/**
 * The send retry policy and the failures it retries.
 *
 * See https://snodra.damoreira.com/docs/library-authors/protocol/ ("Never sent or outcome unknown").
 * A failed call is sent again, as a new request (a fresh id), only when the handler never ran:
 * never sent, `NO_HANDLER`, `RESOURCE_EXHAUSTED`. A query is also retried after an unknown
 * outcome: `TIMEOUT`, `HANDLER_DISCONNECTED`, and a stream broken after the request was written.
 * Every attempt shares the call's time budget and sends what is left of it as `Request.timeout_ms`.
 */

import {
  ConfigurationError,
  HandlerBusyError,
  HandlerDisconnectedError,
  MessageTimeoutError,
  NeverSentError,
  NoHandlerError,
  OutcomeUnknownError,
} from './errors.js';
import { type RegisterAck, RequestKind } from './hubpb/hub.js';
import { jitterMs } from './internal/backoff.js';

/** The smallest budget a retry leaves for its attempt, whatever the policy's first backoff. */
export const RETRY_MIN_REMAINING_MS = 250;

/** What a `RetryPolicy` accepts: every field left out takes the reference default. */
export interface RetryPolicyOptions {
  /** The attempts in all, the first one included (1: no retry). */
  readonly maxAttempts?: number;
  /** The wait before the second attempt, in milliseconds. */
  readonly initialBackoffMs?: number;
  /** How much each further wait grows (at least 1). */
  readonly multiplier?: number;
  /** The longest wait, in milliseconds. */
  readonly maxBackoffMs?: number;
}

/**
 * How a failed call is sent again, as the reference libraries' `RetryPolicy` (Go
 * `RetryNeverRan`, Python `RetryPolicy`, Rust `RetryPolicy::default()`): at most `maxAttempts`
 * attempts in all, the first wait `initialBackoffMs`, each next one `multiplier` times longer, at
 * most `maxBackoffMs`. Every wait is jittered by ±20 %, and at the cap downward only (80-100 % of
 * it), on the injected clock. Retries are opt-in: an app has no policy unless its settings name
 * one, and a call may take one (`SendOptions.retry`) or switch it off (`retry: false`).
 */
export class RetryPolicy {
  /** The attempts in all, the first one included (1: no retry). */
  readonly maxAttempts: number;
  /** The wait before the second attempt, in milliseconds. */
  readonly initialBackoffMs: number;
  /** How much each further wait grows (at least 1). */
  readonly multiplier: number;
  /** The longest wait, in milliseconds. */
  readonly maxBackoffMs: number;

  constructor(options: RetryPolicyOptions = {}) {
    const maxAttempts = options.maxAttempts ?? 3;
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
      throw new ConfigurationError(
        `RetryPolicy.maxAttempts must be an integer of at least 1, got ${String(options.maxAttempts)}`,
      );
    }
    const initialBackoffMs = backoffMs('initialBackoffMs', options.initialBackoffMs ?? 100);
    const maxBackoffMs = backoffMs('maxBackoffMs', options.maxBackoffMs ?? 2000);
    const multiplier = options.multiplier ?? 2;
    if (!Number.isFinite(multiplier) || multiplier < 1) {
      throw new ConfigurationError(
        `RetryPolicy.multiplier must be a finite number of at least 1, got ${String(options.multiplier)}`,
      );
    }
    this.maxAttempts = maxAttempts;
    this.initialBackoffMs = initialBackoffMs;
    this.multiplier = multiplier;
    this.maxBackoffMs = maxBackoffMs;
  }

  /**
   * The wait before attempt number `attempt` (2 for the first retry), without jitter:
   * `initialBackoffMs × multiplier^(attempt - 2)`, at most `maxBackoffMs`.
   */
  backoffMs(attempt: number): number {
    if (!Number.isInteger(attempt) || attempt < 2) {
      throw new RangeError(`attempt ${String(attempt)} has no wait before it: attempt 1 is the first`);
    }
    const base = this.initialBackoffMs * this.multiplier ** (attempt - 2);
    return Number.isFinite(base) ? Math.min(base, this.maxBackoffMs) : this.maxBackoffMs;
  }

  /**
   * The wait before attempt number `attempt`, jittered: `backoffMs(attempt)` ±20 %, and at the cap
   * 80-100 % of it. `unit` is a uniform value in [0, 1]; production passes `Math.random()`, a test
   * a fixed value.
   */
  waitMs(attempt: number, unit: number): number {
    return jitterMs(this.backoffMs(attempt), this.maxBackoffMs, unit);
  }
}

/**
 * The policy a call uses: `undefined` takes the app's (`fallback`), `false` switches it off for
 * this call, and an options object is validated into a policy.
 */
export function retryPolicyOf(
  value: RetryPolicy | RetryPolicyOptions | false | undefined,
  fallback: RetryPolicy | undefined,
): RetryPolicy | undefined {
  if (value === undefined) {
    return fallback;
  }
  if (value === false) {
    return undefined;
  }
  return value instanceof RetryPolicy ? value : new RetryPolicy(value);
}

/**
 * Whether a call of `kind` that failed with `error` may be sent again (with a fresh id): always
 * when the handler never ran, and for a query also when the outcome is unknown.
 */ export function retryable(kind: RequestKind, error: unknown): boolean {
  if (error instanceof NeverSentError) {
    return true;
  }
  if (error instanceof NoHandlerError || error instanceof HandlerBusyError) {
    return true;
  }
  if (
    error instanceof OutcomeUnknownError ||
    error instanceof MessageTimeoutError ||
    error instanceof HandlerDisconnectedError
  ) {
    return kind === RequestKind.QUERY;
  }
  return false;
}

/**
 * The time every attempt of a retried call shares: the caller's chosen timeout; else the hub's
 * per-type override for the type, else its default request timeout; else `fallback` (5 s).
 */
export function retryBudgetMs(ack: RegisterAck | undefined, type: string, chosen: number, fallback: number): number {
  if (chosen > 0) {
    return chosen;
  }
  if (ack !== undefined) {
    const override = ack.typeTimeoutsMs[type];
    if (override !== undefined && override > 0) {
      return override;
    }
    if (ack.defaultTimeoutMs > 0) {
      return ack.defaultTimeoutMs;
    }
  }
  return fallback;
}

function backoffMs(name: string, value: number): number {
  if (!Number.isFinite(value) || value < 0) {
    throw new ConfigurationError(
      `RetryPolicy.${name} must be a finite number of milliseconds, not negative, got ${String(value)}`,
    );
  }
  return value;
}

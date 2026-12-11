import { randomUUID } from 'node:crypto';
import type { HandlerContext } from '../context.js';
import { CancelledError, HandlerError } from '../errors.js';
import { IDEMPOTENCY_KEY_HEADER, type IdempotencyOptions, RetryableError, UnknownOutcomeError } from '../external.js';
import { decodeMessageValue, encodeMessageValue, type MessageDefinition } from '../message.js';
import type { ExternalCall, ExternalCallStore } from '../store.js';
import type { Telemetry } from '../telemetry.js';
import { untilAborted } from './abort.js';
import { type Clock, scheduleDelay, storedTimeAfter } from './clock.js';

const MAX_BEGIN_ROUNDS = 3;
const FOLLOW_UP_BOUND_MS = 5000;
const storeTimedOut = Symbol('external call store wait expired');
const encoder = new TextEncoder();
const decoder = new TextDecoder();

interface AdapterStore {
  readonly calls: () => ExternalCallStore;
  readonly clock: Clock;
  readonly leaseMs: number;
  readonly telemetry: Required<Pick<Telemetry, 'externalCall'>>;
}

/** Bookkeeping uses the external port's independent writes. The body keeps the caller's context. */
export function idempotent<Value>(
  { calls: getCalls, clock, leaseMs, telemetry }: AdapterStore,
  type: string,
  handler: (payload: Value, context: HandlerContext) => unknown,
  options: IdempotencyOptions<Value>,
  reply?: MessageDefinition,
): (payload: Value, context: HandlerContext) => Promise<Uint8Array> {
  const { key: deriveKey, externalIdempotent = false } = options;
  return async (payload, context) => {
    let key: string | undefined;
    try {
      key = deriveKey === undefined ? context.headers[IDEMPOTENCY_KEY_HEADER] : deriveKey(payload, context);
    } catch (cause) {
      throw new HandlerError(`idempotent handler ${type} could not derive its key: ${messageOf(cause)}`, { cause });
    }
    if (typeof key !== 'string' || key.trim() === '') {
      throw new HandlerError(`idempotent handler ${type} needs a non-blank idempotency key`);
    }
    const calls = getCalls();
    const label = `the call with key ${JSON.stringify(key)} (handler ${type})`;
    const retry = (message: string) => {
      telemetry.externalCall(type, 'retryable');
      return new RetryableError(new Error(`${label} ${message}`));
    };
    const unknown = (message: string) => {
      telemetry.externalCall(type, 'unknown');
      return new UnknownOutcomeError(new Error(`${label} ${message}`));
    };
    const signal = context.signal;
    let begun: Begin;
    try {
      begun = await boundedStore(
        clock,
        leaseMs,
        (check) => begin(calls, clock, leaseMs, key, externalIdempotent, check),
        signal,
      );
    } catch (error) {
      if (error === storeTimedOut) throw retry(`could not acquire its record within ${leaseMs} ms`);
      throw error;
    }
    signal.throwIfAborted();
    if (begun.kind === 'retryable') throw retry(begun.message);
    if (begun.kind === 'unknown') throw unknown('has an unknown outcome: the external system may have acted');
    if (begun.kind === 'failed') {
      telemetry.externalCall(type, 'failed');
      throw new HandlerError(storedMessage(begun.record));
    }
    if (begun.kind === 'replay') {
      const bytes = encoder.encode(begun.reply ?? '{}');
      if (reply !== undefined) decodeMessageValue(reply, bytes);
      telemetry.externalCall(type, 'replayed');
      return bytes;
    }

    const owner = begun.owner;
    let result: unknown;
    try {
      result = await handler(payload, context);
    } catch (error) {
      // Cancellation of a body cannot tell us whether the partner acted. A marker from the
      // handler, or another failure unrelated to cancellation, can still be settled.
      if (error instanceof RetryableError) {
        await bestEffort(clock, leaseMs, label, 'reset', () => calls.reset(key, owner));
        telemetry.externalCall(type, 'retryable');
      } else if (error instanceof UnknownOutcomeError) {
        await bestEffort(clock, leaseMs, label, 'mark unknown', () => calls.markUnknown(key, owner, clock.now()));
        telemetry.externalCall(type, 'unknown');
      } else if (!cancelledBody(signal, error)) {
        const failure = JSON.stringify({ code: 'HANDLER_ERROR', message: messageOf(error) });
        await bestEffort(clock, leaseMs, label, 'record failure', () => calls.fail(key, owner, failure, clock.now()));
        telemetry.externalCall(type, 'failed');
      }
      throw error;
    }

    // Record a finished body even if the caller cancelled after the partner acted. A port call
    // already issued can still complete after we time out; the store's owner check is the fence.
    let bytes: Uint8Array;
    let recorded: boolean;
    try {
      bytes = reply === undefined ? encoder.encode('{}') : encodeMessageValue(reply, result);
      recorded = await boundedStore(clock, leaseMs, () =>
        calls.succeed(key, owner, decoder.decode(bytes), clock.now()),
      );
    } catch (error) {
      warn(`${label} ran but its success could not be recorded: ${messageOf(error)}`);
      if (externalIdempotent)
        throw retry('ran but its success could not be recorded; the partner de-duplicates repeats');
      await bestEffort(clock, FOLLOW_UP_BOUND_MS, label, 'mark unknown', () =>
        calls.markUnknown(key, owner, clock.now()),
      );
      throw unknown('ran but its outcome could not be recorded');
    }
    if (!recorded) {
      warn(`${label} ran but no longer owns its record`);
      if (externalIdempotent) throw retry('no longer owns its record; the partner de-duplicates repeats');
      throw unknown('ran but no longer owns its record');
    }
    telemetry.externalCall(type, 'succeeded');
    return bytes;
  };
}

type Begin =
  | { kind: 'run'; owner: string }
  | { kind: 'replay'; reply: string | undefined }
  | { kind: 'failed'; record: ExternalCall }
  | { kind: 'unknown' }
  | { kind: 'retryable'; message: string };

async function begin(
  calls: ExternalCallStore,
  clock: Clock,
  leaseMs: number,
  key: string,
  externalIdempotent: boolean,
  check: () => void,
): Promise<Begin> {
  for (let round = 0; round < MAX_BEGIN_ROUNDS; round += 1) {
    check();
    const owner = randomUUID();
    const now = clock.now();
    if (
      await calls.insert({
        key,
        status: 'IN_PROGRESS',
        owner,
        attempts: 1,
        updatedAtMs: now,
        leaseUntilMs: storedTimeAfter(now, leaseMs),
        reply: undefined,
        error: undefined,
      })
    )
      return { kind: 'run', owner };
    check();
    const existing = await calls.find(key);
    check();
    if (existing === undefined) continue; // It was reset or deleted since the insert.
    switch (existing.status) {
      case 'SUCCEEDED':
        return { kind: 'replay', reply: existing.reply };
      case 'FAILED':
        return { kind: 'failed', record: existing };
      case 'UNKNOWN':
        return { kind: 'unknown' };
      case 'IN_PROGRESS': {
        const readAt = clock.now();
        if (existing.leaseUntilMs !== undefined && existing.leaseUntilMs > readAt) {
          return { kind: 'retryable', message: 'is already in progress' };
        }
        if (externalIdempotent) {
          const taken = await calls.takeOver(existing, owner, storedTimeAfter(readAt, leaseMs), readAt);
          if (taken !== undefined) return { kind: 'run', owner };
        } else if (await calls.expire(existing, readAt)) {
          return { kind: 'unknown' };
        }
      }
    }
  }
  return { kind: 'retryable', message: 'kept changing during acquisition' };
}

/** Bounds our wait, not the port operation. Check again before issuing any subsequent write. */
async function boundedStore<Result>(
  clock: Clock,
  ms: number,
  run: (check: () => void) => Promise<Result>,
  caller?: AbortSignal,
): Promise<Result> {
  const started = clock.now();
  const timeout = new AbortController();
  const signal = caller === undefined ? timeout.signal : AbortSignal.any([caller, timeout.signal]);
  const check = () => {
    signal.throwIfAborted();
    if (clock.now() - started >= ms) throw storeTimedOut;
  };
  const clear = scheduleDelay(clock, ms, () => timeout.abort(storeTimedOut));
  try {
    const result = await untilAborted(signal, () => {
      check();
      return run(check);
    });
    check();
    return result;
  } finally {
    clear();
  }
}

async function bestEffort(clock: Clock, ms: number, label: string, action: string, write: () => Promise<boolean>) {
  try {
    if (!(await boundedStore(clock, ms, write))) warn(`could not ${action}: ${label} no longer owns its record`);
  } catch (error) {
    warn(`could not ${action} for ${label}: ${messageOf(error)}`);
  }
}

function cancelledBody(signal: AbortSignal, error: unknown): boolean {
  return (
    signal.aborted &&
    (error === signal.reason ||
      error instanceof CancelledError ||
      (error instanceof Error && error.name === 'AbortError'))
  );
}

function storedMessage(record: ExternalCall): string {
  if (record.error !== undefined) {
    try {
      const message: unknown = JSON.parse(record.error)?.message;
      if (typeof message === 'string') return message;
    } catch {
      // A failure record can predate this adapter or be malformed.
    }
  }
  return `the call with key ${JSON.stringify(record.key)} failed earlier`;
}

function messageOf(error: unknown): string {
  if (error === storeTimedOut) return 'the store wait expired';
  if (error instanceof Error) return error.message || error.name;
  return String(error);
}

function warn(message: string): void {
  process.emitWarning(message, { code: 'SNODRA_EXTERNAL_CALLS' });
}

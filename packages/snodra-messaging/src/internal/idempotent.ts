import { randomUUID } from 'node:crypto';
import type { HandlerContext } from '../context.js';
import { CancelledError, HandlerError } from '../errors.js';
import { IDEMPOTENCY_KEY_HEADER, type IdempotencyOptions, RetryableError, UnknownOutcomeError } from '../external.js';
import { decodeMessageValue, encodeMessageValue, type MessageDefinition } from '../message.js';
import { type ExternalCall, type ExternalCallStore, NO_TRANSACTION, runInTransaction } from '../store.js';
import type { Telemetry } from '../telemetry.js';
import { untilAborted } from './abort.js';
import { type Clock, scheduleDelay, storedTimeAfter } from './clock.js';
import { durationText } from './duration.js';
import { runIndependentDelivery, runIndependentStoreWork } from './transaction.js';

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
  readonly work: IdempotentWork;
}

/** Tracks bounded bookkeeping, never the handler body or an uncancellable port promise. */
export class IdempotentWork {
  private readonly closing = new AbortController();
  private readonly pending = new Set<Promise<unknown>>();
  readonly signal: AbortSignal = this.closing.signal;

  async track<Result>(run: () => Promise<Result>): Promise<Result> {
    this.signal.throwIfAborted();
    // Publish admission before calling out to a store or a reply codec that can reenter stop().
    const task = Promise.resolve().then(run);
    this.pending.add(task);
    try {
      return await task;
    } finally {
      this.pending.delete(task);
    }
  }

  async stop(): Promise<void> {
    this.closing.abort(new CancelledError('the app stopped waiting for the idempotent handler'));
    await Promise.allSettled(this.pending);
  }

  /** Once admitted, owner-checked settlement outlives the caller's handler scope. */
  settle<Result>(run: () => Promise<Result>): Promise<Result> {
    return this.track(() => runIndependentDelivery(() => runInTransaction(NO_TRANSACTION, run)));
  }
}

/** Bookkeeping uses the external port's independent writes. The body keeps the caller's context. */
export function idempotent<Value>(
  { calls: getCalls, clock, leaseMs, telemetry, work }: AdapterStore,
  type: string,
  handler: (payload: Value, context: HandlerContext) => unknown,
  options: IdempotencyOptions<Value>,
  reply?: MessageDefinition,
): (payload: Value, context: HandlerContext) => Promise<Uint8Array> {
  const { key: deriveKey, externalIdempotent = false } = options;
  const handlerName = handler.name.trim() || '<anonymous>';
  return async (payload, context) => {
    work.signal.throwIfAborted();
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
      telemetry.externalCall(handlerName, 'retryable');
      return new RetryableError(new Error(`${label} ${message}`));
    };
    const unknown = (message: string) => {
      telemetry.externalCall(handlerName, 'unknown');
      return new UnknownOutcomeError(new Error(`${label} ${message}`));
    };
    const signal = AbortSignal.any([context.signal, work.signal]);
    let begun: Begin;
    try {
      // Acquisition is independent of the caller's transaction. Its nested store waits (a bundled
      // store's pool checkout inside a custom port) follow the caller's cancellation and the lease
      // bound, and its issued operations never hold the caller's transaction cleanup open.
      begun = await work.track(() =>
        boundedStore(
          clock,
          leaseMs,
          (check, bound) =>
            runIndependentStoreWork(bound, () =>
              runInTransaction(NO_TRANSACTION, () => begin(calls, clock, leaseMs, key, externalIdempotent, check)),
            ),
          signal,
        ),
      );
    } catch (error) {
      if (error === storeTimedOut) throw retry(`could not acquire its record within ${durationText(leaseMs)}`);
      throw error;
    }
    signal.throwIfAborted();
    if (begun.kind === 'retryable') throw retry(begun.message);
    if (begun.kind === 'unknown') throw unknown('has an unknown outcome: the external system may have acted');
    if (begun.kind === 'failed') {
      telemetry.externalCall(handlerName, 'failed');
      throw new HandlerError(storedMessage(begun.record));
    }
    if (begun.kind === 'replay') {
      const bytes = encoder.encode(begun.reply ?? '{}');
      if (reply !== undefined) decodeMessageValue(reply, bytes);
      telemetry.externalCall(handlerName, 'replayed');
      return bytes;
    }

    const owner = begun.owner;
    let result: unknown;
    try {
      result = await handler(payload, context);
    } catch (error) {
      // Cancellation of a body cannot tell us whether the partner acted. A marker from the
      // handler, or another failure unrelated to cancellation, can still be settled.
      if (!work.signal.aborted && !cancelledBody(context.signal, error)) {
        await work.settle(async () => {
          if (error instanceof RetryableError) {
            await bestEffort(clock, leaseMs, label, 'reset', () => calls.reset(key, owner));
            telemetry.externalCall(handlerName, 'retryable');
          } else if (error instanceof UnknownOutcomeError) {
            await bestEffort(clock, leaseMs, label, 'mark unknown', () => calls.markUnknown(key, owner, clock.now()));
            telemetry.externalCall(handlerName, 'unknown');
          } else {
            const failure = JSON.stringify({ code: 'HANDLER_ERROR', message: messageOf(error) });
            await bestEffort(clock, leaseMs, label, 'record failure', () =>
              calls.fail(key, owner, failure, clock.now()),
            );
            telemetry.externalCall(handlerName, 'failed');
          }
        });
      }
      throw error;
    }

    // Record a finished body even if the caller cancelled after the partner acted. A port call
    // already issued can still complete after we time out; the store's owner check is the fence.
    return work.settle(async () => {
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
      telemetry.externalCall(handlerName, 'succeeded');
      return bytes;
    });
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
  run: (check: () => void, signal: AbortSignal) => Promise<Result>,
  caller?: AbortSignal,
): Promise<Result> {
  const started = clock.now();
  const timeout = new AbortController();
  const signal = caller === undefined ? timeout.signal : AbortSignal.any([caller, timeout.signal]);
  const check = () => {
    caller?.throwIfAborted();
    signal.throwIfAborted();
    if (clock.now() - started >= ms) throw storeTimedOut;
  };
  check();
  const clear = scheduleDelay(clock, ms, () => timeout.abort(storeTimedOut));
  try {
    return await untilAborted(signal, () => {
      check();
      return run(check, signal);
    });
  } finally {
    clear();
    // Both fulfilled and rejected acknowledgements can beat a delayed timer callback.
    check();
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
    !(error instanceof RetryableError || error instanceof UnknownOutcomeError) &&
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

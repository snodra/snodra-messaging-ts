/**
 * The transaction seam: the one `AsyncLocalStorage` that holds the transaction bound to the
 * current context, so a store operation called without a `tx` joins the transaction a handler or a
 * store's own `transaction()` bound, across an await and without a parameter.
 *
 * `store.ts` re-exports `currentTransaction` and `runInTransaction`; the storage itself stays here
 * so nothing else can bind a transaction by accident.
 */

import { AsyncLocalStorage } from 'node:async_hooks';
import type { Tx } from '../store.js';
import { untilAborted } from './abort.js';

const storage = new AsyncLocalStorage<Tx>();

/**
 * What a tracked store operation works on: the transaction whose session it uses, or
 * `'independent'` for work on a connection or transaction of its own. An operation that names
 * neither is treated as work on the handler's transaction.
 */
export type StoreWorkOwner = Tx | 'independent';

interface HandlerWork {
  readonly signal: AbortSignal;
  readonly checkCancellation: () => void;
  readonly check: () => void;
  track(settled: Promise<void>, owner: StoreWorkOwner | undefined): void;
  own(close: () => Promise<void>): () => void;
}
const handlerWork = new AsyncLocalStorage<HandlerWork>();

/**
 * @internal Joins store work a local delivery handed off: operations on independent sessions and
 * the cleanup of handles an abandoned handler left open. The app drains it before the store closes.
 */
export class StoreWorkDrain {
  private readonly pending = new Set<Promise<unknown>>();

  add(work: Promise<unknown>): void {
    const settled = work.then(
      () => {},
      () => {},
    );
    this.pending.add(settled);
    void settled.then(() => this.pending.delete(settled));
  }

  async drain(): Promise<void> {
    while (this.pending.size !== 0) await Promise.allSettled([...this.pending]);
  }
}
const drains = new AsyncLocalStorage<StoreWorkDrain>();

/** @internal Local deliveries hand their independent store work to `drain` instead of joining it before rollback. */
export function runWithStoreWorkDrain<Result>(drain: StoreWorkDrain, run: () => Result): Result {
  return drains.run(drain, run);
}

/**
 * An abandoned handler must not fall through from its rolled-back ambient transaction to plain writes.
 *
 * On exit only the operations on the transaction bound at entry (or of unknown owner) are awaited
 * before its owner commits or rolls back. Handles the handler left open start rolling back at once,
 * so the transaction never waits for a lock they hold; that cleanup and the operations on
 * independent sessions, which may wait for this transaction's locks, go to the delivery's drain.
 */
export async function runRevocableHandler<Result>(signal: AbortSignal, check: () => void, run: () => Result) {
  const outer = handlerWork.getStore();
  const bound = storage.getStore();
  const drain = drains.getStore();
  const pending = new Map<Promise<void>, StoreWorkOwner | undefined>();
  const cleanup = new Set<() => Promise<void>>();
  let finished = false;
  const closed = new AbortController();
  const admissionSignal = AbortSignal.any([signal, closed.signal]);
  const checkCancellation = () => {
    outer?.checkCancellation();
    check();
  };
  const work: HandlerWork = {
    signal: admissionSignal,
    checkCancellation,
    check: () => {
      checkCancellation();
      closed.signal.throwIfAborted();
    },
    track(settled, owner) {
      if (finished) {
        drain?.add(settled);
        return;
      }
      pending.set(settled, owner);
      void settled.then(() => pending.delete(settled));
    },
    own(close) {
      if (finished) {
        const closing = close();
        if (drain === undefined) void closing.catch(() => {});
        else drain.add(closing);
        return () => {};
      }
      cleanup.add(close);
      return () => {
        cleanup.delete(close);
      };
    },
  };
  try {
    return await untilAborted(signal, () =>
      handlerWork.run(work, () => {
        work.check();
        return run();
      }),
    );
  } finally {
    closed.abort(new Error('the local event handler has finished'));
    finished = true;
    const closing = [...cleanup].map((close) => close());
    cleanup.clear();
    const before: Promise<void>[] = [];
    const after: Promise<unknown>[] = [...closing];
    for (const [settled, owner] of pending) {
      if (owner === undefined || owner === bound || drain === undefined) before.push(settled);
      else after.push(settled);
    }
    pending.clear();
    if (drain === undefined) {
      await Promise.allSettled([...before, ...after]);
    } else {
      for (const work of after) drain.add(work);
      // Keep the transaction open through acknowledgements, then let its owner commit or roll back.
      if (before.length !== 0) await Promise.all(before);
    }
  }
}

/**
 * @internal Runs independent store work (idempotency acquisition) whose nested store waits, such
 * as a pool checkout, follow `signal` as well as the caller's cancellation. Its tracked operations
 * never delay the caller's transaction cleanup; inside a local delivery they are joined by the
 * delivery's drain.
 */
export function runIndependentStoreWork<Result>(signal: AbortSignal, run: () => Result): Result {
  const parent = handlerWork.getStore();
  const checkCancellation = () => {
    parent?.checkCancellation();
    signal.throwIfAborted();
  };
  const check = () => {
    parent?.check();
    signal.throwIfAborted();
  };
  const work: HandlerWork = {
    signal: parent === undefined ? signal : AbortSignal.any([parent.signal, signal]),
    checkCancellation,
    check,
    track: (settled, owner) => parent?.track(settled, owner ?? 'independent'),
    own: (close) => parent?.own(close) ?? (() => {}),
  };
  check();
  // Only the tracked operations inside are joined: an opaque custom promise around them stays
  // under the caller's bounded wait, never under the drain.
  return handlerWork.run(work, run);
}

/** Starts tracking only once a queued resource has arrived. A revoked checkout must be released. */
export function storeAdmission() {
  const work = handlerWork.getStore();
  work?.check();
  return {
    check: () => work?.check(),
    signal: work?.signal,
    own(close: () => Promise<void>): () => void {
      return work?.own(close) ?? (() => {});
    },
  };
}

const selfTrackingPorts = new WeakSet<object>();

/** SQL ports track issued work themselves, below pool checkout. */
export function selfTrackingStorePort<Port extends object>(port: Port): Port {
  selfTrackingPorts.add(port);
  return port;
}

export function trackStorePortCall<Port extends object, Result>(port: Port, call: (port: Port) => Result): Result {
  return selfTrackingPorts.has(port) ? call(port) : trackStoreOperation(() => call(port));
}

/**
 * Registers an adapter operation before starting it. The adapter may finish using its transaction after revocation.
 * `owner` names the transaction whose session the operation uses, or `'independent'`; when it is
 * omitted the operation is treated as work on the handler's own transaction.
 */
export function trackStoreOperation<Result>(run: () => Result, owner?: StoreWorkOwner): Result {
  const work = handlerWork.getStore();
  if (work === undefined) return run();
  work.check();
  const settled = Promise.withResolvers<void>();
  work.track(settled.promise, owner);
  const finish = () => settled.resolve();
  try {
    const result = handlerWork.exit(run);
    void Promise.resolve(result).then(finish, finish);
    return result;
  } catch (error) {
    finish();
    throw error;
  }
}

/** A new delivery owns its store work; it does not join the parent handler's transaction or operation drain. */
export function runIndependentDelivery<Result>(run: () => Result): Result {
  return handlerWork.exit(run);
}

export function checkHandlerCancellation(): void {
  handlerWork.getStore()?.checkCancellation();
}

/** Instruments a store port's methods, preserving their receiver and return values. */
export function trackStorePort<Port extends object>(port: Port): Port {
  const methods = new WeakMap<object, object>();
  return new Proxy(port, {
    get(target, key) {
      const method = Reflect.get(target, key, target);
      if (typeof method !== 'function') return method;
      let tracked = methods.get(method);
      if (tracked === undefined) {
        tracked = new Proxy(method, {
          apply(fn, _receiver, args) {
            try {
              return trackStoreOperation(() => Reflect.apply(fn, target, args));
            } catch (error) {
              // All message-store port methods but onAppend are asynchronous.
              if (key === 'onAppend') throw error;
              return Promise.reject(error);
            }
          },
        });
        methods.set(method, tracked);
      }
      return tracked;
    },
  });
}

/**
 * The transaction bound to the current context, or `undefined` when there is none. An operation
 * that takes an optional `tx` uses the one it was given, else this one.
 */
export function currentTransaction<Inner = unknown>(): Tx<Inner> | undefined {
  handlerWork.getStore()?.check();
  return storage.getStore() as Tx<Inner> | undefined;
}

/**
 * Runs `run` with `tx` bound to the current context and returns its result: the synchronous
 * scope an add-on's own transaction context uses. The binding reaches every await inside `run`,
 * and it is gone again once `run` returns or throws.
 */
export function runInTransaction<Inner, Result>(tx: Tx<Inner>, run: () => Result): Result {
  return storage.run(tx as Tx, run);
}

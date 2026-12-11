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
interface HandlerWork {
  readonly signal: AbortSignal;
  readonly checkCancellation: () => void;
  readonly check: () => void;
  readonly pending: Set<Promise<void>>;
  readonly cleanup: Set<() => Promise<void>>;
}
const handlerWork = new AsyncLocalStorage<HandlerWork>();

/** An abandoned handler must not fall through from its rolled-back ambient transaction to plain writes. */
export async function runRevocableHandler<Result>(signal: AbortSignal, check: () => void, run: () => Result) {
  const outer = handlerWork.getStore();
  const pending = new Set<Promise<void>>();
  const cleanup = new Set<() => Promise<void>>();
  const closed = new AbortController();
  const admissionSignal = AbortSignal.any([signal, closed.signal]);
  const checkCancellation = () => {
    outer?.checkCancellation();
    check();
  };
  const work = {
    signal: admissionSignal,
    pending,
    cleanup,
    checkCancellation,
    check: () => {
      checkCancellation();
      closed.signal.throwIfAborted();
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
    // Keep the transaction open through acknowledgements, then let its owner commit or roll back.
    if (pending.size !== 0) await Promise.all(pending);
    if (cleanup.size !== 0) await Promise.allSettled([...cleanup].map((close) => close()));
  }
}

/** Starts tracking only once a queued resource has arrived. A revoked checkout must be released. */
export function storeAdmission() {
  const work = handlerWork.getStore();
  work?.check();
  return {
    check: () => work?.check(),
    signal: work?.signal,
    own(close: () => Promise<void>): () => void {
      work?.cleanup.add(close);
      return () => {
        work?.cleanup.delete(close);
      };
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

/** Registers an adapter operation before starting it. The adapter may finish using its transaction after revocation. */
export function trackStoreOperation<Result>(run: () => Result): Result {
  const work = handlerWork.getStore();
  if (work === undefined) return run();
  work.check();
  const settled = Promise.withResolvers<void>();
  work.pending.add(settled.promise);
  const finish = () => {
    work.pending.delete(settled.promise);
    settled.resolve();
  };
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

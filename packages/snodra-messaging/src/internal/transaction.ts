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

const storage = new AsyncLocalStorage<Tx>();
const revocation = new AsyncLocalStorage<AbortSignal>();

/** An abandoned handler must not fall through from its rolled-back ambient transaction to plain writes. */
export function withRevocableTransaction<Result>(signal: AbortSignal, run: () => Result): Result {
  const outer = revocation.getStore();
  return revocation.run(outer === undefined ? signal : AbortSignal.any([outer, signal]), run);
}

/**
 * The transaction bound to the current context, or `undefined` when there is none. An operation
 * that takes an optional `tx` uses the one it was given, else this one.
 */
export function currentTransaction<Inner = unknown>(): Tx<Inner> | undefined {
  revocation.getStore()?.throwIfAborted();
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

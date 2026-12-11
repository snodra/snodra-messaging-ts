import { SagaError } from '../saga.js';
import { type FailureStore, NO_TRANSACTION, type SagaFailureDocument } from '../store.js';
import { inSagaRetryHandler } from './saga-scope.js';
import { trackStoreOperation } from './transaction.js';

/** Administration of parked saga events, available while the app is started. */
export interface SagaFailures {
  /** Lists parked events of one type (every type when absent), oldest last failure first. */
  list(sagaType?: string): Promise<readonly SagaFailureDocument[]>;
  /** Re-delivers the parked event `<sagaType>:<eventId>`; false when unknown, incompatible, or failed again. */
  retry(id: string): Promise<boolean>;
  /** Retries the parked events of this type and returns how many were applied. */
  retryAll(sagaType: string): Promise<number>;
  /** Drops the parked event; false when unknown. Its marker stays. */
  discard(id: string): Promise<boolean>;
}

export function sagaFailureAdministration(
  failures: () => FailureStore,
  reapply: (failure: SagaFailureDocument, signal: AbortSignal) => Promise<boolean>,
  requireStarted: () => void,
) {
  const shutdown = new AbortController();
  const inflight = new Set<Promise<unknown>>();
  const run = async <Result>(body: () => Promise<Result>): Promise<Result> => {
    requireStarted();
    const work = Promise.resolve().then(() => {
      requireStarted();
      return body();
    });
    inflight.add(work);
    try {
      return await work;
    } finally {
      inflight.delete(work);
    }
  };
  const retry = (failure: SagaFailureDocument) => {
    requireStarted();
    return reapply(failure, shutdown.signal);
  };
  const list = (sagaType?: string) => trackStoreOperation(() => failures().list(sagaType, NO_TRANSACTION));
  const runRetry = async <Result>(body: () => Promise<Result>): Promise<Result> => {
    if (inSagaRetryHandler()) throw new SagaError('retry parked events outside the active saga failure retry handler');
    return run(body);
  };
  const api: SagaFailures = {
    list: (sagaType) => run(() => list(sagaType)),
    retry: (id) =>
      runRetry(async () => {
        const failure = await trackStoreOperation(() => failures().find(id, NO_TRANSACTION));
        return failure === undefined ? false : retry(failure);
      }),
    retryAll: (sagaType) =>
      runRetry(async () => {
        const parked = await list(sagaType);
        let applied = 0;
        for (const failure of parked) {
          if (await retry(failure)) applied += 1;
        }
        return applied;
      }),
    discard: (id) => run(() => trackStoreOperation(() => failures().delete(id, NO_TRANSACTION))),
  };
  return {
    api,
    inRetryHandler: () => inSagaRetryHandler(shutdown.signal),
    async stop() {
      shutdown.abort();
      await Promise.allSettled(inflight);
    },
  };
}

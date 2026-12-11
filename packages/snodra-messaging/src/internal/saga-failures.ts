import { type FailureStore, NO_TRANSACTION, type SagaFailureDocument } from '../store.js';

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
  reapply: (failure: SagaFailureDocument) => Promise<boolean>,
): SagaFailures {
  return {
    async list(sagaType) {
      return failures().list(sagaType, NO_TRANSACTION);
    },
    async retry(id) {
      const failure = await failures().find(id, NO_TRANSACTION);
      return failure === undefined ? false : reapply(failure);
    },
    async retryAll(sagaType) {
      const parked = await failures().list(sagaType, NO_TRANSACTION);
      let applied = 0;
      for (const failure of parked) {
        if (await reapply(failure)) applied += 1;
      }
      return applied;
    },
    async discard(id) {
      return failures().delete(id, NO_TRANSACTION);
    },
  };
}

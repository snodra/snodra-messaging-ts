import { AsyncLocalStorage } from 'node:async_hooks';
import { types } from 'node:util';

const storage = new AsyncLocalStorage<{ retry?: AbortSignal; active: boolean }>();

export async function runInSagaHandler<Result>(run: () => Result, retry?: AbortSignal): Promise<Awaited<Result>> {
  const scope = retry === undefined ? { active: true } : { retry, active: true };
  try {
    const result = storage.run(scope, run);
    if (types.isPromise(result)) return await result;
    if ((typeof result === 'object' && result !== null) || typeof result === 'function') {
      const { then } = result as { then?: unknown };
      if (typeof then === 'function') {
        return await Promise.resolve<Awaited<Result>>({
          // biome-ignore lint/suspicious/noThenProperty: Assimilate the thenable without rereading its getter.
          then: (resolve, reject) => Reflect.apply(then, result, [resolve, reject]),
        });
      }
    }
    // Let finally expire the retry guard before any microtask queued by a synchronous handler.
    return result as Awaited<Result>;
  } finally {
    scope.active = false;
  }
}

export function inSagaHandler(): boolean {
  return storage.getStore() !== undefined;
}

export function inSagaRetryHandler(signal?: AbortSignal): boolean {
  const scope = storage.getStore();
  return scope?.retry !== undefined && scope.active && (signal === undefined || scope.retry === signal);
}

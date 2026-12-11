import { AsyncLocalStorage } from 'node:async_hooks';

const storage = new AsyncLocalStorage<{ retry?: AbortSignal; active: boolean }>();

export async function runInSagaHandler<Result>(run: () => Result, retry?: AbortSignal): Promise<Awaited<Result>> {
  const scope = retry === undefined ? { active: true } : { retry, active: true };
  try {
    return await storage.run(scope, run);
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

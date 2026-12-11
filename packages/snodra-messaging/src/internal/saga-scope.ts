import { AsyncLocalStorage } from 'node:async_hooks';

const storage = new AsyncLocalStorage<boolean>();

export function runInSagaHandler<Result>(run: () => Result): Result {
  return storage.run(true, run);
}

export function inSagaHandler(): boolean {
  return storage.getStore() === true;
}

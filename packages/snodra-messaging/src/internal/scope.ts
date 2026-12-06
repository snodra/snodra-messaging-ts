import { AsyncLocalStorage } from 'node:async_hooks';
import type { HandlerContext } from '../context.js';

// The request being handled travels with the handler's async continuations, so `app.send` and
// `app.query` called inside a handler carry the correlation id without a parameter.
const storage = new AsyncLocalStorage<HandlerContext>();

export function runInHandlerContext<Result>(context: HandlerContext, run: () => Result): Result {
  return storage.run(context, run);
}

export function currentHandlerContext(): HandlerContext | undefined {
  return storage.getStore();
}

import { AsyncLocalStorage } from 'node:async_hooks';
import type { HandlerContext } from '../context.js';

// The request being handled travels with the handler's async continuations, so `app.send` and
// `app.query` called inside a handler carry the correlation id and the caller's token without a
// parameter.
interface HandlerScope {
  readonly context: HandlerContext;
  /** The request's raw `authorization` header, forwarded on the requests the handler sends. */
  readonly authorization: string | undefined;
}

const storage = new AsyncLocalStorage<HandlerScope>();

export function runInHandlerContext<Result>(
  context: HandlerContext,
  authorization: string | undefined,
  run: () => Result,
): Result {
  return storage.run({ context, authorization }, run);
}

export function currentHandlerContext(): HandlerContext | undefined {
  return storage.getStore()?.context;
}

export function currentAuthorization(): string | undefined {
  return storage.getStore()?.authorization;
}

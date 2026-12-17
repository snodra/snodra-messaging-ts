import { AsyncLocalStorage } from 'node:async_hooks';
import type { HandlerContext } from '../context.js';

// The request being handled travels with the handler's async continuations, so `app.commands.send` and
// `app.queries.send` called inside a handler carry the correlation id and the caller's token without a
// parameter. An event handler binds the delivered event's context the same way, and its `userId`
// beside it: an event carries a `userId` header, never a token, so `caller` stays undefined.
interface HandlerScope {
  readonly context: HandlerContext;
  /** The request's raw `authorization` header, forwarded on the requests the handler sends. */
  readonly authorization: string | undefined;
  /** The `userId` of the event being handled; undefined in a request handler. */
  readonly eventUser?: string;
}

const storage = new AsyncLocalStorage<HandlerScope>();

export function runInHandlerContext<Result>(
  context: HandlerContext,
  authorization: string | undefined,
  run: () => Result,
): Result {
  return storage.run({ context, authorization }, run);
}

/**
 * Binds a delivered event's context: its headers and correlation id, no caller and no token, and
 * the event's `userId` for the events its handler publishes. The consumer runs one delivery's
 * handlers inside it.
 */
export function runInEventHandler<Result>(context: HandlerContext, userId: string, run: () => Result): Result {
  return storage.run({ context, authorization: undefined, eventUser: userId }, run);
}

export function currentHandlerContext(): HandlerContext | undefined {
  return storage.getStore()?.context;
}

export function currentAuthorization(): string | undefined {
  return storage.getStore()?.authorization;
}

/** The `userId` of the event being handled; undefined outside an event handler. */
export function currentEventUser(): string | undefined {
  return storage.getStore()?.eventUser;
}

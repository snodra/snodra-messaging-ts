/**
 * The service's handlers, written with the library's public API as an application writes them.
 */

import { type App, callerMatches, HandlerError, type t } from 'snodra-messaging';
import type { Env } from './env.js';
import {
  Done,
  Echo,
  EchoAnswer,
  EchoQuery,
  Emit,
  Fail,
  Guarded,
  GuardedAnswer,
  JsonReply,
  Missing,
  Outcome,
  Probe,
  Relay,
  RelayAnswer,
  Send,
  SharedQuery,
  SharedQueryAnswer,
  Sleep,
  SleepAnswer,
  SleepQuery,
  Stream,
  StreamItem,
  Strict,
  StrictAnswer,
  Versioned,
  VersionedAnswer,
  View,
  ViewAnswer,
  Watch,
  WatchInitial,
  WatchUpdate,
} from './messages.js';
import { Notices } from './notices.js';
import { Sends } from './send.js';

/** Waits `ms`, or until the handler is cancelled; the result of a cancelled handler is discarded. */
function delay(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const timer = setTimeout(finish, ms);
    function finish(): void {
      clearTimeout(timer);
      signal.removeEventListener('abort', finish);
      resolve();
    }
    signal.addEventListener('abort', finish, { once: true });
  });
}

/**
 * Registers every type of the contract the service handles; the asynchronous sends, to close at
 * shutdown. `notices` holds the notices the app hands to its `onNotice` callback.
 */
export function registerHandlers(app: App, env: Env, notices: Notices = new Notices()): Sends {
  const instance = env.instance;
  const sends = new Sends(app);

  app.commandHandler(Echo, EchoAnswer, (payload, context) => ({
    payload,
    headers: { ...context.headers },
    instanceId: instance,
  }));

  app.queryHandler(EchoQuery, EchoAnswer, (payload, context) => ({
    payload,
    headers: { ...context.headers },
    instanceId: instance,
  }));

  app.commandHandler(Done, JsonReply, () => ({}));

  app.commandHandler(Versioned, VersionedAnswer, (_payload, context) => ({
    instanceId: instance,
    headers: { ...context.headers },
  }));

  app.commandHandler(Sleep, SleepAnswer, async (m, context) => {
    const started = Date.now();
    await delay(m.ms ?? 0, context.signal);
    return { instanceId: instance, sleptMs: Date.now() - started };
  });

  app.queryHandler(SleepQuery, SleepAnswer, async (m, context) => {
    const started = Date.now();
    await delay(m.ms ?? 0, context.signal);
    return { instanceId: instance, sleptMs: Date.now() - started };
  });

  // Shared: other services may own it too.
  app.queryHandler(SharedQuery, SharedQueryAnswer, () => ({ service: env.service, instanceId: instance }), {
    shared: true,
  });

  app.streamingQueryHandler(Stream, StreamItem, async function* (m, context) {
    for (let n = 1; n <= (m.count ?? 0); n += 1) {
      if ((m.delayMs ?? 0) > 0) {
        await delay(m.delayMs as number, context.signal);
      }
      if (context.signal.aborted) {
        return;
      }
      yield { n };
    }
  });

  const watches = app.subscriptionQueryHandler(
    Watch,
    { initial: WatchInitial, update: WatchUpdate },
    (m: t.Infer<typeof Watch.shape>): t.Infer<typeof WatchInitial.shape> => ({
      topic: m.topic,
      value: 0,
      instanceId: instance,
    }),
  );

  app.commandHandler(Emit, JsonReply, (m) => {
    const ofTopic = (w: t.Infer<typeof Watch.shape>) => w.topic === m.topic;
    for (const value of m.values ?? []) {
      watches.emit(ofTopic, { topic: m.topic, value });
    }
    if (m.fail !== undefined) {
      watches.fail(ofTopic, new HandlerError(m.fail));
    } else if (m.complete === true) {
      watches.complete(ofTopic);
    }
    return {};
  });

  app.commandHandler(Fail, JsonReply, (m) => {
    throw new HandlerError(m.message ?? '', { details: m.details });
  });

  app.commandHandler(Strict, StrictAnswer, (m) => ({ count: m.count }));

  // A guard needs the issuer's keys: without them the type is not served at all, as the contract says.
  if (env.settings.jwksUrl !== undefined) {
    app.commandHandler(
      Guarded,
      GuardedAnswer,
      (m, context) => ({ count: m.count, user: context.caller?.subject ?? '' }),
      { guard: callerMatches((caller) => caller.subject !== 'conformance-refused') },
    );
  }

  app.queryHandler(View, ViewAnswer, () => {
    const rejection = app.rejection();
    return {
      service: env.service,
      instanceId: instance,
      hubIds: app.hubIds(),
      lastRejection: rejection === undefined ? null : `${rejection.code}: ${rejection.message}`,
      subscriptionsServed: app.subscriptionsServed,
      retry: env.retry !== undefined,
      notices: notices.view(),
    };
  });

  app.commandHandler(Send, JsonReply, (m) => sends.send(m));
  app.queryHandler(Outcome, JsonReply, (m) => sends.outcome(m));

  app.commandHandler(Relay, RelayAnswer, async (m) => {
    const target = m.target === 'missing' ? Missing : Probe;
    const reply = await app.commands.send(target(m.payload ?? null), JsonReply);
    return { reply };
  });

  return sends;
}

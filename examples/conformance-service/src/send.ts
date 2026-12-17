/**
 * `conformance.Send` and `conformance.Outcome`: the service sends a request through the library
 * as an application does, and reports the outcome in the contract's shape.
 */

import { randomUUID } from 'node:crypto';
import {
  type App,
  CancelledError,
  type Gathered,
  InvalidRequestError,
  NeverSentError,
  OutcomeUnknownError,
  ReservedHeaderError,
  RetryPolicy,
  type SendOptions,
  type SnodraError,
  type Subscription,
  type t,
} from 'snodra-messaging';
import {
  Echo,
  EchoQuery,
  JsonReply,
  Missing,
  type Outcome as OutcomeDefinition,
  Probe,
  ProbeQuery,
  ProbeStream,
  ProbeWatch,
  type Send as SendDefinition,
  SharedQuery,
  Stream,
  Versioned,
  VersionedAnswer,
  Watch,
} from './messages.js';

/** The decoded payload of `conformance.Send` and `conformance.Outcome`. */
export type SendPayload = t.Infer<typeof SendDefinition>;
export type OutcomePayload = t.Infer<typeof OutcomeDefinition>;

/** A message definition as a builder of an unknown payload: the target decides its own shape. */
type Builder = (value: never) => unknown;

/**
 * The library's send methods at the boundary of a table lookup: the table names the target's
 * definitions, so the reply's TypeScript type is not useful here and the generic instantiation is
 * kept out of this module.
 */
type Call = (request: unknown, reply: unknown, options: SendOptions) => Promise<unknown>;
type GatherCall = (request: unknown, reply: unknown, options: SendOptions) => Promise<Gathered<unknown>>;
type StreamCall = (request: unknown, item: unknown, options: SendOptions) => AsyncIterableIterator<unknown>;
type SubscribeCall = (
  request: unknown,
  initial: unknown,
  update: unknown,
  options: SendOptions,
) => Promise<Subscription<unknown, unknown>>;

const UNARY: Readonly<Record<string, { readonly request: Builder; readonly reply: Builder; readonly query: boolean }>> =
  {
    probe: { request: Probe, reply: JsonReply, query: false },
    'probe-query': { request: ProbeQuery, reply: JsonReply, query: true },
    missing: { request: Missing, reply: JsonReply, query: false },
    echo: { request: Echo, reply: JsonReply, query: false },
    'echo-query': { request: EchoQuery, reply: JsonReply, query: true },
    'shared-query': { request: SharedQuery, reply: JsonReply, query: true },
    versioned: { request: Versioned, reply: VersionedAnswer, query: false },
  };

const STREAMED: Readonly<Record<string, { readonly request: Builder; readonly item: Builder }>> = {
  'probe-stream': { request: ProbeStream, item: JsonReply },
  stream: { request: Stream, item: JsonReply },
};

const SUBSCRIBED: Readonly<
  Record<string, { readonly request: Builder; readonly initial: Builder; readonly update: Builder }>
> = {
  'probe-watch': { request: ProbeWatch, initial: JsonReply, update: JsonReply },
  watch: { request: Watch, initial: JsonReply, update: JsonReply },
};

const GATHERED: Readonly<Record<string, Builder>> = {
  'probe-query': ProbeQuery,
  'echo-query': EchoQuery,
  'shared-query': SharedQuery,
};

/** Finished asynchronous sends whose outcome is kept; older ones are forgotten. */
const KEPT_OUTCOMES = 1024;

/** The outcome an asynchronous send reports, kept until it is read or pruned. */
interface Operation {
  readonly promise: Promise<Record<string, unknown>>;
  done: boolean;
  readonly controller: AbortController;
}

function build(definition: Builder, payload: unknown): unknown {
  // An absent payload is sent as `{}`: app.commands.send finds a request's definition only on an object
  // value, so a top-level null is refused before sending (the builder itself accepts one). The
  // references send `null`; the runner's scripted answers do not tell `{}` from it.
  return definition((payload === undefined ? {} : payload) as never);
}

function messageOf(error: unknown): string {
  if (error instanceof Error) {
    return error.message === '' ? error.name : error.message;
  }
  return String(error);
}

function detailsText(details: unknown): string | null {
  if (details === undefined) {
    return null;
  }
  if (details instanceof Uint8Array) {
    return new TextDecoder().decode(details);
  }
  const text = JSON.stringify(details);
  return text === undefined ? null : text;
}

/**
 * A stream or subscription that detected lost parts is the library's `InvalidRequestError`, with
 * the protocol page's text `stream <type> lost <n> part(s)` (`subscription ...`); the contract
 * classifies it as its own `lost-parts` kind.
 */
const LOST_PARTS = /^(?:stream|subscription) .+ lost \d+ part\(s\)$/;

const PROTOCOL_CODES: ReadonlySet<string> = new Set([
  'NO_HANDLER',
  'TIMEOUT',
  'HANDLER_DISCONNECTED',
  'HANDLER_ERROR',
  'UNAUTHENTICATED',
  'INVALID_REQUEST',
  'PERMISSION_DENIED',
  'RESOURCE_EXHAUSTED',
  'CANCELLED',
]);

/** The contract's `error` of a failed call, by the library's typed errors. */
export function classify(error: unknown): Record<string, unknown> {
  const out: Record<string, unknown> = {
    kind: 'local',
    code: null,
    message: messageOf(error),
    details: null,
  };
  if (error instanceof ReservedHeaderError) {
    out.kind = 'refused';
  } else if (error instanceof NeverSentError) {
    out.kind = 'never-sent';
  } else if (error instanceof OutcomeUnknownError) {
    out.kind = 'outcome-unknown';
  } else if (error instanceof InvalidRequestError && LOST_PARTS.test(error.message)) {
    out.kind = 'lost-parts';
  } else if (
    error !== null &&
    typeof error === 'object' &&
    'code' in error &&
    typeof (error as SnodraError).code === 'string' &&
    PROTOCOL_CODES.has((error as SnodraError).code)
  ) {
    out.kind = 'code';
    out.code = (error as SnodraError).code;
    out.details = detailsText((error as SnodraError).details);
  }
  return out;
}

function unsupported(reason: string): Record<string, unknown> {
  return { result: 'unsupported', reason };
}

function pause(ms: number, signal: AbortSignal | undefined): Promise<boolean> {
  if (ms <= 0) {
    return Promise.resolve(signal?.aborted !== true);
  }
  return new Promise((resolve) => {
    if (signal?.aborted === true) {
      resolve(false);
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve(true);
    }, ms);
    const onAbort = (): void => {
      clearTimeout(timer);
      resolve(false);
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/** The library's send options the payload names; `keyed` is false for a multi-part call. */
function options(m: SendPayload, signal: AbortSignal | undefined, keyed: boolean): SendOptions {
  const out: {
    routingKey?: string;
    timeoutMs?: number;
    headers?: Readonly<Record<string, string>>;
    initialCredit?: number;
    maxResults?: number;
    retry?: RetryPolicy;
    signal?: AbortSignal;
  } = {};
  if (keyed && m.routingKey !== undefined) {
    out.routingKey = m.routingKey;
  }
  if (m.timeoutMs !== undefined) {
    out.timeoutMs = m.timeoutMs;
  }
  if (m.headers !== undefined) {
    out.headers = m.headers;
  }
  if (m.initialCredit !== undefined) {
    out.initialCredit = m.initialCredit;
  }
  if (m.maxResults !== undefined) {
    out.maxResults = m.maxResults;
  }
  if (m.retry !== undefined) {
    out.retry = new RetryPolicy({
      maxAttempts: m.retry.maxAttempts,
      ...(m.retry.initialBackoffMs === undefined ? {} : { initialBackoffMs: m.retry.initialBackoffMs }),
    });
  }
  if (signal !== undefined) {
    out.signal = signal;
  }
  return out;
}

/** The service's sends: run at once, or in the background (`async`) and reported by `conformance.Outcome`. */
export class Sends {
  private readonly ops = new Map<string, Operation>();

  constructor(private readonly app: App) {}

  async send(m: SendPayload): Promise<Record<string, unknown>> {
    if (m.async !== true) {
      return this.run(m, undefined);
    }
    const controller = new AbortController();
    const opId = randomUUID();
    const operation: Operation = {
      // The answer to conformance.Send is written before the call starts: the probe and the reply
      // share the stream, and a scripted hub may break it the moment the probe arrives (L1-RETRY's
      // stream break). A macrotask keeps the order whatever the microtask chain of the send is.
      promise: new Promise((resolve) => {
        setImmediate(() => {
          resolve(this.run(m, controller.signal));
        });
      }),
      done: false,
      controller,
    };
    this.ops.set(opId, operation);
    void operation.promise.then(
      () => {
        operation.done = true;
      },
      () => {
        operation.done = true;
      },
    );
    this.prune();
    return { opId };
  }

  /** Stops the asynchronous sends still running (the shutdown) and waits for them. */
  async close(): Promise<void> {
    const running = [...this.ops.values()].filter((operation) => !operation.done);
    for (const operation of running) {
      operation.controller.abort();
    }
    await Promise.allSettled(running.map((operation) => operation.promise));
  }

  async outcome(m: OutcomePayload): Promise<Record<string, unknown>> {
    const operation = this.ops.get(m.opId);
    if (operation === undefined) {
      return { unknownOp: m.opId };
    }
    if (!operation.done) {
      await Promise.race([operation.promise, pause(m.waitMs ?? 0, undefined)]);
    }
    if (!operation.done) {
      return { pending: true };
    }
    try {
      return await operation.promise;
    } catch (error) {
      return { result: 'error', error: classify(error), elapsedMs: 0 };
    }
  }

  private prune(): void {
    if (this.ops.size <= KEPT_OUTCOMES) {
      return;
    }
    for (const [opId, operation] of this.ops) {
      if (this.ops.size <= KEPT_OUTCOMES) {
        return;
      }
      if (operation.done) {
        this.ops.delete(opId);
      }
    }
  }

  private async run(m: SendPayload, signal: AbortSignal | undefined): Promise<Record<string, unknown>> {
    const started = Date.now();
    let out: Record<string, unknown>;
    switch (m.op) {
      case 'unary':
      case '':
        out = await this.unary(m, signal);
        break;
      case 'scatter':
        out = await this.scatter(m, signal);
        break;
      case 'stream':
        out = await this.stream(m, signal);
        break;
      case 'subscribe':
        out = await this.subscribe(m, signal);
        break;
      default:
        out = unsupported(`op ${m.op} is not a contract op`);
    }
    out.elapsedMs = Date.now() - started;
    return out;
  }

  private async unary(m: SendPayload, signal: AbortSignal | undefined): Promise<Record<string, unknown>> {
    const target = UNARY[m.target];
    if (target === undefined) {
      return unsupported(`target ${m.target} is not a unary target of this service`);
    }
    try {
      const request = build(target.request, m.payload);
      const opts = options(m, signal, true);
      const call = (target.query
        ? this.app.queries.send.bind(this.app.queries)
        : this.app.commands.send.bind(this.app.commands)) as unknown as Call;
      const reply = await call(request, target.reply, opts);
      return { result: 'ok', payload: reply };
    } catch (error) {
      return { result: 'error', error: classify(error) };
    }
  }

  private async scatter(m: SendPayload, signal: AbortSignal | undefined): Promise<Record<string, unknown>> {
    const request = GATHERED[m.target];
    if (request === undefined) {
      return unsupported(`target ${m.target} is not a query target of this service`);
    }
    try {
      const gather = this.app.queries.scatterGather.bind(this.app.queries) as unknown as GatherCall;
      const gathered = await gather(build(request, m.payload), JsonReply, options(m, signal, false));
      const parts = gathered.parts.map((part) => {
        const answer: Record<string, unknown> = {
          service: part.service,
          instance: part.instance,
          ok: part.error === undefined,
        };
        if (part.error === undefined) {
          answer.payload = part.value;
        } else {
          answer.error = classify(part.error);
        }
        return answer;
      });
      return { result: 'ok', parts, failed: gathered.failed, timedOut: gathered.timedOut };
    } catch (error) {
      return { result: 'error', error: classify(error) };
    }
  }

  private async stream(m: SendPayload, signal: AbortSignal | undefined): Promise<Record<string, unknown>> {
    const target = STREAMED[m.target];
    if (target === undefined) {
      return unsupported(`target ${m.target} is not a streaming target of this service`);
    }
    const items: unknown[] = [];
    let stopped = false;
    const enough = (): boolean => m.read !== undefined && items.length >= m.read;
    try {
      const open = this.app.queries.stream.bind(this.app.queries) as unknown as StreamCall;
      const stream = open(build(target.request, m.payload), target.item, options(m, signal, false));
      for await (const item of stream) {
        if (enough()) {
          stopped = true;
          break;
        }
        if (m.readDelayMs !== undefined && !(await pause(m.readDelayMs, signal))) {
          return { result: 'error', items, error: classify(new CancelledError('the send was cancelled')) };
        }
        items.push(item);
        if (enough()) {
          stopped = true;
          break;
        }
      }
    } catch (error) {
      return { result: 'error', items, error: classify(error) };
    }
    return { result: 'ok', items, end: stopped ? 'stopped' : 'completed' };
  }

  private async subscribe(m: SendPayload, signal: AbortSignal | undefined): Promise<Record<string, unknown>> {
    const target = SUBSCRIBED[m.target];
    if (target === undefined) {
      return unsupported(`target ${m.target} is not a subscription target of this service`);
    }
    const items: unknown[] = [];
    let stopped = false;
    const enough = (): boolean => m.read !== undefined && items.length >= m.read;
    let subscription: Subscription<unknown, unknown>;
    try {
      const subscribe = this.app.queries.subscribe.bind(this.app.queries) as unknown as SubscribeCall;
      subscription = await subscribe(
        build(target.request, m.payload),
        target.initial,
        target.update,
        options(m, signal, false),
      );
    } catch (error) {
      return { result: 'error', items, error: classify(error) };
    }
    try {
      items.push(subscription.initial);
      if (enough()) {
        stopped = true;
      } else {
        for await (const update of subscription) {
          if (enough()) {
            stopped = true;
            break;
          }
          if (m.readDelayMs !== undefined && !(await pause(m.readDelayMs, signal))) {
            return { result: 'error', items, error: classify(new CancelledError('the send was cancelled')) };
          }
          items.push(update);
          if (enough()) {
            stopped = true;
            break;
          }
        }
      }
    } catch (error) {
      return { result: 'error', items, error: classify(error) };
    } finally {
      subscription.cancel();
    }
    return { result: 'ok', items, end: stopped ? 'stopped' : 'completed' };
  }
}

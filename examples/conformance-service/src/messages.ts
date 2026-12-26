/**
 * The service's message types (the conformance contract, "The service's types").
 *
 * A payload the contract leaves open ("any JSON value") is `t.anyJson()`, so it is read whole.
 * The schema files are the shared ones of `contract/overrides/` of snodra-conformance, vendored
 * byte for byte: the service declares each as its override, so every conformance service serves
 * one type with one schema on a hub with its catalogue on.
 */

import { message, t } from 'snodra-messaging';

function schema(name: string): URL {
  return new URL(`../schemas/${name}.schema.json`, import.meta.url);
}

// ---- the service's types ---------------------------------------------------------------------

export const Echo = message('conformance.Echo', {
  shape: t.anyJson(),
  schema: schema('conformance.Echo.v1'),
  responseSchema: schema('conformance.Echo.Response.v1'),
});

export const EchoQuery = message('conformance.EchoQuery', {
  shape: t.anyJson(),
  schema: schema('conformance.EchoQuery.v1'),
  responseSchema: schema('conformance.EchoQuery.Response.v1'),
});

export const Done = message('conformance.Done', {
  shape: t.anyJson(),
  schema: schema('conformance.Done.v1'),
  responseSchema: schema('conformance.Done.Response.v1'),
});

/** The one type at versions other than 1: payload 2, and a reply type of its own at version 3. */
export const Versioned = message('conformance.Versioned', {
  version: 2,
  shape: t.anyJson(),
  schema: schema('conformance.Versioned.v2'),
});

export const VersionedAnswer = message('conformance.VersionedAnswer', {
  version: 3,
  shape: t.object({ instanceId: t.string(), headers: t.map(t.string()) }),
  schema: schema('conformance.VersionedAnswer.v3'),
});

export const Sleep = message('conformance.Sleep', {
  shape: t.object({ ms: t.optional(t.integer()) }),
  schema: schema('conformance.Sleep.v1'),
  responseSchema: schema('conformance.Sleep.Response.v1'),
});

export const SleepQuery = message('conformance.SleepQuery', {
  shape: t.object({ ms: t.optional(t.integer()) }),
  schema: schema('conformance.SleepQuery.v1'),
  responseSchema: schema('conformance.SleepQuery.Response.v1'),
});

export const SharedQuery = message('conformance.SharedQuery', {
  shape: t.anyJson(),
  schema: schema('conformance.SharedQuery.v1'),
  responseSchema: schema('conformance.SharedQuery.Response.v1'),
});

export const Stream = message('conformance.Stream', {
  shape: t.object({ count: t.optional(t.integer()), delayMs: t.optional(t.integer()) }),
  schema: schema('conformance.Stream.v1'),
  responseSchema: schema('conformance.Stream.Response.v1'),
});

export const Watch = message('conformance.Watch', {
  shape: t.object({ topic: t.string() }),
  schema: schema('conformance.Watch.v1'),
  responseSchema: schema('conformance.Watch.Response.v1'),
});

export const Emit = message('conformance.Emit', {
  shape: t.object({
    topic: t.string(),
    values: t.optional(t.array(t.anyJson())),
    complete: t.optional(t.boolean()),
    fail: t.optional(t.string()),
  }),
  schema: schema('conformance.Emit.v1'),
  responseSchema: schema('conformance.Emit.Response.v1'),
});

export const Fail = message('conformance.Fail', {
  shape: t.object({ message: t.optional(t.string()), details: t.optional(t.anyJson()) }),
  schema: schema('conformance.Fail.v1'),
  responseSchema: schema('conformance.Fail.Response.v1'),
});

export const Strict = message('conformance.Strict', {
  shape: t.object({ count: t.integer() }),
  schema: schema('conformance.Strict.v1'),
  responseSchema: schema('conformance.Strict.Response.v1'),
});

export const Guarded = message('conformance.Guarded', {
  shape: t.object({ count: t.integer() }),
  schema: schema('conformance.Guarded.v1'),
  responseSchema: schema('conformance.Guarded.Response.v1'),
});

export const View = message('conformance.View', {
  shape: t.anyJson(),
  schema: schema('conformance.View.v1'),
  responseSchema: schema('conformance.View.Response.v1'),
});

export const Send = message('conformance.Send', {
  shape: t.object({
    op: t.string(),
    target: t.string(),
    payload: t.optional(t.anyJson()),
    routingKey: t.optional(t.string()),
    timeoutMs: t.optional(t.integer()),
    headers: t.optional(t.map(t.string())),
    retry: t.optional(t.object({ maxAttempts: t.integer(), initialBackoffMs: t.optional(t.integer()) })),
    initialCredit: t.optional(t.integer()),
    maxResults: t.optional(t.integer()),
    read: t.optional(t.integer()),
    readDelayMs: t.optional(t.integer()),
    async: t.optional(t.boolean()),
  }),
  schema: schema('conformance.Send.v1'),
  responseSchema: schema('conformance.Send.Response.v1'),
});

export const Outcome = message('conformance.Outcome', {
  shape: t.object({ opId: t.string(), waitMs: t.optional(t.integer()) }),
  schema: schema('conformance.Outcome.v1'),
  responseSchema: schema('conformance.Outcome.Response.v1'),
});

export const Relay = message('conformance.Relay', {
  shape: t.object({ target: t.optional(t.string()), payload: t.optional(t.anyJson()) }),
  schema: schema('conformance.Relay.v1'),
  responseSchema: schema('conformance.Relay.Response.v1'),
});

// ---- the runner's types (sent, never registered here) ---------------------------------------

export const Probe = message('conformance.runner.Probe', { shape: t.anyJson() });
export const ProbeQuery = message('conformance.runner.ProbeQuery', { shape: t.anyJson() });
export const ProbeStream = message('conformance.runner.ProbeStream', { shape: t.anyJson() });
export const ProbeWatch = message('conformance.runner.ProbeWatch', { shape: t.anyJson() });
export const Missing = message('conformance.runner.Missing', { shape: t.anyJson() });

// ---- the answers -----------------------------------------------------------------------------

/** Any JSON answer, for a send whose reply the runner scripts and the service passes through. */
export const JsonReply = message('conformance.JsonReply', { shape: t.anyJson() });

export const EchoAnswer = message('conformance.EchoAnswer', {
  shape: t.object({
    payload: t.anyJson(),
    headers: t.map(t.string()),
    instanceId: t.string(),
    requestId: t.optional(t.string()),
  }),
});

export const SleepAnswer = message('conformance.SleepAnswer', {
  shape: t.object({ instanceId: t.string(), sleptMs: t.integer() }),
});

export const SharedQueryAnswer = message('conformance.SharedQueryAnswer', {
  shape: t.object({ service: t.string(), instanceId: t.string() }),
});

export const StrictAnswer = message('conformance.StrictAnswer', { shape: t.object({ count: t.integer() }) });

export const GuardedAnswer = message('conformance.GuardedAnswer', {
  shape: t.object({ count: t.integer(), user: t.string() }),
});

export const ViewAnswer = message('conformance.ViewAnswer', {
  shape: t.object({
    service: t.string(),
    instanceId: t.string(),
    hubIds: t.array(t.string()),
    lastRejection: t.nullable(t.string()),
    subscriptionsServed: t.integer(),
    retry: t.boolean(),
    notices: t.array(
      t.object({
        kind: t.string(),
        type: t.string(),
        payloadVersion: t.integer(),
        responseVersion: t.integer(),
        event: t.boolean(),
        message: t.string(),
      }),
    ),
  }),
});

export const RelayAnswer = message('conformance.RelayAnswer', { shape: t.object({ reply: t.anyJson() }) });

export const StreamItem = message('conformance.StreamItem', { shape: t.object({ n: t.integer() }) });

export const WatchInitial = message('conformance.WatchInitial', {
  shape: t.object({ topic: t.string(), value: t.integer(), instanceId: t.string() }),
});

export const WatchUpdate = message('conformance.WatchUpdate', {
  shape: t.object({ topic: t.string(), value: t.anyJson() }),
});

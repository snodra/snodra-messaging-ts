/**
 * The probe's wire messages: the four commands the stores profile drives at level 2, their replies
 * and the event the probe publishes.
 *
 * The commands are the shared `orders.interop.*` types of the profile: their JSON Schema documents
 * are the files of `schemas/`, copied byte for byte from `interop/stores/schemas/` of
 * snodra-conformance (a hub with its schema catalogue on refuses a second schema at the same
 * version of a live contract, so every probe declares these instead of a generated document).
 *
 * The replies have no message-type name of their own, so each command carries its reply's document
 * as `responseSchema` at version 1: the shape below is what the library validates and writes.
 */

import { message, t } from 'snodra-messaging';

/** The service every probe registers: one logical service, several instances. */
export const SERVICE = 'store-interop';

/** The event type the outbox and the raw publish commands carry. */
export const EVENT_TYPE = 'orders.OrderPlaced';

/** The shared schema documents of the commands, as the profile's files hold them. */
function schema(name: string): URL {
  return new URL(`../schemas/${name}.schema.json`, import.meta.url);
}

/**
 * The event the probe publishes. It carries everything a driver assertion reads, so a handler
 * never needs the event store's own metadata.
 */
export const OrderPlaced = message(EVENT_TYPE, {
  shape: t.object({
    id: t.string(),
    run: t.string(),
    publisher: t.string(),
    family: t.string(),
    key: t.string(),
    seq: t.integer(),
    poison: t.optional(t.boolean()),
  }),
});

/** The value of one `OrderPlaced` event, as the handler receives it. */
export type OrderPlacedValue = t.InferShape<typeof OrderPlaced.shape>;

/** A command with no fields: the reply names the instance, language and family that answered. */
export const Who = message('orders.interop.Who', {
  shape: t.object({}),
  schema: schema('orders.interop.Who.v1'),
  responseSchema: schema('orders.interop.Who.Response.v1'),
});

export const WhoReply = message('orders.interop.Who.Reply', {
  shape: t.object({ instance: t.string(), language: t.string(), family: t.string() }),
});

/** Append `count` events to this instance's outbox, cycling through `keys`. */
export const Publish = message('orders.interop.Publish', {
  shape: t.object({
    family: t.string(),
    publisher: t.string(),
    run: t.string(),
    count: t.integer(),
    keys: t.array(t.string()),
  }),
  schema: schema('orders.interop.Publish.v1'),
  responseSchema: schema('orders.interop.Publish.Response.v1'),
});

export const PublishReply = message('orders.interop.Publish.Reply', {
  shape: t.object({ instance: t.string(), ids: t.array(t.string()) }),
});

/** Publish events through the event store directly, in this instance's process. */
export const PublishRaw = message('orders.interop.PublishRaw', {
  shape: t.object({
    family: t.string(),
    publisher: t.string(),
    run: t.string(),
    ids: t.array(t.string()),
    keys: t.array(t.string()),
  }),
  schema: schema('orders.interop.PublishRaw.v1'),
  responseSchema: schema('orders.interop.PublishRaw.Response.v1'),
});

export const PublishRawReply = message('orders.interop.PublishRaw.Reply', {
  shape: t.object({ instance: t.string(), published: t.array(t.string()) }),
});

/** Ask what this instance delivered, and about the processed markers of `markers`. */
export const State = message('orders.interop.State', {
  shape: t.object({ markers: t.optional(t.array(t.string())) }),
  schema: schema('orders.interop.State.v1'),
  responseSchema: schema('orders.interop.State.Response.v1'),
});

/** One event delivery this instance's consumer recorded a stage-1 marker for. */
export const Delivery = t.object({
  id: t.string(),
  segment: t.string(),
  position: t.string(),
  outcome: t.string(),
  publisher: t.optional(t.nullable(t.string())),
  key: t.optional(t.nullable(t.string())),
});

/**
 * The instance's view for the driver. The level-3 fields (`handled`, `optedOut`, `paused`, the
 * dead letters, the replay ranges) are part of the shared document, so a level-2 probe reports the
 * zero of each: level 2 has no processor control, no dead letters and no replay.
 */
export const StateReply = message('orders.interop.State.Reply', {
  shape: t.object({
    instance: t.string(),
    language: t.string(),
    family: t.string(),
    run: t.string(),
    store: t.string(),
    eventStore: t.string(),
    source: t.string(),
    database: t.optional(t.nullable(t.string())),
    subscription: t.string(),
    outboxPending: t.integer(),
    handled: t.integer(),
    duplicates: t.integer(),
    optedOut: t.integer(),
    paused: t.boolean(),
    pausedBy: t.optional(t.nullable(t.string())),
    operationId: t.optional(t.nullable(t.string())),
    replay: t.optional(t.array(t.object({ segment: t.string(), from: t.string(), until: t.string() }))),
    deadLetters: t.optional(
      t.array(
        t.object({
          id: t.string(),
          reason: t.string(),
          eventId: t.optional(t.nullable(t.string())),
          attempts: t.integer(),
        }),
      ),
    ),
    deadLetterTotal: t.integer(),
    dlt: t.optional(
      t.array(
        t.object({
          id: t.string(),
          type: t.string(),
          key: t.optional(t.nullable(t.string())),
          segment: t.string(),
          position: t.string(),
          headers: t.map(t.string()),
          payload: t.anyJson(),
        }),
      ),
    ),
    dltTotal: t.integer(),
    deliveries: t.array(Delivery),
    markers: t.map(t.boolean()),
  }),
});

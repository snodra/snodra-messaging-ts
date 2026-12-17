/**
 * The probe's wire messages: the four commands the stores profile drives at level 2, the three of
 * its level-3 processor-control surface, the eight of its level-4 saga surface, their replies, the
 * event the probe publishes and the saga's events and state.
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

/**
 * Publish one event its handler rejects until Allow takes its id: it parks a letter in mode
 * `collection`, or reaches `<source>.dlt` in mode `event-store`.
 */
export const Poison = message('orders.interop.Poison', {
  shape: t.object({
    family: t.string(),
    publisher: t.string(),
    run: t.string(),
    id: t.string(),
    key: t.string(),
  }),
  schema: schema('orders.interop.Poison.v1'),
  responseSchema: schema('orders.interop.Poison.Response.v1'),
});

/** The id the event store accepted. */
export const PoisonReply = message('orders.interop.Poison.Reply', {
  shape: t.object({ instance: t.string(), published: t.string() }),
});

/** Let this instance's handlers take the poison events of `ids`. */
export const Allow = message('orders.interop.Allow', {
  shape: t.object({ family: t.string(), run: t.string(), ids: t.array(t.string()) }),
  schema: schema('orders.interop.Allow.v1'),
  responseSchema: schema('orders.interop.Allow.Response.v1'),
});

/** How many ids this instance allows now. */
export const AllowReply = message('orders.interop.Allow.Reply', {
  shape: t.object({ instance: t.string(), allowed: t.integer() }),
});

/**
 * Pause or resume this instance's processor by writing the message store's control state directly:
 * a pause one language persists this way is read and obeyed by every instance, the hub's own
 * control calls being the other path.
 */
export const ControlSet = message('orders.interop.ControlSet', {
  shape: t.object({ family: t.string(), run: t.string(), paused: t.boolean(), by: t.string() }),
  schema: schema('orders.interop.ControlSet.v1'),
  responseSchema: schema('orders.interop.ControlSet.Response.v1'),
});

/** The processor's control state after a ControlSet, and the instance that wrote it. */
export const ControlSetReply = message('orders.interop.ControlSet.Reply', {
  shape: t.object({
    instance: t.string(),
    paused: t.boolean(),
    pausedBy: t.optional(t.nullable(t.string())),
  }),
});

// --- the level-4 saga surface ---

/** The registered saga name both languages share (`sagas.type` and the `saga:<type>:` markers). */
export const SAGA_TYPE = 'interop-saga';

/** The association both languages route the saga events by; its value is the order id. */
export const SAGA_ASSOCIATION_KEY = 'orderId';

/** The deadline the start handler schedules in mode `deadline`. */
export const SAGA_DEADLINE_NAME = 'saga-timeout';

/** The deadline's delay when the start event names none. */
export const SAGA_DEADLINE_DEFAULT_MS = 2000;

export const SAGA_STARTED_TYPE = 'orders.interop.SagaStarted';
export const SAGA_ADVANCED_TYPE = 'orders.interop.SagaAdvanced';
export const SAGA_FAIL_TYPE = 'orders.interop.SagaFail';
export const SAGA_SLOW_TYPE = 'orders.interop.SagaSlow';
/** The command the slow handler sends to the driver's own probe service. */
export const SAGA_SLOW_STARTED_TYPE = 'store.runner.SlowStarted';

/**
 * Starts a saga; `mode` selects what the later advanced event makes it do (`continue`, `lease`,
 * `notice` or `deadline`). It has no shared file: its generated document allows null for the
 * optional `deadlineDelayMs` (written null when absent), unlike the Go and Python probes'
 * non-nullable omitempty/default field.
 */
export const SagaStarted = message(SAGA_STARTED_TYPE, {
  shape: t.object({
    orderId: t.string(),
    run: t.string(),
    family: t.string(),
    mode: t.string(),
    /** Shifts the deadline's due time; absent or 0 means 2 s. */
    deadlineDelayMs: t.optional(t.integer()),
  }),
});

/** Continues a live saga; the driver publishes it on the other language's partition. */
export const SagaAdvanced = message(SAGA_ADVANCED_TYPE, {
  shape: t.object({ orderId: t.string(), run: t.string(), family: t.string(), mode: t.string() }),
});

/**
 * What the start handler schedules and the deadline handler receives. The handler decodes the
 * stored text by this definition whatever type name the scheduling language wrote.
 */
export const SagaDeadlinePayload = message('orders.interop.SagaDeadlinePayload', {
  shape: t.object({ orderId: t.string(), run: t.string(), family: t.string() }),
});

/** The command whose handler answers `INVALID_REQUEST`, so the saga receives a local notice. */
export const SagaFail = message(SAGA_FAIL_TYPE, {
  shape: t.object({ sagaId: t.string(), orderId: t.string() }),
  schema: schema('orders.interop.SagaFail.v1'),
  responseSchema: schema('orders.interop.SagaFail.Response.v1'),
});

/** The fail command's answer; its handler never returns one. */
export const SagaFailReply = message('orders.interop.SagaFail.Reply', { shape: t.object({}) });

/** The command whose handler holds the saga's dispatch lease while it works. */
export const SagaSlow = message(SAGA_SLOW_TYPE, {
  shape: t.object({ sagaId: t.string(), orderId: t.string() }),
  schema: schema('orders.interop.SagaSlow.v1'),
  responseSchema: schema('orders.interop.SagaSlow.Response.v1'),
});

export const SagaSlowReply = message('orders.interop.SagaSlow.Reply', { shape: t.object({}) });

/** What the slow command sends to the driver: which language's instance runs it. */
export const SagaSlowStarted = message(SAGA_SLOW_STARTED_TYPE, {
  shape: t.object({ sagaId: t.string(), orderId: t.string(), language: t.string() }),
});

/** The driver's answer to `SlowStarted`; what it carries is not read. */
export const SagaSlowStartedReply = message('store.runner.SlowStarted.Reply', { shape: t.object({}) });

/**
 * The shared saga state: the Go and Python probes store exactly these fields under these names, so
 * any language continues an instance another created.
 */
export const InteropSagaState = t.object({
  orderId: t.string(),
  run: t.string(),
  family: t.string(),
  mode: t.string(),
  startedBy: t.string(),
  advancedBy: t.string(),
  advances: t.integer(),
  deadlineScheduledBy: t.string(),
  deadlineFired: t.boolean(),
  deadlineFiredBy: t.string(),
  slowRecordedBy: t.string(),
  noticeBy: t.string(),
  noticeReason: t.string(),
  noticeCommandType: t.string(),
  noticeKey: t.string(),
  noticeMessage: t.string(),
  notices: t.integer(),
});

export type InteropSagaStateValue = t.InferShape<typeof InteropSagaState>;

/** The state of a new instance. */
export function initialSagaState(): InteropSagaStateValue {
  return {
    orderId: '',
    run: '',
    family: '',
    mode: '',
    startedBy: '',
    advancedBy: '',
    advances: 0,
    deadlineScheduledBy: '',
    deadlineFired: false,
    deadlineFiredBy: '',
    slowRecordedBy: '',
    noticeBy: '',
    noticeReason: '',
    noticeCommandType: '',
    noticeKey: '',
    noticeMessage: '',
    notices: 0,
  };
}

/** Publish one saga event through this instance's event store, on the key the driver chose. */
export const SagaPublish = message('orders.interop.SagaPublish', {
  shape: t.object({
    family: t.string(),
    run: t.string(),
    id: t.string(),
    key: t.string(),
    /** `started` or `advanced`. */
    kind: t.string(),
    orderId: t.string(),
    mode: t.string(),
    deadlineDelayMs: t.optional(t.integer()),
  }),
  schema: schema('orders.interop.SagaPublish.v1'),
  responseSchema: schema('orders.interop.SagaPublish.Response.v1'),
});

/** The id the event store accepted. */
export const SagaPublishReply = message('orders.interop.SagaPublish.Reply', {
  shape: t.object({ instance: t.string(), published: t.string() }),
});

/** Read a saga by id, or the live instance associated with `key = value`. */
export const SagaState = message('orders.interop.SagaState', {
  shape: t.object({
    family: t.string(),
    run: t.string(),
    type: t.string(),
    key: t.optional(t.string()),
    value: t.optional(t.string()),
    sagaId: t.optional(t.string()),
  }),
  schema: schema('orders.interop.SagaState.v1'),
  responseSchema: schema('orders.interop.SagaState.Response.v1'),
});

/** One saga instance as the shared store holds it; `state` is its decoded JSON. */
export const SagaStateReply = message('orders.interop.SagaState.Reply', {
  shape: t.object({
    instance: t.string(),
    found: t.boolean(),
    sagaId: t.nullable(t.string()),
    type: t.nullable(t.string()),
    state: t.anyJson(),
    version: t.integer(),
    live: t.integer(),
    ended: t.boolean(),
    associations: t.array(t.object({ key: t.string(), value: t.string() })),
  }),
});

/** Read the first pending dispatch entry of a saga and the store's pending count. */
export const SagaDispatch = message('orders.interop.SagaDispatch', {
  shape: t.object({ family: t.string(), run: t.string(), sagaId: t.string() }),
  schema: schema('orders.interop.SagaDispatch.v1'),
  responseSchema: schema('orders.interop.SagaDispatch.Response.v1'),
});

/** The first pending entry (`pending` false when there is none) and the pending count. */
export const SagaDispatchReply = message('orders.interop.SagaDispatch.Reply', {
  shape: t.object({
    instance: t.string(),
    pending: t.boolean(),
    pendingCount: t.integer(),
    entryId: t.nullable(t.string()),
    seq: t.integer(),
    kind: t.nullable(t.string()),
    type: t.nullable(t.string()),
    attempts: t.integer(),
  }),
});

/** Try to take a saga's dispatch lease as another relay would. */
export const SagaLease = message('orders.interop.SagaLease', {
  shape: t.object({ family: t.string(), run: t.string(), sagaId: t.string(), owner: t.string(), untilMs: t.integer() }),
  schema: schema('orders.interop.SagaLease.v1'),
  responseSchema: schema('orders.interop.SagaLease.Response.v1'),
});

/** Whether the probe owner took the lease. */
export const SagaLeaseReply = message('orders.interop.SagaLease.Reply', {
  shape: t.object({ instance: t.string(), taken: t.boolean() }),
});

/** Release a probe owner's dispatch lease. */
export const SagaRelease = message('orders.interop.SagaRelease', {
  shape: t.object({ family: t.string(), run: t.string(), sagaId: t.string(), owner: t.string() }),
  schema: schema('orders.interop.SagaRelease.v1'),
  responseSchema: schema('orders.interop.SagaRelease.Response.v1'),
});

/** Whether the release freed the lease (proved by a witness claim). */
export const SagaReleaseReply = message('orders.interop.SagaRelease.Reply', {
  shape: t.object({ instance: t.string(), released: t.boolean() }),
});

/** Read this instance's local view of one saga's failure notice. */
export const SagaNotice = message('orders.interop.SagaNotice', {
  shape: t.object({ family: t.string(), run: t.string(), sagaId: t.string() }),
  schema: schema('orders.interop.SagaNotice.v1'),
  responseSchema: schema('orders.interop.SagaNotice.Response.v1'),
});

/**
 * How many times this instance's ordinary `SagaCommandFailed` handler ran for the saga, and how many
 * `snodra.SagaCommandFailed` records for it its raw subscription to the family source saw: the
 * notice is local, so the latter stays 0.
 */
export const SagaNoticeReply = message('orders.interop.SagaNotice.Reply', {
  shape: t.object({ instance: t.string(), language: t.string(), ordinary: t.integer(), published: t.integer() }),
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
 * The instance's view for the driver: its identity, the names of its stores and subscription, its
 * processor's control state, what it delivered, the dead letters its store lists, the dead-letter
 * events its probe subscription received, and the processed markers the driver asked about.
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

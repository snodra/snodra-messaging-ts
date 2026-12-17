import {
  App,
  type AppOptions,
  type AppSettings,
  type Assigned,
  type Association,
  type Capability,
  type ControlOperation,
  checkOutboxPayload,
  currentTransaction,
  type DeadLetter,
  type DeadLetterError,
  type DeadLetterReason,
  type DeadLetterStore,
  type DeadLetterSummary,
  type DeadlineDocument,
  type DeadlineStatus,
  type DeadlineStore,
  type Delivery,
  type DispatchFailure,
  type DispatchKind,
  saga as defineSaga,
  type EventConsumeOutcome,
  type EventHandlerOptions,
  type EventStore,
  type EventStoreAdmin,
  EventStoreSubscribersActiveError,
  type EventStoreSubscription,
  type ExternalCall,
  type ExternalCallOutcome,
  type ExternalCallStatus,
  type ExternalCallStore,
  type ExternalSourceProvider,
  type ExternalTranslator,
  type FailureReason,
  type FailureStore,
  type Gathered,
  type Gauges,
  HandlerError,
  type IdempotencyOptions,
  isStoreLifecycle,
  type Locked,
  letterId,
  MAX_ERROR_MESSAGE_CHARS,
  MAX_PAYLOAD_DEPTH,
  MemoryEventStore,
  MemoryStore,
  type MessageStore,
  MessageStoreConflictError,
  type MessageStoreError,
  MessageStoreFailedError,
  MessageStoreInvalidMessageError,
  MessageStoreUnsupportedError,
  message,
  NO_TRANSACTION,
  NoHandlerError,
  NoTelemetry,
  type OutboxEntry,
  type OutboxStore,
  type OutgoingEvent,
  type Parked,
  type ProcessedEvents,
  type ProcessedMarker,
  type ProcessedStore,
  type ProcessorControlState,
  type ProcessorControlStore,
  type PublishOptions,
  RESET_KIND,
  type ReplayRange,
  type ResetTarget,
  type Revoked,
  runInTransaction,
  type SagaDispatchDocument,
  type SagaDispatchStore,
  type SagaDocument,
  type SagaEventOutcome,
  type SagaFailureDocument,
  type SagaMarkerStore,
  type SagaRepository,
  type SagaStores,
  type SegmentStatus,
  type StoreLifecycle,
  type Subscription,
  type SubscriptionEvent,
  type SubscriptionSpec,
  settingsFromEnv,
  type Telemetry,
  type Transactions,
  type Tx,
  t,
} from '../src/index.js';

const SagaPlaced = message('orders.Placed', { shape: t.object({ orderId: t.string(), quantity: t.integer() }) });
const PaymentState = defineSaga('orders.Payment', { state: t.object({ step: t.enum(['charging', 'charged']) }) });
const Payment = PaymentState.initial(() => ({ step: 'charging' }));
// @ts-expect-error the factory's enum is inferred from the shape
PaymentState.initial(() => ({ step: 'other' }));
Payment.start(SagaPlaced, { association: 'orderId' }, (state, event, context) => {
  const step: 'charging' | 'charged' = state.step;
  const quantity: number = event.quantity;
  const id: string = event.orderId;
  state.step = 'charged';
  context.associateWith(step, `${id}:${quantity}`);
  // @ts-expect-error state is the shape's enum, not any or string
  state.step = 'other';
  // @ts-expect-error event fields have their shape's types
  const invalid: string = event.quantity;
  void invalid;
});
// @ts-expect-error associations can only use string fields
Payment.on(SagaPlaced, { association: 'quantity' }, () => {});
Payment.deadline('timeout', { payload: SagaPlaced }, (_state, event) => {
  const quantity: number | undefined = event?.quantity;
  void quantity;
});
Payment.deadline('empty', {}, (_state, event) => {
  const payload: undefined = event;
  void payload;
});

// Old structural telemetry and settings implementations still satisfy the input interfaces.
const oldTelemetry: Telemetry = {
  requestDone() {},
  tokenFetched() {},
  certificateRotated() {},
  credentialsRefreshSent() {},
  observeGauges() {},
  async handle(_handling, run) {
    return run();
  },
  inject() {},
  outboxPublished() {},
  eventConsumed() {},
  eventHandled() {},
};
const oldSettings: AppSettings = { serviceName: 'orders-service' };
new App(oldSettings, { telemetry: oldTelemetry });
const sagaOutcome: SagaEventOutcome = 'no_match';
const externalOutcome: ExternalCallOutcome = 'replayed';
const translate: ExternalTranslator = async (record) => ({ event: record.payload, dedupeKey: record.position });
const provider: ExternalSourceProvider = {
  source: 'orders',
  subscription: 'partner',
  async subscribe() {
    throw new Error('test');
  },
};
void [sagaOutcome, externalOutcome, translate, provider];

import {
  EVENT_STORE_CHECKS,
  EVENT_STORE_L3_CHECKS,
  type EventStoreCheck,
  type EventStoreKit,
  runEventStoreConformance,
  SAGA_FIXTURE_DEFAULT_TIME,
  type SagaFixture,
  sagaFixture,
} from '../src/testing/index.js';

const paymentFixture: SagaFixture<{ step: 'charging' | 'charged' }> = sagaFixture(
  Payment.start(SagaPlaced, { association: 'orderId' }, () => {}),
  { now: SAGA_FIXTURE_DEFAULT_TIME },
);
const fixtureStep: Promise<void> = paymentFixture.whenCommandFailed(
  SagaPlaced({ orderId: 'o', quantity: 1 }),
  'DENIED',
);
// @ts-expect-error a reason outside the failure reasons does not type-check
void paymentFixture.whenCommandFailed(SagaPlaced({ orderId: 'o', quantity: 1 }), 'BROKEN');
void fixtureStep;

const PlaceOrder = message('orders.PlaceOrder', {
  version: 2,
  shape: t.object({
    orderId: t.string(),
    quantity: t.integer(),
    note: t.nullable(t.string()),
    tags: t.array(t.string()),
    attributes: t.map(t.string()),
    placedAt: t.timestamp(),
    address: t.object({ street: t.string(), zip: t.nullable(t.string()) }),
    priority: t.enum(['low', 'normal', 'high']),
    extra: t.anyJson(),
    express: t.optional(t.boolean()),
  }),
});

type Order = t.Infer<typeof PlaceOrder>;

const order: Order = {
  orderId: 'o-1',
  quantity: 2,
  note: null,
  tags: ['a'],
  attributes: { colour: 'red' },
  placedAt: new Date(),
  address: { street: 'Main', zip: null },
  priority: 'high',
  extra: { nested: [1, true, null] },
  express: true,
};

// note and address.zip are nullable, and therefore optional in the generated schema.
const minimal: Order = {
  orderId: 'o-1',
  quantity: 2,
  tags: [],
  attributes: {},
  placedAt: new Date(),
  address: { street: 'Main' },
  priority: 'low',
  extra: null,
};

// The callable accepts and returns the inferred type.
const built: Order = PlaceOrder(minimal);

// t.Infer also accepts a shape directly.
const fromShape: t.Infer<typeof PlaceOrder.shape> = minimal;
const backToOrder: Order = fromShape;

// @ts-expect-error the enum is its literal union
const badPriority: Order = { ...minimal, priority: 'urgent' };
// @ts-expect-error a timestamp is a Date, not a string
const badDate: Order = { ...minimal, placedAt: '2026-01-01T00:00:00Z' };
// @ts-expect-error an integer is a number, not a bigint
const badInteger: Order = { ...minimal, quantity: 3n };
// @ts-expect-error any-JSON is a JSON value, not a Date
const badAny: Order = { ...minimal, extra: new Date() };
// @ts-expect-error a required field cannot be omitted
const missingRequired: Order = {
  quantity: 1,
  tags: [],
  attributes: {},
  placedAt: new Date(),
  address: { street: 's' },
  priority: 'low',
  extra: null,
};

const All = message('t.All', {
  shape: t.object({
    string: t.string(),
    integer: t.integer(),
    number: t.number(),
    boolean: t.boolean(),
    timestamp: t.timestamp(),
    uuid: t.uuid(),
    bytes: t.bytes(),
    array: t.array(t.integer()),
    set: t.set(t.string()),
    map: t.map(t.boolean()),
    enum: t.enum(['a', 'b']),
    nested: t.object({ x: t.string(), y: t.nullable(t.number()) }),
    any: t.anyJson(),
    nullable: t.nullable(t.string()),
    optional: t.optional(t.string()),
  }),
});

const all: t.Infer<typeof All> = {
  string: 's',
  integer: 1,
  number: 1.5,
  boolean: true,
  timestamp: new Date(),
  uuid: '12345678-1234-5678-1234-567812345678',
  bytes: new Uint8Array(),
  array: [1, 2],
  set: new Set(['a']),
  map: { a: true },
  enum: 'a',
  nested: { x: 'x' },
  any: { anything: [1, null] },
  nullable: null,
};

const OrderReceipt = message('orders.OrderReceipt', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});

const app = new App({ serviceName: 'orders-service' });

const adapterOptions: IdempotencyOptions<{ orderId: string }> = {
  key: (value, context) => `${value.orderId}:${context.headers['idempotency-key']}`,
  externalIdempotent: true,
};
app.idempotentCommandHandler(
  PlaceOrder,
  OrderReceipt,
  (value) => ({ orderId: value.orderId, total: value.quantity }),
  adapterOptions,
);
app.idempotentEventHandler(SagaPlaced, () => {}, {
  key: (event) => `placed:${event.orderId}:${event.quantity.toFixed()}`,
  processingGroup: 'billing',
  replay: false,
});
const registeredPayment = Payment.start(SagaPlaced, { association: 'orderId' }, () => {});
app.saga(registeredPayment);
app.commandHandler(PlaceOrder, OrderReceipt, async (cmd, ctx) => {
  const orderId: string = cmd.orderId;
  const signal: AbortSignal = ctx.signal;
  const correlationId: string = ctx.correlationId;
  const caller: unknown = ctx.caller;
  void orderId;
  void signal;
  void correlationId;
  void caller;
  // The definition's own call is the compiler-checked reply pattern; the library re-encodes the
  // same value and answers HANDLER_ERROR at run time if a hand-built return does not match.
  return OrderReceipt({ orderId: cmd.orderId, total: cmd.quantity });
});

// A command is never shared: the option is refused at the call site (N-1).
// @ts-expect-error shared is a query handler's option, never a command's
app.commandHandler(PlaceOrder, OrderReceipt, () => OrderReceipt({ orderId: 'o-1', total: 1 }), { shared: true });
app.commandHandler(PlaceOrder, OrderReceipt, () => OrderReceipt({ orderId: 'o-1', total: 1 }), { shared: false });

const checkedReply: { orderId: string; total: number } = OrderReceipt({ orderId: 'o-1', total: 1 });
// @ts-expect-error total is required by the reply definition
const refusedReply = OrderReceipt({ orderId: 'o-1' });

const sent: Promise<{ orderId: string; total: number }> = app.commands.send(PlaceOrder(minimal), OrderReceipt);
const queried: Promise<{ orderId: string; total: number }> = app.queries.send(PlaceOrder(minimal), OrderReceipt);
const settings = settingsFromEnv({ SNODRA_SERVICE_NAME: 'orders-service' });
const instance: string | undefined = settings.instanceId;
const failure = new HandlerError('out of stock', { details: { orderId: 'o-1' } });
const noHandler = new NoHandlerError('orders.PlaceOrder');
const code: 'NO_HANDLER' = noHandler.code;
const failureCode: 'HANDLER_ERROR' | 'UNAUTHENTICATED' | 'PERMISSION_DENIED' | 'INVALID_REQUEST' = failure.code;

void order;
void built;
void backToOrder;
void badPriority;
void badDate;
void badInteger;
void badAny;
void missingRequired;
void all;
void app;
void sent;
void queried;
void instance;
void code;
void failureCode;
void checkedReply;
void refusedReply;

const ListOrders = message('orders.ListOrders', { shape: t.object({ customerId: t.string() }) });
const OrderLine = message('orders.OrderLine', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});
const WatchOrder = message('orders.WatchOrder', { shape: t.object({ orderId: t.string() }) });
const OrderStatus = message('orders.OrderStatus', {
  shape: t.object({ orderId: t.string(), status: t.enum(['placed', 'shipped']) }),
});

app.streamingQueryHandler(ListOrders, OrderLine, async function* (query, ctx) {
  const customerId: string = query.customerId;
  const signal: AbortSignal = ctx.signal;
  void customerId;
  void signal;
  yield OrderLine({ orderId: 'o-1', total: 1 });
});

const lines: AsyncIterableIterator<{ orderId: string; total: number }> = app.queries.stream(
  ListOrders({ customerId: 'c-1' }),
  OrderLine,
);
const gathered: Promise<Gathered<{ orderId: string; total: number }>> = app.queries.scatterGather(
  ListOrders({ customerId: 'c-1' }),
  OrderLine,
);
const subscription: Promise<
  Subscription<{ orderId: string; status: 'placed' | 'shipped' }, { orderId: string; status: 'placed' | 'shipped' }>
> = app.queries.subscribe(WatchOrder({ orderId: 'o-1' }), OrderStatus, OrderStatus);

const updates = app.subscriptionQueryHandler(WatchOrder, { initial: OrderStatus, update: OrderStatus }, async (query) =>
  OrderStatus({ orderId: query.orderId, status: 'placed' }),
);
updates.emit((query) => query.orderId === 'o-1', OrderStatus({ orderId: 'o-1', status: 'shipped' }));
updates.complete((query) => query.orderId === 'o-1');
updates.fail(undefined, new Error('the emitter failed'));
// @ts-expect-error the update is the declared update type
updates.emit(undefined, { orderId: 'o-1', status: 'lost' });

void lines;
void gathered;
void subscription;
void updates;

// The app's public options are reachable from the package root, and a telemetry of its own is one.
const options: AppOptions = { telemetry: undefined };
const configured: AppOptions = options;
export const configuredApp = new App(settingsFromEnv(), configured);

// ---- the events surface: registering a handler, publishing, and the event telemetry ----

const withStores: AppOptions = { store: new MemoryStore(), eventStore: new MemoryEventStore() };
const eventOptions: EventHandlerOptions = { processingGroup: 'billing' };
app.eventHandler(
  PlaceOrder,
  (event, context) => {
    const orderId: string = event.orderId;
    const correlationId: string = context.correlationId;
    void orderId;
    void correlationId;
  },
  eventOptions,
);
const publishOptions: PublishOptions = { key: 'order-1', signal: new AbortController().signal };
const publishing: Promise<void> = app.events.publish(PlaceOrder(minimal), publishOptions);
const consumeOutcome: EventConsumeOutcome = 'handled';
const gauges: Gauges = {
  handlersInFlight: 0,
  connectedHubs: 0,
  outboxCounted: false,
  sagasSampled: false,
  sagasActive: new Map(),
  sagaDispatchPending: 0,
  deadlinesDue: new Map(),
  outboxPending: 0,
  outboxOldestAgeSeconds: 0,
  processors: [],
};
const telemetry: Telemetry = new NoTelemetry();
telemetry.outboxPublished('ok');
telemetry.eventConsumed('default', 'orders.OrderPlaced', consumeOutcome);
telemetry.eventHandled('default', 'orders.OrderPlaced', 0.1);
const countsOutbox: boolean | undefined = telemetry.countsOutbox;
// @ts-expect-error a processor name is a string, never a number
app.eventHandler(PlaceOrder, () => undefined, { processingGroup: 1 });
void withStores;
void publishing;
void gauges;
void countsOutbox;

// ---- the message-store ports: a stub implements every port, as a third-party add-on must ----

type StubInner = { readonly connection: string };

const marker: ProcessedMarker = { id: 'orders.projector:event-1', type: 'orders.Placed', processedAtMs: 1 };
const range: ReplayRange = { source: 'orders.events', segment: '0', start: '0', until: '1' };
const activeError: EventStoreSubscribersActiveError = new EventStoreSubscribersActiveError(['memory-1']);
const activeMembers: readonly string[] = activeError.members;
const activeCode: 'EVENT_STORE_SUBSCRIBERS_ACTIVE' = activeError.code;
void activeMembers;
void activeCode;
const entry: OutboxEntry = {
  id: 'event-1',
  type: 'orders.Placed',
  key: undefined,
  headers: { correlationId: 'correlation-1' },
  payload: new Uint8Array([0x7b, 0x7d]),
  createdAtMs: 1,
  seq: 1,
  attempts: 0,
};
const deadLetterError: DeadLetterError = { type: 'InvalidMessage', message: 'no type header' };
const deadLetter: DeadLetter = {
  id: letterId('orders.projector', 'orders.events', '0', '7'),
  processor: 'orders.projector',
  source: 'orders.events',
  segment: '0',
  position: '7',
  key: undefined,
  eventId: undefined,
  eventType: 'orders.Placed',
  headers: {},
  payload: new Uint8Array(),
  reason: 'HANDLER_FAILED',
  error: deadLetterError,
  blockedBy: undefined,
  attempts: 1,
  parkedAtMs: 1,
  lastAttemptAtMs: 2,
  expireAtMs: 3,
  replay: false,
};
const deadLetterSummary: DeadLetterSummary = {
  id: deadLetter.id,
  key: undefined,
  position: deadLetter.position,
  reason: deadLetter.reason,
  parkedAtMs: deadLetter.parkedAtMs,
};
const parked: Parked = 'new';
const reason: DeadLetterReason = deadLetter.reason;
const operation: ControlOperation = { id: 'reset-1', kind: RESET_KIND, leaseUntilMs: 2, preparedAtMs: 1 };
const controlState: ProcessorControlState = {
  processor: 'orders.projector',
  paused: false,
  pausedAtMs: undefined,
  pausedBy: undefined,
  operation: undefined,
  replay: [range],
  updatedAtMs: 1,
};
const locked: Locked = { taken: false, holder: operation };
const externalStatus: ExternalCallStatus = 'IN_PROGRESS';
const externalCall: ExternalCall = {
  key: 'orders.Placed:event-1',
  status: externalStatus,
  reply: undefined,
  error: undefined,
  attempts: 1,
  updatedAtMs: 1,
  leaseUntilMs: 2,
  owner: 'call-1',
};
const association: Association = { key: 'orderId', value: 'o-1' };
const saga: SagaDocument = {
  id: 'saga-1',
  type: 'orders.Fulfilment',
  state: '{}',
  associations: [association],
  startKey: 'orders.Fulfilment|orderId=o-1',
  ended: false,
  endedAtMs: undefined,
  version: 1,
  createdAtMs: 1,
  updatedAtMs: 1,
};
const dispatchKind: DispatchKind = 'EVENT';
const failureReason: FailureReason = 'NO_HANDLER';
const dispatch: SagaDispatchDocument = {
  id: 'saga-1:1',
  sagaId: saga.id,
  seq: 1,
  kind: dispatchKind,
  type: 'orders.Ship',
  payload: '{}',
  headers: {},
  routingKey: undefined,
  createdAtMs: 1,
  dispatchedAtMs: undefined,
  attempts: 0,
  nextAttemptAtMs: undefined,
  failedAtMs: undefined,
  failureReason: undefined,
  failureMessage: undefined,
  noticePending: undefined,
  noticeAttempts: undefined,
  noticeNextAtMs: undefined,
};
const dispatchFailure: DispatchFailure = {
  attempts: 1,
  reason: failureReason,
  message: 'none',
  failedAtMs: 2,
  noticeAtMs: undefined,
};
const deadlineStatus: DeadlineStatus = 'SCHEDULED';
const deadline: DeadlineDocument = {
  id: 'deadline-1',
  sagaType: saga.type,
  sagaId: saga.id,
  name: 'ship-by',
  payload: undefined,
  payloadType: undefined,
  dueAtMs: 2,
  status: deadlineStatus,
  claimedBy: undefined,
  claimedUntilMs: undefined,
  finishedAtMs: undefined,
  correlationId: undefined,
};
const sagaFailure: SagaFailureDocument = {
  id: 'orders.Fulfilment:event-1',
  sagaType: saga.type,
  eventId: 'event-1',
  eventType: 'orders.Placed',
  payload: '{}',
  headers: {},
  error: 'the handler failed',
  attempts: 5,
  firstFailedAtMs: 1,
  lastFailedAtMs: 2,
};

class StubOutbox implements OutboxStore {
  async append(_entry: OutboxEntry, _tx?: Tx): Promise<void> {}
  async appendNow(_entry: OutboxEntry): Promise<void> {}
  async claim(_owner: string, _leaseMs: number, _limit: number): Promise<readonly OutboxEntry[]> {
    return [entry];
  }
  async markSent(_ids: readonly string[]): Promise<void> {}
  async markAttemptFailed(_id: string, _error: string): Promise<void> {}
  async markFailed(_id: string, _error: string): Promise<void> {}
  async purge(_sentBeforeMs: number): Promise<number> {
    return 0;
  }
  async pending(): Promise<number> {
    return 0;
  }
  async oldestPending(): Promise<number | undefined> {
    return undefined;
  }
  onAppend(_wake: () => void): () => void {
    return () => {};
  }
}

class StubProcessed implements ProcessedStore {
  async record(_marker: ProcessedMarker, _tx?: Tx): Promise<boolean> {
    return true;
  }
  async exists(_id: string): Promise<boolean> {
    return false;
  }
  async deleteMarkers(_processor: string, _ranges: readonly ReplayRange[]): Promise<number> {
    return 0;
  }
  async purge(_beforeMs: number): Promise<number> {
    return 0;
  }
}

class StubDeadLetters implements DeadLetterStore {
  async park(_letter: DeadLetter): Promise<Parked> {
    return 'already';
  }
  async head(_processor: string, _key: string): Promise<string | undefined> {
    return undefined;
  }
  async earlier(_processor: string, _key: string, _position: string): Promise<string | undefined> {
    return undefined;
  }
  async parkedKeys(_processor: string, _source: string, _segments: readonly string[]): Promise<ReadonlySet<string>> {
    return new Set();
  }
  async get(_id: string): Promise<DeadLetter | undefined> {
    return deadLetter;
  }
  async list(_processor?: string, _limit?: number): Promise<readonly DeadLetter[]> {
    return [deadLetter];
  }
  async summaries(_processor: string): Promise<readonly DeadLetterSummary[]> {
    return [deadLetterSummary];
  }
  async count(_processor?: string): Promise<number> {
    return 1;
  }
  async delete(_id: string): Promise<boolean> {
    return true;
  }
  async deleteIn(_id: string, _tx?: Tx): Promise<boolean> {
    return true;
  }
  async recordFailure(_id: string, _error: DeadLetterError, _nowMs: number): Promise<boolean> {
    return true;
  }
}

class StubControl implements ProcessorControlStore {
  async get(_processor: string): Promise<ProcessorControlState> {
    return controlState;
  }
  async setPaused(_processor: string, _paused: boolean, _by: string, _nowMs: number): Promise<void> {}
  async lock(_processor: string, _operation: string, _leaseUntilMs: number, _nowMs: number): Promise<Locked> {
    return locked;
  }
  async extend(_processor: string, _operation: string, _leaseUntilMs: number, _nowMs: number): Promise<boolean> {
    return true;
  }
  async release(_processor: string, _operation: string, _nowMs: number): Promise<boolean> {
    return true;
  }
  async expire(_processor: string, _operation: string, _nowMs: number): Promise<boolean> {
    return false;
  }
  async setReplay(_processor: string, _ranges: readonly ReplayRange[], _nowMs: number): Promise<void> {}
  async removeRange(_processor: string, _replayRange: ReplayRange, _nowMs: number): Promise<boolean> {
    return true;
  }
}

class StubExternal implements ExternalCallStore {
  async insert(_call: ExternalCall): Promise<boolean> {
    return true;
  }
  async find(_key: string): Promise<ExternalCall | undefined> {
    return externalCall;
  }
  async takeOver(
    _seen: ExternalCall,
    _owner: string,
    _leaseUntilMs: number,
    _nowMs: number,
  ): Promise<ExternalCall | undefined> {
    return externalCall;
  }
  async expire(_seen: ExternalCall, _nowMs: number): Promise<boolean> {
    return true;
  }
  async succeed(_key: string, _owner: string, _reply: string, _nowMs: number): Promise<boolean> {
    return true;
  }
  async fail(_key: string, _owner: string, _error: string, _nowMs: number): Promise<boolean> {
    return true;
  }
  async markUnknown(_key: string, _owner: string, _nowMs: number): Promise<boolean> {
    return true;
  }
  async reset(_key: string, _owner: string): Promise<boolean> {
    return true;
  }
}

class StubSagaRepository implements SagaRepository {
  async findById(_sagaId: string, _tx?: Tx): Promise<SagaDocument | undefined> {
    return saga;
  }
  async findLive(_type: string, _key: string, _value: string, _tx?: Tx): Promise<readonly SagaDocument[]> {
    return [saga];
  }
  async insert(_saga: SagaDocument, _tx?: Tx): Promise<void> {}
  async update(_saga: SagaDocument, _expectedVersion: number, _tx?: Tx): Promise<boolean> {
    return true;
  }
  async countLiveByType(): Promise<Readonly<Record<string, number>>> {
    return { 'orders.Fulfilment': 1 };
  }
}

class StubDispatch implements SagaDispatchStore {
  async record(_entries: readonly SagaDispatchDocument[], _tx?: Tx): Promise<void> {}
  async dueSagas(_nowMs: number, _exceptSagas: readonly string[], _limit: number): Promise<readonly string[]> {
    return [saga.id];
  }
  async nextPending(_sagaId: string): Promise<SagaDispatchDocument | undefined> {
    return dispatch;
  }
  async markDispatched(_entryId: string, _nowMs: number, _tx?: Tx): Promise<void> {}
  async scheduleRetry(_entryId: string, _attempts: number, _nextAttemptAtMs: number): Promise<void> {}
  async markFailed(_entryId: string, _failure: DispatchFailure): Promise<void> {}
  async claimDueNotice(_nowMs: number, _reserveUntilMs: number): Promise<SagaDispatchDocument | undefined> {
    return dispatch;
  }
  async clearNotice(_entryId: string): Promise<void> {}
  async scheduleNoticeRetry(_entryId: string, _noticeAttempts: number, _nextAtMs: number): Promise<void> {}
  async claimLease(_sagaId: string, _owner: string, _nowMs: number, _untilMs: number): Promise<boolean> {
    return true;
  }
  async renewLease(_sagaId: string, _owner: string, _untilMs: number): Promise<boolean> {
    return true;
  }
  async releaseLease(_sagaId: string, _owner: string): Promise<void> {}
  async pending(): Promise<number> {
    return 0;
  }
}

class StubDeadlines implements DeadlineStore {
  async insert(_deadline: DeadlineDocument, _tx?: Tx): Promise<void> {}
  async findScheduled(_deadlineId: string, _tx?: Tx): Promise<DeadlineDocument | undefined> {
    return deadline;
  }
  async cancel(_sagaId: string, _deadlineId: string, _nowMs: number, _tx?: Tx): Promise<void> {}
  async cancelByName(_sagaId: string, _name: string, _nowMs: number, _tx?: Tx): Promise<void> {}
  async cancelAll(_sagaId: string, _nowMs: number, _tx?: Tx): Promise<void> {}
  async markFired(_deadlineId: string, _nowMs: number, _tx?: Tx): Promise<boolean> {
    return true;
  }
  async claimDue(_owner: string, _nowMs: number, _claimedUntilMs: number): Promise<DeadlineDocument | undefined> {
    return deadline;
  }
  async countOverdueByName(_nowMs: number): Promise<Readonly<Record<string, number>>> {
    return { 'ship-by': 1 };
  }
}

class StubFailures implements FailureStore {
  async find(_failureId: string, _tx?: Tx): Promise<SagaFailureDocument | undefined> {
    return sagaFailure;
  }
  async save(_failure: SagaFailureDocument, _tx?: Tx): Promise<void> {}
  async delete(_failureId: string, _tx?: Tx): Promise<boolean> {
    return true;
  }
  async failedAgain(_failureId: string, _error: string, _attempts: number, _nowMs: number, _tx?: Tx): Promise<boolean> {
    return true;
  }
  async list(_sagaType?: string, _tx?: Tx): Promise<readonly SagaFailureDocument[]> {
    return [sagaFailure];
  }
}

class StubSagaMarkers implements SagaMarkerStore {
  async exists(_markerId: string, _tx?: Tx): Promise<boolean> {
    return false;
  }
  async insert(_markerId: string, _type: string, _nowMs: number, _tx?: Tx): Promise<void> {}
}

class StubStore implements MessageStore<StubInner> {
  readonly name = 'stub';
  readonly outbox = new StubOutbox();
  readonly processed = new StubProcessed();
  readonly deadLetters = new StubDeadLetters();
  readonly control = new StubControl();
  readonly external = new StubExternal();
  readonly sagas: SagaStores = {
    sagas: new StubSagaRepository(),
    dispatch: new StubDispatch(),
    deadlines: new StubDeadlines(),
    failures: new StubFailures(),
    markers: new StubSagaMarkers(),
  };

  async transaction<Result>(body: (tx: Tx<StubInner>) => Promise<Result>): Promise<Result> {
    const bound = currentTransaction<StubInner>();
    if (bound !== undefined) {
      return body(bound);
    }
    return body(await this.begin());
  }
  async begin(): Promise<Tx<StubInner>> {
    return { inner: { connection: 'stub' }, isNone: false };
  }
  async commit(_tx: Tx<StubInner>): Promise<void> {}
  async rollback(_tx: Tx<StubInner>): Promise<void> {}
  plain(): Tx<StubInner> {
    return NO_TRANSACTION;
  }
}

class StubLifecycleStore extends StubStore implements StoreLifecycle {
  useClock(_clock: () => number): void {}
  async initSchema(): Promise<void> {}
  async checkSchema(): Promise<void> {}
  async background(_signal: AbortSignal): Promise<void> {}
}

const store: MessageStore<StubInner> = new StubStore();
const transactions: Transactions<StubInner> = store;
const outboxPort: OutboxStore = store.outbox;
const processedPort: ProcessedStore = store.processed;
const processedEvents: ProcessedEvents = store.processed;
const deadLettersPort: DeadLetterStore = store.deadLetters;
const controlPort: ProcessorControlStore = store.control;
const externalPort: ExternalCallStore = store.external;
const sagaPorts: SagaStores = store.sagas;
const storeName: string = store.name;
const plain: Tx<StubInner> = store.plain();
const plainIsNone: boolean = plain.isNone;
const plainInner: StubInner | undefined = plain.inner;
const noneIsNone: boolean = NO_TRANSACTION.isNone;
const noneInner: undefined = NO_TRANSACTION.inner;
const current: Tx<StubInner> | undefined = currentTransaction<StubInner>();
const ran: number = runInTransaction(plain, () => 1);
const recorded: Promise<boolean> = processedPort.record(marker, NO_TRANSACTION);
const claimed: Promise<readonly OutboxEntry[]> = outboxPort.claim('relay-1', 120_000, 100);
const markers: Promise<number> = processedPort.deleteMarkers('orders.projector', [range]);
const listed: Promise<readonly DeadLetter[]> = deadLettersPort.list(undefined, 10);
const state: Promise<ProcessorControlState> = controlPort.get('orders.projector');
const call: Promise<ExternalCall | undefined> = externalPort.find(externalCall.key);
const sagas: Promise<readonly SagaDocument[]> = sagaPorts.sagas.findLive(saga.type, 'orderId', 'o-1');
const due: Promise<readonly string[]> = sagaPorts.dispatch.dueSagas(1, [], 10);
const fired: Promise<boolean> = sagaPorts.deadlines.markFired(deadline.id, 2);
const failures: Promise<readonly SagaFailureDocument[]> = sagaPorts.failures.list(saga.type);
const markersExist: Promise<boolean> = sagaPorts.markers.exists('saga:orders.Fulfilment:event-1');

const lifecycleStore: MessageStore<StubInner> & StoreLifecycle = new StubLifecycleStore();
const plainStore: MessageStore = new StubStore();
const guarded: MessageStore & StoreLifecycle = isStoreLifecycle(plainStore) ? plainStore : lifecycleStore;

const conflict: MessageStoreConflictError = new MessageStoreConflictError('two writers');
const conflictCode: 'STORE_CONFLICT' = conflict.code;
const invalidMessage: MessageStoreInvalidMessageError = new MessageStoreInvalidMessageError('not an object');
const invalidMessageCode: 'STORE_INVALID_MESSAGE' = invalidMessage.code;
const failedStore: MessageStoreFailedError = new MessageStoreFailedError('unreachable', { cause: new Error('socket') });
const failedStoreCode: 'STORE_FAILED' = failedStore.code;
const unsupported: MessageStoreUnsupportedError = new MessageStoreUnsupportedError('deadLetters');
const unsupportedCode: 'STORE_UNSUPPORTED' = unsupported.code;
const unsupportedFeature: string = unsupported.feature;
const storeError: MessageStoreError = conflict;

const maxErrorChars: number = MAX_ERROR_MESSAGE_CHARS;
const maxPayloadDepth: number = MAX_PAYLOAD_DEPTH;
const resetKind: string = RESET_KIND;
const letter: string = letterId('orders.projector', 'orders.events', '0', '7');
const check: (type: string, payload: Uint8Array) => void = checkOutboxPayload;
void check;

void transactions;
void processedEvents;
void storeName;
void plainIsNone;
void plainInner;
void noneIsNone;
void noneInner;
void current;
void ran;
void recorded;
void claimed;
void markers;
void listed;
void state;
void call;
void sagas;
void due;
void fired;
void failures;
void markersExist;
void guarded;
void conflictCode;
void invalidMessageCode;
void failedStoreCode;
void unsupportedCode;
void unsupportedFeature;
void storeError;
void maxErrorChars;
void maxPayloadDepth;
void resetKind;
void letter;
void parked;
void reason;
void locked;
void association;
void dispatchFailure;

// ---- the event-store ports: the same stub check, so the whole level-2 surface compiles ----

class StubSubscription implements EventStoreSubscription {
  async next(): Promise<SubscriptionEvent> {
    return assignedEvent;
  }
  async ack(_segment: string, _position: string): Promise<void> {}
  async redeliver(_segment: string, _position: string): Promise<void> {}
  pause(): void {}
  resume(): void {}
  segments(): readonly SegmentStatus[] {
    return [{ segment: '0', position: '0', committed: '0', head: '1', lag: 1 }];
  }
  takeError(): string | undefined {
    return undefined;
  }
  async close(): Promise<void> {}
}

class StubAdmin implements EventStoreAdmin {
  async members(): Promise<readonly string[]> {
    return ['memory-1'];
  }
  async plan(_target: ResetTarget): Promise<readonly ReplayRange[]> {
    return [range];
  }
  async apply(_ranges: readonly ReplayRange[]): Promise<void> {}
}

class StubEventStore implements EventStore {
  readonly name = 'stub';
  readonly capabilities: ReadonlySet<Capability> = new Set(['lag', 'native-dead-letter']);
  supports(capability: Capability): boolean {
    return this.capabilities.has(capability);
  }
  async publish(_event: OutgoingEvent): Promise<void> {}
  async subscribe(_spec: SubscriptionSpec): Promise<EventStoreSubscription> {
    return new StubSubscription();
  }
  admin(_spec: SubscriptionSpec): EventStoreAdmin {
    return new StubAdmin();
  }
  compare(_a: string, _b: string): number {
    return 0;
  }
}

const spec: SubscriptionSpec = { name: 'orders.projector', source: 'orders.events' };
const assignedEvent: Assigned = { kind: 'assigned', segments: ['0'] };
const revokedEvent: Revoked = { kind: 'revoked', segments: ['0'] };
const deliveryEvent: Delivery = {
  kind: 'delivery',
  segment: '0',
  position: '0',
  key: undefined,
  headers: {},
  payload: new Uint8Array(),
  timestampMs: 1,
};
const outgoing: OutgoingEvent = {
  source: spec.source,
  id: 'event-1',
  type: 'orders.Placed',
  key: 'order-1',
  headers: {},
  payload: new Uint8Array(),
};
const subscriptionEvent: SubscriptionEvent = deliveryEvent;
const otherSubscriptionEvent: SubscriptionEvent = assignedEvent;
const thirdSubscriptionEvent: SubscriptionEvent = revokedEvent;
const target: ResetTarget = { kind: 'positions', positions: [{ segment: '0', position: '1' }] };
const eventStore: EventStore = new StubEventStore();
const subscribing: Promise<EventStoreSubscription> = eventStore.subscribe(spec);
const admin: EventStoreAdmin = eventStore.admin(spec);
const supported: boolean = eventStore.supports('lag');
const ordered: number = eventStore.compare('9', '10');
const capabilities: ReadonlySet<Capability> = eventStore.capabilities;
const published: Promise<void> = eventStore.publish(outgoing);
const planned: Promise<readonly ReplayRange[]> = admin.plan(target);

void subscriptionEvent;
void otherSubscriptionEvent;
void thirdSubscriptionEvent;
void subscribing;
void supported;
void ordered;
void capabilities;
void published;
void planned;

// The conformance kit's subpath: the types a third-party add-on compiles against.
const kit: EventStoreKit = { source: 'conformance.events', open: () => eventStore, markers: processedEvents };
const checks: readonly EventStoreCheck[] = EVENT_STORE_CHECKS;
const conformance: Promise<void> = runEventStoreConformance(kit, { level: 2 });
const atLevelThree: Promise<void> = runEventStoreConformance(kit, { level: 3 });
const alone: Promise<void> = EVENT_STORE_CHECKS[0]?.run(kit) ?? Promise.resolve();
const levelThreeChecks: readonly EventStoreCheck[] = EVENT_STORE_L3_CHECKS;
const aLevelThreeCheck: Promise<void> = EVENT_STORE_L3_CHECKS[0]?.run(kit) ?? Promise.resolve();
void kit;
void checks;
void conformance;
void atLevelThree;
void alone;
void levelThreeChecks;
void aLevelThreeCheck;

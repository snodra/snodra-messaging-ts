import {
  App,
  type AppOptions,
  type Gathered,
  HandlerError,
  message,
  NoHandlerError,
  type Subscription,
  settingsFromEnv,
  t,
} from '../src/index.js';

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

const app = new App({ service: 'orders-service' });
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

const sent: Promise<{ orderId: string; total: number }> = app.send(PlaceOrder(minimal), OrderReceipt);
const queried: Promise<{ orderId: string; total: number }> = app.query(PlaceOrder(minimal), OrderReceipt);
const settings = settingsFromEnv({ SNODRA_SERVICE_NAME: 'orders-service' });
const instance: string | undefined = settings.instance;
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

app.streamHandler(ListOrders, OrderLine, async function* (query, ctx) {
  const customerId: string = query.customerId;
  const signal: AbortSignal = ctx.signal;
  void customerId;
  void signal;
  yield OrderLine({ orderId: 'o-1', total: 1 });
});

const lines: AsyncIterableIterator<{ orderId: string; total: number }> = app.stream(
  ListOrders({ customerId: 'c-1' }),
  OrderLine,
);
const gathered: Promise<Gathered<{ orderId: string; total: number }>> = app.gather(
  ListOrders({ customerId: 'c-1' }),
  OrderLine,
);
const subscription: Promise<
  Subscription<{ orderId: string; status: 'placed' | 'shipped' }, { orderId: string; status: 'placed' | 'shipped' }>
> = app.subscribe(WatchOrder({ orderId: 'o-1' }), OrderStatus, OrderStatus);

const updates = app.subscriptionHandler(WatchOrder, { initial: OrderStatus, update: OrderStatus }, async (query) =>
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

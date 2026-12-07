/**
 * An orders service that publishes an event from a command and projects it in an event handler.
 *
 * The command writes no database row itself: the outbox entry of `orders.OrderPlaced` is the only
 * state it writes, and the event handler in the `projections` processor projects it.
 * `orders.GetOrder` answers what the projection holds. Both stores are in memory here, so the
 * example runs with no infrastructure; a real service replaces them with its own database and
 * broker, keeping the same handlers.
 */

import {
  App,
  type AppOptions,
  type AppSettings,
  type AppSettingsInput,
  type EventStore,
  MemoryEventStore,
  MemoryStore,
  type MessageStore,
  message,
  settingsFromEnv,
  t,
} from 'snodra-messaging';

/** The name the example registers as unless `SNODRA_SERVICE_NAME` says otherwise. */
export const SERVICE = 'orders-service';

/**
 * The processor the event handler runs in: its subscription is `<service>.projections`, its
 * processed-event markers are its own, and one event type handled in another processor reaches
 * both.
 */
export const PROCESSOR = 'projections';

/** A customer orders something. */
export const PlaceOrder = message('orders.PlaceOrder', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});

/** The reply of `PlaceOrder`: the command's only lasting result is the event it records. */
export const OrderAccepted = message('orders.OrderAccepted', { shape: t.object({}) });

/** The event the command records: it states what happened, and other services may handle it too. */
export const OrderPlaced = message('orders.OrderPlaced', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});

/** A question over what the event handler projected. */
export const GetOrder = message('orders.GetOrder', { shape: t.object({ orderId: t.string() }) });

/** The answer of `GetOrder`. */
export const Order = message('orders.Order', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});

/** What the event handler has projected: the read model of the example. */
export class Projection {
  /** The total of every placed order, by order id. */
  readonly totals = new Map<string, number>();
}

/**
 * The seams a test supplies: its own stores, and the dial of the scripted hub. A real service
 * passes none of them.
 */
export interface ServiceOptions {
  readonly store?: MessageStore;
  readonly eventStore?: EventStore;
  /** Opens the stream to one hub target; the tests pass the scripted hub's client. */
  readonly dial?: (target: string) => unknown;
}

/**
 * The settings from the `SNODRA_*` environment, with the example's service name when the
 * environment names none. Every other variable, the hub address and `SNODRA_SERVER_ENABLED`
 * among them, is read as the library reads it.
 */
export function settingsFromEnvironment(env: NodeJS.ProcessEnv = process.env): AppSettings {
  const named = env.SNODRA_SERVICE_NAME?.trim();
  return settingsFromEnv(named === undefined || named === '' ? { ...env, SNODRA_SERVICE_NAME: SERVICE } : env);
}

/**
 * The orders service, on the in-memory stores, and the projection it fills.
 *
 * `settings` defaults to the environment, `projection` to an empty one, and `options` is the
 * test's seam; a real service calls `build()` and `app.run()`.
 */
export function build(
  settings: AppSettingsInput = settingsFromEnvironment(),
  projection: Projection = new Projection(),
  options: ServiceOptions = {},
): { app: App; projection: Projection } {
  const appOptions: AppOptions & { readonly dial?: (target: string) => unknown } = {
    store: options.store ?? new MemoryStore(),
    eventStore: options.eventStore ?? new MemoryEventStore(),
    ...(options.dial === undefined ? {} : { dial: options.dial }),
  };
  const app = new App(settings, appOptions);

  app.commandHandler(PlaceOrder, OrderAccepted, async (command) => {
    // The event is appended to the outbox in the command's transaction, so it is published only
    // if this handler succeeds. A command that writes its own rows writes both in one store
    // transaction, so neither the data nor the event is lost.
    await app.publish(OrderPlaced({ orderId: command.orderId, total: command.total }), { key: command.orderId });
    return OrderAccepted({});
  });

  app.eventHandler(
    OrderPlaced,
    (event) => {
      // At least once: a redelivery is skipped by the event's stage-1 marker, so the projection is
      // written exactly once.
      projection.totals.set(event.orderId, event.total);
    },
    { processor: PROCESSOR },
  );

  app.queryHandler(GetOrder, Order, (query) => {
    return Order({ orderId: query.orderId, total: projection.totals.get(query.orderId) ?? 0 });
  });

  return { app, projection };
}

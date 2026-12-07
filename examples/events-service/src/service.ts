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
  MemoryEventStore,
  MemoryStore,
  message,
  settingsFromEnv,
  t,
} from 'snodra-messaging';
import type { Clock } from '../../../packages/snodra-messaging/dist/internal/clock.js';
import type { HubStream } from '../../../packages/snodra-messaging/dist/internal/transport.js';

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
 * The seams a test supplies, and the telemetry a real service may too.
 *
 * `clock` and `dial` are the library's internal seams (`Clock`, `HubStream`), named here so the
 * example's tests run its timers and its transport without real time or a listening hub. They are
 * not part of a real service and are kept out of the README's "What to look at".
 */
export interface ServiceOptions extends AppOptions {
  /** @internal Runs the app's timers without real time; the tests pass the library's fake clock. */
  readonly clock?: Clock;
  /** @internal Opens the stream to one hub target; the tests pass the scripted hub's client. */
  readonly dial?: (target: string) => HubStream;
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
 * `settings` defaults to the environment, `projection` to an empty one, and `options` carries the
 * stores and telemetry (and the tests' seams); `main.ts` shows the start/serve/stop lifecycle.
 */
export function build(
  settings: AppSettingsInput = settingsFromEnvironment(),
  projection: Projection = new Projection(),
  options: ServiceOptions = {},
): { app: App; projection: Projection } {
  const appOptions: ServiceOptions = {
    store: options.store ?? new MemoryStore(),
    eventStore: options.eventStore ?? new MemoryEventStore(),
    ...(options.telemetry === undefined ? {} : { telemetry: options.telemetry }),
    ...(options.clock === undefined ? {} : { clock: options.clock }),
    ...(options.dial === undefined ? {} : { dial: options.dial }),
  };
  const app = new App(settings, appOptions);

  app.commandHandler(PlaceOrder, OrderAccepted, async (command) => {
    // The outbox append is its own transaction here: in memory the event is published even if this
    // handler fails afterwards. A command that writes its own rows opens one `store.transaction()`
    // and publishes inside it, so the rows and the event commit together (or neither does).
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

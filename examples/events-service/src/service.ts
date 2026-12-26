/**
 * An orders service that publishes an event from a command and projects it in an event handler.
 *
 * The command writes no database row itself: the outbox entry of `orders.OrderPlaced` is the only
 * state it writes, and the event handler in the `projections` processor projects it. A second
 * processor, `notifications`, delivers the same events and never fails: pausing or resetting one
 * processor leaves the other alone. `orders.GetOrder` answers what the projection holds. Both
 * stores are in memory here, so the example runs with no infrastructure; a real service replaces
 * them with its own database and broker, keeping the same handlers.
 *
 * The example also shows the level-3 processor control: `app.processorControl.pause`, and a reset handler
 * that clears the projection a reset's replay rebuilds. A poisoned event parks a dead letter at the
 * operator's hand. See the README's walkthrough.
 */

import {
  App,
  type AppOptions,
  type AppSettings,
  type AppSettingsInput,
  MemoryEventStore,
  MemoryStore,
  message,
  type Notice,
  type ResetContext,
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

/** The second processor: it delivers notifications for the same events and never fails. */
export const NOTIFICATIONS = 'notifications';

// snippet:begin message-types
/** A customer orders something. */
export const PlaceOrder = message('orders.PlaceOrder', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});

/** The reply of `PlaceOrder`: the command's only lasting result is the event it records. */
export const OrderAccepted = message('orders.OrderAccepted', { shape: t.object({}) });

/**
 * The event the command records: it states what happened, and other services may handle it too.
 *
 * `poison` is the example's operator demo: an event published with it set fails its `projections`
 * handler until an operator allows the order, so the dead letters, the retry and the pause have
 * something to act on. A real event carries no such flag.
 */
export const OrderPlaced = message('orders.OrderPlaced', {
  shape: t.object({ orderId: t.string(), total: t.integer(), poison: t.optional(t.boolean()) }),
});
// snippet:end

/** A question over what the event handler projected. */
export const GetOrder = message('orders.GetOrder', { shape: t.object({ orderId: t.string() }) });

/** The answer of `GetOrder`. */
export const Order = message('orders.Order', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});

/**
 * The app's `onNotice` callback: what a hub with the snodra-catalog add-on says about a contract
 * this service uses. The library already warns about it and counts it; this is the service's own
 * reaction.
 */
// snippet:begin notice-callback
export function onNotice(notice: Notice): void {
  if (notice.kind === 'deprecated') {
    console.warn(`${notice.type} v${notice.payloadVersion} is deprecated: ${notice.message}`);
    if (notice.retireAt !== null) {
      // null: no retirement date
      console.warn(`it retires at ${notice.retireAt.toISOString()}`);
    }
  }
}
// snippet:end

/** What the event handlers have projected: the read model of the example. */
export class Projection {
  /** The total of every placed order, by order id. */
  readonly totals = new Map<string, number>();
  /**
   * The order ids whose poison event the operator allowed: a dead-letter retry runs the handler
   * again, and with the id here it projects the order instead of failing.
   */
  readonly allowed = new Set<string>();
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

/** What `build()` returns: the app, the read model and what the processors did with the events. */
export interface Service {
  readonly app: App;
  /** What the `projections` handler has projected. */
  readonly projection: Projection;
  /** The order ids the `notifications` processor delivered, in delivery order. */
  readonly notifications: string[];
  /** The resets the App's reset handler ran, as they were given to it. */
  readonly resets: ResetContext[];
}

/**
 * The orders service, on the in-memory stores, and the projection it fills.
 *
 * `settings` defaults to the environment, `projection` to an empty one, and `options` carries the
 * stores and telemetry (and the tests' seams); `main.ts` shows the start/serve/shutdown lifecycle.
 */
export function build(
  settings: AppSettingsInput = settingsFromEnvironment(),
  projection: Projection = new Projection(),
  options: ServiceOptions = {},
): Service {
  const appOptions: ServiceOptions = {
    store: options.store ?? new MemoryStore(),
    eventStore: options.eventStore ?? new MemoryEventStore(),
    onNotice: options.onNotice ?? onNotice,
    ...(options.telemetry === undefined ? {} : { telemetry: options.telemetry }),
    ...(options.clock === undefined ? {} : { clock: options.clock }),
    ...(options.dial === undefined ? {} : { dial: options.dial }),
  };
  const app = new App(settings, appOptions);
  const notifications: string[] = [];
  const resets: ResetContext[] = [];

  // snippet:begin command-handler
  app.commandHandler(PlaceOrder, OrderAccepted, async (command) => {
    // The outbox append is its own transaction here: in memory the event is published even if this
    // handler fails afterwards. A command that writes its own rows opens one `store.transaction()`
    // and publishes inside it, so the rows and the event commit together (or neither does).
    await app.events.publish(OrderPlaced({ orderId: command.orderId, total: command.total }), { key: command.orderId });
    return OrderAccepted({});
  });
  // snippet:end

  // snippet:begin event-handler
  app.eventHandler(
    OrderPlaced,
    (event) => {
      // At least once: a redelivery is skipped by the event's stage-1 marker, so the projection is
      // written exactly once.
      if (event.poison === true && !projection.allowed.has(event.orderId)) {
        throw new Error(`orders.OrderPlaced ${event.orderId}: the event is poisoned; allow the order before retrying`);
      }
      projection.totals.set(event.orderId, event.total);
    },
    { processingGroup: PROCESSOR },
  );
  // snippet:end

  app.eventHandler(
    OrderPlaced,
    (event) => {
      // A notification is an effect outside the read model: the operator may pause or reset the
      // projections processor without stopping these.
      notifications.push(event.orderId);
    },
    { processingGroup: NOTIFICATIONS },
  );

  app.resetHandler(
    (reset) => {
      // A reset's replay rebuilds the projection from the events: it starts empty.
      resets.push(reset);
      projection.totals.clear();
    },
    { processingGroup: PROCESSOR },
  );

  app.queryHandler(GetOrder, Order, (query) => {
    return Order({ orderId: query.orderId, total: projection.totals.get(query.orderId) ?? 0 });
  });

  return { app, projection, notifications, resets };
}

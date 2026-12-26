<p align="center">
  <img alt="Snodra Messaging for TypeScript mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-ts/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging</h1>

<p align="center">
  The TypeScript library of the Snodra messaging suite: commands, queries, events, sagas and event processors for
  Node.js services, routed by Snodra Server.
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/snodra-messaging"><img alt="npm" src="https://img.shields.io/npm/v/snodra-messaging"></a>
  <a href="https://snodra.damoreira.com/docs/messaging/typescript/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The core of the TypeScript library: message definitions, the `App` with its handlers and calls, the hub client, the
outbox, the event processors, the sagas, the store ports with their in-memory implementations, and the conformance
kits. You write async functions; the `App` registers their types with every hub and keeps the streams, permits,
retries and timeouts.

- **Every query mode**: commands and point queries, scatter-gather, streaming and subscription, with deadlines, routing
  keys and an opt-in retry policy. A command or point query of a type the service handles itself, not shared, is
  answered in-process, and `alwaysRouteThroughHub` sends every command and query through a hub.
- **Message contracts**: `message()` and `t` declare each type, its version and its shape; the library generates the
  JSON Schema and declares the contract of every handled type and consumed event to Snodra Server's schema catalogue.
- **Events through the outbox**, event processors with dead letters, pause, resume and reset, sagas with deadlines,
  idempotent adapters, webhook ingress and partner sources, on the event store and message store add-ons, or on
  `MemoryEventStore` and `MemoryStore`, which serve tests and local runs.
- **The hub connection**: registration, heartbeats, reconnects, flow control and several hubs, with a static token, an
  OAuth2 client-credentials JWT or a client certificate, and guards on handlers against the verified caller.
- **Checked by tests anyone can run**: feature level 4 (sagas) is claimed as of 0.4.0. The conformance runner proves
  level 1; the add-on kits, the cross-language stores interop run and the library's own tests prove levels 2 to 4.
  `snodra-messaging/testing` exports the event-store and message-store kits and the saga fixture.

## Install

```sh
npm install snodra-messaging@0.6.0
```

It needs Node.js 24 or later, is an ECMAScript module with its declarations, and depends only on `@grpc/grpc-js` and
`@bufbuild/protobuf`. The store add-ons and `snodra-messaging-observability` are separate packages of the same
version, each depending on this one pinned to it:
[the add-ons](https://github.com/snodra/snodra-messaging-ts#add-ons).

## A message type

```ts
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
```

`message()` names the type on the wire and gives its version, 1 unless `version` says otherwise; calling the definition
builds and validates a value, and the payload is a JSON object.

## A handler

```ts
app.commandHandler(PlaceOrder, OrderAccepted, async (command) => {
  // The outbox append is its own transaction here: in memory the event is published even if this
  // handler fails afterwards. A command that writes its own rows opens one `store.transaction()`
  // and publishes inside it, so the rows and the event commit together (or neither does).
  await app.events.publish(OrderPlaced({ orderId: command.orderId, total: command.total }), { key: command.orderId });
  return OrderAccepted({});
});
```

`app` is `new App(settings, { store, eventStore })`, with its settings from `settingsFromEnv()` (the `SNODRA_*`
variables). A throw reaches the caller as `RemoteHandlerError` with its message. A caller sends with
`await app.commands.send(PlaceOrder({ orderId: 'o-1', total: 2500 }), OrderAccepted)`.

## An event

The handler above publishes `OrderPlaced` to the outbox; a handler in this service or any other takes it in its
processor:

```ts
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
```

The relay publishes the outbox at least once; the handler's writes and its processed-event marker commit together, so a
redelivered event is skipped. `app.sagaFailures` and `app.processorControl.pause` work the parked saga events and the pause
from the service's own code.

## Documentation

Quick start, configuration, API and testing: <https://snodra.damoreira.com/docs/messaging/typescript/>, with the
[sagas](https://snodra.damoreira.com/docs/messaging/typescript/api/#sagas),
[idempotent adapters](https://snodra.damoreira.com/docs/messaging/typescript/api/#idempotent-adapters),
[webhook ingress](https://snodra.damoreira.com/docs/messaging/typescript/api/#webhook-ingress),
[partner sources](https://snodra.damoreira.com/docs/messaging/typescript/api/#partner-sources), the
[level-4 settings](https://snodra.damoreira.com/docs/messaging/typescript/configuration/#level-4-settings), the
[saga fixture](https://snodra.damoreira.com/docs/messaging/typescript/testing/#testing-sagas) and the
[level-4 evidence](https://snodra.damoreira.com/docs/messaging/typescript/testing/#proving-an-add-on). The hub must be
Snodra Server 0.8 or later (the library speaks the `hub.proto` of 0.10.0; CI tests against 0.10.0). A hub with the
`snodra-catalog` add-on sends notices about a deprecated or incompatible contract: they are warned about, counted and
passed to the app's `onNotice` callback
([Hub notices](https://snodra.damoreira.com/docs/messaging/typescript/api/#hub-notices)). A complete service is
[`examples/events-service`](https://github.com/snodra/snodra-messaging-ts/tree/main/examples/events-service), the code
above on the in-memory stores.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The package's tests need no broker, database or hub; from the workspace root:

```sh
npm run test:core
```

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-ts#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.

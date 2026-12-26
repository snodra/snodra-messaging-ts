# events-service

An orders service on the Snodra TypeScript library. `orders.PlaceOrder` appends `orders.OrderPlaced`
to the outbox; in memory the append is its own transaction, so the event is published even if the
handler fails afterwards. A command that writes its own rows opens one `store.transaction()` and
publishes inside it, so both commit together (or neither does). The relay publishes the event; the
`projections` processor handles it and fills the read model, while the `notifications` processor
delivers the same events and never fails; `orders.GetOrder` answers what the projection holds.
Both stores are the in-memory ones, so the example runs with nothing else. The processor control
(the pause from code, a reset handler and a poisoned event's dead letter) has its own
[walkthrough](#the-operator-walkthrough-processor-control) below.

## Run

From the repository root:

```sh
npm ci
npm run build
SNODRA_SERVER_ENABLED=false node examples/events-service/dist/main.js
```

Without a hub the service answers its own commands and queries in-process. With a hub:

```sh
SNODRA_SERVICE_NAME=orders-service \
  SNODRA_SERVER_ADDRESS=127.0.0.1:7000 \
  node examples/events-service/dist/main.js
```

Stop it with SIGTERM or SIGINT. The `SNODRA_*` variables are the library's; the service name
defaults to `orders-service`.

## Test

```sh
npm run build && node --test examples/events-service/tests/service.test.mjs
```

The tests start the service on the in-memory stores, drive it without a hub and over the scripted
hub, deliver one event twice to show the processed-event marker, pause the `projections` processor
while the `notifications` processor keeps delivering, park a poisoned event as a dead letter and
retry it, and run a reset whose replay rebuilds the projection.

## The operator walkthrough (processor control)

The example carries a second processor, `notifications`, beside the `projections` one, and a
`poison` flag on `orders.OrderPlaced`. Together they give pause, reset and a dead-letter retry
something to act on, in the same shapes the hub's control requests use (the dashboard and the
event browser drive a real hub's; this walkthrough shows the local calls, on the in-memory stores,
so it runs in-process with no infrastructure).

1. **Pause.** `app.processorControl.pause('projections')` writes the pause to the message store, paused by
   `local`, and this instance's consumer stops delivering at once — the `notifications` processor is
   untouched, and a new event still delivers there while the projection waits. The dashboard's
   pause button does the same through the hub (paused by the control id). Every other instance of
   the service follows within its 5 s control poll; `app.processorControl.resume('projections')` clears it.
2. **A poison event and its dead letter.** An event published with
   `poison: true` fails the `projections` handler on purpose — after its attempts the consumer
   parks it in the message store's dead letters (the `INVALID`-shaped demo; the operator sees the
   letter on the dashboard, its error naming the order). The `notifications` processor delivered
   the same event: one processor's failure never touches another.
3. **The retry.** Once the operator allows the order (`projection.allowed.add(orderId)` here — a
   real service would flip a row), the dashboard's retry (the `deadLetterRetry` control request)
   runs the handler again under the letter's marker: the projection gains the order and the letter
   is gone.
4. **Reset.** `app.resetHandler((reset) => …, { processingGroup: 'projections' })` clears the
   projection before the replay rebuilds it: the reset runs it first, before any marker or
   position moves, and then replays from the target (the earliest position here). The handler sees
   the processor, the operation id, the target and the replay ranges.

A real deployment runs the same shapes against a hub: the dashboard's processor page drives the
pause, the reset and the dead-letter retry, and each one reaches this instance as the control
request the tests drive directly.

## How it differs from the other libraries' examples

- The command replies with `orders.OrderAccepted`, an explicit message definition with an empty shape: this
  library's `commandHandler` requires a reply definition (Python answers `None`, Go answers `Empty{}`). The payload is
  `{}` and replies carry no type field, so the name is local to this example.
- The event handler runs in the named `projections` processor (Python and Go use the default processor), so its
  subscription is `orders-service.projections` and it has its own processed-event markers.
- The tests drive the hub through the library's internal dial seam with its in-memory scripted hub; Python's and Go's
  examples use a fake hub that listens on a port. The seam is part of the optional third `build()` argument
  (test-only: its own stores, the clock and the dial); `main.ts` starts the app once and stops it on SIGTERM or SIGINT.
- The tests import the library's in-repo scripted hub and generated codec as fixtures (`tests/scripted-hub.mjs`,
  `dist/hubpb/hub.js`); nothing of the sort is exported publicly, as the other libraries' fake hubs are internal too.

## What to look at

- `src/service.ts`: the message types, the event handlers in the `projections` and `notifications`
  processors, the reset handler that clears the projection, the `onNotice` callback for hub notices, and
  `build()`.
- `src/main.ts`: settings from the environment and the start/serve/stop lifecycle on SIGTERM or SIGINT.

Both stores are in memory and not durable: they are for a local run and a test. A real service
supplies its own database as the message store and its own broker as the event store, with the same
handlers. The in-memory event store warns once that it is not durable (`SNODRA_MEMORY_EVENT_STORE`).

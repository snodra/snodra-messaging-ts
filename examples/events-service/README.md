# events-service

An orders service on the Snodra TypeScript library. `orders.PlaceOrder` appends `orders.OrderPlaced`
to the outbox; in memory the append is its own transaction, so the event is published even if the
handler fails afterwards. A command that writes its own rows opens one `store.transaction()` and
publishes inside it, so both commit together (or neither does). The relay publishes the event; the
`projections` processor handles it and fills the read model; `orders.GetOrder` answers it. Both
stores are the in-memory ones, so the example runs with nothing else.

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
hub, and deliver one event twice to show the processed-event marker.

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

- `src/service.ts`: the message types, the event handler in the `projections` processor, and
  `build()`.
- `src/main.ts`: settings from the environment and the start/serve/stop lifecycle on SIGTERM or SIGINT.

Both stores are in memory and not durable: they are for a local run and a test. A real service
supplies its own database as the message store and its own broker as the event store, with the same
handlers. The in-memory event store warns once that it is not durable (`SNODRA_MEMORY_EVENT_STORE`).

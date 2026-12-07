# events-service

An orders service on the Snodra TypeScript library. `orders.PlaceOrder` appends `orders.OrderPlaced`
to the outbox in the command's transaction; the relay publishes it to the event store; the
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

## What to look at

- `src/service.ts`: the message types, the event handler in the `projections` processor, and
  `build()`.
- `src/main.ts`: settings from the environment and `app.run()`.

Both stores are in memory and not durable: they are for a local run and a test. A real service
supplies its own database as the message store and its own broker as the event store, with the same
handlers. The in-memory event store warns once that it is not durable (`SNODRA_MEMORY_EVENT_STORE`).

# store-interop

The probe service of the cross-language stores interoperability profile
([snodra-conformance](https://github.com/snodra/snodra-conformance)'s `interop/run.sh --profile stores
--stores-level 3`). It is the TypeScript side of the profile's stores subset: the same domain and the
same level-2 and level-3 store commands the Go probe serves.

It runs one App per store family on the library's public API: `kafka` and `rabbitmq` on the in-memory
message store, and `postgres`, `mysql` and `mongo` on the matching database add-on (each with Kafka as
its event store). Every App registers the service `store-interop` with the instance id
`<language>-<family>` and one subscription per family, `<service>.interop-<family>`; a process of
another language that registers the same names shares its Kafka consumer group or its RabbitMQ
Streams single-active-consumer name.

The service answers the profile's level-2 commands (all neutral orders-service shapes):

- `orders.interop.Who` — the instance, language and family that answered;
- `orders.interop.Publish` — append events to the outbox, which the App's relay publishes;
- `orders.interop.PublishRaw` — publish events through the event store directly;
- `orders.interop.State` — the deliveries its consumer recorded (handled or duplicate), the outbox's
  pending count, its processor's control state, the dead letters its store lists, the dead-letter
  events its subscription received, and the processed markers asked about.

and the level-3 processor-control commands:

- `orders.interop.ControlSet` — pause or resume this instance's processor by writing the message
  store's control state directly (`pausedBy` is the driver's `by`), so a pause one language persists
  is read and obeyed by every instance;
- `orders.interop.Poison` — publish one keyed event its handler rejects until `Allow` takes its id;
- `orders.interop.Allow` — let this process's handlers take those ids, so a retry (or the other
  language's service) can handle the record.

The families' dead-letter mode is the profile's: the RabbitMQ family's processor publishes what no
handler can take to `<source>.dlt` and the probe subscribes to that source with its own subscription
name, recording what it delivers header for header (`State`'s `dlt`); every other family parks
letters in its message store (`State`'s `deadLetters`). The instance's `State` reply reports the live
fields its shared document declares: `paused`/`pausedBy`, the reset's `operationId` and open `replay`
ranges, `optedOut` from the handler whose replay is off, and the dead-letter counts.

The probe observes the library's processed-event markers by wrapping the message store's processed
port; the consumer, its transaction and the relay are the library's. The harness starts and stops the
service and creates its topics, streams and databases; it runs with `TS_SRC` or `TS_REF` from
`interop/run.sh`. With `INTEROP_TOPOLOGY=1` the same image is the profile's one-shot init container:
it creates the run's RabbitMQ super streams with `INTEROP_PARTITIONS` partitions through the stream
client the RabbitMQ add-on uses (a library never creates streams).

Tests: `node --test examples/store-interop/tests/*.test.mjs` from the repository root (the settings,
the App per family, the level-2 and level-3 commands and the processor-control surface, on the in-memory stores;
no Docker, no broker, no hub).

# store-interop

The probe service of the cross-language stores interoperability profile
([snodra-conformance](https://github.com/snodra/snodra-conformance)'s `interop/run.sh --profile stores
--stores-level 2`). It is the TypeScript side of the profile's level-2 subset: the same domain and the
same four commands the Go and Python probes serve at level 2.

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
  pending count and the processed markers asked about.

The reply document of `State` is the shared one, so its level-3 fields (`handled`, `optedOut`,
`paused`, the dead letters, the replay ranges) are reported as their zero: level 2 has no processor
control, no dead letters and no replay. A level-2 probe does not report its processors to the hub, so
the profile's control-plane scenarios are not driven against it.

The probe observes the library's processed-event markers by wrapping the message store's processed
port; the consumer, its transaction and the relay are the library's. The harness starts and stops the
service and creates its topics, streams and databases; it runs with `TS_SRC` or `TS_REF` from
`interop/run.sh`. With `INTEROP_TOPOLOGY=1` the same image is the profile's one-shot init container:
it creates the run's RabbitMQ super streams with `INTEROP_PARTITIONS` partitions through the stream
client the RabbitMQ add-on uses (a library never creates streams).

Tests: `node --test examples/store-interop/tests/*.test.mjs` from the repository root (the settings,
the App per family and the four commands, on the in-memory stores; no Docker, no broker, no hub).

# store-interop

The probe service of the cross-language stores interoperability profile
([snodra-conformance](https://github.com/snodra/snodra-conformance)'s `interop/run.sh --profile stores`,
at every `--stores-level`). It is the TypeScript side of the profile: the same domain and the same
level-2 and level-3 store commands the Go probe serves, and the same level-4 saga surface the Go and
Python probes serve, which the profile's level-4 run drives with TypeScript in every role. The level-4
run (39 scenarios with Go, Python and TypeScript, in CI) is part of the evidence for the library's level-4
claim as of 0.4.0.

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

and the level-4 saga commands:

- `orders.interop.SagaPublish` — publish one `orders.interop.SagaStarted` or `SagaAdvanced` event
  (`kind` `started` or `advanced`) through the event store on the driver's key, so that partition's
  owner runs the saga stage;
- `orders.interop.SagaState` — one saga as the shared store holds it, by `sagaId` or by its live
  association `key = value`: `found`, `sagaId`, `type`, the decoded `state`, `version`, `live` (the
  live instances of that association), `ended` and the `associations`;
- `orders.interop.SagaDispatch` — a saga's first pending dispatch entry (`pending`, `entryId`, `seq`,
  `kind`, `type`, `attempts`) and the store's `pendingCount`;
- `orders.interop.SagaLease` — try to take a saga's dispatch lease as another relay would (`taken`);
- `orders.interop.SagaRelease` — release that lease, `released` being proved by a witness claim;
- `orders.interop.SagaNotice` — how many times this instance's ordinary `snodra.SagaCommandFailed`
  handler ran for a saga (`ordinary`), and how many such records its raw subscription to the family
  source saw (`published`: the notice is local, so it stays 0).

Every App registers the saga `interop-saga` with the Go and Python probes' state fields (`orderId`,
`run`, `family`, `mode`, `startedBy`, `advancedBy`, `advances`, `deadlineScheduledBy`,
`deadlineFired`, `deadlineFiredBy`, `slowRecordedBy`, `noticeBy`, `noticeReason`,
`noticeCommandType`, `noticeKey`, `noticeMessage`, `notices`), routed by the association `orderId`,
so an instance one language starts on a shared store is continued by another. `SagaStarted` starts
it, and in mode `deadline` schedules `saga-timeout` (2 s, or `deadlineDelayMs`); `SagaAdvanced`
continues it, and in mode `lease` records `orders.interop.SagaSlow` (whose handler sends
`store.runner.SlowStarted` to the driver and holds the dispatch lease until it answers) or in mode
`notice` records `orders.interop.SagaFail` (whose handler answers `INVALID_REQUEST`, so the saga
receives the local failure notice). Each handler writes this instance's language into the state.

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

The commands' schema documents are the 30 files of `schemas/`, copied byte for byte from
`interop/stores/schemas/` of snodra-conformance; the events (`orders.OrderPlaced`,
`orders.interop.SagaStarted`, `orders.interop.SagaAdvanced`) have no file, and their generated
documents equal the Go and Python probes'.

Tests: `node --test examples/store-interop/tests/*.test.mjs` from the repository root (the settings,
the App per family, the level-2 and level-3 commands, the processor-control surface and the saga
surface, on the in-memory stores; no Docker, no broker, no hub).

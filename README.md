# Snodra Messaging for TypeScript

> Level 4 (sagas) claimed as of 0.4.0: level 1 is checked by the conformance runner on every push, and levels 2, 3
> and 4 are proved by the add-on kits, the cross-language stores interop run and the library's own tests for the rules
> the runner does not check yet ([Feature level](#feature-level)). Published on npm at 0.4.0:
> [`snodra-messaging`](https://www.npmjs.com/package/snodra-messaging),
> [`snodra-messaging-observability`](https://www.npmjs.com/package/snodra-messaging-observability) and the four
> add-ons `snodra-messaging-{kafka,rabbitmq,sql,mongo}`; the public API is not fixed before v1.

The TypeScript package for [Snodra](https://snodra.damoreira.com/), the messaging library for services that talk to a
Snodra hub. The repository is a strict TypeScript workspace with an internal JSON payload codec and internal building
blocks for the hub's duplex stream. Its public surface today is the message shape builder and definition (`message()`,
`t` and their types), the `App` with command, query, streaming, subscription and event handlers over one or several hubs
(including the message and event contracts it declares, their version headers, its credentials towards the hub, the
caller it forwards and verifies, and the guards a handler puts on its callers), point queries, scatter-gather, streams
and subscriptions (`gather`, `stream`, `subscribe`), `publish` through the outbox with its relay and consumer, the
requests it answers in-process without a hub, the event-store and message-store ports with their in-memory
implementations, the conformance kits for add-ons, the telemetry interface with its no-op default, `settingsFromEnv()`,
and the stable error classes. Everything else is internal. The workspace also holds the add-on that implements the
telemetry interface on OpenTelemetry, `packages/snodra-messaging-observability`, and the four store add-ons (Kafka,
RabbitMQ Streams, SQL, MongoDB), each published on npm.

## Install

```sh
npm install snodra-messaging@0.4.0
npm install snodra-messaging-observability@0.4.0   # optional: the OpenTelemetry telemetry

# one event store and one message store, chosen from:
npm install snodra-messaging-kafka@0.4.0      # Kafka event store
npm install snodra-messaging-rabbitmq@0.4.0   # RabbitMQ Streams event store
npm install snodra-messaging-sql@0.4.0        # PostgreSQL and MySQL message store
npm install snodra-messaging-mongo@0.4.0      # MongoDB message store
```

All six packages need Node.js 24 or later and are released together under one version.
`snodra-messaging-observability` and each add-on depend on `snodra-messaging` pinned to the same version: 0.4.0 of each
depends on `snodra-messaging` 0.4.0.

| Package | Kind | Capabilities |
|---|---|---|
| `snodra-messaging-kafka` | event store; partner source (`kafkaExternalSource`) | `lag`, `native-dead-letter`, `replay`; no `browse` |
| `snodra-messaging-rabbitmq` | event store | `lag`, `native-dead-letter`; no `replay`, no `browse` |
| `snodra-messaging-sql` | message store (PostgreSQL, MySQL) | outbox, processed events, dead letters, processor control, external calls, sagas |
| `snodra-messaging-mongo` | message store (MongoDB) | outbox, processed events, dead letters, processor control, external calls, sagas |

The RabbitMQ Streams add-on declares no `replay`: its pinned client cannot obtain a chunk's timestamp or a stream's
first record, so `admin()` throws `EventStoreUnsupportedError('replay')` (`SPEC-GAPS.md`, SG-32). The Kafka add-on
declares `replay` and passes its reset side.

The add-ons are built by `npm run build` when working on this repository, and a service uses them from npm. Their
settings, guarantees and tested platforms are on the [add-ons pages](https://snodra.damoreira.com/docs/add-ons/).

## Feature level

This library claims **level 4 (sagas)** of the [Snodra library specification](https://snodra.damoreira.com/docs/library-authors/feature-levels/)
as of 0.4.0 (level 2 was first claimed in 0.2.1, level 3 in 0.3.1).
The [conformance runner](https://github.com/snodra/snodra-conformance) `v0.6.0`, against `snodra/snodra-server:0.8.1`,
reports **39 passed, 0 failed, 0 skipped: level 1 reached**, and the CI `conformance` job runs that check on every push
and fails on any failure or skip. Level 2 is proved by the four add-on kits, the cross-language `stores` interop run
and the library's own tests; the runner does not check level 2 yet. **Level 3 (processors) is claimed:** the add-ons'
level-3 kits and the level-3 `stores` interop run prove it, and the runner does not check level 3 either. **Level 4
(sagas) is claimed:** the message-store kit's 28 checks, the level-4 `stores` interop run and the library's own tests
prove it ([below](#level-4-sagas)); the runner does not check level 4 either.

What level 1 covers here:

- **The hub connection:** the handshake and its `RegisterAck`, the heartbeat and silent-hub detection, reconnects with
  jittered backoff, one stream per hub, duplicate-address parking, round-robin and rendezvous routing, the `NO_HANDLER`
  failover walk, permits and `InstanceStatus`.
- **Handlers and every query mode:** commands and point queries, scatter-gather, streaming queries and subscriptions,
  the requests the instance answers in-process, and the caller a handler receives.
- **Identity and credentials:** forwarded tokens verified against a JWKS with the handler guards, a static token or
  token file, an OAuth2 JWT with its renewal, and TLS or mutual TLS with a client certificate.
- **Several hubs and message contracts:** the routing and failover above across one or several hubs, the contract of
  every handled type, both schema-version headers, and the refusal of a version the instance does not serve.
- **The opt-in send retry policy and telemetry:** retries as the protocol's "Never sent or outcome unknown" defines
  them, and the telemetry interface with `snodra-messaging-observability` implementing it on OpenTelemetry.

**Level 2 (events) is claimed.** Its level-2 rules that the runner does not check yet
(`L2-HEADERS`, `L2-OUTBOX`, `L2-CONSUME`, `L2-NO-ADD-ON`) are proved by this library's own tests, and the two kit
checks are proved by the add-ons:

- **`L2-EVENT-STORE-KIT`:** the Kafka and RabbitMQ Streams event stores each pass the event-store kit's nine checks
  (`runEventStoreConformance`, `packages/snodra-messaging/src/testing/`), each against a real broker; at
  `{ level: 3 }` they add the four capability checks each store's declarations pick (the nine level-2 plus four).
- **`L2-STORE-KIT`:** the SQL (PostgreSQL and MySQL) and MongoDB message stores each pass the message-store kit's nine
  checks (`runStoreConformance`), each against a real database; at `{ level: 3 }` they add the eight level-3 checks
  (the nine plus eight).
- **The stores interop run:** the `store-interop` example is the TypeScript probe of the cross-language stores profile
  at every level, so events a TypeScript service publishes are read by the other languages' probes through one Kafka
  consumer group, one RabbitMQ Streams consumer name and one set of shared databases, and theirs are read here.
  The profile passes with Go, Python and TypeScript on Kafka, RabbitMQ Streams, PostgreSQL, MySQL and MongoDB: 21
  scenarios at level 3, and 39 at level 4, where the probe also takes every cross-language saga role. CI runs the
  level-4 profile on every push.

What level 2 gives here:

- **Events:** `app.eventHandler(definition, handler, { processor })` registers the handler of one event type in a
  processor (`default` or a name of `[a-z0-9][a-z0-9-]{0,47}`); `app.publish(value, { key, signal })` appends the
  event to the service's outbox in the transaction bound to the current context (a handler's, or a
  `store.transaction()`'s), so a handler's publish commits with its rows or not at all.
- **The outbox relay:** every instance's relay claims pending entries under a lease, publishes them to the event store
  at least once, retries a failed send, and gives up at once on an entry the store rejects; it never sends one entry
  twice while one relay runs.
- **The consumer:** each processor reads its own subscription `<prefix>.<processor>` with the stage-1 marker
  (`processor:<processor>:<eventId>`) recorded in the same transaction as the handler's writes, acknowledges a record
  only after the commit, skips a duplicate, skips a record of another event version, and acknowledges (without a retry)
  a record whose payload its handler's message cannot hold.
- **The ports and the in-memory stores:** `EventStore` and `MessageStore` are declared in full, so a third-party
  add-on compiles once; `MemoryEventStore` and `MemoryStore` implement them in one process, for tests and local runs.
- **The kits:** `runEventStoreConformance` and `runStoreConformance`, under the `snodra-messaging/testing` subpath,
  with the specification's check ids; their `level: 3` runs add the level-3 checks (the event store's the capability
  forms its declarations pick, the message store's the eight).
- **The telemetry:** `outboxPublished`, `eventConsumed` and `eventHandled`, plus the outbox gauges, which
  `snodra-messaging-observability` records as the five level-2 instruments.

**Level 3 (processors) is claimed.** The proof combines the add-on kits, strict stores interop and the library tests.
What level 3 adds here:

- **The kits' level-3 checks and the in-memory stores' level-3 ports:**
  `runEventStoreConformance(kit, { level: 3 })` and `runStoreConformance(open, { level: 3 })`, the in-memory event
  store passing the event-store ones through its `admin`, and the in-memory message store the eight store ones.
- **The consumer's dead letters and processor control:** dead letters in the modes `collection`, `event-store` and
  `log` with sequenced parking per `(processor, key)` and a retention
  (`SNODRA_EVENTS_DEAD_LETTER_MODE`, `SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS`), plus its pause, replay ranges and
  processor status; the control plane answers the hub's control requests off the read loop (the leased reset, the
  pause and resume, the dead-letter actions, the 5 s convergence poll).
- **The App's processor surface:** `app.pauseProcessor(processor, { signal, timeoutMs })` and `app.resumeProcessor`
  (the pause written to the message store by `local`, bounded at 5 s, refused before `start()` and after `stop()` and
  for a processor this instance does not run), `app.resetHandler(handler, { processor })` (run before any marker or
  position moves, closed after `start()`), and `EventHandlerOptions.replay: false` for a handler whose effects a
  replay must not repeat.
- **The processor status and instruments:** the status on the wire, and the three processor instruments
  (`snodra.processor.state`, `snodra.processor.lag`, `snodra.dead.letters`) beside level 2's five.
- **The add-ons' level-3 side:** the Kafka event store's reset — `admin(spec)` is the subscription's
  `EventStoreAdmin` (`members()`, `plan(target)`, `apply(ranges)`), whose apply commits through a short-lived member of
  the group and reads the offsets back — passes the event-store kit at level 3 (the nine plus four: thirteen checks)
  against a real broker; the RabbitMQ Streams add-on runs the same kit at level 3 and passes the four checks its
  capability set picks, with no `replay` (SG-32); the SQL and MongoDB message stores carry the dead letters and the
  processors' control state, so the nine level-2 checks and the eight level-3 ones pass on PostgreSQL 17.7, MySQL
  8.4.7 and MongoDB 8.0.15 (seventeen in all).
- **The stores interop run:** the TypeScript probe serves the profile's level-3 processor-control commands, and the
  level-3 profile passes with Go, Python and TypeScript across the five store families: 21 scenarios.

### Level 4 (sagas)

**Level 4 (sagas) is claimed as of 0.4.0.** `MemoryStore` and the SQL and MongoDB message stores implement the saga,
deadline and idempotent external-call storage contracts; the [saga runtime](#sagas) runs the event stage, the dispatch
relay, the deadline scheduler, failure administration and opt-in gauge snapshots; the app supports
[idempotent adapters](#idempotent-adapters), [webhook ingress](#webhook-ingress) and
[partner sources](#partner-sources); `snodra-messaging/testing` ships the saga fixture; and the observability add-on
records the nine saga instruments. The evidence:

- **`L4-STORE-KIT`:** the message-store kit at `{ level: 4 }` runs 28 checks (the nine level-2, the eight level-3 and
  the eleven level-4 ones) and passes them on `MemoryStore` (`packages/snodra-messaging/tests/store-kit.test.mjs`), on
  PostgreSQL 17.7 and MySQL 8.4.7 (`packages/snodra-messaging-sql/tests/sql-kit.test.mjs`) and on MongoDB 8.0.15
  (`packages/snodra-messaging-mongo/tests/mongo-kit.test.mjs`).
- **The stores interop run:** the level-4 `stores` profile passes with Go, Python and TypeScript, 39 scenarios, with
  the `store-interop` probe taking every cross-language saga role; CI runs it on every push (the `interop` job).
- **The rules the runner does not check yet**, each proved by the library's own tests:

| Rule | Proved by |
|---|---|
| `L4-SAGA-DISPATCH` | `packages/snodra-messaging/tests/saga-dispatch.test.mjs` (sent only after commit, in order per saga, retried; `idempotency-key` `<sagaId>:<seq>` and `saga-id`, no `authorization`), `saga-stage.test.mjs` (recorded in the saga's transaction) |
| `L4-SAGA-ONCE` | `packages/snodra-messaging/tests/saga-stage.test.mjs` (the `saga:<type>:<eventId>` marker makes a redelivery a duplicate; a concurrent second event on one instance conflicts and is applied after the first) |
| `L4-SAGA-RETRIES` | `packages/snodra-messaging/tests/saga-stage.test.mjs` (five conflict attempts with the jittered waits, two handler attempts 50 ms apart, then parked with its marker) |
| `L4-COMMAND-FAILED` | `packages/snodra-messaging/tests/saga-dispatch.test.mjs` (a command given up reaches the saga as the local `SagaCommandFailed`, never published) |
| `L4-DEADLINES` | `packages/snodra-messaging/tests/saga-deadline.test.mjs` (two schedulers fire a due deadline once; a cancelled one never fires) |
| `L4-ADAPTER-MARKERS` | `packages/snodra-messaging/tests/idempotent.test.mjs` (the adapter writes both markers' exact bytes; the saga relay reads them locally), `saga-dispatch.test.mjs` (read across the scripted hub) |
| `L4-INGRESS` | `packages/snodra-messaging/tests/ingress.test.mjs` (id `<source>:<dedupeKey>`, ordinary handlers then sagas, never the event store or the outbox, the `ingress:` marker after a successful dispatch, a repeat answers duplicate, blank and reserved names refused before any marker is read) |
| `L4-WEBHOOK` | `packages/snodra-messaging/tests/webhook.test.mjs` (both headers, hex in any case with an optional `sha256=`, rotation, case-insensitive names, the timing-safe compare, an empty secret verifying nothing) |
| `L4-SOURCES` | `packages/snodra-messaging/tests/external-source.test.mjs` (local dispatch under `<name>:<dedupeKey>` or `<name>:<segment>:<position>`, handlers then sagas, an ignored record, retries then a skip with no dead letter), `packages/snodra-messaging-kafka/tests/external-source.test.mjs` (`<name>:<partition>:<offset>` on Kafka); never republished (the core test records every event-store publish and outbox append during source deliveries and asserts there are none, and that the outbox is empty) |
| `L4-SAGA-FIXTURE` | `packages/snodra-messaging/tests/saga-fixture.test.mjs` (events, a current time, a command failure, deadlines fired by moving time, and the expectations on instances, associations, dispatches, deadlines and the end) |

Where this library departs from the specification or the other libraries at level 4 is recorded in
[`SPEC-GAPS.md`](SPEC-GAPS.md): SG-17 for the telemetry names, SG-39 to SG-42 for the saga leases, the external calls,
the source names and the MongoDB commit; SG-24, the retention settings, is settled.

## What is in this repository

- An npm workspace rooted at `packages/*`, with the library package under `packages/snodra-messaging`, the
  OpenTelemetry add-on under `packages/snodra-messaging-observability`, and the four store add-ons under
  `packages/snodra-messaging-{kafka,rabbitmq,sql,mongo}`, each published on npm.
- A public event-store port (`packages/snodra-messaging/src/eventstore.ts`): `EventStore` with `publish`, `subscribe`
  and `compare`, `EventStoreSubscription` (`next`, `ack`, `redeliver`, `pause`, `resume`, `segments`, `close`),
  `EventStoreAdmin` for a reset, the capability set (`replay`, `lag`, `native-dead-letter`, `browse`), the seven
  standard headers plus `snodra-schema-version` in `EVENT_HEADERS`, the segment/position order (`segmentOrder`), and
  the `EventStoreRejectedError`/`EventStoreFailedError`/`EventStoreInvalidError`/`EventStoreUnsupportedError`/
  `EventStoreSubscribersActiveError` classes.
- A public message-store port (`packages/snodra-messaging/src/store.ts`): `MessageStore` with the outbox, the
  processed-event markers, the level-3 ports (dead letters, processor control) and the level-4 ones (external calls,
  sagas), declared so a third-party add-on compiles once. `transaction(body)` binds a transaction to the current
  context (a nested call joins it), `Tx.inner` is the add-on's own session type, and
  `StoreLifecycle` (`useClock`, `initSchema`, `checkSchema`, `background`) is what the app calls around the store's life.
- The in-memory implementations (`packages/snodra-messaging/src/eventstore-memory.ts` and `store-memory.ts`):
  `MemoryEventStore` (one log per source in four segments, one subscription per name shared by its members, `lag` and
  the reset `admin`, not durable, warns once) and `MemoryStore` (real transactions with reservations and conflicts,
  the outbox and marker contract, dead letters, processor control, external-call records and saga ports, not durable).
  Both are for tests and local runs.
- The event runtime (`packages/snodra-messaging/src/events.ts` and `internal/{event-registry,event-build,outbox,
  consumer,outbox-payload,versions,control,letters,stage1}.ts`): the event registry and its contracts, the seven
  headers an event carries, `app.publish` into the outbox inside the bound transaction, the relay (claim under a lease,
  publish, mark sent or failed, the 45 s send bound, the per-append wake), the consumer (subscription, stage-1 marker,
  ordered shutdown) and the payload refusal of the outbox (`checkOutboxPayload`), and the processor control plane with
  the letters and the stage-1 attempt it and the consumer share.
- The conformance kits (`packages/snodra-messaging/src/testing/`, exported as `snodra-messaging/testing`):
  `runEventStoreConformance` with `EVENT_STORE_CHECKS` (the nine event-store ids) and
  `runStoreConformance` with `MESSAGE_STORE_CHECKS` (the nine message-store ids), the specification's ids one to
  one; each also runs `level: 3`, the event store's nine plus the capability checks its declarations pick (the six
  of `EVENT_STORE_L3_CHECKS`) and the message store's nine plus the eight of `MESSAGE_STORE_L3_CHECKS`. The message
  store kit also supports opt-in `level: 4`, adding the eleven checks in `MESSAGE_STORE_L4_CHECKS`. A kit
  imports Node's standard library (`node:assert/strict` and `node:crypto`) and the core, nothing else. The same subpath
  ships the saga fixture (`sagaFixture`, `SagaFixture`, `SAGA_FIXTURE_DEFAULT_TIME`,
  `packages/snodra-messaging/src/testing/saga-fixture.ts`; see [Sagas](#sagas)).
- Four store add-ons, each a workspace package with its client as its only new dependency: `snodra-messaging-kafka`
  (`@confluentinc/kafka-javascript`), `snodra-messaging-rabbitmq` (`rabbitmq-stream-js-client`),
  `snodra-messaging-sql` (`pg` and `mysql2`) and `snodra-messaging-mongo` (`mongodb`). Each is published on npm; each
  has its own README with its settings, its guarantees and the images its tests pin.
- A runnable events example (`examples/events-service`): an orders service whose command appends an event to the
  outbox, whose relay publishes it to the in-memory event store, and whose `projections` processor fills the read model
  a query answers, beside a `notifications` processor that never fails. It shows the processor control too — the pause
  from code, a reset handler and a poisoned event's dead-letter retry — and runs without a hub, its tests driving it
  over the scripted hub.
- The cross-language stores probe (`examples/store-interop`): the service the snodra-conformance `stores` profile
  drives at every level (2, 3 and 4 with its saga commands). One `App` per store family on the in-memory
  message store, the SQL and MongoDB add-ons, the Kafka event store and the RabbitMQ Streams event store; it serves the
  profile's shared `orders.interop.*` commands and consumes `orders.OrderPlaced` in the processor the other probes
  share, so the languages read one Kafka consumer group, one RabbitMQ consumer name and one set of shared databases.
- A public shape builder (`packages/snodra-messaging/src/shape.ts`) with exactly the field table of the library-author
  specification: string, integer, number, boolean, timestamp, UUID, bytes, array, set, string-keyed map, string enum,
  nested object, any-JSON, nullable and optional. Shapes are values, frozen when built; `t.Infer<typeof M>` is the
  TypeScript type of the message a shape describes.
- A public message definition (`packages/snodra-messaging/src/message.ts`):
  `message(name, { version?, shape, schema?, responseSchema? })` returns a callable that builds and validates a value,
  carries the wire name and version, and holds the generated JSON Schema (or a checked-in override kept byte for
  byte); `responseSchema` overrides the response document of a handler whose reply is not a message type of its own
  (a reply without content, or a subscription's pair). A value a definition built is linked to it internally, so
  `app.send(PlaceOrder({...}), OrderReceipt)` finds the request's wire type without a second argument.
- A public `App` (`packages/snodra-messaging/src/app.ts`) over one or several hubs: `commandHandler`, `queryHandler`,
  `streamHandler` and `subscriptionHandler` register a request definition, a reply/item/initial definition (and an
  update definition), a handler and optional guards; `send` and `query` carry a unary call through the hubs,
  `gather` collects a scatter-gather, `stream` reads a streaming query and `subscribe` opens a subscription, each with
  both schema-version headers; `contracts()` returns what the app declares, `rejection()` the latest hub refusal,
  `hubIds()` the acknowledged hubs and `subscriptionsServed` the subscriptions it serves now;
  `start`, `stop`, `run` and `ready` drive the lifecycle, and `authStatus()` reports the credential. Handlers receive
  the decoded payload and a `HandlerContext` with `signal`, the correlation id, the verified caller and the request
  headers. A request sent inside a handler carries the handled request's correlation id, its valid
  `traceparent`/`tracestate` and, when `SNODRA_FORWARD_JWT` is on, its `authorization` through `AsyncLocalStorage`
  (`packages/snodra-messaging/src/internal/scope.ts`); a caller-set reserved header is refused before anything is
  sent. Unknown types answer `NO_HANDLER`; a handler throw answers its stable code. It offers
  `SNODRA_MAX_CONCURRENT_HANDLERS` as `Register.initial_permits`, split over the hubs, and returns one flow-control
  permit to the hub for every unary or streaming request it finishes; a subscription target takes none.
- An internal hub pool (`packages/snodra-messaging/src/internal/pool.ts`) and the rendezvous score
  (`packages/snodra-messaging/src/internal/rendezvous.ts`): one `Hub.Connect` stream per hub with the identical
  `Register`, hubs known by `RegisterAck.hub_id`, a duplicate address parked, round-robin for an unkeyed request and
  the protocol's `fmix64(fnv1a64(hub_id ++ 0x00 ++ key))` rendezvous for a keyed one, the permit split and its
  `Permits.grant` top-up, an `InstanceStatus` on every stream every `statusIntervalMs`, the never-written move and the
  `NO_HANDLER` walk of a unary request, and a `dns:///name:port` target resolved again every 30 s. A single-hub
  address keeps the one-stream routing and the whole local capacity on that stream.
- Local dispatch (`packages/snodra-messaging/src/app.ts`, `localEntry` and `callLocally`): the owner's D-29 rules. With
  a hub and `alwaysRouteThroughHub` off, an own command or non-shared point query is answered in-process, while a
  shared query and every multi-part call go through the hub. With no hub (`hubEnabled: false`, or no address) a
  command, a point query and a shared query of a type this instance serves are answered in-process. All of them go
  through the same mode table, decoding, guards, caller and error mapping a forwarded request goes through;
  `alwaysRouteThroughHub` on sends everything through the hub and is refused when there is none.
- An internal outbound stream queue (`packages/snodra-messaging/src/internal/outbound-stream.ts`): the frames of one
  streaming query or subscription this instance sent, in arrival order, the credit it refills (`Flow`, half the window
  after that many parts were consumed), and the one `Cancel` a break, an abort or a lost reader writes.
- An internal served-subscription registry (`packages/snodra-messaging/src/app.ts`, `ServedSubscriptions`): every
  subscription target (`<id>#n`) this instance serves, registered when its request is read (before its admission), its
  query decoded for the emitters' matches, the updates held until the admission is decided, the per-instance limit
  (1024) and the ends the shutdown writes before the half-close.
- A public settings reader (`packages/snodra-messaging/src/settings.ts`): `settingsFromEnv()` reads the released
  libraries' `SNODRA_*` names for the hubs, materialises every default and validates every value; a field passed to
  `new App` wins over what the environment gave.
- A public error surface (`packages/snodra-messaging/src/errors.ts`): `SnodraError` and one class per protocol code
  (`NoHandlerError`, `MessageTimeoutError`, `HandlerDisconnectedError`, `RemoteHandlerError`,
  `UnauthenticatedError`, `InvalidRequestError` and its `ReservedHeaderError` subclass, `PermissionDeniedError`,
  `HandlerBusyError`, `CancelledError`), plus `HandlerError`, `Rejected` and its `ContractRejected` subclass,
  `NeverSentError`, `OutcomeUnknownError`, `RegistrationClosedError`, `InvalidContractError` and
  `ConfigurationError`.
- A public contract builder (`packages/snodra-messaging/src/contracts.ts`): the `Contracts` view `app.contracts()`
  returns and the `Register.contracts` entries the app sends, one per handled command or query type, sorted by type,
  with the kind, the shared flag, both versions and the schema bytes as the definitions hold them (generated canonical
  text, or an override byte for byte). `Register.event_contracts` carries one entry per event type an event handler
  consumes, sorted by type.
- A public auth status (`packages/snodra-messaging/src/auth.ts`): the `AuthStatus` `app.authStatus()` returns — the
  credential kind, an access token's expiry, the last fetch failure, the fetch and refresh counts, and the client
  certificate with its fingerprint, end and rotations. It never holds a token, a secret or a key.
- An internal credential (`packages/snodra-messaging/src/internal/credentials.ts`): the static token or token file of
  `Register.credentials.token`, and the OAuth2 client-credentials access token of `Register.credentials.jwt` with its
  renewal before expiry. The token file is re-read at every connection and every heartbeat; a renewed token or a
  changed file goes to the live stream as `ClientMessage.credentials`. No credential is ever logged.
- An internal TLS transport (`packages/snodra-messaging/src/internal/tls.ts`): plain text by default, or TLS with an
  operator-chosen CA and server name and a client certificate (mutual TLS). The client pair is read at every
  connection, its `snodra://service/<name>` URI SAN is checked, and its fingerprint and end are what `authStatus()`
  reports.
- An internal identity resolver (`packages/snodra-messaging/src/internal/identity.ts`): the forwarded `authorization`
  header checked for its JWS shape (a malformed or unsigned token is `UNAUTHENTICATED` before the handler is looked
  up) and the caller it resolves; without a JWKS a token is no identity and the caller is anonymous, while the token
  still travels on with the requests the handler sends.
- An internal JWKS verifier (`packages/snodra-messaging/src/internal/jwks.ts`): RS256 against the issuer's signing
  keys, the `iss` claim and the expiry (with the references' 60 s clock skew), key selection by `kid`, a cached JWKS
  fetched with a bounded request and refetched when a `kid` is unknown (at most once a minute), and the claims read
  into the caller only after the signature held. Any failure is `UNAUTHENTICATED`, also when the endpoint is down;
  `node:crypto` does the verification, with no new dependency.
- A public guard builder (`packages/snodra-messaging/src/guards.ts`): `authenticated()`, `role(name)`,
  `callerMatches(rule)` and `messageMatches(rule)`, registered as a handler's `guard` (one, or several that must all
  allow). An anonymous caller is refused `UNAUTHENTICATED` before the payload is decoded; a caller a rule refuses is
  `PERMISSION_DENIED` once the payload decoded (a `messageMatches` rule reads it); a guard in a service without a JWKS
  fails `start()` with a `ConfigurationError` naming the handler.
- An internal trace floor (`packages/snodra-messaging/src/internal/trace.ts`): only a valid W3C `traceparent`
  (version `00`, lower-case hex, no all-zero trace or parent id) is forwarded on a nested request, with its
  `tracestate` when one came in; an invalid one is dropped, never passed on.
- A public telemetry interface (`packages/snodra-messaging/src/telemetry.ts`): `Telemetry` with `requestDone` (one
  outcome per call through the hubs, with its kind, type and seconds), `tokenFetched` (the five results),
  `certificateRotated`, `credentialsRefreshSent`, `observeGauges` (a read of the connected hubs, the handlers in
  flight, the outbox and the started event processors, at each collection), `handle` (the span of a request a handler
  serves) and `inject` (the trace context of a request about to be sent), plus the level-2 `outboxPublished` (one send
  attempt, `ok` or `failed`), `eventConsumed` (one record's final outcome: `handled`, `duplicate`, `skipped`, `failed`
  or `parked`) and `eventHandled` (one stage-1 attempt's seconds), the level-3 `Gauges.processors` (one
  `ProcessorGauges` per started event processor: its state, its assigned segments' lag and its sampled letters),
  `countsOutbox` (whether the relay counts the outbox for the two gauges), and
  `NoTelemetry` as the default an implementation subclasses to override only some methods. `new App(settings,
  { telemetry })` takes one; the app reports each event once, after the call settles and not per hop.
- An OpenTelemetry add-on (`packages/snodra-messaging-observability/src/index.ts`): the interface implemented on
  `@opentelemetry/api` alone (the SDK is a dev dependency of its tests), with the six `snodra.hub.client.*` instruments,
  the five level-2 instruments (`snodra.outbox.published`, `snodra.events.consumed`,
  `snodra.event.handler.duration`, `snodra.outbox.pending`, `snodra.outbox.oldest.age`) and the three level-3 processor
  instruments (`snodra.processor.state`, `snodra.processor.lag`, `snodra.dead.letters`) of the released libraries, and
  the nine saga, deadline and external-call instruments (`snodra.sagas.started`, `snodra.sagas.ended`,
  `snodra.saga.events`, `snodra.saga.command.failures`, `snodra.deadlines.fired`, `snodra.external.calls`,
  `snodra.sagas.active`, `snodra.saga.dispatch.pending`, `snodra.deadlines.due`), on
  the meter scope `snodra`, a server span per handled request named after the message type and parented from its valid
  `traceparent`, and `inject` writing `traceparent`/`tracestate` with the W3C trace context the API itself provides.
  `observability()` uses the global providers, or the ones passed to it.
- A public entry point (`packages/snodra-messaging/src/index.ts`) that exports `message`, `t`, `App`,
  `settingsFromEnv`, `authenticated`, `role`, `callerMatches`, `messageMatches`, the event-store and message-store ports
  with their errors and `MemoryEventStore`/`MemoryStore`, `checkOutboxPayload`, the contracts and auth-status types,
  the stable errors and the types their signatures need; `package.json` maps the package's `exports` to the built ESM
  with its declarations, and the `./testing` subpath to the two kits and the saga fixture.
- An internal codec (`packages/snodra-messaging/src/internal/payload.ts`) that reads and writes a JSON object as UTF-8
  bytes and treats named top-level fields as integers without losing precision.
- An internal stream wrapper (`packages/snodra-messaging/src/internal/transport.ts`) that opens one `Hub.Connect`
  stream through an injected dial, writes `ClientMessage` values, iterates `ServerMessage` values, half-closes cleanly
  and reports a typed end reason. It adds no retries, heartbeat loop or registration logic.
- An internal heartbeat loop (`packages/snodra-messaging/src/internal/heartbeat.ts`) that starts at a `RegisterAck`,
  writes a `Heartbeat` every announced interval from the injected clock, treats only heartbeat echoes as liveness and
  closes a stream that stays silent for three unanswered intervals. It adds no reconnect or registration logic.
- An internal stream reader (`packages/snodra-messaging/src/internal/reader.ts`) that is the one consumer of an
  acknowledged stream: it drains the messages received before the ack first, then reads the live stream in order, feeds
  every message to the heartbeat loop and hands each one to a consumer callback. It ends once on a clean end, a drop or
  an abort, lets a caller await the next `RegisterAck` (the shutdown uses that), and refuses a second reader over the
  same stream.
- An internal connect handshake (`packages/snodra-messaging/src/internal/connection.ts`) that opens one stream through
  the injected dial, sends the app's `Register` fields unchanged (its contracts included) followed immediately by the
  protocol's first `Heartbeat`, waits at most 10 s (`L1-HANDSHAKE-ACK`) for the first
  `RegisterAck`, retains every message that arrives before the ack (a routed request may) for the reader to deliver
  first, and starts the heartbeat loop on the ack's cadence. A hub refusal (`INVALID_ARGUMENT`, `FAILED_PRECONDITION`,
  `ALREADY_EXISTS`, `UNAUTHENTICATED`, `PERMISSION_DENIED`) becomes a structured rejection, which the reconnect loop
  retries at the backoff cap; `UNAVAILABLE` and `DEADLINE_EXCEEDED` stay ordinary closures. The result offers a `send()` for one `ClientMessage`, the two halves of
  the ordered shutdown (`deregister()`: the empty `Register`, its `Heartbeat`, at most 1 s for its `RegisterAck`, with
  the stream left open for a drain; `close()`: stop the heartbeat, half-close, at most 2 s more for the hub),
  `shutdown()` for both, and an abrupt `abort()`. It adds no reconnect, retry policy, request serving or handlers.
- An internal permit ledger (`packages/snodra-messaging/src/internal/permits.ts`): one stream's flow control
  (`L1-PERMITS`, the protocol's "Flow control"). The hub holds `initial - received + returned` of the stream's permits;
  a finished request gives its permit back on the stream it arrived on, at once when the hub is down to
  `min(16, initial_permits / 2)` (with one permit: every completion) or 16 grants are pending, otherwise 50 ms after the
  first grant not sent yet. A subscription request takes no permit.
- An internal reconnect loop (`packages/snodra-messaging/src/internal/reconnect.ts`) that keeps one stream registered
  to the configured hub. A clean end, a non-refusal transport error, a handshake timeout or the heartbeat loop's
  silent-hub close re-dials after the reference jittered exponential backoff (500 ms doubling to 5 s, ±20 %, at the cap
  downward only over 80–100 %), scheduled on the injected clock. Every attempt is a fresh stream with a fresh
  `Register`, reader and heartbeat loop; a stream that reached the ack resets the wait to 500 ms; every registration
  refusal is retried at 80–100 % of the cap (an `UNAUTHENTICATED` one with a new token) and kept in `lastRejection`.
  Its `shutdown()` cancels a backoff or a handshake in flight, or shuts a live stream down in order. It adds no
  request serving, routing, subscriptions or public API.
- The vendored `proto/hub.proto` and generated TypeScript bindings under
  `packages/snodra-messaging/src/hubpb/`, regenerated by `scripts/gen-proto.sh`.
- A deterministic in-memory duplex pair (`packages/snodra-messaging/tests/memory-duplex.mjs`), a fake clock
  (`packages/snodra-messaging/tests/fake-clock.mjs`) and a scripted in-process hub on top of the pair
  (`packages/snodra-messaging/tests/scripted-hub.mjs`): tests script a `RegisterAck`, heartbeat echoes, registration
  refusals (any gRPC status, `UNAUTHENTICATED` and `PERMISSION_DENIED` included), silence and a message before the
  ack, record the `Register.credentials` and `ClientMessage.credentials` the library sends, advance time without real
  timers, and observe the `ClientMessage` values the library wrote.
- A local JWKS fixture (`packages/snodra-messaging/tests/jwks-fixture.mjs`): a real 2048-bit RSA pair generated once
  per test process, its public half as a JWKS document, RS256-signed tokens and a counting HTTP seam. No test opens a
  socket for it.
- Standalone tests run by Node.js's built-in test runner. They exercise the real codec, the generated bindings, the
  stream wrapper, the heartbeat loop, the stream reader, the connect handshake, the reconnect loop, the shape builder,
  the message definitions, the golden schema documents, the payload refusals, the settings reader, the stable errors,
  the message contracts, the credentials and their refreshes, the TLS material and its rollover, the identity
  resolution and the JWKS verifier, the guards and their refusal order, the trace propagation, the query modes (gather,
  stream and subscribe), the stream and subscription handlers with their credit, mode and shutdown rules, the hub pool
  (rendezvous vectors, round-robin, parking, permit split and top-up, status cadence, failover and the 8-move cap, the
  `NO_HANDLER` walk, DNS re-resolution), the in-process calls, the telemetry the app reports (a recording telemetry
  pins one outcome per call, none for an in-process, refused or caller-cancelled call, the token fetch results, the
  rotation, the refresh, the gauges and the handling contexts, level 2's consumed, handled and published events, and
  level 3's processor states, lag and letters),
  the event runtime (the registry and its contracts, the headers, publish inside and outside a transaction, the relay's
  claim, retry, give-up and wake, the consumer's marker, duplicate, version skip, attempts and invalid records, the
  ordered shutdown), both in-memory stores, the two kits and their check lists, and the `App`; the stream, hub, local
  and app tests use the in-memory pair, the scripted hub and the local JWKS fixture rather than a real hub, token
  endpoint or keys endpoint. The observability add-on's tests use the OpenTelemetry SDK's in-memory span and metric
  exporters and a `NodeTracerProvider`, with no collector and no network. The store add-ons' tests run their kit
  against a real broker or database in Testcontainers (Docker), and skip without Docker locally while failing instead
  in CI. `packages/snodra-messaging/tests/types.test.ts` checks `t.Infer` and the handler/send types at the type level.
- `SPEC-GAPS.md`, which records the specification questions these slices leave open.

## Public API

```ts
import { message, t } from 'snodra-messaging';

export const PlaceOrder = message('orders.PlaceOrder', {
  version: 2,
  shape: t.object({
    orderId: t.string(),
    quantity: t.integer(),
    note: t.nullable(t.string()),
    placedAt: t.timestamp(),
  }),
});
export type PlaceOrder = t.Infer<typeof PlaceOrder>;
```

`t` offers exactly the specification's field table: `string`, `integer`, `number`, `boolean`, `timestamp`, `uuid`,
`bytes`, `array`, `set`, `map`, `enum`, `object`, `anyJson`, `nullable` and `optional`. A shape is a frozen value;
`t.Infer<typeof M>` gives the message's TypeScript type, with nullable and optional fields marked optional.

`message(name, { version?, shape, schema?, responseSchema? })` returns a callable definition. Calling it builds and validates a value
and returns it in its native form: a `Date` for a timestamp, a `Uint8Array` for bytes, a `Set` for a set and a plain
object for a map. A value that does not match the shape is refused with `InvalidRequestError`, whose `code` is
`INVALID_REQUEST` and whose `path` names the field. Integers are safe integers only; `-0` reads as
`0`, and a bigint is refused. The internal encoder writes a timestamp as an ISO 8601 string in UTC, bytes as base64, a
set as an array and a map as an object; the message tests pin the wire form.

The definition carries the wire name (`type`), the `version` (1 by default), the `shape`, the generated `schema` as
canonical JSON text, the same document as `schemaBytes`, and `schemaOverride`; a `responseSchema` it was given is
carried as `responseSchema`, `responseSchemaBytes` and `responseSchemaOverride`. The generated document follows the
published rules: the `{"$schema":…,"title":…}` envelope merged with the body, `required` sorted by code point and
omitted when empty, a nullable field also optional, a nested object without `$schema` or `title`, and the field
schemas of the specification (timestamp `date-time`, UUID `uuid`, bytes `contentEncoding: base64`, a set with
`uniqueItems`, a map with `additionalProperties`, any-JSON `{}`). A checked-in `schema` (a string, a `Uint8Array` or a
file `URL`) replaces generation and is kept byte for byte; the hub's local limits (UTF-8 without a BOM, at most
64 KiB, a JSON object, at most 100 levels, no repeated key in an object) are checked without reformatting it. A
recursive shape without an override is refused.

The package exposes `message`, `t`, `App`, `AppOptions`, `RetryPolicy` and `RetryPolicyOptions`, `Updates` (the
handle a subscription handler returns), `settingsFromEnv`, `authenticated`, `role`, `callerMatches`, `messageMatches`,
the `Gathered`/`GatherPart` and
`Subscription` types, `Telemetry` with `NoTelemetry` and its `Gauges`, `Handling`, `CallKind`, `CallOutcome`,
`TokenResult` and `EventConsumeOutcome` types, the event and message store ports with their entries, deliveries,
subscription specs and errors, `MemoryEventStore` and `MemoryStore`, `checkOutboxPayload`, `EventHandlerOptions` and
`PublishOptions`, the contracts and auth-status types, the stable errors and the types their signatures need. The
`snodra-messaging/testing` subpath exposes the two kits and the saga fixture. The codec, the stream wrapper,
the heartbeat loop, the stream reader, the connect handshake, the reconnect loop, the credential, the TLS transport,
the identity resolver, the JWKS verifier, the trace floor, the handler context storage, the outbound stream queue, the
credit ledger, the served-subscription registry, the event registry, the outbox, the consumer and the test fixtures are
internal.

### Message contracts

`app.contracts()` returns what the app declares to a hub, before or after `start()`: one `MessageContract` per handled
command, query, streaming query or subscription type, sorted by type, with the wire type, the kind, the shared and
subscription flags, both versions and the payload and response schemas as they are sent (generated canonical text, or a
checked-in override byte for byte). A streaming query's response is its item type. A subscription's response is the
pair document titled `<request type>.Response`, with the initial and update types nested under `$defs`, and its
response version is the initial type's; a checked-in schema on the initial or update type is refused, because the pair
document is what the contract carries and neither type can override it (`SPEC-GAPS.md`, SG-11). A request's
`responseSchema` describes the whole response instead: a reply without content, a reply that is not a message type of
its own, or a subscription's pair; a reply type that carries its own checked-in schema cannot also have one. Every `Register`
carries the same entries in `Register.contracts`; `Register.event_contracts` carries one entry per event type the app
consumes. A version
below 1 or a schema outside the hub's limits raises `InvalidContractError` naming the type, before anything connects:
`message()` itself already refuses a version below 1 with a `RangeError` and such a schema with a `TypeError`, so the
contract error is what a definition that bypassed `message()` gets.

Every request carries `snodra-schema-version` (the request type's version) and `snodra-response-schema-version` (the
reply type's version), always explicit also for version 1; the handler sees both in `ctx.headers`. A hub that refuses
a `Register` because a contract is live with another schema answers `FAILED_PRECONDITION`: the refusal is retried at
the backoff cap and the registration attempt stays alive, `app.rejection()` keeps it, `ready()` reports it as
`ContractRejected` (`CONTRACT_REJECTED`, distinct from the other `Rejected` refusals), and a call made while it is
retried waits for a hub and fails `NEVER_SENT` rather than carrying the refusal.

### Credentials, TLS and identity

A static token (`token`, or a file that wins over it and is read again at every connection and every heartbeat) goes
in `Register.credentials.token` of every stream, the empty Register of the shutdown included. An OAuth2
client-credentials grant (`oauth2TokenUrl` and its settings) fetches an access token before the first stream opens and
renews it when a fifth of its lifetime is left (at least 5 s, at most half of it, on the injected clock); a renewed
token, like a changed token file, reaches the live stream as `ClientMessage.credentials`. The exchange is bounded at
10 s, trusts the system's roots plus `oauth2Ca`, and a failure to get a token is kept as the connection's last
`UNAUTHENTICATED` rejection while it is retried at the ordinary backoff. No credential is ever logged, and an error
names the file or the endpoint, never the token or the secret.

Every refusal of the `Register` — `ALREADY_EXISTS`, `INVALID_ARGUMENT`, `FAILED_PRECONDITION`, `UNAUTHENTICATED`,
`PERMISSION_DENIED` — is retried at 80–100 % of the reconnect cap and the registration attempt stays alive, as the
specification requires (`L1-REJECTION`, `L1-CONTRACT-REFUSED`) and the released libraries do. A stream closed with one
of them after its ack is a refusal too. A stream the hub closes with `UNAUTHENTICATED` retires the token it presented,
so the next attempt registers with a new one; `PERMISSION_DENIED` keeps it (a new token would not help). The reason
stays readable: `app.rejection()` keeps the latest view, and `app.ready()` reports the refusal as `Rejected` (or
`ContractRejected` for a schema conflict) while the connection keeps retrying.

TLS is off by default. `tls` with `tlsCa` and `tlsServerName` verifies the hub's certificate; `clientCert` and
`clientKey` present a client certificate (mutual TLS), whose `snodra://service/<name>` URI SAN must name the service.
The CA and the pair are read at every connection, and the heartbeat notices when the pair's files changed: a changed
fingerprint counts one rotation and the live streams are closed, so the reconnect presents the renewed pair before the
old certificate's `notAfter`, without a restart; a file caught half way keeps the last good one. The hub's close of a
certificate session at its `notAfter` (`UNAUTHENTICATED` "certificate expired") is an ordinary reconnect at the backoff
floor, not a refusal.

The hub forwards the caller's `authorization` header (`Bearer <JWT>`) untouched. A request sent while a request is
handled carries the same header on when `forwardJwt` (`SNODRA_FORWARD_JWT`, true by default) is on; the handler sees
the token in `ctx.headers.authorization`. With `jwksUrl` and `issuer` (`SNODRA_JWKS_URL`, `SNODRA_ISSUER`) every
forwarded token is verified against the issuer's signing keys — RS256, the `iss` claim and the expiry, key selection by
`kid` — and `ctx.caller` carries the token's `sub`, its roles (from `SNODRA_SECURITY_ROLES_CLAIM`, `roles` by default,
a dotted path or `scope`) and its claims only after the signature held. A token that fails is `UNAUTHENTICATED` before
the handler is looked up (for an unserved type too), also when the keys cannot be fetched. Without a JWKS no token is
an identity: `ctx.caller` stays `undefined`, while a header that is not `Bearer <token>` or a token that is not a
signed JWS is still answered `UNAUTHENTICATED`.

A handler's `guard` decides who may call it: `authenticated()`, `role(name)`, `callerMatches(rule)` or
`messageMatches(rule)`, or several guards that must all allow. An anonymous caller is answered `UNAUTHENTICATED`
before the payload is decoded, so it cannot probe the payload's shape; a caller the rule refuses is
`PERMISSION_DENIED` once the payload decoded (a `messageMatches` rule reads that decoded message), and a payload that
does not decode is `INVALID_REQUEST` for any authenticated caller. A guard in a service without a JWKS fails `start()`
with a `ConfigurationError` naming the handler, so no handler acts on claims nobody verified. A guard rule that throws
refuses the caller, and only a literal `true` allows one.

A nested request carries the handled request's valid `traceparent` and, when one came in, its `tracestate`; an invalid
`traceparent` is dropped, never passed on. A request sent outside any handling carries neither.

`app.authStatus()` reports the kind (`none`, `token`, `jwt`, `certificate`), an access token's expiry, the last fetch
failure, the fetch and refresh counts, and the client certificate's fingerprint, end and rotations. `app.ready(timeoutMs?)`
resolves once the hub acknowledged the registration, rejects at once on a refusal (as `Rejected`/`ContractRejected`,
while the connection keeps retrying it), and fails `NEVER_SENT` after the timeout; call it after `start()`.

### Telemetry

`new App(settings, { telemetry })` takes a `Telemetry`; without one the app reports nothing (`NoTelemetry`). The
interface covers what levels 1, 2, 3 and 4 emit, with the released libraries' names and outcomes, the
level-4 hooks included (`sagaStarted`, `sagaEnded`, `sagaEvent`, `sagaCommandFailure`, `deadlineFired`, `externalCall`,
`countsSagas` and the saga fields of the gauges' read; see [Sagas](#sagas)):

- `requestDone(kind, type, outcome, seconds)`: one call through the hubs, from the call to its result with every hop,
  every retry and the wait for a live hub included. `kind` is `command` or `query`; `outcome` is `ok`, `no_handler`,
  `timeout`, `handler_disconnected`, `resource_exhausted`, `handler_error`, `denied`, `invalid_request`, `cancelled`,
  `unavailable` (no hub took it, its stream broke before the answer, or the app was stopped or never started) or
  `error`. A call that cannot reach a hub is reported too — `no_handler` for a hubless app. A call answered
  in-process, a call whose options refuse (a reserved header, a timeout out of range, an unencodable payload) and a
  call its caller cancels report nothing.
- `tokenFetched(result)`: one access token fetch, by `ok`, `http_error`, `oauth_error`, `io_error` or
  `bad_response`.
- `certificateRotated()` and `credentialsRefreshSent()`: a renewed client certificate presented after another one, and
  a `ClientMessage.credentials` written to a hub.
- `outboxPublished(outcome)`: one relay send attempt of one outbox entry, by `ok` or `failed`.
- `eventConsumed(processor, type, outcome)`: one consumed record, once, with its final outcome — `handled`,
  `duplicate`, `skipped`, `failed` or `parked` — under its type when the processor handles it, else `other`.
- `eventHandled(processor, type, seconds)`: one stage-1 attempt of one record, whether the handlers ran, failed or found
  the marker; a record whose payload its handler's message cannot hold is timed once too, for the decode attempt that
  fails (`SPEC-GAPS.md`, SG-1).
- `countsOutbox`: read once, when the relay starts; `true` makes the relay count the outbox for the two gauges.
- `observeGauges(read)`: called once by `start()`; `read()` returns `{ handlersInFlight, connectedHubs, outboxCounted,
  outboxPending, outboxOldestAgeSeconds, processors }` from memory, at each collection. `processors` carries one
  `ProcessorGauges` per started event processor: its state, its assigned segments' lag and its sampled letters.
- `handle(handling, run)`: runs a served request's handler (and, for a stream, its items) with the span of the request
  active; `handling` names the type, the kind and the request's valid `traceparent`/`tracestate`. An in-process call
  opens its own handling context, a child of the request being handled.
- `inject(headers)`: puts the trace context of the current span on the headers of a request about to be sent; the
  library takes back only a valid W3C `traceparent`, with its `tracestate`, and ignores every other key.

`NoTelemetry` implements all of them as no-ops; subclass it to override only the methods a service needs. The
OpenTelemetry implementation is the separate package:

```ts
import { observability } from 'snodra-messaging-observability';

const app = new App(settingsFromEnv(), { telemetry: observability() });
```

`observability()` reads the global meter and tracer providers and the globally installed propagator, and writes the
W3C trace context itself (on the API alone) when none is installed; pass `meterProvider`, `tracerProvider` or
`propagator` to choose them. The SDK, its exporters and its `AsyncLocalStorageContextManager` are the application's to
install before the app is built (the API's own context manager is a no-op, so without it a handler's span is not
current across its awaits). It records twenty-three instruments on the meter scope `snodra`: the six `snodra.hub.client.*`
ones, plus `snodra.outbox.published` (counter, `outcome`), `snodra.events.consumed` (counter, `processor`, `type`,
`outcome`), `snodra.event.handler.duration` (histogram, seconds, `processor`, `type`), the `snodra.outbox.pending`
and `snodra.outbox.oldest.age` gauges, which exist from the relay's first count — a service that never counted its
outbox has no series, so an uncounted outbox never reads as an empty one — and the three processor gauges
(`snodra.processor.state` with `processor`/`state`, `snodra.processor.lag` with `processor`/`segment`,
`snodra.dead.letters` with `processor`), which exist once a processor starts, and nine saga instruments, which record
what an app's sagas and idempotent handlers do: the counters `snodra.sagas.started` and
`snodra.sagas.ended` (`type`), `snodra.saga.events` (`type`, `outcome`), `snodra.saga.command.failures` (`type`,
`reason`), `snodra.deadlines.fired` (`name`) and `snodra.external.calls` (`handler`, `outcome`), each from its first
count, and the gauges `snodra.sagas.active` (`type`) and `snodra.saga.dispatch.pending`, from the app's first
successful sample, and `snodra.deadlines.due` (`name`), from the scheduler's first count. The interface's and the instruments' names
are not in the library-author specification yet (`SPEC-GAPS.md`, SG-17).

### An app, its handlers and its calls

```ts
import { App, HandlerError, authenticated, role, settingsFromEnv } from 'snodra-messaging';

const app = new App(settingsFromEnv());        // the SNODRA_* variables; fields passed here win

app.commandHandler(PlaceOrder, OrderReceipt, async (cmd, ctx) => {
  // A request sent while a request is handled carries its correlation id, its trace context and
  // its caller's token.
  const stock = await app.query(CheckStock({ quantity: cmd.quantity }), Stock);
  if (!stock.available) throw new HandlerError('out of stock', { details: { orderId: cmd.orderId } });
  return OrderReceipt({ orderId: cmd.orderId, total: 42 });
}, { guard: authenticated() });

app.queryHandler(GetOrder, Order, async (q) => orders.get(q.orderId), { guard: role('orders:read') });

await app.start();   // opens the stream, registers and serves; returns at once
// ...
await app.stop();    // the empty Register and its ack, the handler drain, the half-close

// or, inside another program's lifecycle:
await app.run();     // start, serve until SIGTERM/SIGINT, stop
```

`commandHandler(request, reply, handler, options?)`, `queryHandler(...)`, `streamHandler(request, item, handler,
options?)` and `subscriptionHandler(request, { initial, update }, handler, options?)` register one type each;
`options.guard` takes `authenticated()`, `role(name)`, `callerMatches(rule)`, `messageMatches(rule)` or several guards
that must all allow. The handler receives the decoded payload and a `HandlerContext`:

- `signal` aborts when the hub cancels the request or the app stops;
- `correlationId` is the request's `correlationId` header, or its id when the header is absent;
- `caller` is the verified caller (its `subject`, `roles` and `claims`), or `undefined` for an anonymous one; without a
  JWKS no token is an identity, so a forwarded token leaves it `undefined`;
- `headers` holds every header of the request, the two schema-version headers included.

A handler throw becomes the protocol's failure: `HandlerError(msg, { code })` answers that code (`HANDLER_ERROR` by
default, with its JSON `details`; `UNAUTHENTICATED`, `PERMISSION_DENIED` or `INVALID_REQUEST` when it names one), and
any other error — a received error that escaped the handler included — is `HANDLER_ERROR` with its message on one line.
So a handler refuses a request as invalid with `throw new HandlerError(message, { code: 'INVALID_REQUEST' })`: throwing
`InvalidRequestError`, the error a caller receives, answers `HANDLER_ERROR`, and for a command a saga sent that makes
the saga's failure notice `FAILED` instead of `INVALID`.
A request for a type the instance does not handle answers `NO_HANDLER`. The request's kind and mode are checked too: a
query sent to a command handler (or a command sent to a query handler) answers `NO_HANDLER`; a streaming or subscription
request sent to a unary query handler answers `INVALID_REQUEST`; a subscription request for a type the instance does not
serve answers `INVALID_REQUEST` with `no subscription handler for <type> on this instance`; an unknown kind answers
`INVALID_REQUEST` naming it, while a mode value hub.proto does not define is served as unary.

The handler's return is not inferred against the reply definition (a compiler instantiation-depth limit), so write
`return OrderReceipt({ ... })`: the definition's own call is compiler-checked, and the library re-encodes the same
value. A hand-built return that does not match answers `HANDLER_ERROR` at run time. A streaming handler's items are
`unknown` to the compiler for the same reason: build each with its item definition, and the library re-encodes it.

### Query modes

```ts
// Scatter-gather: every live instance of every owner answers; partial answers are answers.
const gathered = await app.gather(Inventory({ item: 'sku-1' }), InventoryLevel, { timeoutMs: 2000 });
for (const part of gathered.parts) {
  if (part.error !== undefined) console.error(part.service, part.instance, part.error.code);
  else console.log(part.service, part.instance, part.value.level);
}
console.log(gathered.targets, 'targets,', gathered.failed, 'failed,', gathered.timedOut, 'timed out');

// Streaming: an async iterable of the handler's items; a break or an abort cancels the stream.
const lines = app.stream(ListOrders({ customerId: 'c-1' }), OrderLine, { initialCredit: 16 });
for await (const line of lines) console.log(line.orderId, line.total);

// A subscription: the initial result, then an async iterator of the updates.
const sub = await app.subscribe(WatchOrder({ orderId: 'o-1' }), OrderStatus, OrderStatus);
console.log('initial:', sub.initial.status);
for await (const update of sub) console.log('update:', update.status);
```

A gather sends `RequestMode.SCATTER_GATHER` and returns `{ parts, targets, failed, timedOut }` when the hub's
`ReplyEnd` arrives; a part carries the target's `service` and `instance` and either its decoded `value` or its
`error`. The hub's own error (no live target, a command type, a subscription type) rejects the call. The local guard
is the hub's bound plus 1 s; a timeout or an abort after the write sends the hub a `Cancel`.

`app.stream` sends `RequestMode.STREAMING` on the first `next()`, numbers the parts from 1, and returns the decoded
items under the credit it grants: `initialCredit` (64 when absent) before the first `Flow`, then half the window after
that many parts were consumed. A break, `return()`, an abort or `await using` sends the hub a `Cancel`. The local guard
waits the hub's bound plus 1 s between parts (twice that for the first), then answers `TIMEOUT` and cancels. A gap in
the parts' numbers is `LOST_PARTS` and cancels the stream; a clean `ReplyEnd` that counts more parts than arrived is
`LOST_PARTS` too, but it writes no `Cancel` (the hub already ended the stream, as the Go and Python libraries and the
conformance contract's short-end check do). A `ReplyEnd` with an error answers its code; a lost hub stream is
`OUTCOME_UNKNOWN`.

`app.subscribe` sends `RequestMode.SUBSCRIPTION` and waits for the initial result (`ReplyPart.seq` 1) before it
returns `{ initial, ... }`; the updates follow as an async iterator (a quiet subscription has no idle timeout). The
initial part takes one credit, and the library refills half the window as the caller consumes (the initial part
included). Breaking out, `sub.cancel()`, an abort or `await using` cancels the subscription at the hub.

`maxResults` (`Request.max_results`; absent or 0 means no limit) ends a gather after that many successful parts, a
stream after that many items, or a subscription after that many updates (the initial result does not count). The hub
then ends the request and cancels the targets or the handler still working; `Gathered.targets` counts the parts it
ended with.

On the serving side, `streamHandler(request, item, handler)` runs an async generator: each yielded item is one
`ReplyPart` numbered 1, 2, 3, ..., written only under the caller's credit, and one `ReplyEnd` follows. A handler that
waits for credit past `SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS` (10 minutes) ends the stream with `TIMEOUT`; a hub
`Cancel` stops it with nothing more written. `subscriptionHandler(request, { initial, update }, handler)` answers the
initial request `<id>#0` like a query and returns an `Updates` handle: `emit(match, update)` pushes one update to every
served subscription of the type whose query the match accepts, `complete(match?)` ends them with a clean `ReplyEnd`,
and `fail(match?, error)` ends them with `HANDLER_ERROR`. A target is registered when its request is read, before its
admission; an update emitted meanwhile is held and written first (or dropped when the admission is refused or the hub
cancels it). `SNODRA_SERVER_MAX_SUBSCRIPTIONS` (1024) bounds them; one more is `RESOURCE_EXHAUSTED`. `stop()` ends every
served subscription with a `ReplyEnd` before it half-closes.

The subscription type is declared in `Register.subscription_query_types` on every `Register`; the hub then serves it in
mode `SUBSCRIPTION` only. A unary request of a streaming or subscription type answers `INVALID_REQUEST` naming the mode
to use, and a streaming or subscription request to a unary handler answers `INVALID_REQUEST` in a `ReplyEnd`; a command
type answers `NO_HANDLER`. A gather, a stream and a subscription are the hub's: without one (`hubEnabled` false) they
fail `NEVER_SENT` saying the app connects to no hub. A unary call without a hub answers in-process when this instance
serves the type (see below) and fails `NO_HANDLER` otherwise.

`app.send(PlaceOrder({...}), OrderReceipt, options?)` sends a command and resolves with the decoded reply;
`app.query(...)` does the same for a point query. The request's wire type and shape are the definition that built the
value, so pass `PlaceOrder({...})`, not a hand-built object. `options` carries `routingKey`, `timeoutMs`, `signal`,
`headers` and `retry`: extra headers the handler sees, never the names the library sets itself (`authorization`,
`traceparent`, `tracestate`, `correlationId`, `correlation-id` and both schema-version names, in any letter case —
those are refused with `InvalidRequestError` before anything is sent). `initialCredit` is the stream's or
subscription's window, and `maxResults` bounds a gather, a stream or a subscription; a command and a point query
ignore both.
A timeout or an abort after the request was written sends the hub a `Cancel`; a call that never reached the wire (the
5 s wait for an acknowledged stream, or an abort before the write) fails `NEVER_SENT`, so it is safe to retry. Every
call is also guarded locally: the hub's own bound for the request plus 1 s, whether or not the call chose a timeout.
`start()` and `stop()` are idempotent.

### Retries

Retries are opt-in, as the protocol asks: an app has no policy unless `SNODRA_SERVER_RETRY_ENABLED` is true, and then
the policy is `SNODRA_SERVER_RETRY_MAX_ATTEMPTS` (3), `SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS` (100),
`SNODRA_SERVER_RETRY_MULTIPLIER` (2) and `SNODRA_SERVER_RETRY_MAX_BACKOFF_MS` (2000); the four are checked even while
retry is off. A call may take its own `retry: new RetryPolicy({...})` (or its options), or switch the app's off with
`retry: false`. `new RetryPolicy()` is the reference default and `maxAttempts: 1` is no retry.

Only a failure where the handler never ran is retried for a command: the request never sent, `NO_HANDLER` and
`RESOURCE_EXHAUSTED`. A query is also retried after an unknown outcome: `TIMEOUT`, `HANDLER_DISCONNECTED` and a hub
stream broken after the request was written (`OUTCOME_UNKNOWN`). Anything else — a handler's own error, an auth
refusal, an invalid request — is the answer, never retried.

Every attempt is a new request with a fresh id and the remaining budget as its `timeout_ms` (never 0). The budget is
the caller's timeout, else the library's configured default, else the hub's per-type override or its default request
timeout, else 5 s; all attempts share it. The wait before attempt n is `initialBackoffMs × multiplier^(n-2)` jittered
by ±20 % on the injected clock, at the cap downward only (80-100 %), and a retry starts only with at least
`max(initialBackoffMs, 250 ms)` of the budget left after its wait; otherwise the last error is the answer. A gather, a
stream and a subscription are bound to the hub they were written to and are never replayed, so the policy applies to
`send` and `query`; Go, Python and Rust also retry a gather and a stream or subscription before its first part, and
widening to that is a documented limitation for the next parity phase (SPEC-GAPS SG-18). The outcome the call reports
is the one of its last attempt, with every attempt in its duration.

### Several hubs

`SNODRA_SERVER_ADDRESS` takes a comma-separated list of `host:port` targets (a `static://` prefix optional), or one
`dns:///name:port` that is resolved again every 30 s (its IPv4 addresses when it has any, else its IPv6 ones, without
repeats). The app opens one `Hub.Connect` stream per hub, all with the identical `Register` (only
`Register.initial_permits` differs), and knows each hub by its `RegisterAck.hub_id` — or its target as `host:port` for
an empty id. A target that answers an id another target keeps is closed and parked, out of the routing, the permit
split and the status, and connected again as soon as no kept target owns that id — the owner's address leaves a
`dns:///` answer, or the owner re-acks another id (even when that makes the owner a parked duplicate itself); a parked
address that itself left the DNS answer is dropped instead. An address that leaves a `dns:///` answer
leaves the routing at once, gets the empty `Register` and is closed after that ack: calls already written to it are
failed `OUTCOME_UNKNOWN` rather than awaited (a graceful drain waits for them; this slice does not — `SPEC-GAPS.md`,
SG-15).

Routing follows the protocol's "Several hubs": an unkeyed request goes round-robin over the acknowledged hubs (a
reconnecting hub is skipped), and a request with a `routingKey` goes to the live hub with the highest
`fmix64(fnv1a64(utf8(hub_id) ++ 0x00 ++ utf8(key)))`, compared as an unsigned 64-bit number, equal scores to the
smaller hub id as bytes. That is the same function in every official library, so a key keeps one hub whatever
language sends it; the shared test vectors are pinned in `packages/snodra-messaging/tests/hubs.test.mjs`.

Flow control is split: N counts the hubs that are live or still on their first connect attempt, and every stream
offers `ceil(maxConcurrentHandlers / N)`. When N shrinks every live stream is topped up to the new share with one
`Permits{count, grant}` (the hub raises its cap first), nothing is ever revoked, and the local bound stays
`maxConcurrentHandlers`. Every live stream gets an `InstanceStatus` with the acknowledged hub ids and the handlers in
flight every `statusIntervalMs`, and at once whenever the set of live hubs changes.

A unary request that was never written (the write threw because the stream had closed) moves to the next hub with the
same id and its full timeout, at most 8 moves; a hub that answers `NO_HANDLER` was never delivered, so the other live
hubs get the request in turn, each at most once, and when every live hub declined the last `NO_HANDLER` is the answer.
The candidates are the hubs that were live when the call started: a hub that joins later is not added (`SPEC-GAPS.md`,
SG-16).
A request already written — a unary call, a gather, a stream or a subscription — stays on its hub: a lost stream fails
it as `OUTCOME_UNKNOWN` (`LOST_PARTS` for a gap). No new hop starts after the call's deadline (its timeout, else 5 s).
A single-hub address keeps the one-stream routing: no split, no top-up and no move.

### Requests answered in-process

The owner's D-29 rules decide which calls this instance answers itself:

- **`alwaysRouteThroughHub` on** (`SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB=true`): every command and query goes
  through a hub, even when this instance handles the type. It needs a hub: on together with a hub turned off (or no
  address) it is refused when the app is built, naming both settings.
- **A hub, flag off**: a command, or a point query of a type that is not shared, is answered by this instance's own
  handler without going on the wire. A shared query goes through the hub even when this instance serves it (the hub
  spreads it over every owner), and so does every multi-part call (`gather`, `stream`, `subscribe`).
- **No hub** (`hubEnabled: false`, `SNODRA_SERVER_ENABLED=false`, or an explicitly empty address), flag off: a command,
  a point query, and a shared query of a type this instance serves are all answered in-process. A type it does not
  serve fails `NO_HANDLER`; `gather`, `stream` and `subscribe` fail `NEVER_SENT` (no hub can take them).

A local call goes through the same mode table, decoding, guards, caller and error mapping a forwarded request does,
with the headers a request through the hub would carry (both schema versions, the handled request's correlation id and
trace, and its `authorization` when `SNODRA_FORWARD_JWT` is on), and nothing on the wire: no permit, no routing key,
no timeout of the library's own and no retry. An anonymous caller of a guarded handler is refused `UNAUTHENTICATED`
before the payload is decoded, as through the hub. A point query of a type served by a streaming or subscription
handler is `INVALID_REQUEST`, as it is through a hub. The caller of a local call made inside a handler is the handled request's
caller, so its guards see the same identity the hub path would give them.

### Events

An event is a message a service publishes to the event store, and any number of services handle asynchronously.
Publishing needs a message store (the outbox) and an event store; both are `AppOptions` fields, and the in-memory ones
run without infrastructure:

```ts
import { App, MemoryEventStore, MemoryStore, message, settingsFromEnv, t } from 'snodra-messaging';

export const OrderPlaced = message('orders.OrderPlaced', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});

const app = new App(settingsFromEnv(), {
  store: new MemoryStore(),          // not durable: tests and local runs
  eventStore: new MemoryEventStore(), // not durable: tests and local runs
});

// The handler of one event type, in the `projections` processor.
app.eventHandler(OrderPlaced, async (event) => {
  await projections.apply(event);
}, { processor: 'projections' });

// Appends the event to the outbox in the transaction bound to the current context.
await app.publish(OrderPlaced({ orderId: 'o-1', total: 2500 }), { key: 'o-1' });
```

`app.publish(value, { key, signal })` builds the event from the definition that built `value` — a hand-built object is
refused, because the event type cannot be recovered from it — and appends it to the service's outbox **in the
transaction bound to the current context**: inside a handler, or inside `store.transaction(body)`, so the event and the
handler's rows commit together or not at all; outside any transaction it appends at once. The type is the
definition's, the id a fresh UUID, the key `key` (`undefined` spreads the event over the store's segments), the
timestamp its creation time, and the seven headers of the specification: `type`, `id`, `correlationId` (the handled
message's, or a fresh UUID), `timestamp`, `source` (`SNODRA_EVENTS_SOURCE`, `snodra.events`), `userId` (the verified
caller's subject, empty when anonymous) and `traceparent` when the work that publishes carries one, plus
`snodra-schema-version`. Publishing without a store or an event store fails with a `ConfigurationError` naming the
missing add-on.

**The relay.** Every instance runs a relay unless `SNODRA_OUTBOX_ENABLED` is false. It claims pending entries under a
lease (`SNODRA_OUTBOX_LEASE_MS`, 120 s, which must be longer than one send), publishes them in `(createdAt, seq)` order,
and marks each sent or failed; a store that wakes the relay on an append (`MemoryStore`, the SQL and MongoDB add-ons)
is published at once, the others at `SNODRA_OUTBOX_POLL_INTERVAL_MS` (the MongoDB wake is in-process: an append another
instance committed waits for the poll). One send may take at most 45 s (`SPEC-GAPS.md`,
SG-19); an entry the store rejects (`EventStoreRejectedError`) is given up at once, and another failure is one attempt,
retried at the next claim up to `SNODRA_OUTBOX_MAX_ATTEMPTS` (`SPEC-GAPS.md`, SG-20).

**The consumer.** Each processor reads its own subscription `<prefix>.<processor>` (`SNODRA_EVENTS_SUBSCRIPTION_PREFIX`,
the service name when absent; `SNODRA_CONSUMER_ENABLED`, true by default). For every record it:

- records the stage-1 marker `processor:<processor>:<eventId>` and runs the handlers **in one transaction**, so the
  marker and the handler's writes (an event it publishes included) commit together, and acknowledges the record only
  after the commit;
- treats an existing marker as a duplicate: the handlers are skipped and the record is acknowledged;
- skips (and acknowledges) a record of another `snodra-schema-version` than the one this processor consumes, logging
  the first skip per type and version;
- retries a failing handler `SNODRA_CONSUMER_MAX_ATTEMPTS` times in all (5), one fixed second apart, then hands the
  record to its dead-letter sink (`SNODRA_EVENTS_DEAD_LETTER_MODE`: `collection` parks it in the message store,
  `event-store` publishes it to the dead-letter source, `log` skips it; `SPEC-GAPS.md`, SG-23);
- hands a record that cannot be read — no `type` header, a payload that is not a JSON object, or one whose value the
  handler's message cannot hold (a shape mismatch, an integer above `2^53 - 1`; `SPEC-GAPS.md`, SG-1) — to the dead-letter
  sink with reason `INVALID` (or `HANDLER_FAILED` for an unreadable payload) and acknowledges it without retrying.

A record is never acknowledged before its handling committed, so a crash in between leaves it to the next subscription
of the same name. A subscription that fails is closed and joined again on 1 s doubling to 30 s. The consumer's handlers
receive the decoded event and a `HandlerContext` filled from the record: its `correlationId` header, its headers, no
caller (an event carries a `userId`, never a token), and a `signal` aborted at shutdown. A processor handles one record
at a time, and `stop()` drains the record in hand (at most 5 s) before it closes the subscription.

### Sagas

Define the state's shape and initial factory with `saga(name, { state }).initial(factory)`, then register the
definition with `app.saga(definition)` before startup. Use `.start(...)` to create or continue an instance and
`.on(...)` to handle events for existing instances. Each handler routes by its own event field, header or derived
association. The handler mutates the state and uses `SagaContext` to manage associations, end an instance, and
record commands, events and deadlines. Direct `App` sends, publishes and queries are refused in a saga handler.

As in Kotlin, only the first eligible normal start creates an instance, and only when none of this saga type's
routes matched a live instance. Every eligible `forceNew` start creates its own instance. A new instance runs
only the handlers matching its start association, in registration order. Use `.commandFailed()` for saga notices;
the reserved `snodra.SagaCommandFailed` type cannot be used in `.start()` or `.on()`.

Sagas require a saga-capable message store and an event store. They consume on `default`, even without ordinary
event handlers. For each saga type, the event marker, state and recorded effects commit in one transaction.
This separate stage runs even if the ordinary handlers fail or are sequenced behind a dead letter; it never runs
on a replay or a dead-letter retry. Conflicts retry up to `SNODRA_SAGAS_MAX_ATTEMPTS`; repeated failures are
parked with their saga marker. `SNODRA_SAGAS_ENABLED=false` validates registrations without subscribing to or
applying saga events.

The dispatch relay sends committed commands in sequence per saga, with a stable `idempotency-key` (`<sagaId>:<seq>`)
and without caller credentials. It invokes a local command handler when present unless `alwaysRouteThroughHub`
is enabled. It appends recorded events to the outbox in the transaction that marks those entries dispatched.
The [relay settings](#settings) control polling, the lease, the send timeout and retry attempts and backoff.
Leases configured below 30 ms use 30 ms at runtime so there is time to renew before expiry. Transient errors
hold back only their own saga; exhausted or permanent command failures are recorded before its later commands run.

A command given up produces `SagaCommandFailed` (`failed:<sagaId>:<seq>`). Register an ordinary
`app.eventHandler(SagaCommandFailed, handler)` in any processor or a saga's `.commandFailed(...)` to receive it.
The notice goes to both when present, stays inside the service, and is never published to the event store. If no
one takes it or delivery runs out of retries, the relay logs and counts it. Notice delivery retries independently
of the failed command. The handler wait is limited to the first half of the effective reservation (15 ms at the
30 ms minimum), leaving the second half for rollback and bookkeeping. Local transactions recheck that deadline
before returning for commit, even if the timer callback has not run. A timeout counts as a failed delivery.
If a stall carries delivery past expiry, the relay leaves it pending without counting an attempt or reclaiming
it in the same poll. A later poll or another relay can recover it, even while the old delivery is still running.
Processor and saga markers deduplicate committed transactional effects. The store cannot fence a bookkeeping
write already issued before expiry.

At shutdown, the saga relay stops taking work and waits up to five seconds for in-flight handlers before
signalling and abandoning them. It still awaits outstanding store operations, so slow store I/O can extend
shutdown. A rolled-back ordinary notice handler cannot resume writing through its ambient transaction in the
bundled message stores. Explicit plain operations and external side effects are outside that transaction.

For enabled sagas, the deadline scheduler claims due deadlines one at a time, up to 100 per poll. A `.deadline(...)`
handler runs in its own saga transaction with the scheduling message's correlation ID (or the deadline's ID if
absent), empty headers and the payload decoded by the handler's declared definition, if both are present. A failed
transaction leaves the claim to expire so it can be claimed again. The scheduler skips leases it knows have expired
or changed owners; the store cannot fence a commit already in progress. Deadline handling is at least once.
Deadlines whose saga is missing or ended, or whose handler was removed, are cancelled.
Shutdown aborts the handler's signal and awaits an in-flight firing or issued claim before stopping the consumers;
a claim that returns during shutdown is left to expire. A handler that ignores its signal gets five seconds, then is
abandoned: its firing rolls back and its claim expires, so the deadline fires again later. A deadline handler cannot
stop its own app: `stop()` rejects with `SagaError`.

While the app is started, `app.sagaFailures.list(sagaType?)` lists parked events oldest last failure first.
`retry(id)` and `retryAll(sagaType)` reapply compatible events to the original saga type and remove each parked
row in the transaction that applies it. A retry of a saga type this app does not run is refused. Missing handlers
or mismatched event versions leave the parked row unchanged; a failed retry records the latest error and adds its
attempts while preserving newer failure details. `discard(id)` removes a row without applying its event. Retry
and discard both preserve the event marker that prevents an ordinary redelivery from applying it. A retry leaves
a replacement with different event data or first-failure time alone. Shutdown refuses new administration calls,
signals running retries to stop, and waits for admitted operations and any already-issued store work to settle.
A retry handler that ignores its signal gets five seconds, then is abandoned and its retry rolls back.
A retry handler cannot stop its own app: `stop()` rejects with `SagaError`, and shutdown must be requested
outside that handler. Concurrent retries of one row through a shared local store are ordered through failure
bookkeeping. Exhausted store conflicts surface to the caller if the same parked row still exists.
Bookkeeping retries a store conflict up to twice with backoff; if the store still rejects the write, the call
rejects and the unrecorded attempt is not guaranteed durable. `retry` and `retryAll` reject with `SagaError`
when called from any active saga failure retry handler, across apps and parked IDs. Work that runs after
the originating handler has returned can retry normally.

With enabled saga registrations and telemetry that sets `countsSagas` at startup, the runtime samples live
instances and pending dispatch entries immediately and every 15 seconds after each sample settles. Each registered
saga type is included from the first successful sample, even at zero. The scheduler separately refreshes
`deadlinesDue` each poll; a counted name remains at zero when no longer overdue. `observeGauges` reads the cached
snapshots; shutdown waits for any outstanding sample, then drops the snapshots, so a stopped app reports
`sagasSampled: false` and no saga or deadline counts. `snodra-messaging-observability` sets `countsSagas` and records
the saga hooks and gauges as nine instruments (below); after shutdown its callback observes no saga series, though a
cumulative metric reader may keep exporting the last observed value, so rely on the service's liveness, not the
gauge alone.

`sagaFixture(definition, { now? })` from `snodra-messaging/testing` drives one saga step by step without a hub,
timers or background loops, over the production saga stage and deadline firing on a `MemoryStore` with one attempt
per step. Every step is awaited; a step called before the previous one settled is refused, so a missing `await` is
caught by the next step (one on the last step is not detected). A handler error or a state that does not round-trip
fails the step naming the saga. `whenCommandFailed` delivers the notice `failed:<entryId>`
of the last matching recorded command and refuses a command never sent. `whenTimeElapses` fires each due deadline at
its own due time, in due order, at most 10 000 per step. The dispatch expectations compare type and canonical JSON
with what the `when…` steps recorded since the last `given…` step. See the
[package README](packages/snodra-messaging/README.md#testing-sagas).

## Idempotent adapters

Register an adapter with `app.idempotentCommandHandler(request, reply, handler, options?)` or
`app.idempotentEventHandler(event, handler, options?)`. Both require a message store that implements
external calls (`MemoryStore` for local runs). Command guards and event `processor` and `replay` options
work as in ordinary registrations.

The default key is the `idempotency-key` header (`IDEMPOTENCY_KEY_HEADER`); a saga command sets it to
`<sagaId>:<seq>`. Use `options.key(payload, context)` to derive a key, especially for events. Blank or missing
keys fail before any record is written. One key identifies one external call across all handlers in the store;
use distinct keys for distinct calls. Pass the same key to the partner when it supports deduplication.

The first call runs the handler. A repeat replays the stored reply (or treats a successful event as handled),
rethrows a stored failure, or reports an unknown outcome. `retryable(cause?)` resets the record so a later
attempt can run; `unknownOutcome(cause?)` records `UNKNOWN`. Both travel as `HANDLER_ERROR` with their
marker in `details`, so the saga relay can distinguish the outcomes. A call whose lease is still live is
retryable. When the lease lapses, the adapter gives the call up as unknown unless `externalIdempotent: true`
allows a new owner to run it again because the partner deduplicates by key.

External-call records commit independently of the processor transaction; an event handler's body still runs in
that transaction. `externalCallLeaseMs` bounds how long the adapter waits for acquisition and for settlement.
Acquisition timeout is retryable without running the body. An already-issued store operation can still finish
after a timeout; settlement is checked against its owner token. A finished body whose success cannot be recorded
reports an unknown outcome, or a retryable failure if the partner deduplicates. Before reporting that unknown
outcome, the adapter makes a separate best-effort `UNKNOWN` write with its own five-second wait bound.

Caller cancellation does not cut short settlement of a completed effect. On shutdown, `stop()` keeps the store
available for settlement already admitted, including that follow-up, and waits only within those bounds. The
normal handler drain still applies: an abandoned handler cannot start bookkeeping after the adapter drain closes.
Shutdown does not wait past the bookkeeping bounds for an uncancellable store operation to finish, and leaves no
adapter timers running.

## Webhook ingress

An HTTP endpoint can call `verifyWebhook(secret, previousSecret, headers, rawBody)` before
parsing the body. It accepts a matching `X-Snodra-Webhook-Secret` or `X-Snodra-Signature` (HMAC-SHA256 hex,
optionally prefixed with `sha256=`). The previous secret is optional for rotation. `webhookHmacHex` creates
the signature from the same raw bytes.

After verification and translation, call `app.acceptExternal(source, deliveryId, event, { headers, signal })`
on a started app with a message store. Use a stable partner delivery ID and an event built with `message(...)`.
The call awaits local processors and sagas; it does not publish to the event store. Extra headers can route a
saga, but cannot supply a caller or user identity. The app supplies the event ID, source, type and schema version.

Both `'accepted'` and `'duplicate'` let the sender stop retrying. Unhandled or version-skipped events are accepted
without an ingress marker. A dispatch failure rejects so the sender can retry; committed processor and saga
markers prevent repeating their transactional effects. Concurrent deliveries of the same key on one app are
ordered; across instances the store's markers protect committed effects, and store conflicts can still require
redelivery.

An active delivery cannot reenter ingress with the same key, directly or through another delivery. Call
`app.stop()` outside the active ingress chain. Saga handlers cannot call `app.acceptExternal`; use
`SagaContext` to record saga effects. On abort, the library stops waiting for the handler body and rejects new
tracked store work. Issued operations on the handler's own transaction settle before that transaction rolls back.
Transactions the handler began itself start rolling back at the same moment, and operations on independent
sessions (other transactions, the store's own short writes) are joined after the handler's transaction has ended,
before `acceptExternal` settles and before shutdown closes the store. A row lock held either way between the
handler's transaction and an independent one therefore cannot hold shutdown open. This covers the bundled
message-store ports and calls the library makes through the ports. A handler's own raw driver or uninstrumented
custom store calls are outside that tracking, and an operation that waits on something else (a lock held outside
the app, an unresponsive database) can still extend shutdown: the ports cannot cancel it.
The SQL add-on drops a revoked request for a pooled connection before starting SQL, returning any late checkout
to the pool. A SQL session refuses statements once its transaction starts ending, so a retained `tx.inner` cannot
reach a recycled connection. Idempotency acquisition runs independently of the caller's transaction: a bundled
store call made inside a custom `ExternalCallStore` follows the caller's cancellation and the lease bound, so a
queued pool checkout there is dropped without writing. A custom port's own driver promise is not cancelled; the
adapter only stops waiting for it.
After caller cancellation, a completed idempotent effect can still settle through the adapter's bounded
bookkeeping until app shutdown closes settlement admission.

## Partner sources

`app.externalSource(name, provider, translator)` registers a partner's event stream, read from `start()` to `stop()` by
one reader per source whatever `consumerEnabled` says. The provider is an add-on's subscription over the partner's
source (`kafkaExternalSource` in `snodra-messaging-kafka`, whose `options` reach a partner cluster that needs TLS or
SASL; see the add-on's README); the translator turns each `ExternalRecord` (source, key,
headers, payload, segment, position) into `{ event, dedupeKey? }`, or `undefined` to ignore it. The event is dispatched
locally as `acceptExternal` dispatches it (the ordinary handlers of every processor, then the sagas; no caller, no user)
under the id `<name>:<dedupeKey>`, else `<name>:<segment>:<position>`, and the record is acknowledged once applied,
ignored or given up. A translator or handler error retries the record up to `consumerMaxAttempts` invocations, one
second apart, then logs it and skips it. The warning names the source and the position and carries the error's message,
never the record's payload as such, though an error's own message (a JSON `SyntaxError`, say) can quote part of it, as
in the other libraries. An `InvalidRequestError` or `MessageStoreInvalidMessageError` skips it at once. An event of
another version than its handlers and sagas consume is acknowledged without running anything. Nothing is dead-lettered.
A failed subscription is closed and joined again after a backoff (1 s doubling to 30 s); a reader ended by an error
outside the translator and the handlers, or by a provider whose `next()` resolves no event, stays stopped with a
warning naming the source and is listed by `app.stoppedSources()`. `stop()` aborts the
record in hand (it is not acknowledged and comes again), leaves the subscriptions and closes the providers.

The name is stable: it prefixes the dedupe ids. A blank name, surrounding spaces, `processor`, `saga`, `ingress`,
`failed`, a name whose first `:`-separated part is one of those four (`failed:x`; stricter than the other libraries,
`SPEC-GAPS.md` SG-41), a name registered twice, a provider whose `name` differs and an app without a message store are
refused with `ConfigurationError`. `app.acceptExternal` refuses such a source the same way, with `InvalidRequestError`.

### Stores and the in-memory implementations

`AppOptions.store` is a `MessageStore` and `AppOptions.eventStore` is an `EventStore`. Both ports are declared in full,
so a third-party add-on compiles once against the level-2 surface:

- **`EventStore`** (`packages/snodra-messaging/src/eventstore.ts`): `name`, `capabilities` (`replay`, `lag`,
  `native-dead-letter`, `browse`), `publish(event)`, `subscribe(spec)` and `compare(a, b)`. A subscription hands out
  `Assigned`/`Revoked`/`Delivery` events through `next()`, and `ack`, `redeliver`, `pause`, `resume`, `segments` and
  `close` complete it. `admin(spec)` is the reset side (`members`, `plan`, `apply`); the in-memory store implements it
  and an add-on without `replay` throws `EventStoreUnsupportedError('replay')`. A publish the store will never take is
  `EventStoreRejectedError` (the relay gives it up), any other failure `EventStoreFailedError`; a bad subscription or
  a position the store cannot read is `EventStoreInvalidError`, and an apply while instances read is
  `EventStoreSubscribersActiveError` naming them.
- **`MessageStore`** (`packages/snodra-messaging/src/store.ts`): `name`, `transaction(body)` (a nested call joins the
  bound transaction; `begin`/`commit`/`rollback`/`plain` are the manual forms, `Tx.inner` is the add-on's session type),
  and the ports `outbox`, `processed`, `deadLetters`, `control`, `external` and `sagas`. `external` and `sagas` are
  implemented at level 4; the other four carry levels 2 and 3. A store may also
  implement `StoreLifecycle` (`useClock`, `initSchema`, `checkSchema`, `background`), which the app calls around its life.
- **`MemoryStore` and `MemoryEventStore`** run the level-2 and level-3 contract and the in-memory reset in one
  process: real transactions (a second live transaction writing a record is a `MessageStoreConflictError`), the outbox
  under a lease with the append wake, one marker per id, the dead letters sequenced per key and the processors'
  control state, one log per source in four segments, one subscription per name shared
  by its members, `lag`, and `admin(spec)`'s members, plan and apply (the store declares `replay`). Neither is
  durable: `MemoryEventStore` warns once that it is not, and `MemoryStore` does not warn. Both are
  for tests and local runs. `MemoryEventStore` takes `{ segments }`; `MemoryStore` takes `{ clock }`.
  `MemoryStore` also implements the level-4 message-store ports: direct calls to the transactional saga ports may
  join the caller's transaction (the saga event stage opens its own), while
  external-call writes, dispatch relay bookkeeping and deadline claims commit independently.

The four add-ons in this workspace implement the ports against real infrastructure: `snodra-messaging-kafka` and
`snodra-messaging-rabbitmq` are event stores, `snodra-messaging-sql` and `snodra-messaging-mongo` are message stores.
Each is published on npm; see each package's README for its settings, guarantees and tested platforms.

### Conformance kits

The two kits ship under the `snodra-messaging/testing` subpath, with the specification's check ids, so an add-on (this
repository's or a third party's) proves its port:

```ts
import { runEventStoreConformance, runStoreConformance } from 'snodra-messaging/testing';

// The nine event-store checks; `open()` returns one service instance per call. With `{ level: 3 }`
// the run adds the capability checks the store's declarations pick.
await runEventStoreConformance({ source: 'snodra.events', open: () => kafka(config), markers: store.processed });

// The nine message-store checks; `open()` returns the store once. With `{ level: 3 }` the run adds
// the eight level-3 checks.
await runStoreConformance(() => sql(config));
```

`EVENT_STORE_CHECKS` and `MESSAGE_STORE_CHECKS` are the check lists (`checks.txt` and `store-checks.txt` in the source
hold the same ids, and a test compares them); `EVENT_STORE_L3_CHECKS` and `MESSAGE_STORE_L3_CHECKS` are the level-3 ones
(`checks-l3.txt`, `store-checks-l3.txt`).
Use `runStoreConformance(open, { level: 4 })` for all 28 message-store checks (9 + 8 + 11), including the external
call and saga checks in `MESSAGE_STORE_L4_CHECKS` (`store-checks-l4.txt`). `MemoryStore` passes all 28.
Each kit runs its checks in order, stopping at the first failure with the check's id and the store's name. A kit
imports Node's standard library and the core only, so an add-on depends on the core and never the reverse.

### Settings

`settingsFromEnv()` reads the released libraries' names for the hubs, materialises every default and validates every
value. A blank variable changes nothing; a field passed to `new App` wins over the environment. The materialised
`instance` is one id, so two apps built from the same settings object register as one instance and the hub replaces the
first session: call `settingsFromEnv()` once per app, or give each app its own `instance`.

| Field | Variable | Default |
|---|---|---|
| `service` | `SNODRA_SERVICE_NAME` | required |
| `instance` | `SNODRA_INSTANCE_ID` | a fresh UUID |
| `address` | `SNODRA_SERVER_ADDRESS` | `static://snodra-server:7000`; a comma-separated list, or one `dns:///name:port` |
| `hubEnabled` | `SNODRA_SERVER_ENABLED` | `true` (off opens no stream and answers own unary calls in-process) |
| `alwaysRouteThroughHub` | `SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB` | `false` (on: every call goes through the hub; refused with no hub) |
| `maxConcurrentHandlers` | `SNODRA_MAX_CONCURRENT_HANDLERS` | `256` |
| `reconnectBackoffMinMs` | `SNODRA_RECONNECT_BACKOFF_MIN_MS` | `500` |
| `reconnectBackoffMaxMs` | `SNODRA_RECONNECT_BACKOFF_MAX_MS` | `5000` |
| `requestTimeoutMs` | `SNODRA_SERVER_REQUEST_TIMEOUT_MS` | none (`0`) |
| `retry` | `SNODRA_SERVER_RETRY_ENABLED` (`false`), `SNODRA_SERVER_RETRY_MAX_ATTEMPTS` (`3`), `SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS` (`100`), `SNODRA_SERVER_RETRY_MULTIPLIER` (`2`), `SNODRA_SERVER_RETRY_MAX_BACKOFF_MS` (`2000`) | none (opt-in; on: 3 attempts, 100 ms doubling to 2 s) |
| `statusIntervalMs` | `SNODRA_SERVER_STATUS_INTERVAL_MS` | `5000` (an `InstanceStatus` on every stream) |
| `streamCreditTimeoutMs` | `SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS` | `600000` (a streaming handler waits this long for the caller's credit) |
| `maxSubscriptions` | `SNODRA_SERVER_MAX_SUBSCRIPTIONS` | `1024` (subscriptions served at once) |
| `token` | `SNODRA_SERVER_TOKEN` | none (`Register.credentials.token`) |
| `tokenFile` | `SNODRA_SERVER_TOKEN_FILE` | none (wins over `token`; re-read at every connection and heartbeat) |
| `oauth2TokenUrl` | `SNODRA_SERVER_OAUTH2_TOKEN_URI` | none (`Register.credentials.jwt`; the other credential kind) |
| `oauth2ClientId` | `SNODRA_SERVER_OAUTH2_CLIENT_ID` | the service name |
| `oauth2ClientSecret` | `SNODRA_SERVER_OAUTH2_CLIENT_SECRET` | none |
| `oauth2ClientSecretFile` | `SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE` | none (read at every fetch; wins over the secret) |
| `oauth2Scope` | `SNODRA_SERVER_OAUTH2_SCOPE` | none |
| `oauth2Ca` | `SNODRA_SERVER_OAUTH2_CA` | the system's roots |
| `tls` | `SNODRA_SERVER_TLS` | `false` (plain text) |
| `tlsCa` | `SNODRA_SERVER_TLS_CA` | the system's roots |
| `tlsServerName` | `SNODRA_SERVER_TLS_SERVER_NAME` | the dialled host |
| `clientCert` | `SNODRA_SERVER_TLS_CLIENT_CERT` | none (implies TLS; it is the credential) |
| `clientKey` | `SNODRA_SERVER_TLS_CLIENT_KEY` | none |
| `jwksUrl` | `SNODRA_JWKS_URL` | none (without it no token is an identity) |
| `issuer` | `SNODRA_ISSUER` | none (required with `jwksUrl`) |
| `rolesClaim` | `SNODRA_SECURITY_ROLES_CLAIM` | `roles` (a dotted path, or `scope`) |
| `forwardJwt` | `SNODRA_FORWARD_JWT` | `true` |
| `eventsSource` | `SNODRA_EVENTS_SOURCE` | `snodra.events` (the event store's source) |
| `subscriptionPrefix` | `SNODRA_EVENTS_SUBSCRIPTION_PREFIX` | the service name (a processor's subscription is `<prefix>.<processor>`) |
| `outboxEnabled` | `SNODRA_OUTBOX_ENABLED` | `true` (this instance's relay runs) |
| `outboxPollIntervalMs` | `SNODRA_OUTBOX_POLL_INTERVAL_MS` | `200` (the longest wait between two claims) |
| `outboxBatchSize` | `SNODRA_OUTBOX_BATCH_SIZE` | `100` (the most entries one claim returns) |
| `outboxMaxAttempts` | `SNODRA_OUTBOX_MAX_ATTEMPTS` | `10` (the sends of one entry before it is given up) |
| `outboxLeaseMs` | `SNODRA_OUTBOX_LEASE_MS` | `120000` (how long a claim holds its entries; must be longer than the 45 s send) |
| `storeInitSchema` | `SNODRA_STORE_INIT_SCHEMA` | `true` (apply the message store's schema at start; off checks it) |
| `consumerEnabled` | `SNODRA_CONSUMER_ENABLED` | `true` (this instance reads its processors' subscriptions) |
| `consumerMaxAttempts` | `SNODRA_CONSUMER_MAX_ATTEMPTS` | `5` (one record's handler attempts in all) |
| `deadLetterMode` | `SNODRA_EVENTS_DEAD_LETTER_MODE` | `collection` (where unhandleable records go: `collection`, `event-store` or `log`) |
| `deadLetterRetentionMs` | `SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS` | `2592000000` (30 days, at least `1000`; retention before unblocking its key) |
| `sagasEnabled` | `SNODRA_SAGAS_ENABLED` | `true` (enable registered sagas) |
| `sagaMaxAttempts` | `SNODRA_SAGAS_MAX_ATTEMPTS` | `5` (at least `1`) |
| `sagaRelayPollIntervalMs` | `SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS` | `500` ms (at least `1`) |
| `sagaRelayLeaseMs` | `SNODRA_SAGAS_RELAY_LEASE_MS` | `30000` ms (at least `1`) |
| `sagaRelayMaxAttempts` | `SNODRA_SAGAS_RELAY_MAX_ATTEMPTS` | `10` (at least `1`) |
| `sagaRelayInitialBackoffMs` | `SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS` | `1000` ms (at least `0`) |
| `sagaRelayMaxBackoffMs` | `SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS` | `300000` ms (at least `0`) |
| `sagaRelaySendTimeoutMs` | `SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS` | `60000` ms (at least `1`) |
| `deadlinePollIntervalMs` | `SNODRA_DEADLINES_POLL_INTERVAL_MS` | `1000` ms (at least `1`) |
| `deadlineLeaseMs` | `SNODRA_DEADLINES_LEASE_MS` | `30000` ms (at least `1`) |
| `externalCallLeaseMs` | `SNODRA_EXTERNAL_CALLS_LEASE_MS` | `300000` ms (at least `1`) |

The saga runtime, dispatch relay, deadline scheduler and idempotent adapters use their respective settings.

One credential kind per app: a token or token file, an OAuth2 grant, or a client certificate. A client certificate
implies TLS and cannot be combined with a token; the OAuth2 settings need their token URI and a client secret. The
other `SNODRA_*` names of the released libraries are deferred to the slices that use them:
`SNODRA_SERVER_LOAD_FACTOR`, `SNODRA_SERVER_TAGS`, `SNODRA_SERVER_PRIORITIES`, and the remaining processor-control
settings. The store add-ons read their own variables (`SNODRA_KAFKA_*`, `SNODRA_RABBITMQ_*`,
`SNODRA_STORE_SQL_*`, `SNODRA_STORE_MONGO_*`); each add-on's README lists them. Since 0.4.0
the SQL and MongoDB add-ons also read the seven retentions every released store add-on reads —
`SNODRA_OUTBOX_RETENTION_MS` (7 days), `SNODRA_IDEMPOTENCY_RETENTION_MS` (30 days),
`SNODRA_EXTERNAL_CALLS_RETENTION_MS` (30 days), `SNODRA_SAGAS_ENDED_RETENTION_MS` (30 days),
`SNODRA_SAGAS_DISPATCH_RETENTION_MS` (7 days), `SNODRA_SAGAS_FAILED_RETENTION_MS` (30 days) and
`SNODRA_DEADLINES_RETENTION_MS` (7 days) — and the SQL add-on `SNODRA_STORE_SQL_PURGE_INTERVAL_MS` (60 000 ms; 0 or
negative turns its purge off): the SQL store purges by them, the MongoDB store creates its TTL indexes from them. The
core reads none of them. No `SNODRA_*` variable configures the shutdown: the reference libraries use the protocol's own
bounds, and so does `stop()`.

### Errors

Every error the library raises has a stable `code`; match the code, not the message text. The protocol codes are
`NO_HANDLER`, `TIMEOUT`, `HANDLER_DISCONNECTED`, `HANDLER_ERROR`, `UNAUTHENTICATED`, `INVALID_REQUEST`,
`PERMISSION_DENIED`, `RESOURCE_EXHAUSTED` and `CANCELLED`, each with a class of the same meaning. The library adds
`NEVER_SENT` (the request was not written, including the readiness wait and a pre-write abort), `OUTCOME_UNKNOWN` (it
was written but no answer came), `LOST_PARTS` (a gap in a stream's or subscription's part numbers, or a clean end that
counts more parts than arrived), `REJECTED` (the hub refused the `Register`), `CONTRACT_REJECTED` (the hub refused it
because a contract is live with another schema), `REGISTRATION_CLOSED` (a handler registered after `start()`),
`INVALID_CONTRACT` (a contract cannot be declared), `CONFIGURATION` (a bad setting) and `CONNECTION_FAILED`.
`HandlerError` is the one a handler throws; `RemoteHandlerError` is the one a caller receives for a handler's
`HANDLER_ERROR`; `ContractRejected` extends `Rejected`, so a caller that catches the base still catches it.

## Payload codec

A payload is a plain UTF-8 JSON object. The caller names the top-level fields that hold integers. For each named field,
the codec:

- reads the exact JSON number token, not the rounded JavaScript `number` that `JSON.parse` produces;
- accepts integer values in the range `-(2^53 - 1)` to `2^53 - 1`, including equivalent forms such as `1.20e1` and
  `90071992547409910e-1`;
- refuses a missing field, a non-number, a fractional value, and a value outside the safe range, so it never silently
  rounds;
- writes only values that are already safe integers, and refuses the rest.

Fields not named as integers are left to the JSON encoder and decoder. The codec refuses malformed UTF-8, malformed
JSON, a root that is not an object, and an encoding input that is not a plain object. A leading UTF-8 BOM is stripped,
and duplicate keys keep the last value, as `JSON.parse` does; tests pin both.

This slice checks top-level fields only. The public message layer validates every integer in the shape, nested ones
included, before it hands the top-level integer names to the codec.

## Requirements

- Node.js 24 or later
- npm

## Development

```sh
npm ci
npm test
npm run typecheck
npm run build
npm run format:check
npm run lint
npm run check
bash scripts/check-proto-sync.test.sh
bash scripts/gen-proto.sh
```

`npm test` builds the package first, then runs the tests. The payload tests import the TypeScript sources directly;
the message, binding and stream tests import the built ESM output. `npm run typecheck` also checks the type-level
tests in `packages/snodra-messaging/tests/types.test.ts`. `npm run build` emits JavaScript under
`packages/snodra-messaging/dist`, which is ignored by Git.

`scripts/check-proto-sync.sh` compares `proto/hub.proto` with the server's copy. `scripts/gen-proto.sh` regenerates the
bindings with the pinned `ts-proto` generator and the `protoc` npm package's bundled compiler. The generated file is committed;
CI regenerates it and fails on a difference. Generated code is excluded from the formatter and linter, as is common
for generator output; it is still typechecked and tested.

## Limits

This slice connects to **one or several hubs** — a comma-separated `SNODRA_SERVER_ADDRESS` or one `dns:///name:port`
resolved every 30 s — with one stream per hub, duplicate-address parking, round-robin and rendezvous routing, the
permit split and its `Permits.grant` top-ups, `InstanceStatus` reporting, the never-written move with its 8-move cap
and the `NO_HANDLER` walk. It answers the calls the owner's D-29 rules give to the instance in-process: with a hub, an
own command or non-shared point query; without one, also a shared query (multi-part calls always need a hub). It has
command, query, streaming and subscription handlers, unary sending, scatter-gather, streams and subscriptions,
flow-control permits, the message contracts of the handled types and their version headers, the static token/token
file and OAuth2 credentials with their refreshes, TLS and mutual TLS with the client certificate read again at every
connection and a live stream rolled over when the files hold a new pair (before the old certificate's `notAfter`),
the forwarded caller's token and the reserved-header refusal, the JWKS verifier and the handler guards, the caller,
the trace floor, `authStatus()` and `ready()`, start/stop/run and the reconnect stack, the opt-in send retry policy,
and the telemetry interface (level 1's calls, credentials and handling, plus level 2's consumed-event, handled-event
and outbox reporting) with the OpenTelemetry add-on emitting level 1's six instruments, level 2's five and level 3's
three processor instruments, plus the nine saga instruments. A request the hub routes before its
`RegisterAck` is served at
once on the stream it arrived on. Level 2 adds the event contracts of the handled event types, `publish` through the
outbox, the relay, the consumer, the in-memory event and message stores, and the two kits for add-ons; the four store
add-ons implement the ports against real brokers and databases and are published on npm; level 3 adds the consumer's
dead letters and pause, the control plane with the leased reset, the processor status and instruments, and the App's
`pauseProcessor`/`resumeProcessor`/`resetHandler` surface, the SQL and MongoDB stores' dead letters and processor
control, the Kafka reset side, the RabbitMQ Streams add-on's level-3 kit run with no `replay`, and the level-3 interop
profile. Level 4, claimed as of 0.4.0, adds the saga runtime, the idempotent adapters, webhook ingress, partner
sources, the saga fixture and the saga instruments, with the in-memory, SQL and MongoDB message stores passing all 28
store checks, the SQL purge and the MongoDB TTLs driven by the seven retention settings, and the Kafka add-on's client
`options` for TLS and SASL.
`examples/conformance-service` is the service the
conformance runner drives, and `scripts/conformance.sh` starts the hubs, runs the runner and keeps its report;
`examples/store-interop` is the TypeScript probe of the cross-language stores profile. Every registration
refusal is retried at the cap with the reason kept in `app.rejection()` (and reported by `ready()`), never ending the
connection.

The generated bindings, the `@grpc/grpc-js` dependency, the stream wrapper, the heartbeat loop, the stream reader, the
connect handshake, the reconnect loop, the hub pool, the rendezvous score, the JWKS verifier, the trace floor, the
handler context storage and the test fixtures are internal. The production dial uses `@grpc/grpc-js` with plain-text
credentials unless TLS is configured, and `createSsl` with the CA and the client pair when it is. The JWKS fetch uses
the built-in `fetch` bounded by an `AbortSignal`, and `node:crypto` verifies RS256; no new runtime dependency was
added. Tests never talk to a real hub or fetch real keys: they use the in-memory pair, the scripted hub and the local
JWKS fixture, and the app takes its dial, clock, DNS resolver and JWKS fetch from internal test seams (the client
certificate test dials a closed local port only to watch which pair each connection presents).

The handler's return value is validated at run time against the reply definition, not by the compiler: a value that
does not match answers `HANDLER_ERROR`. Write `return OrderReceipt({...})` so the definition's own call checks it at
the call site. A streaming handler's items are `unknown` to the compiler for the same reason: build each with its item
definition, and the library re-encodes it. `app.send` finds the request's definition from the value that definition
built (a `WeakMap`), so a hand-built object is refused with a `TypeError`; pass `PlaceOrder({...})`. `app.send`'s
request is `unknown` at the type level, so the request/reply pairing is not checked: a phantom brand on the value
`message()` returns is the pre-v1 improvement for that. The local guard is the hub's bound for the request plus 1 s
(the per-type override or the ack's maximum; 60 s when an ack names neither), whether or not the call chose a
timeout.

`stop()` follows the reference order: the empty `Register` and its ack (at most 1 s), then every served subscription
ends with a `ReplyEnd` and the handlers in flight finish with their replies still going out (at most 5 s), then
whatever is still running is aborted through its `signal`, then the heartbeat stops and the stream half-closes (at most
2 s more for the hub's side), and only then do calls still waiting for an answer fail with `OUTCOME_UNKNOWN`. A handler that finishes during `stop()` therefore still
gets its reply. The release workflow publishes all six packages with `gh workflow run release.yml -f version=<version>`:
one trusted-publishing environment per package, the core first, the four store add-ons after it with their
`snodra-messaging` dependency pinned to the version, and the tag last. All six packages are on npm; `latest` is the
newest release. Integers wider than the JavaScript safe range remain refused rather than
represented by a private extension. The open specification questions are in [`SPEC-GAPS.md`](SPEC-GAPS.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).

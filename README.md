<p align="center">
  <img alt="Snodra Messaging for TypeScript mascot" src="docs/assets/brand/svg/snodra-messaging.svg" width="160">
</p>

<h1 align="center">Snodra Messaging (TypeScript)</h1>

<p align="center">
  Commands, queries, streams, scatter-gathers and subscriptions — events through an outbox, processors with control,
  sagas and idempotent external calls — for Node.js services, routed by Snodra Server.
</p>

<p align="center">
  <a href="https://github.com/snodra/snodra-messaging-ts/actions/workflows/ci.yml"><img alt="ci" src="https://github.com/snodra/snodra-messaging-ts/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://www.npmjs.com/package/snodra-messaging"><img alt="npm" src="https://img.shields.io/npm/v/snodra-messaging"></a>
  <img alt="Node.js" src="https://img.shields.io/badge/Node.js-24+-5FA04E?logo=nodedotjs&logoColor=white">
  <a href="https://snodra.damoreira.com/docs/messaging/typescript/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

One package, `snodra-messaging`, that gives a Node.js service what it needs to send and serve requests in a Snodra
system, with the same wire protocol as services written with any Snodra library: you write async functions, the
library keeps the hub streams, permits, reconnects, retries and timeouts.

- **Commands and queries** through Snodra Server, with deadlines, routing keys and an opt-in retry policy. A command or
  a point query of a type the service handles itself, not shared, is answered in-process by its own handler;
  `alwaysRouteThroughHub` sends it through the hub like any other request.
- **A service without a hub**: `hubEnabled: false` (`SNODRA_SERVER_ENABLED=false`) opens no stream; the service's own
  commands and queries, shared ones too, are answered in-process, another type fails with `NO_HANDLER`, and a gather, a
  stream and a subscription fail `NEVER_SENT`, because they need the hub.
- **Every query mode**: point (`send`, `query`), scatter-gather (`gather`), streaming (`stream`, an async iterator) and
  subscription (`subscribe`), with `streamingQueryHandler` and `subscriptionQueryHandler` on the serving side.
- **Message contracts**: `message(name, { version?, shape })` declares a wire type, its version (1 by default) and a
  shape built with `t`; the library generates its JSON Schema (or keeps a checked-in one byte for byte) and declares
  the contract of every handled type and consumed event, and every request and event carries its version headers.
- **Events** through an outbox: `app.events.publish` appends the event in the transaction bound to the current context, and a
  relay in every instance publishes it to the event store, at least once. `key` is the order key.
- **Event processors** with processed-event markers: `app.eventHandler(definition, handler, { processingGroup })` runs in the
  `default` processor or a named one, each with its own subscription and `processor:<processor>:<eventId>` markers, so
  a redelivery is skipped and one processor's failure does not hold another's.
- **Dead letters and processor control**: a record that exhausts its attempts is parked in the message store
  (`collection`), published to the event store's dead-letter source (`event-store`) or logged (`log`). The hub's
  dashboard lists, retries and discards the letters and pauses, resumes and resets a processor on every instance;
  `app.processorControl.pause` and `app.processorControl.resume` pause and resume it from code, and `app.resetHandler(handler, { processingGroup })` clears what a
  reset's replay rebuilds.
- **Sagas** with associations, deadlines and a relay that retries commands, parked failures (`app.sagaFailures`), the
  local `SagaCommandFailed` notice, idempotent adapters (`idempotentCommandHandler`, `idempotentEventHandler`), a
  verified webhook (`verifyWebhook`, `app.acceptExternal`) and a partner's Kafka topic (`app.externalSource`).
- **Stores are add-ons**: Kafka or RabbitMQ Streams for events, MongoDB or SQL (PostgreSQL, MySQL) for state;
  `MemoryEventStore` and `MemoryStore` run the same contract in one process, for tests and local runs.
- **The hub connection**: registration, heartbeats, reconnects, flow control and several hubs with rendezvous routing
  and failover, with a static token or token file, an OAuth2 client-credentials JWT or a client certificate (mutual
  TLS), and guards on handlers against the forwarded caller, verified with the issuer's JWKS.
- **Telemetry** behind an interface with a no-op default, and `snodra-messaging-observability` implementing it on
  OpenTelemetry with the instrument names every Snodra library uses.
- **Testing**: `snodra-messaging/testing` exports the event-store and message-store conformance kits and the saga
  fixture (`sagaFixture`), and an app with no hub and the in-memory stores runs a service in one process.
- **Checked by tests anyone can run**: the
  [conformance runner](https://github.com/snodra/snodra-conformance)'s 40 checks against
  `examples/conformance-service` pass on every push, the add-on kits run the message store's 30 checks
  (the in-memory, SQL and MongoDB stores pass them all), the cross-language stores interop run passes
  with Go and Python (39 scenarios), and the store and runtime rules the runner does not check yet pass in
  the library's own tests.

## Install

```sh
npm install snodra-messaging@0.6.0
npm install snodra-messaging-observability@0.6.0   # optional: OpenTelemetry

# One event store and one message store, when the service publishes or handles events:
npm install snodra-messaging-kafka@0.6.0      # Kafka event store, and partner topics
npm install snodra-messaging-rabbitmq@0.6.0   # RabbitMQ Streams event store
npm install snodra-messaging-mongo@0.6.0      # MongoDB message store
npm install snodra-messaging-sql@0.6.0        # SQL message store (PostgreSQL, MySQL)
```

The packages are on npm, ship ECMAScript modules with their declarations, and need Node.js 24 or later; the core
depends only on `@grpc/grpc-js` and `@bufbuild/protobuf`. The six packages are released together under one version,
and each add-on depends on `snodra-messaging` pinned to its own version. The public API is not fixed before v1.

## Add-ons

| Add-on | Package | Holds |
|---|---|---|
| Kafka event store | [`snodra-messaging-kafka`](packages/snodra-messaging-kafka/) | Events, in ordered partitions, with `replay`, `browse`, `lag` and `native-dead-letter`; it also reads a partner's topic (`kafkaExternalSource`) |
| RabbitMQ Streams event store | [`snodra-messaging-rabbitmq`](packages/snodra-messaging-rabbitmq/) | Events, in a partitioned super stream, with `browse`, `lag` and `native-dead-letter`; no `replay` |
| MongoDB message store | [`snodra-messaging-mongo`](packages/snodra-messaging-mongo/) | Outbox, markers, dead letters, processor control, external calls and saga records, in the shared collections |
| SQL message store | [`snodra-messaging-sql`](packages/snodra-messaging-sql/) | The same, on PostgreSQL or MySQL, in the shared V1 tables |
| OpenTelemetry | [`snodra-messaging-observability`](packages/snodra-messaging-observability/) | Metrics and traces with the standard Snodra instrument names |

A service needs one event store and one message store, passed to `new App(settings, { eventStore, store })`. The
event stores follow the shared wire layouts and declare the shared capability set (`replay`, `browse`, `lag` and
`native-dead-letter` as each supports; the library ships no event browser interface, and an add-on declares `browse`
because another program can read its records). The RabbitMQ Streams add-on declares no `replay`: its pinned client
cannot obtain a chunk's timestamp or a stream's first record, so `admin()` throws
`EventStoreUnsupportedError('replay')`. The message stores follow the shared SQL V1 and MongoDB layouts. The settings
and guarantees are on <https://snodra.damoreira.com/docs/add-ons/>.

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

A message is a definition `message()` returns: calling it builds and validates a value, and `t.Infer<typeof PlaceOrder>`
is that value's TypeScript type. `t` offers exactly the specification's field table (strings, safe integers, 64-bit integers as `bigint` (`t.int64()`), numbers,
timestamps as `Date`, UUIDs, bytes, arrays, sets, maps, enums, objects, any-JSON, nullable and optional), and the
payload is a JSON object. `version` names the version of its contract (1 by default), and the library generates its
JSON Schema from the shape; `schema` and `responseSchema` replace a generated document with a checked-in one, and a
recursive shape without one is refused when it is declared.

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

Here `app` is the service's `new App(settings, { store, eventStore })`, with its settings from `settingsFromEnv()`,
which reads the `SNODRA_*` variables; a field passed to `new App` wins over them. A handler receives the decoded
request and a `HandlerContext` (its `signal`, the correlation id, the verified caller and the headers); a throw reaches
the caller as `RemoteHandlerError` (`HANDLER_ERROR`) with its message, or as the code a `HandlerError` names. A guard
checks the caller first, verified against the issuer's JWKS: `{ guard: role('orders-user') }`. `await app.run()`
starts the app, serves until SIGTERM or SIGINT, then stops it in order. A caller sends with
`await app.commands.send(PlaceOrder({ orderId: 'o-1', total: 2500 }), OrderAccepted)`, with `SendOptions` for the routing key,
the timeout, the headers and the retry policy of one call.

## An event

An event is a message type too. The handler above publishes `OrderPlaced` to the outbox; a handler in this service or
any other takes it in its processor:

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

The relay in every instance publishes what the outbox holds, at least once; the handler's writes and its
`processor:projections:<eventId>` marker commit in one transaction of the message store, so a redelivered event is
skipped. The key is the order key: events with one key reach a processor in publish order. A handler without
`processingGroup` runs in `default`, which also runs the sagas.

From the service's own code, `app.sagaFailures.retry(id)` applies a parked saga event once and
`app.processorControl.pause('projections')` pauses the processor on every instance, as the hub's dashboard pauses it. The dead
letters are listed, retried and discarded on the hub's dashboard and from code with `app.deadLetters`
(`list`, `get`, `count`, `retry`, `retryAll`, `discard`).

### Hub notices

A hub with the `snodra-catalog` add-on tells an instance when a contract it sends, serves or consumes is deprecated or
breaks its type's compatibility policy (`ServerMessage.notice`). The library warns about each one
(`process.emitWarning`, code `SNODRA_NOTICE`), once per (kind, type, payload version, response version, event) per
stream session, naming the hub, the contract, the hub's message and the retirement date; counts it with
`Telemetry.noticeReceived(kind, type)`, which `snodra-messaging-observability` exports as
`snodra.hub.client.notices{kind,type}` (`kind` = `deprecated`, `incompatible`, or `unknown` for a kind a later hub
added); and hands it, as a `Notice`, to the app's `onNotice` callback (`new App(settings, { onNotice })`):

```ts
export function onNotice(notice: Notice): void {
  if (notice.kind === 'deprecated') {
    console.warn(`${notice.type} v${notice.payloadVersion} is deprecated: ${notice.message}`);
    if (notice.retireAt !== null) {
      // null: no retirement date
      console.warn(`it retires at ${notice.retireAt.toISOString()}`);
    }
  }
}
```

The callback is a plain function. It runs off the stream's read path, one notice at a time in arrival order; one that
throws, or returns a promise that rejects, is reported with its stack (`SNODRA_NOTICE`) and the stream goes on.
`app.shutdown()` waits at most 1 s for the notices still queued, then drops them (their count goes to the `snodra`
debug log, `NODE_DEBUG=snodra`). A notice never stops the instance: it keeps working. `Telemetry.noticeReceived` is
optional: an implementation of your own written before 0.6.0 counts nothing until it adds it.

## Documentation

The hub must be Snodra Server 0.8 or later: the library speaks the `hub.proto` of 0.10.0 (CI tests against 0.11.1),
whose additions since 0.8 an older hub never sends, and a 0.7 hub reports a dead-letter retry the library answers
`Skipped` as a failure. The hub's schema catalogue is on by default and
refuses a `Register` without contracts (this library declares them). TypeScript generates its own schemas and the
generators of the libraries differ, so a service in another language that serves the same type must declare the same
checked-in schema as this one ([Services in different languages](https://snodra.damoreira.com/docs/library-authors/contracts/#services-in-different-languages)).

- [Quick start](https://snodra.damoreira.com/docs/messaging/typescript/quickstart/),
  [configuration](https://snodra.damoreira.com/docs/messaging/typescript/configuration/) (every `SNODRA_*` setting,
  the credentials and TLS), [API](https://snodra.damoreira.com/docs/messaging/typescript/api/) (messages, handlers,
  query modes, events, sagas, stores, errors and telemetry) and
  [testing](https://snodra.damoreira.com/docs/messaging/typescript/testing/) (the in-memory stores, the kits, the saga
  fixture and the conformance evidence): **<https://snodra.damoreira.com/docs/messaging/typescript/>**.
- The add-ons: [Add-ons](https://snodra.damoreira.com/docs/add-ons/), and each package's README.
- A complete service: [`examples/events-service`](examples/events-service/) (the code above: an orders service on the
  in-memory stores, with two processors, the pause, a reset handler and a dead-letter retry, runnable without a hub).
- A worked example on the real stores and a hub: `example-e` of the
  [Snodra examples sandbox](https://github.com/snodra/snodra-examples), a TypeScript service on the Kafka event store
  and the MySQL message store that runs beside a service on each of the other four libraries.
- The library speaks the Snodra protocol (`snodra.hub.v1`) and the shared library-author specification.
- The other languages: <https://snodra.damoreira.com/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The repository is a strict TypeScript npm workspace: the six packages under `packages/`, and three services that are
not published. It needs Node.js 24 or later and npm.

```sh
npm ci
npm test                 # builds, then runs every test (the add-ons' need Docker)
npm run test:core        # builds, then the core, the observability add-on and the examples: no Docker
npm run typecheck        # builds, then the type-level tests and the add-on READMEs' code
npm run build            # every package and example, to its dist/ (ignored by Git)
npm run check            # Biome: format, lint and imports (format:check and lint run them apart)
bash scripts/check-pack.sh        # packs the six packages as a publish does and installs them in a scratch project
bash scripts/check-proto-sync.test.sh
sh scripts/readme-versions.test.sh
```

- `packages/snodra-messaging`: the library. `src/` holds the public surface (`index.ts` exports it, and
  `src/testing/` is the `snodra-messaging/testing` subpath), and `src/internal/` everything else: the hub connection
  (transport, handshake, heartbeat, reader, reconnect, permits, hub pool and rendezvous), the payload codec,
  credentials, TLS, JWKS, the outbox relay, the consumer, the control plane and the saga runtime. The production dial
  uses `@grpc/grpc-js` with plain-text credentials unless TLS is configured, and `createSsl` with the CA and the client
  pair when it is; `app.commands.send` finds a request's definition from the value it built through a `WeakMap`.
- `packages/snodra-messaging-{kafka,rabbitmq,sql,mongo}`: the store add-ons, each with its client as its only new
  dependency (`@confluentinc/kafka-javascript`, `rabbitmq-stream-js-client`, `pg` and `mysql2`, `mongodb`), and
  `packages/snodra-messaging-observability` on `@opentelemetry/api` alone.
- `examples/events-service`: the orders service the README's code comes from, whose command appends an event to the
  outbox, whose relay publishes it to the in-memory event store and whose `projections` processor fills the read model
  a query answers, beside a `notifications` processor that never fails. It shows the processor control too (the pause
  from code, a reset handler and a poisoned event's dead-letter retry) and runs without a hub, its tests driving it
  over the scripted hub.
- `examples/conformance-service`: the service the conformance runner drives; `scripts/conformance.sh` starts the hubs,
  runs the runner and keeps its report. `examples/store-interop`: the TypeScript probe of the cross-language stores
  profile.
- `proto/hub.proto` is the server's, byte for byte: `scripts/check-proto-sync.sh` compares it with the server's copy.
  `scripts/gen-proto.sh` regenerates `packages/snodra-messaging/src/hubpb/` with the pinned `ts-proto` generator and
  the `protoc` npm package's compiler; the generated code is committed, CI regenerates it and fails on a difference,
  and it is excluded from the formatter and linter but typechecked and tested.
- The tests run on Node.js's built-in runner. The payload tests import the TypeScript sources directly; the others
  import the built ESM. They never talk to a real hub or fetch real keys: an in-memory duplex pair, a fake clock, a
  scripted hub and a local JWKS fixture (`packages/snodra-messaging/tests/`) stand in, and the app takes its dial,
  clock, DNS resolver and JWKS fetch from internal test seams (the client-certificate test dials a closed local port
  only to see which pair each connection presents). The observability tests use the OpenTelemetry SDK's
  in-memory exporters. `packages/snodra-messaging/tests/types.test.ts` checks `t.Infer` and the handler and send types
  at the type level.
- The store add-ons' tests run their kit against a real broker or database through Testcontainers
  (`tests/support/containers.mjs`), with the images pinned by digest: Apache Kafka 4.4.0, RabbitMQ 4.4.0,
  PostgreSQL 17.7, MySQL 8.4.7 and MongoDB 8.0.15. They skip without Docker locally and fail instead in CI, where each
  add-on has its own job.
- `packages/snodra-messaging/tests/readme.test.mjs` checks every README: the shared layout, public links, one version
  in every install line, and every `ts` block a `// snippet:begin` region of `examples/events-service/src/service.ts`
  or of an add-on's `tests/readme/*.ts`.

## Releases

A release is cut by hand, never by a push: nobody pushes a tag. The `release` workflow publishes the version it is
given:

```sh
gh workflow run release.yml -f version=0.5.0
```

It checks and tests the commit, then publishes the six packages to npm with trusted publishing, each from the GitHub
environment its trusted publisher names on npmjs.com (`npm`, `npm-observability`, `npm-kafka`, `npm-sql`, `npm-mongo`
and `npm-rabbitmq`): the core first, then the observability add-on, then the four store add-ons, each with its
`snodra-messaging` dependency pinned to the version. No file holds the version: every manifest says `0.0.0`, and each
publish job stamps the version into the manifests at pack time and writes it into the install lines of every README
first (`scripts/readme-versions.sh`), so the README npm shows names the version it ships. A package npm already has
at that version is skipped, so a failed run is finished with **Re-run failed jobs**. The tag `vX.Y.Z` is created only
after every upload succeeded, and then the GitHub release of that tag, with the six package tarballs as npm serves
them attached; `Latest` on GitHub moves only to the highest release tag.

Then, when the version is the highest release tag, a last job writes it into the install lines of this README and of
every package README on `main` and pushes them as `docs: install lines at X.Y.Z`; publishing an older version again
leaves them alone, and a re-run commits nothing when they already name it. Pull before you push: `main` then carries
that commit. `latest` on npm is the newest release.

## License

[Apache-2.0](LICENSE) © 2026 Guilherme D'Amoreira.

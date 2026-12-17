<p align="center">
  <img alt="Snodra Messaging for TypeScript mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-ts/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-rabbitmq</h1>

<p align="center">
  The RabbitMQ Streams event store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/snodra-messaging-rabbitmq"><img alt="npm" src="https://img.shields.io/npm/v/snodra-messaging-rabbitmq"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/rabbitmq-streams-event-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The RabbitMQ Streams event-store add-on of `snodra-messaging`: the core's `EventStore` on RabbitMQ 3.13 or later with
the stream plugin, on the layout the published
[RabbitMQ Streams wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules)
fix, so a record any official Snodra library writes is read here and the other way round. Feature level 4 (sagas),
claimed by the library as of 0.4.0, adds nothing to an event store, and this one stays at its level-3 capabilities (no
`replay`, SG-32). Its API is not fixed before v1.

## Install

```sh
npm install snodra-messaging@0.4.0 snodra-messaging-rabbitmq@0.4.0
```

It needs Node.js 24 or later and depends on `snodra-messaging` of the same version and on
[`rabbitmq-stream-js-client`](https://www.npmjs.com/package/rabbitmq-stream-js-client) 1.1.0, its only other runtime
dependency; the core never loads it. It is pure JavaScript and runs on Node 24 and Node 26.

## Usage

```ts
import { App, settingsFromEnv } from 'snodra-messaging';
import { rabbitmq, rabbitmqConfigFromEnv } from 'snodra-messaging-rabbitmq';

const app = new App(settingsFromEnv(), {
  store: yourMessageStore, // the outbox the relay publishes from
  eventStore: rabbitmq(rabbitmqConfigFromEnv()),
});
```

`rabbitmqConfigFromEnv()` reads the `SNODRA_RABBITMQ_*` settings every official add-on reads; a field passed to
`rabbitmq()` wins over the default. The store connects on its first call; it never creates or changes a stream.

### Settings

| Setting | Default | Meaning |
|---|---|---|
| `hosts` | `rabbitmq` (`SNODRA_RABBITMQ_HOSTS`) | the nodes as `host` or `host:port`, comma separated, tried in order |
| `port` | `5552`, `5551` with TLS (`SNODRA_RABBITMQ_PORT`) | the port of a host given without one |
| `virtualHost` | `/` (`SNODRA_RABBITMQ_VIRTUAL_HOST`) | the virtual host |
| `username` / `password` | `guest` (`SNODRA_RABBITMQ_USERNAME`, `SNODRA_RABBITMQ_PASSWORD`) | the user and its password |
| `passwordFile` | none (`SNODRA_RABBITMQ_PASSWORD_FILE`) | a file holding the password, read once; it wins |
| `tls` | `false` (`SNODRA_RABBITMQ_TLS`) | TLS to every node, verified against the CA file |
| `tlsCaFile` | none (`SNODRA_RABBITMQ_TLS_CA_FILE`) | the PEM CA certificates; required with TLS, read and checked when the store is built |
| `loadBalancer` | `false` (`SNODRA_RABBITMQ_LOAD_BALANCER`) | the hosts are a load balancer; connect through them until the needed node answers |
| `offsetStoreMessages` | `10_000` (`SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES`) | store a position every so many acknowledgements |
| `offsetStoreInterval` | `5_000` (`SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS`, unit form `_OFFSET_STORE_INTERVAL`) | or this often, whichever comes first |
| `confirmTimeout` | `30_000` (`SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS`, unit form `_CONFIRM_TIMEOUT`) | the longest a publish waits for the broker's confirm |
| `managementUrl` | none (`SNODRA_RABBITMQ_MANAGEMENT_URL`) | the management API's root without credentials; accepted but unread (no replay, SG-32) |
| `managementUsername` / `managementPassword` | the stream user's (`SNODRA_RABBITMQ_MANAGEMENT_USERNAME`, `SNODRA_RABBITMQ_MANAGEMENT_PASSWORD`) | the management API's own login |
| `managementPasswordFile` | none (`SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE`) | a file holding the management password, read only when a URL is set; it wins |
| `managementCaFile` | none (`SNODRA_RABBITMQ_MANAGEMENT_CA_FILE`) | the CA an `https` management API is verified against; no default |
| `managementTimeout` | `5_000` (`SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS`, unit form `_MANAGEMENT_TIMEOUT`) | how long one management call may take |
| `requestTimeout` | `10_000` (`SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS`, unit form `_REQUEST_TIMEOUT`) | how long one request to a node may take |
| `statusRefresh` | `5_000` (`SNODRA_RABBITMQ_STATUS_REFRESH_MS`, unit form `_STATUS_REFRESH`) | how often `segments()`'s committed offset is refreshed from the broker |
| `frameMax` | `1_048_576` | the largest frame a node accepts, the client's `connect` option |
| `heartbeat` | `30` | the heartbeat in seconds, the client's `connect` option |

`rabbitmq()` refuses an empty host list, a port outside 1 to 65535, TLS without a CA file, a CA file that cannot be
read or holds no readable certificate, a password file that cannot be read or is empty, a non-positive bound, a
negative heartbeat, and a management URL that is not `http(s)://host[:port]` or that carries credentials, with
`EventStoreInvalidError` — all of them when the store is built, never as a raw error out of `publish` or `subscribe`.
`rabbitmqConfigFromEnv()` reads its variables by the shared rules: a blank value is unset, a boolean accepts
`true`/`false`, `on`/`off`, `yes`/`no` and `1`/`0` in any case, and a duration takes its `_MS` form or its unit form
(`_REQUEST_TIMEOUT=5s`), never both. A bad value is refused naming the variable and its value, so a `maybe` never
connects in plaintext. The management login is the stream user's unless it is given, as the other official add-ons default it; its
password file is read only with a management URL, so a service without a reset does not need one.

### Guarantees

The add-on declares the capabilities **`lag`** and **`native-dead-letter`**. It has no event browser and declares no
`browse`; it declares no `replay` at level 3 either, because the pinned client cannot obtain a chunk's timestamp or a
stream's first record, so `admin()` throws `EventStoreUnsupportedError('replay')` and nothing declares a capability the
store does not honour (SG-32).

- **Publish**: the outbox relay hands it one event; it returns once the broker confirmed it, one event at a time. A
  message over the frame limit, a refused authorization (`access_refused`) or an oversized frame (`frame_too_large`) is
  `EventStoreRejectedError` (the relay gives it up at once); any other failure is `EventStoreFailedError`.
- **One subscription per processor**: the subscription name is the consumer name (`<service>.<processor>`) on every
  partition stream, with `single-active-consumer=true`, `name`, `super-stream=<source>` (absent on a plain stream) and
  `snodra-member=<a random id per instance>`. Every name reads the whole source from the first offset of a name that
  stored none.
- **Competing instances**: the single active consumers of one name share the partitions; the broker activates one
  consumer per partition and hands a partition over when its instance leaves.
- **Order per key**: one AMQP 1.0 message per event, the event's key as the `x-routing-key` annotation, placed by the
  stream clients' hash routing (murmur3 x86_32 of the key's UTF-8 bytes, seed `104729`, unsigned, modulo the partitions
  in the broker's order), so one key lands on one partition whatever library published it.
- **At-least-once with acknowledgement**: the offset stored per partition under the consumer name is the next one to
  read (the acknowledged one plus one), written every 10 000 acknowledgements, every 5 s and at close; on activation the
  consumer answers the broker's consumer update with it, so a record not acknowledged comes again to the next instance
  of the name, and `redeliver` hands the unacknowledged ones out again in place.
- **Pause and resume**: the subscription stops handing deliveries out without losing its place, and stops the
  client's read as its buffer fills.
- **The headers**: every header an application property, read back by name; the seven standard headers,
  `snodra-schema-version` and any other travel as given.
- **Segments and positions**: the segment is the partition stream's suffix after `<source>-` (`3`), `0` for a plain
  stream; the position the offset in decimal. `compare` orders decimal positions by value of any length and puts any
  other text after them.

The dead-letter source is the plain stream `<source>.dlt`; the store publishes to it like any other source.

### The client patch

`rabbitmq-stream-js-client` 1.1.0 cannot set the `snodra-member` subscribe property: it builds the properties from
`singleActive`, `consumerRef`, `filter` and `consumerTag` and offers no parameter for another. The package carries the
patched function in its own `dist` (`src/client-patch.ts`, installed on the client's prototype before the first
connection), so a packed tarball behaves the same with `--ignore-scripts` as without: nothing rewrites `node_modules`
and there is no `patch-package` postinstall. The same module adds smaller hooks the client's public API leaves out — the
`active` flag of a consumer update, which tells an assignment from a revocation, and two readers that accept what the
other libraries write: an empty header value (see the limits below) and a `group-sequence` in the compact one-byte form
a Go client writes (the stock reader consumes four bytes of the next section and ends the connection). Because the
copies are the client's own functions, the install refuses any client version but the pinned `1.1.0` and checks that
the four members it replaces exist: a bumped or de-duplicated client fails with `EventStoreUnsupportedError` naming
the version instead of being mis-patched.

### Limits

- **No replay, no browse.** `admin()` throws at level 3 as at level 2 (SG-32): `members()`/`plan()`/`apply()` are
  unreachable without `replay`. The management settings are accepted but unread at every level, so a shared
  deployment's environment is unchanged.
- **A delivery's time is the event's `timestamp` header, not the chunk's.** The client discards a delivered chunk's
  timestamp, so the add-on reports the publishing record's time: it is the append time to the millisecond for an event
  this library publishes, and it does not move when the event is delivered again (SG-28).
- **An empty header value is an AMQP null on the wire.** The client writes an empty string as null, and reads both as
  the empty value the header means; a reader that refuses nulls (the stock client does) sees no value (SG-26).
- **A `group-sequence` of zero is one byte.** A Go client writes the field in the AMQP `uint0` form; the stock reader
  assumes a four-byte uint and desynchronises on the next section (SG-31). The add-on's reader reads every property by
  its own format code.
- **An empty key carries no `x-routing-key` annotation.** The client has no way to write an empty AMQP string, so the
  annotation is left out; the routing still uses the empty key (SG-27).
- **The consumer's connection may be a replica.** The client picks a replica for a consumer, so an offset read or a
  read-back goes to whichever node the consumer sits on rather than to the partition's leader (SG-29). On one node the
  two are the same.
- **`lag` is a lower bound until a partition delivered something.** The add-on knows a partition's head from the
  records it saw; before the first delivery it counts the records it holds, not the ones the stream has.
- **No partner source.** The core reads partner sources (`app.externalSource`), but this add-on ships no provider for a
  partner's RabbitMQ stream: no reference library has one (Kotlin, Go, Python and Rust ship a Kafka partner source
  only), and every official library ships the same set. Use `snodra-messaging-kafka`'s `kafkaExternalSource` for a
  partner's Kafka topic, or `app.acceptExternal` from your own reader.
- **No stream is created.** The infrastructure does (`rabbitmq-streams add_super_stream snodra.events --partitions 6`,
  and `rabbitmqadmin declare queue --name snodra.events.dlt --type stream --durable true`).

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/rabbitmq-streams-event-store/>; the
event-store contract and the wire rules: <https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/>; the
library's pages: <https://snodra.damoreira.com/docs/messaging/typescript/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

`tests/routing.test.mjs` pins murmur3 against the stream clients' vectors, the pinned partitions over six partitions,
and the segment and position helpers without a broker. `tests/config.test.mjs` pins the `SNODRA_RABBITMQ_*` settings,
the refusals (the boolean values, the CA file read at construction, the password files) and the management login's
fallback to the stream user's. `tests/rabbitmq-kit.test.mjs` starts
`rabbitmq@sha256:753099a19b577c322117f793f864b3129cbba96d40317221a69d73976e3c843c` (RabbitMQ 4.4.0 with the stream,
stream-management and management plugins) through `tests/support/containers.mjs`, creates a super stream with six
partitions and its dead-letter stream, and runs the event-store conformance kit at level 2 (all nine checks) and at
level 3 (the nine plus the four capability checks this store's set picks: `admin_without_replay_is_unsupported`,
`lag_counts_unacked`, `dead_letter_source_receives` and `no_browser_without_capability`); it also pins the message
layout, the pinned partitions, the four subscribe properties in the management API's consumer list, the stored offset,
the 5 s and every-N-acknowledgements offset stores, the crash redelivery and the oversized frame. It skips without
Docker locally and fails instead in CI.

From the workspace root:

```sh
npm ci --offline
npm run build
node --test packages/snodra-messaging-rabbitmq/tests/routing.test.mjs
node --test packages/snodra-messaging-rabbitmq/tests/config.test.mjs
node --test packages/snodra-messaging-rabbitmq/tests/rabbitmq-kit.test.mjs   # needs Docker
npm run check
```

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-ts#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.

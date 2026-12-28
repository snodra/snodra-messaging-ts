<p align="center">
  <img alt="Snodra Messaging for TypeScript mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-ts/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-kafka</h1>

<p align="center">
  The Kafka event store for the Snodra messaging suite, and a reader of a partner's Kafka topic.
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/snodra-messaging-kafka"><img alt="npm" src="https://img.shields.io/npm/v/snodra-messaging-kafka"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/kafka-event-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The Kafka event-store add-on of `snodra-messaging`: the core's `EventStore` on Apache Kafka, on the layout the published
[Kafka wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules) fix, so a
record any official Snodra library writes is read here and the other way round. It also reads a partner's own topic
into the service's events (`kafkaExternalSource`). It is covered by the library's tests: the conformance runner's 40
checks and the store kits. Its API is not fixed before v1.

## Install

```sh
npm install snodra-messaging@0.6.1 snodra-messaging-kafka@0.6.1
```

It needs Node.js 24 or later and depends on `snodra-messaging` of the same version and on
[`@confluentinc/kafka-javascript`](https://www.npmjs.com/package/@confluentinc/kafka-javascript) 1.11.1 (librdkafka
2.16.0), its only other runtime dependency; the core never loads it.

The package is a **native module**: the client ships prebuilt binaries for Node 24 and Node 26 (Linux glibc and musl,
macOS and Windows), and its `install` script fetches the one for the running ABI with `node-pre-gyp`. An install with
`--ignore-scripts` leaves the module unloadable; install it with scripts enabled (the default).

## Usage

```ts
import { App, settingsFromEnv } from 'snodra-messaging';
import { kafka, kafkaConfigFromEnv } from 'snodra-messaging-kafka';

const app = new App(settingsFromEnv(), {
  store: yourMessageStore, // the outbox the relay publishes from
  eventStore: kafka(kafkaConfigFromEnv()),
});
```

`kafkaConfigFromEnv()` reads the shared `SNODRA_KAFKA_*` variables every official library reads: `SNODRA_KAFKA_BOOTSTRAP_SERVERS`
(a `host:port` list, `broker:19092` when absent; the old `SNODRA_KAFKA_BOOTSTRAP` is refused naming it), the security
subset (`SNODRA_KAFKA_SECURITY_PROTOCOL`, `SNODRA_KAFKA_SASL_*`, `SNODRA_KAFKA_TLS_*`), `SNODRA_KAFKA_ADMIN_TIMEOUT_MS`
and `SNODRA_KAFKA_STATUS_REFRESH_MS` (each also in its unit form, never both) and `SNODRA_KAFKA_MAX_POLL_RECORDS`. A
field passed to `kafka()` wins over the default. The store connects on its first call; it never creates or changes a topic.

### Settings

| Setting | Default | Meaning |
|---|---|---|
| `bootstrapServers` | `broker:19092` (`SNODRA_KAFKA_BOOTSTRAP_SERVERS`) | the broker list, comma separated |
| `securityProtocol` | none, the client's default (`SNODRA_KAFKA_SECURITY_PROTOCOL`) | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`, in any case |
| `saslMechanism` | none, the client's default (`SNODRA_KAFKA_SASL_MECHANISM`) | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`, in any case |
| `saslUsername`, `saslPassword` | none (`SNODRA_KAFKA_SASL_USERNAME`, `SNODRA_KAFKA_SASL_PASSWORD`) | the SASL credentials; the user needs the password and the mechanism |
| `saslPasswordFile` | none (`SNODRA_KAFKA_SASL_PASSWORD_FILE`) | a file holding the password, read once and trimmed; it wins over the password |
| `tlsCaFile` | none (`SNODRA_KAFKA_TLS_CA_FILE`) | the PEM CA certificates of the brokers (`ssl.ca.location`) |
| `tlsClientCertFile`, `tlsClientKeyFile` | none (`SNODRA_KAFKA_TLS_CLIENT_CERT_FILE`, `SNODRA_KAFKA_TLS_CLIENT_KEY_FILE`) | the client certificate and its key (`ssl.certificate.location`, `ssl.key.location`); they go together |
| `clientId` | `snodra-messaging` | the client id every client starts from |
| `requestTimeoutMs` | `30_000` | how long a broker has to answer a produce request |
| `sessionTimeoutMs` | `10_000` | how long a crashed instance stays a group member |
| `maxPollRecords` | `100` (`SNODRA_KAFKA_MAX_POLL_RECORDS`) | the most records one subscription holds for its processor |
| `statusRefresh` | `1_000` (`SNODRA_KAFKA_STATUS_REFRESH_MS`, unit form `_STATUS_REFRESH`) | how often `segments()`'s committed and end offsets are refreshed |
| `adminTimeout` | `10_000` (`SNODRA_KAFKA_ADMIN_TIMEOUT_MS`, unit form `_ADMIN_TIMEOUT`) | how long one acknowledgement's commit or one status refresh's admin reads may take |
| `options` | none | extra client options in librdkafka's names, for every client the store builds: TLS, SASL (below) |

The security subset has no defaults of its own: an unset variable sets nothing and the client's default applies. An
incomplete pair (a user without its password or mechanism, a password without the user, a certificate without its
key or the reverse) and a subset setting beside the same client setting in `options` (for example
`SNODRA_KAFKA_SECURITY_PROTOCOL` with `options['security.protocol']`) are refused, naming both, even when the values
agree. `kafka()` refuses a blank bootstrap or client id, a client id over 255 bytes, a request timeout not longer than
the session timeout, a non-positive bound and a refused option, with `EventStoreInvalidError`.

### Client options: TLS and SASL

`options` are librdkafka's own settings (the keys of its `CONFIGURATION.md`), given to the producer, the
subscriptions' consumers, the admin client and the reset's one-off consumer alike: the pass-through for client settings
beyond the shared security subset. A cluster that takes SCRAM over TLS:

```ts
import { readFileSync } from 'node:fs';
import { kafka, kafkaConfigFromEnv } from 'snodra-messaging-kafka';

const events = kafka({
  ...kafkaConfigFromEnv(),
  options: {
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'SCRAM-SHA-512',
    'sasl.username': 'orders-service',
    'sasl.password': readFileSync('/run/secrets/kafka-password', 'utf8').trim(),
    'ssl.ca.location': '/etc/kafka/ca.pem',
  },
});
```

The add-on sets some keys itself, so `options` cannot hold them (`FIXED_OPTIONS`, exported): `bootstrap.servers`
(`bootstrapServers`), `client.id` (`clientId`), `group.id` (the subscription's name), `enable.auto.commit` and
`enable.auto.offset.store` (offsets are committed on acknowledgement), `allow.auto.create.topics`, `auto.offset.reset`
(a new group starts at the earliest offset), `session.timeout.ms` (`sessionTimeoutMs`), `request.timeout.ms`
(`requestTimeoutMs`), `partitioner` (murmur2), `enable.idempotence` and `acks` (an idempotent producer, `acks=all`),
`transactional.id` (the producer is not transactional: it never opens a transaction), `partition.assignment.strategy` (`range`), `group.protocol` (classic), `group.instance.id`, the client's own callbacks
(`rebalance_cb`, `offset_commit_cb`, `event_cb`, `dr_cb`, `dr_msg_cb`), `client.software.name` and
`client.software.version`, and the JavaScript client's `js.*` serializer and deserializer builders. Keys are compared
as librdkafka compares them: exactly (names are case-sensitive), through its aliases (`metadata.broker.list`,
`auto.commit.enable`, `request.required.acks`) and without the `topic.` prefix it accepts on a topic-level property
(`topic.auto.offset.reset`), so no other spelling of a fixed key gets through. The KafkaJS form (`sasl: {...}`,
`ssl: true`, `brokers`), a key the client does not know, a value that is not a string, a finite number, a boolean or a
callback, and a value the client refuses (`'security.protocol': 'TSL'`) are refused too. Each refusal is
`EventStoreInvalidError` naming the key and what sets it, never the value. No secret (`sasl.password`,
`ssl.key.password` and the like) appears in an error, a log or `inspect()` of the store; the client library's own log
may name a configured file path (librdkafka logs the `ssl.ca.location` it fails to open, for example). A value the client accepts but the cluster does not (a wrong password, a CA file that does not verify the
broker) fails when a client connects: `publish` and `subscribe` throw `EventStoreFailedError`, as for an unreachable
broker.

### A partner's topic

`kafkaExternalSource(name, service, { topic })` reads a partner's Kafka topic into the service's own events: an
`ExternalSourceProvider` the core reads when it is registered under the same name with `app.externalSource`.

```ts
import { App, settingsFromEnv } from 'snodra-messaging';
import { kafkaExternalSource } from 'snodra-messaging-kafka';

const app = new App(settingsFromEnv(), { store: yourMessageStore });
app.externalSource(
  'partner',
  kafkaExternalSource('partner', 'orders-service', { topic: 'partner.orders' }),
  (record) => ({ event: OrderPlaced(JSON.parse(new TextDecoder().decode(record.payload))) }),
);
```

| Setting | Default | Meaning |
|---|---|---|
| `topic` | required | the partner's topic; never created by the source |
| `groupId` | `<service>.external.<name>` | the consumer group the source reads in |
| `bootstrapServers` | the service's own Kafka (`SNODRA_KAFKA_BOOTSTRAP_SERVERS`) | the partner's cluster |
| `startAt` | `earliest` | where a group with no committed offset starts: `earliest` or `latest` |
| `options` | none | extra client options for the partner's cluster (TLS, SASL), as the store's `options` |

A partner's cluster that needs SASL over TLS takes the source's own `options`; the service's event store's options are
not taken over:

```ts
kafkaExternalSource('partner', 'orders-service', {
  topic: 'partner.orders',
  bootstrapServers: 'partner-kafka:9093',
  options: {
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'PLAIN',
    'sasl.username': 'orders-service',
    'sasl.password': process.env.PARTNER_KAFKA_PASSWORD ?? '',
  },
});
```

The same keys are refused as for the store; the servers (`bootstrapServers`), the group (`groupId`), the start
position (`startAt`) and topic creation (never) are the source's own, and a refusal names the source and the field.

The topic is read as a processor's subscription is: the partition in decimal is the segment, the offset in decimal the
position, and the group commits an offset only after the core applied, ignored or gave up the record. The translator,
the retries (`SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS`, one second apart), the dedupe id (`<name>:<partition>:<offset>` unless the
translator gives a `dedupeKey`, then `<name>:<dedupeKey>`) and the local dispatch (the ordinary handlers of every
processor, then the sagas; never the event store) are the core's. A record is never dead-lettered. The source's
consumer runs with `allow.auto.create.topics=false`, so subscribing to a topic that does not exist yet creates none;
the client picks such a topic up only after it is created and its metadata is refreshed (librdkafka's
`topic.metadata.refresh.interval.ms`, five minutes by default), which the tests do not exercise. A blank
name, topic, group id or bootstrap list, a topic name Kafka cannot have, no service without a group id and an unknown
`startAt` are refused with `EventStoreInvalidError`. The app closes the source's clients when it stops.

### Guarantees

The add-on declares the capabilities **`replay`**, **`browse`**, **`lag`** and **`native-dead-letter`**. The library ships
no event browser interface; `browse` is declared as the Kotlin capability set does, for a topic another program can
read. Nothing declares a capability the store does not honour.

- **Publish**: the outbox relay hands it one event; it returns once the brokers acknowledged it. The producer is
  idempotent and sends with `acks=all`; nothing is compressed, as the other reference add-ons' producers do. A blank
  source, a name no topic can have, an oversized record or a refused authorization is `EventStoreRejectedError` (the
  relay gives it up at once); any other failure is `EventStoreFailedError`.
- **One subscription per processor**: the subscription name is the consumer group (`<service>.<processor>`), and every
  group reads the whole topic from the earliest offset of a group that committed none.
- **Competing instances**: the group's members share the partitions; the client's classic protocol and the `range`
  assignor, the one every official add-on's client offers, are what the add-on sets.
- **Order per key**: one record per event, the event's key as the record key, placed by the Java client's default
  partitioner (murmur2, seed `0x9747b28c`, masked positive, modulo the partitions), so one key lands on one partition
  whatever library published it.
- **At-least-once with acknowledgement**: `ack` commits the next offset by hand (`autoCommit` is off); a record not
  acknowledged comes again to the next instance of the group, and `redeliver` seeks back in place.
- **Pause and resume**: the subscription pauses its partitions without losing its place.
- **The reset side (`replay`)**: `admin(spec)` is the subscription's `EventStoreAdmin`. `members()` lists the group's
  members by client id; `plan(target)` maps every partition the target addresses to its start position with `until`
  the committed offset (the earliest offset is `fetchTopicOffsets`' low, the head its high, a timestamp the first
  offset at or after it with the head as the fallback, and `positions` the listed partitions), in segment order; a
  target naming a segment the topic lacks, a position that is not an offset, a segment twice or a position past the
  head is `EventStoreInvalidError`. `apply` moves the committed offsets all or nothing: it refuses with
  `EventStoreSubscribersActiveError` naming the members while an instance reads the subscription, and otherwise
  **commits through a short-lived member of the group** — a one-off consumer joins (the group was empty, so it owns
  every partition), commits each target as the next offset to read, leaves, and a read-back of `fetchOffsets` refuses
  `EventStoreFailedError` naming the partition when a committed offset is not the move (an instance joined and stored
  meanwhile). The client's admin has no way to *set* a committed offset, so the join-and-commit is the only wire path.
- **The headers**: every header is a record header, written in a deterministic order (the other headers sorted by name,
  then `type`, `id`, `timestamp` and `source`) and read back by name, never by place; the seven standard headers and
  `snodra-schema-version` travel as given.
- **Segments and positions**: the segment is the partition number in decimal, the position the offset in decimal; the
  committed offset is the next one to read. `compare` orders decimal positions by value of any length and puts any
  other text after them.

The dead-letter source is the topic `<source>.dlt`; the store publishes to it like any other source.

### Limits

- **The client commits offsets through a JavaScript number.** The add-on parses and compares positions as `BigInt`,
  but `@confluentinc/kafka-javascript` converts an offset to a number when it commits it; an offset above `2^53 - 1`
  cannot be committed exactly by this client.
- **A group the broker has never known is read through `listGroups`.** On a broker whose coordinator has known no
  group, the client's `describeGroups` of a name that never existed crashes the native module and its `fetchOffsets`
  times out; `listGroups` never does, so `members()` and `plan()`'s `until` check the listing first and answer empty
  for a group that is not on it.
- **`maxPollRecords` is a buffer bound, not a fetch batch.** The client fetches in bytes; the add-on holds at most this
  many records for the processor and makes the client wait until it takes one.
- **The subscription's assignment is polled.** The client has no rebalance callback (`consumer.events` throws
  `ERR__NOT_IMPLEMENTED`), so the add-on reads `consumer.assignment()` every 100 ms and reports the changes; the
  assignment of a new instance, empty included, is announced within the specification's 10 s.
- **No topic is created.** The infrastructure does (`snodra.events`, and `snodra.events.dlt` for the dead-letter mode
  `event-store`).

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/kafka-event-store/>; the event-store
contract and the wire rules: <https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/>; partner sources:
<https://snodra.damoreira.com/docs/messaging/typescript/api/#partner-sources>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/typescript/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

`tests/external-source.test.mjs` pins the partner source: its configuration refusals, the consumer options it passes
(`allowAutoTopicCreation: false`, the start position) without a broker, and against the pinned broker (started with
`auto.create.topics.enable=true`) that subscribing to a missing topic creates none, that records dispatch as
`partner:<partition>:<offset>` in the group `orders-service.external.partner`, and that an offset is committed only
after the core acknowledged its record. `tests/options.test.mjs` pins the client options: without a broker, that they
reach the configuration every client is built from, that each fixed key and its other spellings are refused naming the
key and never the value, that a partner source's options are its own, and that `inspect()` shows no value; against the
pinned broker started with a SASL/PLAIN listener only, that a store without the options or with a wrong password cannot
publish (and the client logs no password), that with them the producer, a subscription, `segments()`, `members()`,
`plan()` and `apply()` all work, and that a partner source reads its topic through its own options.
`tests/offsets.test.mjs` pins murmur2 against the Java client's vectors, the pinned partitions over six partitions and
the decimal helpers without a broker. `tests/admin.test.mjs` and `tests/kafka-kit.test.mjs` start
`apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b` (Apache Kafka 4.4.0) through
`tests/broker.mjs`, the one helper every Kafka test starts its broker with, create a six-partition topic with a fresh suffix, and stop only the container they
started. The kit test runs the event-store conformance kit's twelve checks — the nine base ones, then the three the
store's declarations pick (`replay_from_earliest_redelivers_history`, `lag_counts_unacked` and
`dead_letter_source_receives`; `browse` skips `no_browser_without_capability`), twelve in all — and pins the group, the
committed offset, a crash before the acknowledgement, the oversized record and the headers. The admin test pins the
reset side: `members()` for
a group that never subscribed and for two live ones, the plan of the four targets, the refused invalid targets, the
apply refused while an instance reads, and the replay of what the group had acknowledged after the apply. Both skip
without Docker locally and fail instead in CI.

`SNODRA_KAFKA_TEST_FLAVOUR=redpanda` runs them against Redpanda instead (`apache`, the default, is Apache Kafka), and
`SNODRA_KAFKA_TEST_IMAGE` replaces the flavour's pinned image
(`redpandadata/redpanda:v26.3.2@sha256:ba4172f2ca0b196344b96a41e0ce557ddd3fab46523b0724df313ab87886ecdd` for
Redpanda); with the flavour set, a broker that does not start fails the tests. The `kafka-compat` workflow runs the suite against both on every push to `main`
and weekly; the results: <https://snodra.damoreira.com/docs/add-ons/kafka-compatible-brokers/>.

From the workspace root:

```sh
npm ci --offline
npm run build
node --test packages/snodra-messaging-kafka/tests/offsets.test.mjs
node --test packages/snodra-messaging-kafka/tests/kafka-kit.test.mjs   # needs Docker
node --test packages/snodra-messaging-kafka/tests/admin.test.mjs      # needs Docker
node --test packages/snodra-messaging-kafka/tests/external-source.test.mjs   # needs Docker
node --test packages/snodra-messaging-kafka/tests/options.test.mjs   # the live part needs Docker
node --test packages/snodra-messaging-kafka/tests/broker.test.mjs    # the broker and the outside-commit refusal
npm run check
```

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-ts#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.

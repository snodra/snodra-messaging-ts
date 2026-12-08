# snodra-messaging-kafka

> Published on npm as `snodra-messaging-kafka@0.2.0`; it depends on `snodra-messaging@0.2.0`, and its API is not fixed
> before v1. The Kafka event store for Snodra Messaging for TypeScript.

The Apache Kafka event store for [Snodra](https://snodra.damoreira.com/) Messaging for TypeScript: the core's
`EventStore` on Kafka, on [`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript)
1.11.1 (librdkafka 2.16.0). It is the only runtime dependency of this package besides `snodra-messaging`, and the core
never loads it.

The package is a **native module**: the client ships prebuilt binaries for Node 24 and Node 26 (Linux glibc and musl,
macOS and Windows), and its `install` script fetches the one for the running ABI with `node-pre-gyp`. An install with
`--ignore-scripts` leaves the module unloadable; install it with scripts enabled (the default).

## Use

```ts
import { App, settingsFromEnv } from 'snodra-messaging';
import { kafka, kafkaConfigFromEnv } from 'snodra-messaging-kafka';

const app = new App(settingsFromEnv(), {
  store: yourMessageStore, // the outbox the relay publishes from
  eventStore: kafka(kafkaConfigFromEnv()),
});
```

`kafkaConfigFromEnv()` reads `SNODRA_KAFKA_BOOTSTRAP` (a `host:port` list, `kafka:19092` when absent); a field passed to
`kafka()` wins over the default. The store connects on its first call; it never creates or changes a topic.

| Setting | Default | Meaning |
|---|---|---|
| `bootstrapServers` | `kafka:19092` (`SNODRA_KAFKA_BOOTSTRAP`) | the broker list, comma separated |
| `clientId` | `snodra-messaging` | the client id every client starts from |
| `requestTimeoutMs` | `30_000` | how long a broker has to answer a produce request |
| `sessionTimeoutMs` | `10_000` | how long a crashed instance stays a group member |
| `maxPollRecords` | `100` | the most records one subscription holds for its processor |
| `statusRefreshMs` | `1_000` | how often `segments()`'s committed and end offsets are refreshed |
| `adminTimeoutMs` | `10_000` | how long one acknowledgement's commit or one status refresh's admin reads may take |

`kafka()` refuses a blank bootstrap or client id, a client id over 255 bytes, a request timeout not longer than the
session timeout, and a non-positive bound, with `EventStoreInvalidError`.

## What it guarantees

The add-on declares the capabilities **`lag`** and **`native-dead-letter`**. It has no event browser and declares no
`browse`; the reset side (`replay`) arrives with the level-3 phase, so `admin()` throws
`EventStoreUnsupportedError('replay')` and nothing declares a capability the store does not honour.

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
- **The headers**: every header is a record header, written in a deterministic order (the other headers sorted by name,
  then `type`, `id`, `timestamp` and `source`) and read back by name, never by place; the seven standard headers and
  `snodra-schema-version` travel as given.
- **Segments and positions**: the segment is the partition number in decimal, the position the offset in decimal; the
  committed offset is the next one to read. `compare` orders decimal positions by value of any length and puts any
  other text after them.

The dead-letter source is the topic `<source>.dlt`; the store publishes to it like any other source.

## Limits

- **No replay, no browse, no admin reads at level 2.** `admin()` throws; `members()`/`plan()`/`apply()` are the
  level-3 reset's. The client also has no admin way to *set* a committed offset, so a reset will have to join the group
  and commit the target offset.
- **The client commits offsets through a JavaScript number.** The add-on parses and compares positions as `BigInt`,
  but `@confluentinc/kafka-javascript` converts an offset to a number when it commits it; an offset above `2^53 - 1`
  cannot be committed exactly by this client.
- **`maxPollRecords` is a buffer bound, not a fetch batch.** The client fetches in bytes; the add-on holds at most this
  many records for the processor and makes the client wait until it takes one.
- **The subscription's assignment is polled.** The client has no rebalance callback (`consumer.events` throws
  `ERR__NOT_IMPLEMENTED`), so the add-on reads `consumer.assignment()` every 100 ms and reports the changes; the
  assignment of a new instance, empty included, is announced within the specification's 10 s.
- **No topic is created.** The infrastructure does (`snodra.events`, and `snodra.events.dlt` for the dead-letter mode
  `event-store`).

## Testing

`tests/offsets.test.mjs` pins murmur2 against the Java client's vectors, the pinned partitions over six partitions and
the decimal helpers without a broker. `tests/kafka-kit.test.mjs` starts
`apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b` (Apache Kafka 4.4.0) through
`tests/support/containers.mjs`, creates a six-partition topic with a fresh suffix, and runs the event-store conformance
kit (all nine checks); it also pins the group, the committed offset, a crash before the acknowledgement, the oversized
record and the headers. It skips without Docker locally and fails instead in CI.

From the workspace root:

```sh
npm ci --offline
npm run build
node --test packages/snodra-messaging-kafka/tests/offsets.test.mjs
node --test packages/snodra-messaging-kafka/tests/kafka-kit.test.mjs   # needs Docker
npm run check
```

# Kafka client spike

The event-store add-on for Kafka needs one client. This note records what the chosen one does, what
it cannot do, and the calls the add-on will use. Run on 2026-12-07 on macOS x86_64 (Docker Desktop
29.10.1), against `apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b`
(Kafka 4.4.0, one KRaft broker).

| | |
|---|---|
| Package | `@confluentinc/kafka-javascript` 1.11.1 (librdkafka 2.16.0) |
| Licence | MIT |
| Node 24 | Prebuilt binary, loaded and exercised on 24.21.0 (ABI 137) |
| Node 26 | Prebuilt binary, loaded and exercised on 26.14.0 (ABI 147) |
| Install size | 35 MB for the package (10.8 MB of it the native module), 42 MB with its dependencies |
| Verdict | **Go** |

The release publishes per-ABI binaries for Node 18, 20, 21, 22, 23, 24 and 26 (ABIs 108, 115, 120,
127, 131, 137 and 147; there is no Node 25 build) on Linux (glibc and musl, x64, arm64 and s390x),
macOS (x64 and arm64) and Windows x64. Node 26 is covered: the asset
`confluent-kafka-javascript-v1.11.1-node-v147-linux-glibc-x64.tar.gz` exists and the binary installs
and runs. The fallback to KafkaJS is not needed.

## The calls the add-on will use

```ts
import kafka from '@confluentinc/kafka-javascript';
const { Kafka } = kafka.KafkaJS;
```

The package is CommonJS without named exports: an ESM importer takes the default export and reaches
`KafkaJS` on it. A named `import { Kafka }` fails at load.

| Operation | Call |
|---|---|
| Producer, Java-compatible partitioner | `kafka.producer({ partitioner: 'murmur2_random' })` |
| Send one event | `producer.send({ topic, messages: [{ key, value, headers }] })` |
| Idempotent producer | `kafka.producer({ kafkaJS: { idempotent: true } })` |
| Transactional producer (the outbox relay) | `kafka.producer({ kafkaJS: { transactionalId, idempotent: true } })`, then `producer.transaction()`, `tx.send(...)`, `tx.commit()` / `tx.abort()` |
| Consumer | `kafka.consumer({ kafkaJS: { groupId, fromBeginning, autoCommit: false } })`, `consumer.subscribe({ topics: [topic] })`, `consumer.run({ eachMessage })` |
| Commit the next offset by hand | `consumer.commitOffsets([{ topic, partition, offset: String(Number(offset) + 1) }])` |
| End offsets | `admin.fetchTopicOffsets(topic)` → `{ partition, low, high }` |
| Committed offsets | `admin.fetchOffsets({ groupId, topics: [topic] })` |
| Group members and their assignment | `admin.describeGroups([groupId])` → `members[].assignment.topicPartitions` |
| Create a topic (tests only) | `admin.createTopics({ topics: [{ topic, numPartitions, replicationFactor }] })` |

Four compatibility rules of the KafkaJS-shaped API, each one found by a failing call:

- `fromBeginning`, `autoCommit`, `idempotent` and `transactionalId` are rejected on `subscribe`, `run`
  and the producer call and must sit in the `kafkaJS` block of the client or consumer/producer
  constructor.
- `consumer.stop()` throws `ERR__NOT_IMPLEMENTED`; `disconnect()` is the graceful stop and commits.
- `consumer.events` throws `ERR__NOT_IMPLEMENTED`; there is no rebalance event to listen to.
- `describeGroups` fills `member.assignment.topicPartitions` and leaves the KafkaJS name
  `memberAssignment` null.

## What was proved

- **Placement.** `partitioner: 'murmur2_random'` on a 6-partition topic puts the pinned keys exactly
  where the wire rules say: `order-1` → 4, `order-2` → 3, `order-42` → 0, `customer-7` → 1, `""` → 3.
- **Record shape.** Key, value and headers round-trip byte for byte through the broker, including a
  header name with a hyphen (`snodra-schema-version`).
- **Manual commits and resume.** A consumer with `autoCommit: false` commits the next offset per
  partition; a new consumer of the same group reads nothing again and resumes after the committed
  offsets.
- **Competing instances.** Two consumers of one group on a 6-partition topic get three partitions each,
  disjoint and covering all six.
- **Admin reads.** End offsets, committed offsets and group members come back through the admin client.
- **The outbox relay's producer.** An idempotent producer sends; a transactional producer's committed
  record is visible to a `readUncommitted: false` reader and an aborted record is not.

## What could not be done

- **No admin way to set a committed offset.** The admin client exposes `fetchOffsets`,
  `fetchTopicOffsets` and `fetchTopicOffsetsByTimestamp` only. The level-3 reset therefore cannot move a
  group's offset through the admin API; it has to join the group with a consumer and commit the target
  offset. Level 2 does not need it (`admin()` throws unsupported), but the level-3 plan must not assume
  `setOffsets`.
- **No rebalance event.** A subscription's assignment change is observed through `describeGroups` or by
  the delivery callbacks, not through `consumer.events`.
- **The install runs a script.** `npm i` fetches the prebuilt binary from the package's GitHub release
  (`node-pre-gyp install`), so the install needs network access to github.com and a blocked install
  script leaves the module unloadable.

## Verdict

**Go.** The client passes every check the Kafka wire rules and the level-2 add-on need on Node 24 and
26, including the transactional producer the outbox relay uses. The add-on's README states that the
package is a native module, so the core and the other add-ons never load it.

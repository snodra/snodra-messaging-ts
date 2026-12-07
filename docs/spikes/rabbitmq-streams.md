# RabbitMQ Streams client spike

The event-store add-on for RabbitMQ Streams needs a client that can publish with a confirm, consume a
super stream with a single active consumer per partition, set the subscribe properties the wire rules
name, and answer the broker's consumer update with a stored offset. This note records what the
community client does and what the add-on has to add. Run on 2026-12-07 on macOS x86_64 (Docker
Desktop 29.10.1), against
`rabbitmq@sha256:753099a19b577c322117f793f864b3129cbba96d40317221a69d73976e3c843c` (4.4.0 with
`rabbitmq_stream`, `rabbitmq_stream_management` and `rabbitmq_management`).

| | |
|---|---|
| Package | `rabbitmq-stream-js-client` 1.1.0 (coders51) |
| Licence | ISC |
| Node 24 | Pure JavaScript, exercised on 24.21.0 |
| Node 26 | Pure JavaScript, exercised on 26.14.0 |
| Install size | 2.4 MB for the package, 2.7 MB with its dependencies |
| Verdict | **Go with a named fallback**: the consumer's subscribe properties need a small patch or a vendored copy |

## The calls the add-on will use

```ts
import rabbit from 'rabbitmq-stream-js-client';

const client = await rabbit.connect({ hostname, port, username, password, vhost });
const partitions = await client.queryPartitions({ superStream });
const metadata = await client.queryMetadata({ streams: partitions }); // leader per partition
const publisher = await client.declarePublisher({ stream: partition });
const consumer = await client.declareConsumer(
  {
    stream: partition,
    offset: rabbit.Offset.first(),
    singleActive: true,
    consumerRef: `${service}.${processor}`,
    consumerUpdateListener: async (reference, stream) =>
      rabbit.Offset.offset(await client.queryOffset({ reference, stream }).catch(() => 0n)),
  },
  async (message) => {
    // message.offset is a bigint; message.content the payload
    await consumer.storeOffset(message.offset + 1n); // the stored value is the next offset
  },
);
await client.queryOffset({ reference: consumerRef, stream: partition });
```

| Operation | Call |
|---|---|
| Publish with a confirm | `publisher.send(content, { messageProperties, applicationProperties, messageAnnotations })` plus `publisher.on('publish_confirm', (err, publishingIds) => …)` |
| Single active consumer with the consumer name | `declareConsumer({ singleActive: true, consumerRef })` |
| Answer the consumer update with a stored offset | `declareConsumer({ consumerUpdateListener })` returning `Offset.offset(stored)` |
| Store and read the offset | `consumer.storeOffset(next)` / `client.queryOffset({ reference, stream })` |
| Members of a subscription | `GET /api/stream/consumers/{vhost}` on the management API, filtered by the consumers' `properties` |
| AMQP 1.0 layout | `messageProperties` (`messageId`, `contentType`), `applicationProperties` (the headers), `messageAnnotations` (`x-routing-key`) |

## What was proved

- **Topology.** `createSuperStream` makes the partition streams; `queryPartitions` and `queryMetadata`
  give the partitions and their leaders, which the add-on needs because it computes routing itself.
- **Publish.** A publish is confirmed, but not by `send()`: `send()` resolves with
  `{ sent, publishingId }` before the broker answers and the confirm arrives on the publisher's
  `publish_confirm` event. The add-on tracks confirms by publishing id.
- **Message layout.** Message id, content type, application properties and the `x-routing-key`
  annotation round-trip through the broker unchanged.
- **Single active consumer.** Declaring one consumer per partition with `singleActive: true`,
  `consumerRef` and a `consumerUpdateListener` activates exactly one per partition, and the listener is
  called on activation with the consumer reference and the stream.
- **Offset resume.** Storing the next offset with `storeOffset` and reading it with `queryOffset`
  works, the listener answers the update with it, and a re-declared consumer starts after it with no
  redelivery. The stored value is the next offset, as the wire rules require.
- **Management API.** The consumers endpoint lists every stream consumer with its `properties`, so a
  member is distinguishable when the property is set.

## What could not be done

- **`declareConsumer` cannot set `snodra-member` or `super-stream`.** It builds the subscribe
  properties itself from `singleActive`, `consumerRef`, the filter and `consumerTag`; there is no
  parameter for another property. The management API then shows only
  `{ name, single-active-consumer }` for such a consumer.
- **`declareSuperStreamConsumer` cannot do what the wire rules need.** It sets `super-stream` on each
  partition consumer but has no `singleActive` and no `consumerUpdateListener`, so it cannot run a
  single active consumer group with a stored-offset answer.
- **`client.subscribe` can send the properties but cannot consume.** It forwards an untyped
  `properties` record into the subscribe frame — the management API then shows
  `{"snodra-member":"…","super-stream":"…"}` — but it returns only the subscribe response and no
  consumer, so deliveries on that subscription have no handler.

So the add-on has to own the subscribe frame of each partition consumer. Two ways:

1. **Patch the client** (recommended, small): add `properties?: Record<string, string>` to
   `DeclareConsumerParams` and merge it into the properties built in `declareConsumerOnConnection`
   (about five lines), and pass the super stream name for a per-partition consumer. Vendor the patched
   copy or keep a patch file in the add-on's package; it is one function and is worth proposing
   upstream.
2. **Write the frames** (the fallback Q7 names): deep-import `SubscribeRequest` and the connection
   class (the package has no `exports` map, so a deep import resolves) and implement delivery, credit
   and the consumer update in the add-on. This is several hundred lines, not a few.

## Verdict

**Go with the patch.** Everything the add-on needs exists in the client except two subscribe
properties, and the gap is confined to one function. Writing the consumer protocol from scratch is the
fallback only if the patch is refused; the add-on should then be the last level-2 task, as the design
already puts it.

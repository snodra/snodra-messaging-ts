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
| Verdict | **Go**: one property (`snodra-member`) needs a one-line patch that this spike did not apply; `super-stream` needs none |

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
  // the public third argument; the implementation reads only `.superStream`
  { superStream } as unknown as SuperStreamConsumer,
);
await client.queryOffset({ reference: consumerRef, stream: partition });
```

| Operation | Call |
|---|---|
| Publish with a confirm | `publisher.send(content, { messageProperties, applicationProperties, messageAnnotations })` plus `publisher.on('publish_confirm', (err, publishingIds) => …)` |
| Single active consumer with the consumer name | `declareConsumer({ singleActive: true, consumerRef })` |
| The super-stream property | `declareConsumer(params, handle, { superStream } as unknown as SuperStreamConsumer)` — the third argument, read for `.superStream` only |
| The member property (`snodra-member`) | not settable in 1.1.0; a one-line `properties` merge in `declareConsumerOnConnection` (Task 15) |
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

- **`declareConsumer` cannot set `snodra-member`.** It builds the subscribe properties itself from
  `singleActive`, `consumerRef`, the filter and `consumerTag`; there is no parameter for another
  property. The management API then shows only `{ name, single-active-consumer }` for such a consumer.
- **`super-stream` is not a parameter either, but it needs no patch.** `declareConsumer(params, handle,
  superStreamConsumer)` uses exactly one field of its public third argument,
  `superStreamConsumer?.superStream`, and does not dereference it otherwise. Passing `undefined` and a
  duck-typed `{ superStream } as unknown as SuperStreamConsumer` sets the property today, through the
  published signature. It was read from the implementation, not exercised at the broker.
- **`declareSuperStreamConsumer` cannot do what the wire rules need.** It sets `super-stream` on each
  partition consumer but has no `singleActive` and no `consumerUpdateListener`, so it cannot run a
  single active consumer group with a stored-offset answer.
- **`client.subscribe` can send the properties but cannot consume.** It forwards an untyped
  `properties` record into the subscribe frame — the management API then shows
  `{"snodra-member":"…","super-stream":"…"}` — but it returns only the subscribe response and no
  consumer, so deliveries on that subscription have no handler. That frame is the only one this spike
  ever saw carrying `snodra-member`.

So one property is left: `snodra-member`. The add-on needs a one-line merge in
`declareConsumerOnConnection` (add `properties?: Record<string, string>` to `DeclareConsumerParams` and
spread it into the object that function builds). **That patch was neither written nor run in this
spike**: no consumer was declared whose subscribe frame carried `snodra-member`, and the broker was
never asked to confirm it. Task 15 owns writing it, proving it against the broker, and saying how the
packed tarball ships it (a vendored copy inside the add-on package, not a `patch-package` postinstall,
which a consumer's `--ignore-scripts` install would drop).

Writing the frames stays the fallback if the patch is refused: it means deep-importing
`SubscribeRequest` and the connection class (the package has no `exports` map) and re-implementing
delivery, credit and the consumer update, which is several hundred lines.

## Verdict

**Go, with a one-line patch still to be proved.** Everything the add-on needs exists in the client: the
publish confirm, the single active consumer, the consumer-update answer with a stored offset,
`storeOffset`/`queryOffset`, the management API, and `super-stream` through the third argument of
`declareConsumer`. The one gap is the `snodra-member` property, confined to one function. The add-on
stays the last level-2 task, as the design already puts it.

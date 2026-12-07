# MongoDB driver spike

The MongoDB message store needs multi-document transactions on a session, an atomic claim, a unique
index and a TTL index, over the ten collections the layout fixes. This note records what the official
driver does. Run on 2026-12-07 on macOS x86_64 (Docker Desktop 29.10.1), against
`mongo:8.0.15@sha256:f4d54619262ae3bc6a0a8efbebcef970b87b8ad70697479a75ce308a6f400158` started as a
single-node replica set (`--replSet rs0`).

| | |
|---|---|
| Package | `mongodb` 7.10.0 (official driver) |
| Licence | Apache-2.0 |
| Node 24 | Pure JavaScript, exercised on 24.21.0 |
| Node 26 | Pure JavaScript, exercised on 26.14.0 |
| Install size | 4.2 MB for the package, 7.8 MB with its dependencies |
| Verdict | **Go** |

The driver declares `engines: node >= 20.19`, so both supported Node versions are inside its range.

## What was proved

- **Session transactions.** `client.startSession()` plus `session.withTransaction(async () => …)`:
  a throw inside the body aborts and leaves no document, a normal return commits and the document is
  visible. The store's `transaction()`, `begin()`, `commit()` and `rollback()` map onto the session's
  `startTransaction`, `commitTransaction` and `abortTransaction`.
- **Atomic claim.** `findOneAndUpdate` with
  `{ sentAt: null, failedAt: null, $or: [{ owner: null }, { leaseUntil: { $lt: now } }] }`,
  `{ $set: { owner, leaseUntil } }` and `{ sort: { createdAt: 1, seq: 1 }, returnDocument: 'after' }`
  gives two workers different documents in `(createdAt, seq)` order. The field names are the
  published layout's camelCase ones (`createdAt`, `sentAt`, `failedAt`, `owner`, `leaseUntil`, `seq`);
  a claim built from SQL's `created_at`/`sent_at` matches nothing.
- **Unique index.** A second insert of an existing `_id` fails with code 11000 (`isDupKey`), which is
  the processed-marker conflict the store reports as "already recorded".
- **TTL index.** `createIndex({ processedAt: 1 }, { expireAfterSeconds })` on `processed_events` is
  accepted; the server expires the documents itself.
- **Payload.** The outbox payload is stored as a BSON object (the layout's one object field) and reads
  back equal.
- **Null and absent.** `{ owner: null }` matches both a document whose field is `null` and one that
  has no such field, so the layout's "a reader treats `null` and absent the same" holds with one query.
- **The ten collections.** `outbox`, `processed_events`, `dead_letters`, `processor_control`,
  `external_calls`, `sagas`, `saga_dispatch`, `saga_dispatch_leases`, `deadlines`, `saga_failures`.

## What the add-on must do instead of relying on the driver's defaults

- **Write `Long` and `Int32` explicitly.** The layout says `seq` and a saga `version` are `long` and
  `attempts` is `int`; the driver promotes both to a JavaScript `number` on read unless the client is
  opened with `promoteValues: false`, and it writes a `number` as a `double` unless the value is
  wrapped. The store wraps counters in `Int32` and `seq` in `Long`, and opens its client with
  `promoteValues: false` so a read hands back the stored type. With that option on, every `Int32` and
  `Long` the store reads is normalised at its boundary (`attempts`, `seq`, a saga `version`).
- **Re-encode the payload without a JavaScript `number` in the path.** The outbox payload is the one
  BSON object, and a `Long` above 2^53 that is passed through a `number` on the way out publishes a
  rounded payload that still passes `checkOutboxPayload` — the silent corruption SG-1 exists to
  prevent. The relay re-encodes from the stored BSON (relaxed EJSON), where a `Long` keeps its digits.
- **Create every index before the first transaction.** A collection created inside a transaction is
  refused by the server; `initSchema()` creates the collections and their indexes first, as the layout
  requires.
- **Keep `_id` a string.** The driver would accept an `ObjectId`; the layout forbids it, so every
  `_id` is the string the store builds.

## Verdict

**Go.** The driver does every operation the level-2 store needs on both Node versions, and the two
places it would silently change a type are closed by an explicit `Long`/`Int32` write and
`promoteValues: false`.

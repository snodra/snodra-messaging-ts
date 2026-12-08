# snodra-messaging-mongo

> Published on npm as `snodra-messaging-mongo@0.2.0`; it depends on `snodra-messaging@0.2.0`, and its API is not
> fixed before v1. The MongoDB message store for Snodra Messaging for TypeScript.

The MongoDB message store for [Snodra](https://snodra.damoreira.com/) Messaging for TypeScript: the core's
`MessageStore` in the service's own MongoDB database, on a **replica set** (a single-node one is enough: MongoDB runs a
multi-document transaction only on a replica set). Its runtime dependency is the official
[`mongodb`](https://github.com/mongodb/node-mongodb-native) driver 7.10.0, and nothing else; the core never loads it.
The driver is pure JavaScript, and the package runs on Node 24 and Node 26.

The store keeps the events a service publishes (the outbox) and the processed-event markers in the collections and
document fields of the shared MongoDB layout, so instances of any Snodra library can share one database. The dead
letters, the processor control, the external calls and the sagas are declared by the port and throw
`MessageStoreUnsupportedError` until the level that gives them behaviour.

## Use

```ts
import { App, settingsFromEnv } from 'snodra-messaging';
import { mongo, mongoConfigFromEnv } from 'snodra-messaging-mongo';

const app = new App(settingsFromEnv(), {
  store: mongo(mongoConfigFromEnv()), // the service's own database
  eventStore: yourEventStore,
});
```

`mongoConfigFromEnv()` reads `SNODRA_STORE_MONGO_URI` and `SNODRA_STORE_MONGO_DATABASE`, both required; pass your own
`MongoConfig` to `mongo()` instead of the environment reader when the settings come from somewhere else. The store
connects on its first call. `App.start` creates or checks the indexes (`SNODRA_STORE_INIT_SCHEMA`, true by default),
hands the store the application's clock and starts its background work.

| Setting | Default | Meaning |
|---|---|---|
| `uri` | `SNODRA_STORE_MONGO_URI`, required | the connection string: `mongodb://…` or `mongodb+srv://…` |
| `database` | `SNODRA_STORE_MONGO_DATABASE`, required | the service's own database, which holds the shared collections |
| `maxPoolSize` | `100` (the driver's default) | the connection pool's size; TypeScript-only, no environment variable |

`mongo()` refuses a blank connection string, a blank database and a `maxPoolSize` that is not a positive whole number,
with `ConfigurationError` naming the field — never a part of the connection string, which can hold a password.

A single-node replica set for a local run is one container:

```sh
docker run -d --name orders-mongo -p 27017:27017 mongo:8.0.15 --replSet rs0 --bind_ip_all
docker exec orders-mongo mongosh --eval 'rs.initiate()'
export SNODRA_STORE_MONGO_URI='mongodb://localhost:27017/?directConnection=true'
export SNODRA_STORE_MONGO_DATABASE='orders'
```

## What it guarantees

- **The transaction is the service's.** `store.transaction(body)` opens a session, runs `body` in a multi-document
  transaction with the store bound to the current context and commits it, letting the driver retry a transient
  conflict; `body` receives a `Tx` whose `inner` is the MongoDB `ClientSession`, so the service's own writes run in the
  same transaction as the outbox entry and the marker. A nested call joins the bound transaction. `begin`, `commit` and
  `rollback` map onto the session's `startTransaction`, `commitTransaction` and `abortTransaction`, and `plain()` is no
  transaction.
- **The layout's documents.** The outbox entry is `{_id, type, key, headers, payload, createdAt, seq, attempts,
  sentAt, failedAt}`, with `owner` and `leaseUntil` added by a claim: camelCase names, `_id` a string (never an
  ObjectId), `seq` a `Long`, `attempts` an `Int32`, times BSON dates from the application's clock, and the payload a
  BSON document. `key`, `sentAt` and `failedAt` are written as `null` when they have no value (the rule the Rust and Go
  add-ons follow), and a reader treats `null` and absent the same, accepts a document another add-on wrote (Kotlin
  leaves the three fields out) and ignores a field it does not know, `_class` included. A marker is `{_id, type,
  processedAt}`, plus `processor`, `topic`, `partition` and `offset` on a stage-1 marker of a delivered record; a
  canonical segment is stored as an `Int32` and a canonical position as a `Long`, anything else as its string.
- **The payload keeps its digits and its form (SG-1).** The client is opened with `promoteValues: false`, so the store
  reads the stored BSON types rather than the driver's promoted JavaScript values, and it re-encodes the payload to
  compact relaxed Extended JSON itself instead of using `EJSON.stringify`, which turns a `Long` into a JavaScript
  number. A `Long` keeps its digits: a payload another library wrote with an integer above 2^53 comes back exactly and
  the library's strict decoder refuses it, rather than publishing a rounded number. A stored `Double` keeps its float
  form (`12.0`, `10000000000.0`), as every other add-on writes one, so a typed consumer in another language reads a
  float and not an integer. On write, the number's own form decides its type — a number written with a fraction or an
  exponent is a `Double`, an integer an `Int32` or a `Long` — and Extended JSON keywords in the payload are
  interpreted (as Kotlin and Go do).
- **Safe competing relays.** A claim finds the pending, claimable entries in `(createdAt, seq)` order and takes each
  with its own conditional `findOneAndUpdate` — the filter names the one entry and matches it only while it is still
  unsent, unfailed and claimable (nobody's, the claimer's, or its holder's lease has passed). Of two relays racing for
  an entry exactly one wins it, and the returned entries keep `(createdAt, seq)` order. A claim never joins a
  transaction.
- **One marker per id.** A marker records once: a duplicate key is `false`, not an error. Inside a transaction the
  duplicate spoils it, as the layout says, and the caller aborts the transaction; the marker then records again.
- **The schema is the indexes.** `initSchema()` creates the outbox's `sentAt_1_createdAt_1_seq_1` and `sentAt_ttl`
  indexes and the markers' `processedAt_ttl`, idempotently; creating them also creates the two collections, so no
  transaction is a collection's first write. `checkSchema()` verifies the collections, the keys and the TTLs and
  creates nothing.
- **Times** the store stamps itself (an entry's sending, its failure, a claim's lease) come from the application's
  clock (`useClock`), never the database's.
- **The append wake.** A committed append of this instance — on its own or with its transaction — calls every
  `onAppend` listener, so the relay publishes at once; a rolled-back append wakes nobody.

## Limits

- **Level 2 only.** The outbox and the processed-event markers are implemented; the two collections are created.
  `deadLetters`, `control`, `external` and `sagas` throw `MessageStoreUnsupportedError`, and the other eight
  collections of the layout arrive at levels 3 and 4.
- **The retentions are the layout's defaults.** `sentAt_ttl` keeps sent entries 7 days and `processedAt_ttl` keeps
  markers 30 days; the level-2 surface has no setting for either, and every instance sharing a database needs the same
  values. MongoDB's TTL monitor deletes about once a minute, so an expired document can still be read until it does.
- **The wake is in-process.** The store has no change feed, so an append committed by another instance is picked up at
  the relay's next poll; only this instance's appends wake it at once.
- **A replica set.** MongoDB refuses a multi-document transaction on a standalone server. A deployment that runs the
  store without transactions (only `appendNow` and the markers) still needs one for `store.transaction`.
- **One database per logical service.** The collections carry no service name: different services use separate
  databases.

## Testing

`tests/layout.test.mjs` pins the layout's documents against a real database — the outbox's and the markers' fields and
BSON types, the nulls, a reader that accepts a missing optional field, the indexes created once and idempotently, and
`checkSchema` — and the config and the unsupported ports need no database. `tests/mongo-kit.test.mjs` starts
`mongo@sha256:f4d54619262ae3bc6a0a8efbebcef970b87b8ad70697479a75ce308a6f400158` (MongoDB 8.0.15) through
`tests/support/containers.mjs`, initiates its single-node replica set through the driver (the container helper has no
`exec`), creates a fresh database per check, runs the message-store conformance kit (all nine checks), and pins the
store's own rules: one `findOneAndUpdate` per claimed entry, a transaction rolling back its entry and marker together,
a duplicate marker recording `false`, the append wake, the application's clock and the SG-1 read path. Both tests skip
without Docker locally and fail instead in CI.

From the workspace root:

```sh
npm ci --offline
npm run build
node --test packages/snodra-messaging-mongo/tests/layout.test.mjs     # needs Docker
node --test packages/snodra-messaging-mongo/tests/mongo-kit.test.mjs  # needs Docker
npm run check
```

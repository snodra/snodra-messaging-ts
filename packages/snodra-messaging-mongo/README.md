<p align="center">
  <img alt="Snodra Messaging for TypeScript mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-ts/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-mongo</h1>

<p align="center">
  The MongoDB message store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/snodra-messaging-mongo"><img alt="npm" src="https://img.shields.io/npm/v/snodra-messaging-mongo"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/mongodb-message-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The MongoDB message-store add-on of `snodra-messaging`: the core's `MessageStore` in the service's own MongoDB
database, on a **replica set** (a single-node one is enough: MongoDB runs a multi-document transaction only on a
replica set). It claims feature level 4 (sagas) with the library as of 0.4.0, and its API is not fixed before v1.

The store keeps the events a service publishes (the outbox) and the processed-event markers in the collections and
document fields of the shared MongoDB layout, so instances of any Snodra library can share one database. The dead
letters and the processors' control state (level 3) are implemented too, in the same layout. The idempotent external
calls and the five saga ports (the sagas, the saga-side outbox and its leases, the deadlines, the parked saga events
and the saga markers, level 4) live in the layout's level-4 collections too.

## Install

```sh
npm install snodra-messaging@0.4.0 snodra-messaging-mongo@0.4.0
```

It needs Node.js 24 or later and depends on `snodra-messaging` of the same version and on the official
[`mongodb`](https://www.npmjs.com/package/mongodb) driver 7.10.0, and nothing else; the core never loads it. The driver
is pure JavaScript, and the package runs on Node 24 and Node 26.

## Usage

```ts
import { App, settingsFromEnv } from 'snodra-messaging';
import { mongo, mongoConfigFromEnv } from 'snodra-messaging-mongo';

const app = new App(settingsFromEnv(), {
  store: mongo(mongoConfigFromEnv()), // the service's own database
  eventStore: yourEventStore,
});
```

`mongoConfigFromEnv()` reads `SNODRA_STORE_MONGO_URI` (required) and `SNODRA_STORE_MONGO_DATABASE` (optional when the
URI names a database; set, it wins over the URI's), and the seven retentions below (each also in its unit form, never
both); pass your own `MongoConfig` to `mongo()` instead of the environment reader when the settings come from
somewhere else. The store
connects on its first call. `App.start` creates or checks the indexes (`SNODRA_STORE_INIT_SCHEMA`, true by default),
hands the store the application's clock and starts its background work.

### Settings

| Setting | Default | Meaning |
|---|---|---|
| `uri` | `SNODRA_STORE_MONGO_URI`, required | the connection string: `mongodb://…` or `mongodb+srv://…` |
| `database` | the database `SNODRA_STORE_MONGO_URI` names; `SNODRA_STORE_MONGO_DATABASE` set wins | the service's own database, which holds the shared collections |
| `maxPoolSize` | `100` (the driver's default) | the connection pool's size; TypeScript-only, no environment variable |

The retentions (each a field of `MongoConfig` in milliseconds, and the variable `mongoConfigFromEnv()` reads
it from) and the TTL index each one sets:

| Variable | `MongoConfig` field | Default | TTL index |
|---|---|---|---|
| `SNODRA_OUTBOX_RETENTION_MS` | `outboxRetention` | `604800000` (7 days) | `outbox` `sentAt_ttl` |
| `SNODRA_IDEMPOTENCY_RETENTION_MS` | `idempotencyRetention` | `2592000000` (30 days) | `processed_events` `processedAt_ttl` |
| `SNODRA_EXTERNAL_CALLS_RETENTION_MS` | `externalCallsRetention` | `2592000000` (30 days) | `external_calls` `updatedAt_ttl` |
| `SNODRA_SAGAS_ENDED_RETENTION_MS` | `sagasEndedRetention` | `2592000000` (30 days) | `sagas` `endedAt_ttl` |
| `SNODRA_SAGAS_DISPATCH_RETENTION_MS` | `sagasDispatchRetention` | `604800000` (7 days) | `saga_dispatch` `dispatchedAt_ttl` |
| `SNODRA_SAGAS_FAILED_RETENTION_MS` | `sagasFailedRetention` | `2592000000` (30 days) | `saga_dispatch` `failedAt_ttl`, `saga_failures` `lastFailedAt_ttl` |
| `SNODRA_DEADLINES_RETENTION_MS` | `deadlinesRetention` | `604800000` (7 days) | `deadlines` `finishedAt_ttl` |

Each retention is a positive duration (milliseconds; the unit forms accept `ms`, `s`, `m`, `h`, `d`); a blank variable
keeps the default, and a value `mongoConfigFromEnv()` cannot read is a `ConfigurationError` naming the variable and its
value. A TTL index takes whole seconds, so
the retention is rounded down (`90999` ms is a TTL of 90 s; below 1000 ms it is 0, which MongoDB's monitor may expire
at once), and at most `2147483647` s. `mongo()` refuses a blank connection string, a missing database (neither the field nor the URI names one), a
`maxPoolSize`
that is not a positive whole number and a retention it cannot use, with `ConfigurationError` naming the field — never a
part of the connection string, which can hold a password.

A single-node replica set for a local run is one container:

```sh
docker run -d --name orders-mongo -p 27017:27017 mongo:8.0.15 --replSet rs0 --bind_ip_all
docker exec orders-mongo mongosh --eval 'rs.initiate()'
export SNODRA_STORE_MONGO_URI='mongodb://localhost:27017/?directConnection=true'
export SNODRA_STORE_MONGO_DATABASE='orders'
```

### Guarantees

- **The transaction is the service's.** `store.transaction(body)` opens a session, runs `body` in a multi-document
  transaction with the store bound to the current context and commits it; `body` receives a `Tx` whose `inner` is the
  MongoDB `ClientSession`, so the service's own writes run in the same transaction as the outbox entry and the marker.
  A nested call joins the bound transaction. `begin`, `commit` and `rollback` map onto the session's
  `startTransaction`, `commitTransaction` and `abortTransaction`, and `plain()` is no transaction.
- **A transaction's body runs once** (*changed in 0.4.0*; the 0.3.x releases run `body` through the driver's
  `withTransaction`, which quietly runs it again on an error labelled `TransientTransactionError`, so an event
  handler inside it could run twice). A write conflict (code 112) or any other transient error, in `body` or at
  commit, now rolls the transaction back and surfaces at once as `MessageStoreConflictError` instead of rerunning
  `body`. What follows depends on the caller:
  - a service that calls `store.transaction` (or `begin`/`commit`) directly must catch it and retry the whole
    transaction itself;
  - `app.acceptExternal` rejects to its caller with it;
  - a dead-letter retry returns `Failed` and keeps the letter;
  - the event consumer counts it as one failed attempt of the record (`SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS`, 5 by default,
    1 s apart) and dead-letters the record when the attempts run out;
  - the saga stage retries it with its own conflict backoff.

  Only a commit whose outcome is unknown (`UnknownTransactionCommitResult`) is tried again — the commit alone, never
  `body` — so a commit that actually landed is applied once. No new commit attempt starts after 120 s (the bound of
  the driver's own `withTransaction`), but one attempt can add the server selection timeout (30 s) and the commit's
  `wtimeoutMS` (10 s), so a commit can take about 160 s to fail. This matches the Kotlin, Python and Go MongoDB
  add-ons and the TypeScript SQL add-on, none of which reruns a transaction's body.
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
  indexes, the markers' `processedAt_ttl`, and the dead letters' `dead_letters_processor_key_offset`,
  `dead_letters_processor_parked` and `dead_letters_expire` (a TTL of 0: each letter carries its own `expireAt`),
  idempotently; creating them also creates the collections, so no transaction is a collection's first write. It
  creates the layout's level-4 indexes too, under the layout's names: `external_calls` `updatedAt_ttl`;
  `sagas` `type_associations_live` (partial on `{ended: false}`), `startKey_live_unique` (unique, partial on
  `{ended: false, startKey: {$exists: true}}`) and `endedAt_ttl`; `saga_dispatch` `sagaId_1_seq_1`,
  `dispatchedAt_1_failedAt_1_sagaId_1_seq_1`, `dispatchedAt_ttl`, `failedAt_ttl` and `noticePending_noticeNextAt`
  (partial on `{noticePending: true}`); `saga_dispatch_leases` `until_ttl` (a TTL of 0); `deadlines`
  `status_1_dueAt_1`, `sagaId_1_status_1` and `finishedAt_ttl`; `saga_failures` `sagaType_1_lastFailedAt_1` and
  `lastFailedAt_ttl`. Each TTL is its retention's (see the table above). `checkSchema()` verifies the collections, the
  keys, the TTLs, the uniqueness and the partial filters and creates nothing; `processor_control`, which the first control write creates, has no index besides `_id`.
- **The dead letters.** Every operation is a write of its own, outside any transaction, but a retry's `deleteIn`, which
  joins the caller's transaction so the letter goes only when the retry commits. A letter is the layout's
  `dead_letters` document — `partition` an `Int32`, `offset` a `Long`, `attempts` an `Int32`, times BSON dates — with
  the record's value as `payload` when it is valid UTF-8, as `payloadBinary` otherwise and as neither when it is
  empty; the optional `key`, `eventId`, `eventType`, `blockedBy` and `replay` are written only when they have a value.
  A key's letters are ordered by the stored `offset` (the numbers by value, before the strings), the expired are
  filtered from every read (`expireAt > now`) and deleted by the TTL index, and `recordFailure` updates a failed retry
  in place.
- **The processor control.** One document per processor, every field always written (`null` and `[]` for none), so a
  cross-language reader sees the same shape: `paused`, `pausedAt`, `pausedBy`, the reset `operation` (or `null`) and
  the `replay` ranges as the layout's array of `{topic, partition, from, until}`. Every write commits on its own,
  outside any transaction. A reset lock is a renewal after one conditional upsert, so two operations racing for a
  processor see exactly one the winner; a refusal names the holder.
- **External calls outlive the handler.** Every `external_calls` write is a single-document write of its
  own, outside any session, so a handler that rolls back never forgets a call that happened; every write after the
  insert is conditional on the record the caller owns or the one it read (status, owner, lease, attempts and update
  time; stricter than the layout's owner and lease, `SPEC-GAPS.md` SG-40), so a call whose lease ran out never
  overwrites the call that took it over. `reply`, `error`, `leaseUntil` and
  `owner` are written only when they have a value, and a settled record has no lease and no owner.
- **Sagas join the service's transaction; the relays' work does not.** The saga runtime's reads and writes
  (sagas, recorded commands and events, deadlines, parked events, the `saga:` markers in `processed_events`) run in the
  caller's session; with no transaction they are single-document writes of their own, and a batch of recorded entries
  is inserted in a short transaction of the store's own. The dispatch relay's bookkeeping, its per-saga leases, the
  failure-notice claims and the deadline claims commit on their own, outside any session. An `EVENT` the outbox would
  refuse is refused when it is recorded, for the whole batch. Every document's optional field without a value is left
  out, never `null` (the partial unique index on a live `startKey` depends on it), `seq` and a saga's `version` are
  `Long`s, and the counters are `Int32`s.
- **Two transactions writing one document never wait for each other:** the second write fails at once with
  MongoDB's write conflict, reported as `MessageStoreConflictError`, which the saga runtime retries. A start whose live
  start key another open transaction is inserting meets that transaction's key in `startKey_live_unique` the same way;
  a start whose key a live saga holds is a duplicate key, also `MessageStoreConflictError`, whose message names the
  saga's type and never the start key. A due deadline and a due failure notice are each claimed with one
  `findOneAndUpdate`, so exactly one claimer gets it; a dispatch lease is an upsert on `{_id, until < now}` that fails
  with a duplicate key — the claim lost — while another relay holds it.
- **A parked saga event read in a transaction stays the one read.** The failure port's `find`, `delete` and
  `failedAgain` run on the transaction's session, which reads one storage snapshot: when another writer updated,
  deleted or replaced the failure after the read, the transaction's write to it fails at once with the write conflict
  (`MessageStoreConflictError`), even for a replacement identical to the original. A write outside a transaction to a
  failure a running retry has deleted waits for that retry's transaction to end and then finds it gone: a retry
  deletes the failure before it runs the handler, so `sagaFailures.discard`, or a failed retry's bookkeeping on
  another instance, waits for the whole handler, and `app.shutdown()` waits with it. `MemoryStore` does not wait. A
  `sagaFailures.discard` of the very failure being retried, called from inside that retry's own handler, waits for
  the transaction it is running in: it blocks until the server's transaction lifetime limit
  (`transactionLifetimeLimitSeconds`, 60 s by default) aborts the retry, and then the retry fails with that abort.
- **Times** the store stamps itself (an entry's sending, its failure, a claim's lease) come from the application's
  clock (`useClock`), never the database's.
- **The append wake.** A committed append of this instance — on its own or with its transaction — calls every
  `onAppend` listener, so the relay publishes at once; a rolled-back append wakes nobody.

### Limits

- **Level 4 is claimed as of 0.4.0.** The outbox, the processed-event markers, the dead letters, the processors'
  control state, `external` and `sagas` pass the kit's 28 checks on MongoDB 8.0.15 and carry the library's level-4
  runtime. External-call writes are stricter than the layout (`SPEC-GAPS.md`, SG-40), and a commit whose outcome is
  unknown is committed again (SG-42).
- **One set of retentions per database.** A dead letter keeps its own `expireAtMs` (the caller's), and the TTL indexes
  with `expireAfterSeconds: 0` (`dead_letters_expire`, `until_ttl`) have no setting. Since 0.4.0 every other TTL comes
  from its retention above (`SPEC-GAPS.md`, SG-24, settled); in the 0.3.x releases `sentAt_ttl` and `processedAt_ttl`
  were always 7 and 30 days.
  `initSchema()` never changes an index that exists (no `collMod`): an instance whose retention differs from the one
  the index was created with fails `checkSchema()`, which names the index, both TTLs and the variable, and MongoDB
  refuses its `initSchema()` too. Every instance sharing a database needs the same retentions; to change one, drop the
  index and let `initSchema()` create it again. MongoDB's TTL monitor deletes about once a minute, so an expired
  letter can still sit in the collection until it does — but no read returns it, and a letter whose expiry passed
  never blocks its key.
- **The wake is in-process.** The store has no change feed, so an append committed by another instance is picked up at
  the relay's next poll; only this instance's appends wake it at once.
- **A replica set.** MongoDB refuses a multi-document transaction on a standalone server. A deployment that runs the
  store without transactions (only `appendNow` and the markers) still needs one for `store.transaction`.
- **One database per logical service.** The collections carry no service name: different services use separate
  databases.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/mongodb-message-store/>; the
message-store contract: <https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/>; the shared layout:
<https://snodra.damoreira.com/docs/library-authors/mongodb-layout/>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/typescript/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

`tests/layout.test.mjs` pins the layout's documents against a real database — the outbox's, the markers' and the dead
letters' fields and BSON types, the nulls, a reader that accepts a missing optional field, the control document's
always-written fields, the level-4 documents with their optional fields left out, every index's name, keys, TTL,
uniqueness and partial filter created once and idempotently, each TTL created from its retention (rounded down to
whole seconds), and `checkSchema` refusing a missing index and another instance's retention — and the config, the
retention variables and a closed store's refusals need no database. `tests/mongo-kit.test.mjs` starts
`mongo@sha256:f4d54619262ae3bc6a0a8efbebcef970b87b8ad70697479a75ce308a6f400158` (MongoDB 8.0.15) with
`enableTestCommands` (for the `failCommand` fail point) through `tests/support/containers.mjs`, initiates its
single-node replica set through the driver (the container helper has no `exec`), creates a fresh database per check,
runs the message-store conformance kit at level 4 (the nine level-2 checks, the eight level-3 ones and the eleven
level-4 ones — twenty-eight in all), and pins the store's own rules: one `findOneAndUpdate` per claimed entry, a
transaction rolling back its entry and marker together, a duplicate marker recording `false`, the append wake, the
application's clock, the SG-1 read path, a transaction body (and a saga handler) run once under an injected transient
or unknown-outcome commit, a parked failure changed, deleted or replaced after a transactional read conflicting at
once, a racing start conflicting at once without naming its start key, and an external call outliving a rollback.
Both tests skip without Docker locally and fail instead in CI.

From the workspace root:

```sh
npm ci --offline
npm run build
node --test packages/snodra-messaging-mongo/tests/layout.test.mjs     # needs Docker
node --test packages/snodra-messaging-mongo/tests/mongo-kit.test.mjs  # needs Docker
npm run check
```

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-ts#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.

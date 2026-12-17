<p align="center">
  <img alt="Snodra Messaging for TypeScript mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-ts/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-sql</h1>

<p align="center">
  The PostgreSQL and MySQL message store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/snodra-messaging-sql"><img alt="npm" src="https://img.shields.io/npm/v/snodra-messaging-sql"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/sql-message-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The SQL message-store add-on of `snodra-messaging`: the core's `MessageStore` in the service's own relational
database, **PostgreSQL 13 or later** or **MySQL 8.0.17 or later** (InnoDB, a STRICT `sql_mode`; MariaDB is not
supported). It claims feature level 4 (sagas) with the library as of 0.4.0, and its API is not fixed before v1.

The store keeps the events a service publishes (the outbox) and the processed-event markers in the tables of the
shared SQL layout version 1, so instances of any Snodra library can share one database. The dead letters and the
processors' control state (level 3) live in the same tables, sequenced per `(processor, key)` and paused, locked and
replayed per processor. The idempotent external calls and the five saga ports (the sagas and their associations, the
saga-side outbox and its leases, the deadlines, the parked saga events and the saga markers, level 4) live in the
layout's level-4 tables too.

## Install

```sh
npm install snodra-messaging@0.4.0 snodra-messaging-sql@0.4.0
```

It needs Node.js 24 or later and depends on `snodra-messaging` of the same version and on
[`pg`](https://www.npmjs.com/package/pg) 8.23.1 and [`mysql2`](https://www.npmjs.com/package/mysql2) 3.26.1, and
nothing else; the core never loads either. Both drivers are pure JavaScript, and the package runs on Node 24 and
Node 26.

## Usage

```ts
import { App, settingsFromEnv } from 'snodra-messaging';
import { sql, sqlConfigFromEnv } from 'snodra-messaging-sql';

const app = new App(settingsFromEnv(), {
  store: sql(sqlConfigFromEnv()), // the service's own database
  eventStore: yourEventStore,
});
```

`sqlConfigFromEnv()` reads `SNODRA_STORE_SQL_URL` (required), `SNODRA_STORE_SQL_DIALECT` (`postgresql` or `mysql`;
`postgres` and the old `SNODRA_STORE_SQL_DRIVER` are refused, the old name naming its replacement),
`SNODRA_STORE_SQL_NOTIFY` (shared boolean rules; blank is unset, default true) and the purge interval and the seven
retentions below (each also in its unit form, `SNODRA_OUTBOX_RETENTION=7d`, never both); a field passed to `sql()`
wins over the default. The store connects on its first call. `App.start` applies the schema
(`SNODRA_STORE_INIT_SCHEMA`, true by default) or checks it, hands the store the application's clock and starts its
background work.

### Settings

| Setting | Default | Meaning |
|---|---|---|
| `url` | `SNODRA_STORE_SQL_URL`, required | `postgres://…`, `postgresql://…` or `mysql://…` |
| `dialect` | the URL's scheme (`SNODRA_STORE_SQL_DIALECT`) | `postgresql` or `mysql`; set it only when the scheme does not say |
| `notify` | `true` (`SNODRA_STORE_SQL_NOTIFY`) | PostgreSQL: an append's transaction sends `NOTIFY snodra_outbox` and the store listens, so the relay claims at once; turn it off behind PgBouncer in transaction mode. MySQL always polls |
| `maxConnections` | `10`, at least 2 | the pool: a write that commits on its own inside the service's transaction takes a second connection |

The purge and the retentions (each a field of `SqlConfig` in milliseconds, and the variable
`sqlConfigFromEnv()` reads it from):

| Variable | `SqlConfig` field | Default | What it keeps |
|---|---|---|---|
| `SNODRA_STORE_SQL_PURGE_INTERVAL_MS` | `purgeInterval` | `60000` (1 min) | how often the background purge runs; `0` turns the purge off, and so does a negative field in code (a field of `0` is the default, as in Go and Python); a negative value in the variable is refused |
| `SNODRA_OUTBOX_RETENTION_MS` | `outboxRetention` | `604800000` (7 days) | sent outbox entries |
| `SNODRA_IDEMPOTENCY_RETENTION_MS` | `idempotencyRetention` | `2592000000` (30 days) | processed-event markers |
| `SNODRA_EXTERNAL_CALLS_RETENTION_MS` | `externalCallsRetention` | `2592000000` (30 days) | external calls, after their last update |
| `SNODRA_SAGAS_ENDED_RETENTION_MS` | `sagasEndedRetention` | `2592000000` (30 days) | ended sagas (and their associations) |
| `SNODRA_SAGAS_DISPATCH_RETENTION_MS` | `sagasDispatchRetention` | `604800000` (7 days) | dispatched saga entries |
| `SNODRA_SAGAS_FAILED_RETENTION_MS` | `sagasFailedRetention` | `2592000000` (30 days) | saga entries given up on and parked saga events |
| `SNODRA_DEADLINES_RETENTION_MS` | `deadlinesRetention` | `604800000` (7 days) | fired or cancelled deadlines |

Each retention is a positive duration (milliseconds; the unit forms accept `ms`, `s`, `m`, `h`, `d`) and the interval
a duration of at most `2147483647` ms; a blank variable keeps the default, and a value `sqlConfigFromEnv()` cannot
read is a `ConfigurationError` naming the variable and its value. `sql()` refuses a blank URL, a dialect that is
neither `postgresql` nor `mysql`, a URL whose scheme names neither, a pool below two and a retention or interval it
cannot use, with `ConfigurationError` naming the field — never a part of the URL, which can hold a password.

A MySQL 8.4 server authenticates with `caching_sha2_password`; over a plaintext connection the driver then needs the
server's public key, which `mysql2` refuses to fetch unless the URL says `?allowPublicKeyRetrieval=true` (or the
connection uses TLS). Add that parameter to `SNODRA_STORE_SQL_URL` for a local plaintext server; a production database
should use TLS instead.

### Guarantees

- **The transaction is the service's.** `store.transaction(body)` begins a transaction, binds it to the current
  context and hands `body` a `Tx` whose `inner` is the normalized `SqlSession` of one pooled connection: the service's
  own statements (`tx.inner.query(text, values)`, `?` placeholders on both engines) run in the same transaction as the
  outbox entry and the marker, and commit or roll back with them. A nested call joins the bound transaction; a call
  outside one runs in a short READ COMMITTED transaction of its own. On PostgreSQL every `?` of a statement is
  rewritten to `$n`, so a service statement must not carry a literal question mark inside its SQL: pass one as a
  parameter (`… WHERE note = ?` with the value `'?'`) instead.
- **A session ends with its transaction.** Once a commit or rollback starts, `tx.inner.query` is refused with
  `MessageStoreFailedError`, so a retained session can never reach its connection after the pool lends it to another
  transaction. Statements issued before that run first; a failed `COMMIT`/`ROLLBACK` destroys the connection instead
  of returning it to the pool.
- **The frozen schema.** `initSchema()` applies the published V1 files, byte for byte and checked against their
  published SHA-256 values, under the database lock the layout fixes — PostgreSQL's session advisory lock
  `pg_try_advisory_lock(6002810473706375245)` (retried, at most 60 s), MySQL's `GET_LOCK('snodra_schema', 60)` — so
  instances of any Snodra library starting together apply it once. `checkSchema()` only checks it and refuses a
  database below V1.
- **Safe competing relays.** A claim takes at most `limit` pending entries in `(created_at, seq, id)` order with
  `SELECT … FOR UPDATE SKIP LOCKED`, in a READ COMMITTED transaction of its own: those nobody holds, those whose
  holder's lease has passed and those the claimer holds already, never one another claimer holds. It returns within
  the same transaction that it holds them for the lease.
- **PostgreSQL wake-up.** An append sends `pg_notify('snodra_outbox', '')` in the append's transaction, so a rollback
  notifies nobody and a commit wakes the relay; `onAppend` listens on a connection of its own, outside the pool (so the
  pool's size is what the service's work gets). MySQL registers nothing and the relay polls.
- **One marker per id.** A marker records once (`ON CONFLICT DO NOTHING` on PostgreSQL, a duplicate key on MySQL), a
  marker recorded in a transaction is visible only when it commits, and a purge keeps the markers recorded after its
  bound.
- **JSON is read as text (SG-1).** Both drivers parse JSON with JavaScript numbers and would round an integer above
  2^53; the store reads every JSON column as the text the database stored — a per-pool `TypeOverrides` on PostgreSQL
  (never the module-global `pg.types`, which would change the host application's parsers) and `jsonStrings` on MySQL
  — so a payload another library wrote is returned exactly and the strict decoder refuses it instead of seeing a
  rounded number.
- **Bounds and U+0000.** Processor 64, source 255, segment 128, position 128, type and names 255, library ids 255
  characters, checked before any write and never truncated; the character U+0000 is refused in every text
  (PostgreSQL's `jsonb` cannot keep it); free text (an error) is cut at 16 KiB of UTF-8 on a character boundary.
- **Times** the store stamps itself (an entry's sending, a claim's lease) come from the application's clock
  (`useClock`), never the database's. MySQL's session runs at UTC (`timezone: 'Z'`), so a `DATETIME(3)` reads back
  the instant it was written.
- **External calls outlive the handler.** Every external-call write commits on its own connection, so a
  handler that rolls back never forgets a call that happened; every write after the insert is conditional on the
  record the caller owns or the one it read (status, owner, lease, attempts and update time; stricter than the
  layout's owner and lease, `SPEC-GAPS.md` SG-40), so a call whose lease ran out never overwrites the call that took it
  over. The row is keyed by the key's SHA-256 (`id_hash`).
- **Sagas join the service's transaction; the relays' work does not.** The saga runtime's reads and writes
  (sagas, recorded commands and events, deadlines, parked events, markers) run in the caller's transaction. The
  dispatch relay's bookkeeping, its per-saga leases, the failure-notice claims and the deadline claims commit on their
  own. An `EVENT` the outbox would refuse is refused when it is recorded, for the whole batch.
- **Two transactions writing one saga rarely wait:** the loser usually fails at once, or after a bounded
  wait, with `MessageStoreConflictError`, which the saga runtime retries. A start with a live start key takes, on PostgreSQL,
  `pg_try_advisory_xact_lock(1397638226, hashtext(start_key_hash))` and fails at once when another transaction holds
  it; on MySQL the insert waits at most 1 s (`innodb_lock_wait_timeout`, set for that statement and put back) for the
  other transaction's row in the unique index on `live_start_key_hash`. An update reads the row `FOR UPDATE NOWAIT`.
  The due deadline and the due failure notice are each claimed with `FOR UPDATE SKIP LOCKED`, one at a time; a lease
  claim that meets another claim's lock or row loses (`false`). Two short waits remain, as in Kotlin: on MySQL, an
  update that ends a saga can wait on the index lock a losing start left behind until that start's transaction ends;
  on PostgreSQL, a new start can wait behind an uncommitted update that ends the saga holding the same start key.
- **A parked saga event read in a transaction stays the one read.** The failure port's `find` in a
  transaction reads the row `FOR UPDATE`, so the retry's delete or its `failedAgain` writes the failure it validated:
  a concurrent update, delete or replacement waits for that transaction, and one that committed first is seen by the
  read. A replacement with the same immutable fields committed before the read cannot be told from the original (the
  frozen layout has no version column). A read outside a transaction locks nothing. A retry deletes the failure in
  its transaction before it runs the handler, so the row stays locked for the whole handler: `sagaFailures.discard`,
  or a second instance retrying the same parked event, waits for it — on PostgreSQL with no bound, on MySQL until
  `innodb_lock_wait_timeout` (50 s by default) ends it with `MessageStoreConflictError` — and `app.shutdown()` waits with
  it. This is Kotlin's and Python's behaviour; `MemoryStore` does not wait.

### Limits

- **Level 4 is claimed as of 0.4.0.** The outbox, the processed-event markers, the dead letters, the processors'
  control state, `external` and `sagas` pass the kit's 28 checks on PostgreSQL 17.7 and MySQL 8.4.7 and carry the
  library's level-4 runtime. External-call writes are stricter than the layout (`SPEC-GAPS.md`, SG-40).
- **Retention** (`SPEC-GAPS.md`, SG-24, settled). Since 0.4.0 `background(signal)` runs one loop that purges
  everything the retentions above let go, once at the start and then every `purgeInterval`, as the Go and Python
  add-ons do: sent outbox entries (`sent_at`), markers (`processed_at`), external calls by their last update whatever
  their status (`updated_at`, so a call still in progress past its retention goes too), ended sagas (`ended = TRUE AND ended_at`),
  dispatched and failed saga entries (`dispatched_at`, `failed_at`), expired dispatch leases (`lease_until < now`),
  finished deadlines (`finished_at`), parked saga events (`last_failed_at`) and expired dead letters
  (`expire_at <= now`). A row still in use — an unsent outbox entry, a live saga, a pending dispatch entry, a scheduled
  deadline — has no time the purge compares and is never deleted; a row another transaction makes current again while
  the purge waits for its lock (a retried saga failure, a renewed lease, a taken-over call) is kept too, because the
  PostgreSQL statement checks the condition again on the row it waited for. Each step deletes in batches of 1000, each
  batch in a transaction of its own that waits at most 5 s for a row lock (`SET LOCAL lock_timeout` on PostgreSQL,
  `innodb_lock_wait_timeout` on MySQL, put back afterwards): a step that meets a longer lock is skipped with a
  `process.emitWarning`, the steps after it run, and the next purge tries it again. One purge stops at its next batch
  after 30 s, a failed purge is reported with `process.emitWarning` and the loop goes on, and the loop stops with the
  store and leaves no timer. `purgeExpired()` is the same purge as a public call (with the purge off, a service
  schedules it itself). Every
  read filters the expired dead letters anyway, so a letter whose retention passed never blocks its key, purge or no
  purge.
- **The schema is V1.** A later change is V2 in the same history; code at version 1 reads a database at version 1 or
  later. `initSchema()` never applies a version it does not know.
- **One database per logical service.** The tables carry no service name: different services use separate databases or
  schemas.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/sql-message-store/>; the message-store
contract: <https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/typescript/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

`tests/schema.test.mjs` pins both schema files against the published SHA-256 values (and, in a workspace with the
site checkout, against the site's copies) and runs `initSchema`/`checkSchema` on both engines, including the shared
lock, the twelve tables and the MySQL session collation. `tests/sql-kit.test.mjs` starts
`postgres@sha256:2006493727bd5277eece187319af1ef82b4cf82cf4fc1ed00da0775b646ac2a4` (PostgreSQL 17.7) and
`mysql@sha256:0426ec38c7a10aa45ba383887df7878f74ee70e2fd589c7b69207f3577901903` (MySQL 8.4.7) through
`tests/support/containers.mjs`, creates a fresh database per run and per check, runs the message-store conformance
kit at level 4 (the nine level-2 checks, the eight level-3 ones and the eleven level-4 ones — twenty-eight in all) on
both, and pins the layout's own rules — the dead letters' columns (`position_num`, `event_key_hash`, the payload as
text or binary, the key index in use), the control row's upsert and its replay JSON, the start-key and association
hashes, a racing start's bounded wait (and MySQL's lock-wait timeout put back), an external call outliving the
caller's rollback, the parked event's locking read, and the retention purge (every step's predicate at its bound,
a batch boundary, rows in use kept, the loop on its interval and off, a failed purge reported without ending it, no
timer left after the stop). Both skip without Docker locally and fail instead in CI.

From the workspace root:

```sh
npm ci --offline
npm run build
node --test packages/snodra-messaging-sql/tests/schema.test.mjs   # needs Docker for the second test
node --test packages/snodra-messaging-sql/tests/sql-kit.test.mjs  # needs Docker
npm run check
```

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-ts#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.

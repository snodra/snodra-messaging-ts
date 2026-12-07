# SQL driver spike

The SQL message store needs one driver per engine, both behind one normalised session. This note
records what `pg` and `mysql2` do, the exact types the frozen V1 schema needs, and the two places where
the driver's defaults would lose data. Run on 2026-12-07 on macOS x86_64 (Docker Desktop 29.10.1),
against `postgres:17.7@sha256:2006493727bd5277eece187319af1ef82b4cf82cf4fc1ed00da0775b646ac2a4` and
`mysql:8.4.7@sha256:0426ec38c7a10aa45ba383887df7878f74ee70e2fd589c7b69207f3577901903`.

| | PostgreSQL | MySQL |
|---|---|---|
| Package | `pg` 8.23.1 | `mysql2` 3.26.1 |
| Licence | MIT | MIT |
| Node 24 | Pure JavaScript, exercised | Pure JavaScript, exercised |
| Node 26 | Pure JavaScript, exercised | Pure JavaScript, exercised |
| Install size | 144 KB for the package; 6.0 MB for both drivers with their dependencies | 1.0 MB for the package |
| Verdict | **Go** | **Go** |

## The frozen schema

Both files of the published V1 schema apply as they are, and both engines end with the twelve tables
`snodra_*`. The checksums match the published ones
(`882bff96…` for PostgreSQL, `ec77259d…` for MySQL). The types the store has to move through the
drivers:

| Column | PostgreSQL | MySQL | Driver value |
|---|---|---|---|
| `id`, `type`, `event_key`, `last_error`, `owner` | `VARCHAR`, `TEXT` | `VARCHAR`, `MEDIUMTEXT` | `string` |
| `headers`, `payload` | `JSONB` | `JSON` | `object` when the driver parses it, `string` when asked for text |
| `created_at`, `sent_at`, `lease_until`, `processed_at`, `parked_at`, `expire_at` | `TIMESTAMPTZ(3)` | `DATETIME(3)` | `Date` at millisecond precision, in UTC |
| `seq`, `position_num` | `BIGINT` | `BIGINT` | `string` (pg) / `number` or `string` (mysql2) |
| `attempts` | `INTEGER` | `INT` | `number` |
| `id_hash`, `event_key_hash`, `start_key_hash` | `CHAR(64) COLLATE "C"` | `CHAR(64)` | `string`, lowercase hex |
| `payload_binary` | `BYTEA` | `BLOB` | `Buffer` |
| `replay`, `paused`, `ended` | `BOOLEAN` | `TINYINT(1)` | `boolean` (mysql2 returns `0`/`1` unless the field is cast) |

## What was proved

- **Transactions.** `BEGIN` … `ROLLBACK` on one connection leaves no row on either engine.
- **Claiming.** `SELECT … FOR UPDATE SKIP LOCKED` from two open transactions takes disjoint rows in
  `(created_at, seq)` order on both engines, and the same transaction can take the next batch.
- **JSON round-trip.** A payload with nested objects, arrays, `null`, a non-ASCII string and an escaped
  quote, and a header map with an empty value, come back equal after a JSON parse on both engines.
  Key order is not preserved (`JSONB` and `JSON` normalise it), so the relay re-encodes the payload.
- **Time.** A `TIMESTAMPTZ(3)`/`DATETIME(3)` value written as a `Date` returns the same instant with
  its milliseconds (`…:00.123Z`).
- **Locks.** `pg_try_advisory_lock(6002810473706375245)` succeeds on one connection, fails on a second,
  and succeeds again after the release. MySQL's `GET_LOCK('snodra_schema', 60)` behaves the same.
- **Wake-up.** `LISTEN snodra_outbox` on a dedicated connection receives the payload of a `NOTIFY`.
- **Parameterised queries.** `$1`/`$2` on PostgreSQL and `?` on MySQL; no interpolation needed.
- **MySQL strictness.** The server runs `STRICT_TRANS_TABLES`; a value longer than the column is
  refused with `ER_DATA_TOO_LONG` (1406), never cut.

## What could not be done, and what the add-on must do instead

- **Both drivers parse JSON with JavaScript numbers.** An integer above 2^53 is rounded silently:
  `{"n":9007199254740993}` read through either driver becomes `…992`. The payload must be read as
  text — `pg.types.setTypeParser(3802, (v) => v)` (and `114` for `json`) and `mysql2`'s
  `jsonStrings: true` — and decoded by the library's strict decoder, which refuses the integer (SG-1)
  instead of rounding it.
- **MySQL's connection collation is not the table collation.** `collation_connection` is
  `utf8mb4_unicode_ci` while every table is `utf8mb4_0900_bin`. A comparison between a column and a
  parameter uses the column's collation, but a comparison between two literals or two parameters uses
  the connection's; the store sets `utf8mb4_0900_bin` on its session so a position or identifier
  compared by bytes is ordered the same everywhere.
- **mysql2 returns `TINYINT(1)` as `0`/`1`** and `BIGINT` as a number unless it exceeds the safe range.
  The session reads booleans with a cast (`CAST(x AS UNSIGNED) = 1`) and `seq` with `supportBigNumbers`
  and `bigNumberStrings`, so a `seq` never passes through a `number`.

## Verdict

**Go** for both drivers. They do every operation the store needs, on both Node versions, with the
frozen schema unchanged. The JSON-as-text and the session collation are add-on requirements, not
reasons to replace a driver.

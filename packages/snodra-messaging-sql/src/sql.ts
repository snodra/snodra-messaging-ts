/**
 * The SQL message store: the message-store contract in the service's own relational database, on
 * **PostgreSQL 13 or later** or **MySQL 8.0.17 or later** (InnoDB, a STRICT `sql_mode`; MariaDB is
 * not supported), in the tables of the shared SQL layout version 1.
 *
 * - **The transaction is the service's.** `store.transaction(body)` begins a transaction, binds it
 *   to the current context and hands `body` a `Tx` whose `inner` is the normalized
 *   {@link SqlSession} of one pooled connection: the service's own statements run in the same
 *   transaction as the outbox entry and the processed-event marker, and commit or roll back with
 *   them. A nested call joins the bound transaction; a call outside one runs in a short READ
 *   COMMITTED transaction of its own.
 * - **The frozen schema.** `initSchema` applies the published V1 files, byte for byte and checked
 *   against their published SHA-256 values, under the database lock the layout fixes, so instances
 *   of any Snodra library starting together apply it once. `checkSchema` only checks it.
 * - **The level-2 ports.** The outbox (append, claim under a lease with `FOR UPDATE SKIP LOCKED`,
 *   the sent/failed marks, the purge, the pending counts, the PostgreSQL wake-up) and the
 *   processed-event markers (record once, exists, the reset's range deletion, the purge).
 * - **The level-3 ports.** The dead letters (park once per id, sequenced per key by position, the
 *   expiry swept in the background and filtered on every read) and the processors' control state
 *   (the pause, the reset lock, the replay ranges), in `dead-letters.ts` and `control.ts` on the
 *   same seam.
 * - **The level-4 ports.** The external calls (`external-calls.ts`, every write committed on its
 *   own and conditional on the record owned or read) and the five saga ports (`sagas.ts`: the
 *   runtime's calls in its transaction, a start serialised per start key, an update under
 *   `FOR UPDATE NOWAIT`, the claims under `FOR UPDATE SKIP LOCKED`), on the same seam.
 * - **The retentions.** `background` purges what the seven retentions let go, the expired saga
 *   dispatch leases and the expired dead letters, every `purgeIntervalMs`, in batches; a row still
 *   in use (an unsent outbox entry, a live saga, a pending dispatch entry, a scheduled deadline)
 *   is never deleted. `purgeExpired()` is the same purge as a public call.
 * - **JSON is read as text.** Both drivers parse JSON with JavaScript numbers and round an integer
 *   above 2^53 (SG-1); the store reads every JSON column as text through a per-pool type override
 *   (PostgreSQL) or `jsonStrings` (MySQL), so a payload another library wrote is returned exactly
 *   as stored and the strict decoder refuses it instead of seeing a rounded number. The module
 *   global `pg.types` is never touched.
 * - **Times** the store stamps itself (an entry's sending, a claim's lease) are the application's
 *   clock in epoch milliseconds (`useClock`), never the database's.
 * - **Bounds** are the layout's, checked before any write and never truncated: processor 64,
 *   source 255, segment 128, position 128, type and names 255, library ids 255; the character
 *   U+0000 is refused in every text (PostgreSQL's `jsonb` cannot keep it); free text is cut at
 *   16 KiB of UTF-8 on a character boundary.
 *
 * The package's runtime dependencies are `pg` and `mysql2` and nothing else; the core never loads
 * either.
 */

import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import {
  createPool as createMySqlPool,
  type PoolConnection as MySqlConnection,
  type Pool as MySqlPool,
} from 'mysql2/promise';
import { type PoolClient as PgConnection, Client as PgListener, Pool as PgPool, TypeOverrides } from 'pg';
import {
  ConfigurationError,
  checkOutboxPayload,
  currentTransaction,
  type DeadLetterStore,
  type ExternalCallStore,
  type MessageStore,
  MessageStoreConflictError,
  MessageStoreFailedError,
  NO_TRANSACTION,
  type OutboxEntry,
  type OutboxStore,
  type ProcessedMarker,
  type ProcessedStore,
  type ProcessorControlStore,
  type ReplayRange,
  runInTransaction,
  type SagaStores,
  type StoreLifecycle,
  type StoreWorkOwner,
  selfTrackingStorePort,
  storeAdmission,
  type Tx,
  trackStoreOperation,
} from 'snodra-messaging';
import { SqlControl } from './control.js';
import { SqlDeadLetters } from './dead-letters.js';
import { SqlExternalCalls } from './external-calls.js';
import { sqlSagaStores } from './sagas.js';
import type { PortSeam, PortSession, StatementResult } from './seam.js';
import {
  checkOptionalText,
  checkText,
  count,
  cutFreeText,
  decoder,
  encoder,
  hash,
  headersFromJSON,
  headersJSON,
  instant,
  invalid,
  isMissingTable,
  isUniqueViolation,
  MAX_ID,
  MAX_NAME,
  MAX_POSITION,
  MAX_PROCESSOR,
  MAX_SEGMENT,
  MAX_SOURCE,
  messageOf,
  mysqlErrno,
  optional,
  placeholders,
  positionBound,
  positionNumber,
  postgresCode,
  type Row,
  storeError,
  textOf,
} from './values.js';

/** The schema version this add-on reads and writes. Versions are additive: code at n accepts n or later. */
export const SCHEMA_VERSION = 1;

/** The published SHA-256 of the PostgreSQL `V1__snodra.sql`. */
export const PUBLISHED_POSTGRES_SHA256 = '882bff968f8f2e13e021178f5772d124e6352e3efb3ec104f7e8e5fed254a012';

/** The published SHA-256 of the MySQL `V1__snodra.sql`. */
export const PUBLISHED_MYSQL_SHA256 = 'ec77259da977f07ba83abe8ba9104dcf7a9e292760c87ae712639d786671557d';

/** The database the store runs on. */
export type SqlDriver = 'postgres' | 'mysql';

/** How the store reaches its database. */
export interface SqlConfig {
  /** The database to use: `postgres://…`, `postgresql://…` or `mysql://…` (`SNODRA_STORE_SQL_URL`). */
  readonly url: string;
  /** The database kind; empty reads it from the URL's scheme (`SNODRA_STORE_SQL_DRIVER`). */
  readonly driver?: SqlDriver;
  /**
   * PostgreSQL only: an append's transaction sends `pg_notify('snodra_outbox', '')` and the store
   * listens, so the relay claims as soon as the append commits (default true). Turn it off behind
   * PgBouncer in transaction mode. MySQL always polls.
   */
  readonly notify?: boolean;
  /**
   * The connection pool's size (default 10, at least 2): a write that commits on its own inside the
   * service's transaction takes a second connection.
   */
  readonly maxConnections?: number;
  /**
   * How often the background purge runs, in milliseconds (default 60 000, at most 2 147 483 647);
   * 0 is the default, as in Go and Python, and a negative value turns it off, so the service purges
   * by other means (`SNODRA_STORE_SQL_PURGE_INTERVAL_MS`, where 0 or negative turns it off).
   */
  readonly purgeIntervalMs?: number;
  /** How long a sent outbox entry is kept, in milliseconds (default 7 days, `SNODRA_OUTBOX_RETENTION_MS`). */
  readonly outboxRetentionMs?: number;
  /** How long a processed-event marker is kept (default 30 days, `SNODRA_IDEMPOTENCY_RETENTION_MS`). */
  readonly idempotencyRetentionMs?: number;
  /** How long an external call is kept after its last update (default 30 days, `SNODRA_EXTERNAL_CALLS_RETENTION_MS`). */
  readonly externalCallsRetentionMs?: number;
  /** How long an ended saga is kept (default 30 days, `SNODRA_SAGAS_ENDED_RETENTION_MS`). */
  readonly sagasEndedRetentionMs?: number;
  /** How long a dispatched saga entry is kept (default 7 days, `SNODRA_SAGAS_DISPATCH_RETENTION_MS`). */
  readonly sagasDispatchRetentionMs?: number;
  /**
   * How long what failed for good is kept: a saga entry given up on and a parked saga event
   * (default 30 days, `SNODRA_SAGAS_FAILED_RETENTION_MS`).
   */
  readonly sagasFailedRetentionMs?: number;
  /** How long a fired or cancelled deadline is kept (default 7 days, `SNODRA_DEADLINES_RETENTION_MS`). */
  readonly deadlinesRetentionMs?: number;
}

/** A retention field of {@link SqlConfig}. */
type RetentionField =
  | 'outboxRetentionMs'
  | 'idempotencyRetentionMs'
  | 'externalCallsRetentionMs'
  | 'sagasEndedRetentionMs'
  | 'sagasDispatchRetentionMs'
  | 'sagasFailedRetentionMs'
  | 'deadlinesRetentionMs';

const DAY_MS = 86_400_000;

/** The retentions: each field, the variable `sqlConfigFromEnv` reads it from, and the layout's default. */
const RETENTIONS: readonly (readonly [RetentionField, string, number])[] = [
  ['outboxRetentionMs', 'SNODRA_OUTBOX_RETENTION_MS', 7 * DAY_MS],
  ['idempotencyRetentionMs', 'SNODRA_IDEMPOTENCY_RETENTION_MS', 30 * DAY_MS],
  ['externalCallsRetentionMs', 'SNODRA_EXTERNAL_CALLS_RETENTION_MS', 30 * DAY_MS],
  ['sagasEndedRetentionMs', 'SNODRA_SAGAS_ENDED_RETENTION_MS', 30 * DAY_MS],
  ['sagasDispatchRetentionMs', 'SNODRA_SAGAS_DISPATCH_RETENTION_MS', 7 * DAY_MS],
  ['sagasFailedRetentionMs', 'SNODRA_SAGAS_FAILED_RETENTION_MS', 30 * DAY_MS],
  ['deadlinesRetentionMs', 'SNODRA_DEADLINES_RETENTION_MS', 7 * DAY_MS],
];

/**
 * One connection of the store's pool, as the service's own statements see it: the normalized
 * session of a transaction (`Tx<SqlSession>`'s `inner`). Statements use `?` placeholders on both
 * engines; the PostgreSQL session turns them into `$1`, `$2`, ….
 */
export interface SqlSession {
  query<Row = Record<string, unknown>>(text: string, values?: readonly unknown[]): Promise<readonly Row[]>;
}

/** The store's default pool size, as the released add-ons have it. */
const DEFAULT_MAX_CONNECTIONS = 10;

/** How many rows one purge statement deletes: the released add-ons' batch, so a purge never holds one long transaction. */
const PURGE_BATCH = 1000;

/** How often the background purge runs unless `purgeIntervalMs` says otherwise. */
const DEFAULT_PURGE_INTERVAL_MS = 60_000;

/** The longest interval a timer takes: a longer one would fire at once. */
const MAX_PURGE_INTERVAL_MS = 2_147_483_647;

/** How long one background purge may run before it stops at its next batch, as the released add-ons bound it. */
const PURGE_TIMEOUT_MS = 30_000;

/**
 * How long one purge batch waits for a row another transaction holds, in whole seconds (MySQL's
 * `innodb_lock_wait_timeout` takes no fraction). A row locked that long is in use (a saga failure
 * under retry holds its row through the handler), so the batch gives up: 5 s is well past a short
 * claim's or update's lock, and leaves the 30 s purge bound room for the other steps.
 */
const PURGE_LOCK_WAIT_SECONDS = 5;

/** A purge batch that met a row lock for longer than {@link PURGE_LOCK_WAIT_SECONDS}: its step is skipped. */
class PurgeLockTimeoutError extends MessageStoreConflictError {}

/**
 * The schema lock that serialises applying the schema between instances of every Snodra library:
 * PostgreSQL's session advisory lock 0x534E44525343484D ("SNDRSCHM") and MySQL's named lock.
 */
const POSTGRES_SCHEMA_LOCK = '6002810473706375245';
const MYSQL_SCHEMA_LOCK = 'snodra_schema';
const SCHEMA_LOCK_WAIT_MS = 60_000;
const POSTGRES_SCHEMA_LOCK_POLL_MS = 200;

/** The schema version 1 file of each engine, copied into `dist/schema` beside the compiled module. */
const POSTGRES_SCHEMA_URL = new URL('./schema/postgresql/V1__snodra.sql', import.meta.url);
const MYSQL_SCHEMA_URL = new URL('./schema/mysql/V1__snodra.sql', import.meta.url);

/**
 * The store's normalized session over one pooled connection. Once its transaction starts ending
 * it is fenced: a later statement is refused instead of reaching the connection after the pool
 * lends it to someone else. Statements issued before the fence run ahead of the cleanup.
 */
abstract class Session implements SqlSession, PortSession {
  /** The transaction this session serves, or `'independent'` for a short transaction of the store's own. */
  owner: StoreWorkOwner = 'independent';
  #fenced = false;

  protected abstract execute(text: string, values: readonly unknown[]): Promise<StatementResult>;

  /** Refuses every later statement; the cleanup statements go through {@link Session.cleanup}. */
  fence(): void {
    this.#fenced = true;
  }

  run(text: string, values: readonly unknown[] = []): Promise<StatementResult> {
    if (this.#fenced) {
      return Promise.reject(new MessageStoreFailedError('the SQL message store’s transaction has already ended'));
    }
    return this.execute(text, values);
  }

  /** A statement of the session's own cleanup, after the fence. */
  cleanup(text: string): Promise<StatementResult> {
    return this.execute(text, []);
  }

  async query<Line = Record<string, unknown>>(text: string, values?: readonly unknown[]): Promise<readonly Line[]> {
    return (await trackStoreOperation(() => this.run(text, values), this.owner)).rows as readonly Line[];
  }
}

/** A `pg` connection or transaction. */
class PostgresSession extends Session {
  readonly #connection: PgConnection;

  constructor(connection: PgConnection) {
    super();
    this.#connection = connection;
  }

  protected async execute(text: string, values: readonly unknown[]): Promise<StatementResult> {
    const result = await this.#connection.query({ text: numbered(text), values: [...values] });
    return { rows: result.rows as Row[], affected: result.rowCount ?? 0 };
  }
}

/** A `mysql2` connection or transaction. */
class MySQLSession extends Session {
  readonly #connection: MySqlConnection;

  constructor(connection: MySqlConnection) {
    super();
    this.#connection = connection;
  }

  protected async execute(text: string, values: readonly unknown[]): Promise<StatementResult> {
    const [rows] = await this.#connection.query(text, [...values]);
    if (Array.isArray(rows)) {
      return { rows: rows as Row[], affected: 0 };
    }
    const header = rows as { affectedRows?: number };
    return { rows: [], affected: header.affectedRows ?? 0 };
  }
}

/** One open transaction: its session, and how to end it. */
interface Handle {
  readonly session: Session;
  end(commit: boolean): Promise<void>;
}

/** One transaction's state, as the store's operations resolve it. */
interface TransactionState {
  readonly handle: Handle;
  readonly disown: () => void;
  ended: boolean;
  rollback?: Promise<void>;
}

/**
 * The SQL message store: see the module comment. Construct it with {@link sql}.
 */
export class SqlStore implements MessageStore<SqlSession>, StoreLifecycle {
  readonly name: SqlDriver;
  readonly outbox: OutboxStore;
  readonly processed: ProcessedStore;
  readonly deadLetters: DeadLetterStore;
  readonly control: ProcessorControlStore;

  readonly #driver: SqlDriver;
  readonly #url: string;
  readonly #notify: boolean;
  readonly #retention: Retention;
  readonly #postgres: PgPool | undefined;
  readonly #mysql: MySqlPool | undefined;
  readonly #external: ExternalCallStore;
  readonly #sagas: SagaStores;
  readonly #transactions = new WeakMap<Tx, TransactionState>();
  /** The MySQL connections whose session settings are made: one entry per physical connection. */
  readonly #prepared = new WeakSet<object>();
  readonly #listeners = new Map<number, () => void>();
  #nextListener = 1;
  #listener: PgListener | undefined;
  #listenerReady: Promise<void> | undefined;
  #clock: () => number = Date.now;
  #closed = false;

  constructor(config: SqlConfig) {
    const settings = resolveConfig(config);
    this.name = settings.driver;
    this.#driver = settings.driver;
    this.#url = settings.url;
    this.#notify = settings.notify;
    this.#retention = settings.retention;
    if (settings.driver === 'postgres') {
      // The per-pool override, never the module-global `pg.types`: `jsonb` and `json` come back as
      // the text the database stored, so an integer above 2^53 is not rounded by the driver.
      const overrides = new TypeOverrides();
      overrides.setTypeParser(3802, (value: string) => value);
      overrides.setTypeParser(114, (value: string) => value);
      // pg reads the URL only at the first checkout; read it now, so a bad one is a configuration error.
      unreadableUrl(() => new PgListener({ connectionString: settings.url }));
      this.#postgres = new PgPool({
        connectionString: settings.url,
        max: settings.maxConnections,
        types: overrides,
        application_name: 'snodra-messaging',
      });
    } else {
      const pool = unreadableUrl(() =>
        createMySqlPool({
          uri: settings.url,
          connectionLimit: settings.maxConnections,
          // The handshake names a collation in one byte, so the layout's `utf8mb4_0900_bin` (309)
          // cannot go there; the connection starts on `utf8mb4` and `#prepareMySQL` sets the layout's
          // collation before the connection serves its first statement. Without it mysql2 negotiates
          // utf8mb4_unicode_ci, and a comparison between two parameters would not order by bytes.
          charset: 'utf8mb4',
          // JSON as text (see above), and BIGINT as a decimal string: a `seq` never passes through a
          // number in the driver. `jsonStrings` is required precisely because `supportBigNumbers`
          // changes integers inside parsed JSON on Node 22+.
          jsonStrings: true,
          supportBigNumbers: true,
          bigNumberStrings: true,
          // DATETIME(3) holds a UTC instant with no zone: read and write it as UTC, never local time.
          timezone: 'Z',
          waitForConnections: true,
          queueLimit: 0,
        }),
      );
      this.#mysql = pool;
    }
    this.outbox = selfTrackingStorePort<OutboxStore>({
      append: (entry, tx) => this.#append(entry, tx),
      appendNow: (entry) => this.#append(entry, NO_TRANSACTION),
      claim: (owner, leaseMs, limit) => this.#claim(owner, leaseMs, limit),
      markSent: (ids) => this.#markSent(ids),
      markAttemptFailed: (id, error) => this.#markAttemptFailed(id, error),
      markFailed: (id, error) => this.#markFailed(id, error),
      purge: (sentBeforeMs) => this.#purge(sentBeforeMs),
      pending: () => this.#pending(),
      oldestPending: () => this.#oldestPending(),
      onAppend: (wake) => this.#onAppend(wake),
    });
    this.processed = selfTrackingStorePort<ProcessedStore>({
      record: (marker, tx) => this.#record(marker, tx),
      exists: (id) => this.#exists(id),
      deleteMarkers: (processor, ranges) => this.#deleteMarkers(processor, ranges),
      purge: (beforeMs) => this.#purgeProcessed(beforeMs),
    });
    const seam: PortSeam = {
      driver: this.#driver,
      jsonType: () => this.#jsonType(),
      now: () => this.#clock(),
      own: (body) => this.#own(body),
      with: (tx, body) => this.#with(tx, body),
    };
    this.deadLetters = selfTrackingStorePort(new SqlDeadLetters(seam));
    this.control = selfTrackingStorePort(new SqlControl(seam));
    this.#external = selfTrackingStorePort(new SqlExternalCalls(seam));
    this.#sagas = sqlSagaStores(seam, selfTrackingStorePort);
  }

  /** The idempotency records of external calls (level 4): every operation commits on its own. */
  get external(): ExternalCallStore {
    return this.#external;
  }

  /** The saga ports (level 4): the runtime's calls join its transaction, the relays' and scheduler's commit on their own. */
  get sagas(): SagaStores {
    return this.#sagas;
  }

  async transaction<Result>(body: (tx: Tx<SqlSession>) => Promise<Result>): Promise<Result> {
    const bound = currentTransaction<SqlSession>();
    if (bound !== undefined && !bound.isNone) {
      return body(bound);
    }
    const tx = await this.begin();
    try {
      const result = await runInTransaction(tx, () => body(tx));
      await this.commit(tx);
      return result;
    } catch (error) {
      await this.rollback(tx);
      throw error;
    }
  }

  async begin(): Promise<Tx<SqlSession>> {
    return this.#onConnection(async (handle, admission) => {
      const tx: Tx<SqlSession> = Object.freeze({ inner: handle.session, isNone: false });
      handle.session.owner = tx;
      const disown = admission.own(() => this.rollback(tx));
      this.#transactions.set(tx, { handle, disown, ended: false });
      return tx;
    });
  }

  async commit(tx: Tx<SqlSession>): Promise<void> {
    return trackStoreOperation(() => this.#commit(tx), tx);
  }

  async #commit(tx: Tx<SqlSession>): Promise<void> {
    const state = this.#transactions.get(tx);
    if (state === undefined) {
      if (tx.isNone) {
        return;
      }
      throw new MessageStoreFailedError('the SQL message store was given another store’s transaction');
    }
    if (state.ended) {
      return;
    }
    state.ended = true;
    try {
      await state.handle.end(true);
    } catch (error) {
      throw storeError(error);
    } finally {
      state.disown();
    }
  }

  /** Abandons the transaction's writes; never fails, not even for another store's transaction. */
  async rollback(tx: Tx<SqlSession>): Promise<void> {
    if (tx.isNone) {
      return;
    }
    const state = this.#transactions.get(tx);
    if (state === undefined) {
      return;
    }
    if (state.ended) return state.rollback;
    state.ended = true;
    state.rollback = state.handle
      .end(false)
      .catch(() => undefined)
      .finally(state.disown);
    return state.rollback;
  }

  plain(): Tx<SqlSession> {
    return NO_TRANSACTION;
  }

  useClock(clock: () => number): void {
    this.#clock = clock;
  }

  /**
   * Applies schema version 1 unless the database has it or later, under the shared database lock so
   * instances starting together apply it once. On PostgreSQL the whole script runs in one
   * transaction; MySQL commits each DDL statement and the script is idempotent.
   */
  async initSchema(): Promise<void> {
    this.#ensureOpen();
    await this.#verifyServer();
    if ((await this.#schemaVersion()) >= SCHEMA_VERSION) {
      return;
    }
    const statements = splitSql(this.#schemaScript());
    if (statements.length === 0) {
      throw new MessageStoreFailedError('the SQL message store’s embedded schema holds no statement');
    }
    if (this.#driver === 'postgres') {
      await this.#applyPostgres(statements);
    } else {
      await this.#applyMySQL(statements);
    }
  }

  /** Fails unless the database has schema version 1 or later: the startup path of a service that migrates itself. */
  async checkSchema(): Promise<void> {
    this.#ensureOpen();
    await this.#verifyServer();
    const version = await this.#schemaVersion();
    if (version < SCHEMA_VERSION) {
      throw new MessageStoreFailedError(
        `the SQL message store’s schema is at version ${version}, it needs ${SCHEMA_VERSION} or later: apply schema/${this.#driver === 'postgres' ? 'postgresql' : 'mysql'}/V1__snodra.sql (and the versions after it), or set SNODRA_STORE_INIT_SCHEMA=true`,
      );
    }
  }

  /**
   * Waits until the application stops, then closes the store: the PostgreSQL listener and the
   * connection pool. A store whose schema check failed is never asked to run it.
   *
   * While it waits it purges what the retentions let go ({@link SqlStore.purgeExpired}) — once at
   * the start, then every `purgeIntervalMs` — each purge bounded at 30 s; a failed purge is reported
   * with `process.emitWarning` and never ends the loop. With the purge off it only waits.
   */
  async background(signal: AbortSignal): Promise<void> {
    try {
      const interval = this.#retention.purgeIntervalMs;
      if (interval < 0) {
        await untilAborted(signal);
        return;
      }
      while (!signal.aborted && !this.#closed) {
        await this.#purgeOnce(signal);
        if (signal.aborted) {
          break;
        }
        await stopped(signal, interval);
      }
    } finally {
      await this.close();
    }
  }

  /**
   * Deletes what the retentions let go, the expired saga dispatch leases and the dead letters whose
   * expiry passed, in batches of 1000 (each in a transaction of its own), and reports how many rows
   * went. A row still in use is never deleted: an unsent outbox entry, a live saga, a pending
   * dispatch entry and a scheduled deadline have no time the purge compares. The steps are the
   * released add-ons':
   *
   * | Table | Deleted when |
   * |---|---|
   * | `snodra_outbox` | `sent_at < now - outboxRetentionMs` |
   * | `snodra_processed_events` | `processed_at < now - idempotencyRetentionMs` |
   * | `snodra_external_calls` | `updated_at < now - externalCallsRetentionMs` |
   * | `snodra_sagas` | `ended = TRUE AND ended_at < now - sagasEndedRetentionMs` |
   * | `snodra_saga_dispatch` | `dispatched_at < now - sagasDispatchRetentionMs` |
   * | `snodra_saga_dispatch` | `failed_at < now - sagasFailedRetentionMs` |
   * | `snodra_saga_dispatch_leases` | `lease_until < now` |
   * | `snodra_deadlines` | `finished_at < now - deadlinesRetentionMs` |
   * | `snodra_saga_failures` | `last_failed_at < now - sagasFailedRetentionMs` |
   * | `snodra_dead_letters` | `expire_at <= now` |
   *
   * Each batch waits at most 5 s for a row another transaction holds; a step that meets one is
   * skipped with a warning and the steps after it run. Public so a service (or a test) can purge on
   * its own schedule, with the background purge off.
   */
  async purgeExpired(): Promise<number> {
    return this.#purgeAll(() => undefined);
  }

  /** The purge's steps in order; `check` runs before every batch and stops the purge by throwing. */
  async #purgeAll(check: () => void): Promise<number> {
    const now = this.#clock();
    const retention = this.#retention;
    const steps: readonly (readonly [string, string, string, number])[] = [
      ['snodra_outbox', 'id', 'sent_at < ?', now - retention.outboxRetentionMs],
      ['snodra_processed_events', 'id_hash', 'processed_at < ?', now - retention.idempotencyRetentionMs],
      ['snodra_external_calls', 'id_hash', 'updated_at < ?', now - retention.externalCallsRetentionMs],
      ['snodra_sagas', 'id', 'ended = TRUE AND ended_at < ?', now - retention.sagasEndedRetentionMs],
      ['snodra_saga_dispatch', 'id', 'dispatched_at < ?', now - retention.sagasDispatchRetentionMs],
      ['snodra_saga_dispatch', 'id', 'failed_at < ?', now - retention.sagasFailedRetentionMs],
      ['snodra_saga_dispatch_leases', 'saga_id', 'lease_until < ?', now],
      ['snodra_deadlines', 'id', 'finished_at < ?', now - retention.deadlinesRetentionMs],
      ['snodra_saga_failures', 'id_hash', 'last_failed_at < ?', now - retention.sagasFailedRetentionMs],
      ['snodra_dead_letters', 'id', 'expire_at <= ?', now],
    ];
    let deleted = 0;
    for (const [table, key, condition, bound] of steps) {
      // A retention reaching before the epoch is held at it, so the bound is always a date both
      // engines store; nothing the application's clock stamped is older.
      try {
        deleted += await this.#purgeTable(table, key, condition, new Date(Math.max(bound, 0)), check);
      } catch (error) {
        if (!(error instanceof PurgeLockTimeoutError)) {
          throw error;
        }
        // A row of this step is locked by a transaction still using it: the step waits for the
        // next purge, and the steps after it run now.
        process.emitWarning(`the SQL message store’s purge skipped ${table} (${condition}): ${error.message}`);
      }
    }
    return deleted;
  }

  /**
   * One purge of the background loop, stopped at its next batch once {@link PURGE_TIMEOUT_MS} passed
   * or the application stops. Its failure is reported and never ends the loop: the rows wait for the
   * next purge, and the reads filter the expired dead letters anyway.
   */
  async #purgeOnce(signal: AbortSignal): Promise<void> {
    const deadline = performance.now() + PURGE_TIMEOUT_MS;
    try {
      await this.#purgeAll(() => {
        if (signal.aborted) {
          throw new MessageStoreFailedError('the SQL message store’s purge stopped with the store');
        }
        if (performance.now() >= deadline) {
          throw new MessageStoreFailedError(
            `the SQL message store’s purge did not finish within ${PURGE_TIMEOUT_MS / 1000} s`,
          );
        }
      });
    } catch (error) {
      if (signal.aborted || this.#closed) {
        return;
      }
      process.emitWarning(`the SQL message store’s purge failed: ${messageOf(error)}`);
    }
  }

  /** Ends the listener and the pool. Idempotent; the store is not usable afterwards. */
  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    const listener = this.#listener;
    this.#listener = undefined;
    this.#listenerReady = undefined;
    this.#listeners.clear();
    if (listener !== undefined) {
      await listener.end().catch(() => undefined);
    }
    if (this.#postgres !== undefined) {
      await this.#postgres.end().catch(() => undefined);
    }
    if (this.#mysql !== undefined) {
      await this.#mysql.end().catch(() => undefined);
    }
  }

  /**
   * Resolves once the PostgreSQL listener holds `LISTEN snodra_outbox`, so a test can append
   * knowing the wake can be seen. On MySQL, and with notifications off, it resolves at once.
   * @internal
   */
  async notificationsReady(): Promise<void> {
    this.#ensureOpen();
    await this.#ensureListener();
  }

  // ---- the outbox ------------------------------------------------------------------------------

  async #append(entry: OutboxEntry, tx: Tx | undefined): Promise<void> {
    checkOutboxPayload(entry.type, entry.payload);
    checkText('an outbox entry’s id', entry.id, MAX_ID);
    checkText('an outbox entry’s type', entry.type, MAX_NAME);
    if (entry.key !== undefined) {
      checkText('an outbox entry’s key', entry.key, -1);
    }
    const headers = headersJSON(entry.headers);
    if (payloadHasNUL(entry.payload)) {
      throw invalid(`refuses the character U+0000 in the payload of event ${JSON.stringify(entry.type)}`);
    }
    const statement =
      `INSERT INTO snodra_outbox (id, type, event_key, headers, payload, created_at, seq, attempts) ` +
      `VALUES (?, ?, ?, CAST(? AS ${this.#jsonType()}), CAST(? AS ${this.#jsonType()}), ?, ?, ?)`;
    await this.#with(tx, async (session) => {
      await session.run(statement, [
        entry.id,
        entry.type,
        entry.key ?? null,
        headers,
        decoder.decode(entry.payload),
        new Date(entry.createdAtMs),
        entry.seq,
        entry.attempts,
      ]);
      if (this.#driver === 'postgres' && this.#notify) {
        // In the append's own transaction: a rollback notifies nobody, a commit wakes the relays.
        await session.run("SELECT pg_notify('snodra_outbox', '')");
      }
    });
  }

  async #claim(owner: string, leaseMs: number, limit: number): Promise<readonly OutboxEntry[]> {
    if (owner === '') {
      throw invalid('needs a non-empty claim owner');
    }
    if (!(limit > 0)) {
      return [];
    }
    const now = this.#clock();
    const until = new Date(now + leaseMs);
    return this.#own(async (session) => {
      const selected = await session.run(
        'SELECT id, type, event_key, headers, payload, created_at, seq, attempts FROM snodra_outbox ' +
          'WHERE sent_at IS NULL AND failed_at IS NULL AND (owner IS NULL OR owner = ? OR lease_until <= ?) ' +
          'ORDER BY created_at, seq, id LIMIT ? FOR UPDATE SKIP LOCKED',
        [owner, new Date(now), limit],
      );
      const entries = selected.rows.map(readEntry);
      if (entries.length === 0) {
        return [];
      }
      const update = `UPDATE snodra_outbox SET owner = ?, lease_until = ? WHERE id IN (${placeholders(entries.length)})`;
      await session.run(update, [owner, until, ...entries.map((entry) => entry.id)]);
      return entries;
    });
  }

  async #markSent(ids: readonly string[]): Promise<void> {
    if (ids.length === 0) {
      return;
    }
    const statement = `UPDATE snodra_outbox SET sent_at = ? WHERE id IN (${placeholders(ids.length)})`;
    await this.#own(async (session) => {
      await session.run(statement, [new Date(this.#clock()), ...ids]);
    });
  }

  async #markAttemptFailed(id: string, error: string): Promise<void> {
    await this.#own(async (session) => {
      await session.run('UPDATE snodra_outbox SET attempts = attempts + 1, last_error = ? WHERE id = ?', [
        cutFreeText(error),
        id,
      ]);
    });
  }

  async #markFailed(id: string, error: string): Promise<void> {
    await this.#own(async (session) => {
      await session.run(
        'UPDATE snodra_outbox SET attempts = attempts + 1, last_error = ?, failed_at = ? WHERE id = ?',
        [cutFreeText(error), new Date(this.#clock()), id],
      );
    });
  }

  async #purge(sentBeforeMs: number): Promise<number> {
    return this.#purgeTable('snodra_outbox', 'id', 'sent_at IS NOT NULL AND sent_at < ?', new Date(sentBeforeMs));
  }

  async #pending(): Promise<number> {
    return this.#own(async (session) => {
      const result = await session.run(
        'SELECT COUNT(*) AS n FROM snodra_outbox WHERE sent_at IS NULL AND failed_at IS NULL',
      );
      return count(result.rows[0]?.n);
    });
  }

  async #oldestPending(): Promise<number | undefined> {
    return this.#own(async (session) => {
      const result = await session.run(
        'SELECT created_at AS oldest FROM snodra_outbox WHERE sent_at IS NULL AND failed_at IS NULL ORDER BY created_at, seq LIMIT 1',
      );
      const oldest = result.rows[0]?.oldest;
      return oldest === null || oldest === undefined ? undefined : instant(oldest);
    });
  }

  /**
   * Registers `wake` for every append that commits. On PostgreSQL with notifications on the store
   * listens on `snodra_outbox`; on MySQL, and with notifications off, it registers nothing and the
   * relay polls.
   */
  #onAppend(wake: () => void): () => void {
    if (this.#closed || this.#driver !== 'postgres' || !this.#notify) {
      return () => undefined;
    }
    const id = this.#nextListener;
    this.#nextListener += 1;
    this.#listeners.set(id, wake);
    // A listener that cannot start leaves the relay polling; the append it would have woken is
    // still there for the next poll.
    void this.#ensureListener().catch(() => undefined);
    let removed = false;
    return () => {
      if (!removed) {
        removed = true;
        this.#listeners.delete(id);
      }
    };
  }

  // ---- the processed-event markers -------------------------------------------------------------

  async #record(marker: ProcessedMarker, tx: Tx | undefined): Promise<boolean> {
    checkText('a marker’s id', marker.id, -1);
    checkText('a marker’s type', marker.type, -1);
    checkOptionalText('a marker’s processor', marker.processor, MAX_PROCESSOR);
    checkOptionalText('a marker’s source', marker.source, MAX_SOURCE);
    checkOptionalText('a marker’s segment', marker.segment, MAX_SEGMENT);
    checkOptionalText('a marker’s position', marker.position, MAX_POSITION);
    const position = optional(marker.position);
    const statement =
      'INSERT INTO snodra_processed_events (id_hash, id, type, processed_at, processor, source, segment, position, position_num) ' +
      'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)' +
      (this.#driver === 'postgres' ? ' ON CONFLICT (id_hash) DO NOTHING' : '');
    const values = [
      hash(marker.id),
      marker.id,
      marker.type,
      new Date(marker.processedAtMs),
      optional(marker.processor) ?? null,
      optional(marker.source) ?? null,
      optional(marker.segment) ?? null,
      position ?? null,
      position === undefined ? null : (positionNumber(position) ?? null),
    ];
    return this.#with(tx, async (session) => {
      try {
        const result = await session.run(statement, values);
        // On MySQL a duplicate key is an error rather than an affected row of 0, and is read below.
        return result.affected === 1;
      } catch (error) {
        if (this.#driver === 'mysql' && isUniqueViolation(error)) {
          return false;
        }
        throw error;
      }
    });
  }

  async #exists(id: string): Promise<boolean> {
    checkText('a marker’s id', id, -1);
    return this.#own(async (session) => {
      const result = await session.run('SELECT id_hash FROM snodra_processed_events WHERE id_hash = ?', [hash(id)]);
      return result.rows.length > 0;
    });
  }

  async #deleteMarkers(processor: string, ranges: readonly ReplayRange[]): Promise<number> {
    if (ranges.length === 0) {
      return 0;
    }
    checkOptionalText('a reset’s processor', processor, MAX_PROCESSOR);
    return this.#own(async (session) => {
      let deleted = 0;
      for (const range of ranges) {
        checkOptionalText('a reset range’s source', range.source, MAX_SOURCE);
        checkOptionalText('a reset range’s segment', range.segment, MAX_SEGMENT);
        checkOptionalText('a reset range’s from position', range.start, MAX_POSITION);
        checkOptionalText('a reset range’s until position', range.until, MAX_POSITION);
        const from = positionBound('>=', range.start);
        const until = positionBound('<', range.until);
        const result = await session.run(
          `DELETE FROM snodra_processed_events WHERE processor = ? AND source = ? AND segment = ? AND ${from.sql} AND ${until.sql}`,
          [processor, range.source, range.segment, from.value, until.value],
        );
        deleted += result.affected;
      }
      return deleted;
    });
  }

  async #purgeProcessed(beforeMs: number): Promise<number> {
    return this.#purgeTable('snodra_processed_events', 'id_hash', 'processed_at < ?', new Date(beforeMs));
  }

  /**
   * Deletes the rows of `table` whose `condition` holds for `bound`, `PURGE_BATCH` at a time, each
   * batch in a transaction of its own, as the released add-ons do: a large backlog then never holds
   * one long transaction (and, on MySQL, one long lock range). The table, the key and the condition
   * are the store's own constants, never a caller's text.
   */
  async #purgeTable(
    table: string,
    key: string,
    condition: string,
    bound: Date,
    check: () => void = () => undefined,
  ): Promise<number> {
    // PostgreSQL re-checks only the outer WHERE on a row it waited for, against the version the other
    // transaction committed; the key list comes from the statement's older snapshot. The condition is
    // therefore repeated outside, so a row made current again while the purge waited is kept.
    const postgres = this.#driver === 'postgres';
    const statement = postgres
      ? `DELETE FROM ${table} WHERE ${key} IN (SELECT ${key} FROM ${table} WHERE ${condition} LIMIT ${PURGE_BATCH}) AND ${condition}`
      : `DELETE FROM ${table} WHERE ${condition} LIMIT ${PURGE_BATCH}`;
    const values = postgres ? [bound, bound] : [bound];
    let deleted = 0;
    for (;;) {
      check();
      const affected = await this.#own((session) => this.#purgeBatch(session, statement, values));
      deleted += affected;
      if (affected < PURGE_BATCH) {
        return deleted;
      }
    }
  }

  /**
   * One purge batch in the store's own transaction, waiting at most {@link PURGE_LOCK_WAIT_SECONDS}
   * for a row another transaction holds: `SET LOCAL lock_timeout` on PostgreSQL (it ends with the
   * transaction), the session's `innodb_lock_wait_timeout` on MySQL, put back after the statement as
   * the saga start does. A wait that runs out is {@link PurgeLockTimeoutError}.
   */
  async #purgeBatch(session: Session, statement: string, values: readonly unknown[]): Promise<number> {
    try {
      if (this.#driver === 'postgres') {
        await session.run(`SET LOCAL lock_timeout = '${PURGE_LOCK_WAIT_SECONDS}s'`);
        return (await session.run(statement, values)).affected;
      }
      const steps = [
        session.run('SET @snodra_lock_wait_timeout = @@SESSION.innodb_lock_wait_timeout'),
        session.run(`SET SESSION innodb_lock_wait_timeout = ${PURGE_LOCK_WAIT_SECONDS}`),
        session.run(statement, values),
        session.run('SET SESSION innodb_lock_wait_timeout = @snodra_lock_wait_timeout'),
      ];
      const settled = await Promise.allSettled(steps);
      // The delete's own failure first: a failure to put the timeout back never hides it.
      for (const step of [settled[2], settled[0], settled[1], settled[3]]) {
        if (step?.status === 'rejected') {
          throw step.reason;
        }
      }
      const done = settled[2];
      return done?.status === 'fulfilled' ? done.value.affected : 0;
    } catch (error) {
      if (postgresCode(error) === '55P03' || mysqlErrno(error) === 1205) {
        throw new PurgeLockTimeoutError(
          `a row was locked by another transaction for more than ${PURGE_LOCK_WAIT_SECONDS} s; the next purge tries again`,
        );
      }
      throw error;
    }
  }

  // ---- transactions ----------------------------------------------------------------------------

  /** The open session of this store in `tx`, none for no transaction, or a failure for another store's. */
  #resolve(tx: Tx | undefined): Session | undefined {
    const candidate: Tx | undefined = tx === undefined ? currentTransaction() : tx;
    if (candidate === undefined || candidate.isNone) {
      return undefined;
    }
    const state = this.#transactions.get(candidate);
    if (state === undefined) {
      throw new MessageStoreFailedError('the SQL message store was given another store’s transaction');
    }
    return state.ended ? undefined : state.handle.session;
  }

  /**
   * Runs `body` in `tx` (the given one, else the bound one), or in a short transaction of its own;
   * `joined` tells `body` which.
   */
  async #with<Result>(
    tx: Tx | undefined,
    body: (session: Session, joined: boolean) => Promise<Result>,
  ): Promise<Result> {
    this.#ensureOpen();
    const session = this.#resolve(tx);
    if (session !== undefined) {
      try {
        return await trackStoreOperation(() => body(session, true), session.owner);
      } catch (error) {
        throw storeError(error);
      }
    }
    return this.#own((own) => body(own, false));
  }

  /** Runs `body` in a short READ COMMITTED transaction of the store's own, and commits it. */
  async #own<Result>(body: (session: Session) => Promise<Result>): Promise<Result> {
    return this.#onConnection(async (handle) => {
      const result = await body(handle.session);
      await handle.end(true);
      return result;
    });
  }

  /**
   * Pool waits are not work on a connection. After checkout, the handler drain owns setup and
   * cleanup, as work independent of the handler's own transaction: it may wait for that
   * transaction's locks, so the transaction is never held open for it.
   */
  async #onConnection<Result>(
    body: (handle: Handle, admission: ReturnType<typeof storeAdmission>) => Promise<Result>,
  ): Promise<Result> {
    this.#ensureOpen();
    const admission = storeAdmission();
    const checkout =
      this.#driver === 'postgres'
        ? this.#postgres?.connect().then((connection) => ({ connection, begin: () => this.#beginPostgres(connection) }))
        : this.#mysql
            ?.getConnection()
            .then((connection) => ({ connection, begin: () => this.#beginMySQL(connection, admission.check) }));
    const signal = admission.signal;
    const cancelled = Promise.withResolvers<never>();
    const abort = () => cancelled.reject(signal?.reason);
    signal?.addEventListener('abort', abort, { once: true });
    if (signal?.aborted) abort();
    const start = await Promise.race([checkout, cancelled.promise])
      .catch((error: unknown) => {
        if (signal?.aborted)
          void checkout?.then(
            (late) => late.connection.release(),
            () => {},
          );
        // A refused or lost connection is a store that cannot be reached; an abort keeps its reason.
        throw signal?.aborted ? error : storeError(error);
      })
      .finally(() => signal?.removeEventListener('abort', abort));
    if (start === undefined) throw new MessageStoreFailedError('the SQL message store is closed');
    try {
      admission.check();
      this.#ensureOpen();
    } catch (error) {
      start.connection.release();
      throw error;
    }
    return trackStoreOperation(async () => {
      const handle = await start.begin();
      try {
        admission.check();
        return await body(handle, admission);
      } catch (error) {
        await handle.end(false).catch(() => undefined);
        admission.check();
        throw storeError(error);
      }
    }, 'independent');
  }

  async #beginPostgres(connection: PgConnection): Promise<Handle> {
    try {
      await connection.query('BEGIN ISOLATION LEVEL READ COMMITTED');
    } catch (error) {
      connection.release();
      throw storeError(error);
    }
    const session = new PostgresSession(connection);
    let ended = false;
    return {
      session,
      async end(commit: boolean): Promise<void> {
        if (ended) {
          return;
        }
        ended = true;
        // Statements already issued run first on the connection; nothing after this reaches it.
        session.fence();
        try {
          await session.cleanup(commit ? 'COMMIT' : 'ROLLBACK');
        } catch (error) {
          // The session's state is unknown: the pool destroys the connection instead of reusing it.
          connection.release(error instanceof Error ? error : true);
          throw error;
        }
        connection.release();
      },
    };
  }

  async #beginMySQL(connection: MySqlConnection, check: () => void): Promise<Handle> {
    try {
      // Both session settings are awaited here, before START TRANSACTION: a connection's very first
      // transaction is READ COMMITTED too, not only the ones after it.
      await this.#prepareMySQL(connection);
      check();
      await connection.beginTransaction();
    } catch (error) {
      connection.release();
      check();
      throw storeError(error);
    }
    const session = new MySQLSession(connection);
    let ended = false;
    return {
      session,
      async end(commit: boolean): Promise<void> {
        if (ended) {
          return;
        }
        ended = true;
        // Statements already issued run first on the connection; nothing after this reaches it.
        session.fence();
        try {
          if (commit) {
            await connection.commit();
          } else {
            await connection.rollback();
          }
        } catch (error) {
          // The session's state is unknown: never lend the connection again.
          connection.destroy();
          throw error;
        }
        connection.release();
      },
    };
  }

  /**
   * Makes a MySQL connection ready for the store, once per physical connection: the layout's
   * collation (the handshake cannot name it) and READ COMMITTED (the layout's level for every
   * transaction the store runs; MySQL's session default is REPEATABLE READ). Both statements are
   * awaited before the connection's first `START TRANSACTION`, so even that transaction is READ
   * COMMITTED; a failure surfaces as the store's own error and the connection returns to the pool.
   */
  async #prepareMySQL(connection: MySqlConnection): Promise<void> {
    const physical = connection.connection;
    if (this.#prepared.has(physical)) {
      return;
    }
    await connection.query("SET collation_connection = 'utf8mb4_0900_bin'");
    await connection.query('SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED');
    this.#prepared.add(physical);
  }

  // ---- the schema ------------------------------------------------------------------------------

  /** Fails unless the pool has at least two connections and reaches a server this store runs on. */
  async #verifyServer(): Promise<void> {
    if (this.#driver === 'postgres') {
      const result = await this.#own((session) =>
        session.run(
          "SELECT version() AS product, current_setting('server_version_num') AS num, current_setting('server_version') AS version",
        ),
      );
      const row = result.rows[0];
      const product = textOf(row, 'product');
      const number = Number(textOf(row, 'num'));
      const version = textOf(row, 'version');
      if (!product.startsWith('PostgreSQL')) {
        throw new MessageStoreFailedError(
          `the SQL message store supports PostgreSQL 13 or later, MySQL 8.0.17 or later; this server is ${product}`,
        );
      }
      if (!(number >= 130000)) {
        throw new MessageStoreFailedError(
          `the SQL message store needs PostgreSQL 13.0 or later; this server is PostgreSQL ${version}`,
        );
      }
      return;
    }
    const result = await this.#own((session) => session.run('SELECT VERSION() AS version, @@SESSION.sql_mode AS mode'));
    const row = result.rows[0];
    const version = textOf(row, 'version');
    const mode = textOf(row, 'mode');
    if (version.toLowerCase().includes('mariadb')) {
      throw new MessageStoreFailedError(
        `the SQL message store does not support MariaDB yet (MySQL ${version}): it supports PostgreSQL 13 or later, MySQL 8.0.17 or later`,
      );
    }
    const numbers = versionNumbers(version);
    if (numbers[0] < 8 || (numbers[0] === 8 && numbers[1] === 0 && numbers[2] < 17)) {
      throw new MessageStoreFailedError(
        `the SQL message store needs MySQL 8.0.17 or later; this server is MySQL ${version}`,
      );
    }
    if (!mode.includes('STRICT_TRANS_TABLES') && !mode.includes('STRICT_ALL_TABLES')) {
      throw new MessageStoreFailedError(
        `the SQL message store needs a strict sql_mode on MySQL (STRICT_TRANS_TABLES or STRICT_ALL_TABLES), so a value too long is refused rather than truncated; this session’s sql_mode is ${JSON.stringify(mode)}`,
      );
    }
  }

  /** The highest version in `snodra_schema`, 0 when there is no such table yet. */
  async #schemaVersion(session?: Session): Promise<number> {
    const statement =
      this.#driver === 'postgres'
        ? 'SELECT CAST(MAX(version) AS BIGINT) AS v FROM snodra_schema'
        : 'SELECT CAST(MAX(version) AS SIGNED) AS v FROM snodra_schema';
    const read = async (source: Session): Promise<number> => {
      const result = await source.run(statement);
      const value = result.rows[0]?.v;
      return value === null || value === undefined ? 0 : Number(value);
    };
    if (session !== undefined) {
      try {
        return await read(session);
      } catch (error) {
        if (isMissingTable(error)) {
          return 0;
        }
        throw storeError(error);
      }
    }
    try {
      return await this.#own(read);
    } catch (error) {
      if (isMissingTable(error)) {
        return 0;
      }
      throw error;
    }
  }

  /** The published schema file of this driver, checked against its published SHA-256. */
  #schemaScript(): string {
    const url = this.#driver === 'postgres' ? POSTGRES_SCHEMA_URL : MYSQL_SCHEMA_URL;
    const published = this.#driver === 'postgres' ? PUBLISHED_POSTGRES_SHA256 : PUBLISHED_MYSQL_SHA256;
    const bytes = readFileSync(url);
    const actual = createHash('sha256').update(bytes).digest('hex');
    if (actual !== published) {
      throw new MessageStoreFailedError(
        `the SQL message store’s schema file is not the published V1 file (its SHA-256 is ${actual}, not ${published})`,
      );
    }
    return bytes.toString('utf8');
  }

  /** Applies the statements on one dedicated connection that holds the advisory lock. */
  async #applyPostgres(statements: readonly string[]): Promise<void> {
    const connection = await this.#postgres?.connect();
    if (connection === undefined) {
      throw new MessageStoreFailedError('the SQL message store is closed');
    }
    try {
      const session = new PostgresSession(connection);
      await this.#lockPostgres(session);
      // Another instance may have applied it while this one waited.
      if ((await this.#schemaVersion(session)) >= SCHEMA_VERSION) {
        return;
      }
      let began = false;
      try {
        await session.run('BEGIN');
        began = true;
        for (const statement of statements) {
          await session.run(statement);
        }
        await session.run('COMMIT');
      } catch (error) {
        if (began) {
          await session.run('ROLLBACK').catch(() => undefined);
        }
        throw refusedSchema('postgresql', error);
      }
    } finally {
      // Destroying the connection ends the session, so the advisory lock never stays behind in
      // the service's pool.
      connection.release(true);
    }
  }

  /** Takes PostgreSQL's session advisory lock, retried until it is taken or the wait is over. */
  async #lockPostgres(session: Session): Promise<void> {
    const deadline = Date.now() + SCHEMA_LOCK_WAIT_MS;
    for (;;) {
      const result = await session.run(`SELECT pg_try_advisory_lock(${POSTGRES_SCHEMA_LOCK}) AS got`);
      if (result.rows[0]?.got === true) {
        return;
      }
      if (Date.now() >= deadline) {
        throw new MessageStoreFailedError(
          `the SQL message store timed out after ${SCHEMA_LOCK_WAIT_MS / 1000} s waiting for another instance to apply the schema`,
        );
      }
      await sleep(POSTGRES_SCHEMA_LOCK_POLL_MS);
    }
  }

  /** Applies the statements on one dedicated connection that holds MySQL's named lock. */
  async #applyMySQL(statements: readonly string[]): Promise<void> {
    const connection = await this.#mysql?.getConnection();
    if (connection === undefined) {
      throw new MessageStoreFailedError('the SQL message store is closed');
    }
    const session = new MySQLSession(connection);
    let locked = false;
    try {
      const result = await session.run('SELECT GET_LOCK(?, ?) AS got', [MYSQL_SCHEMA_LOCK, SCHEMA_LOCK_WAIT_MS / 1000]);
      if (Number(result.rows[0]?.got ?? 0) !== 1) {
        throw new MessageStoreFailedError(
          `the SQL message store timed out after ${SCHEMA_LOCK_WAIT_MS / 1000} s waiting for another instance to apply the schema`,
        );
      }
      locked = true;
      if ((await this.#schemaVersion(session)) >= SCHEMA_VERSION) {
        return;
      }
      try {
        for (const statement of statements) {
          await session.run(statement);
        }
      } catch (error) {
        throw refusedSchema('mysql', error);
      }
    } finally {
      if (locked) {
        try {
          await session.run('SELECT RELEASE_LOCK(?)', [MYSQL_SCHEMA_LOCK]);
          connection.release();
        } catch {
          // The lock is the session's: destroying the connection is what releases it.
          connection.destroy();
        }
      } else {
        connection.release();
      }
    }
  }

  // ---- the wake-up -----------------------------------------------------------------------------

  #ensureListener(): Promise<void> {
    if (this.#driver !== 'postgres' || !this.#notify) {
      return Promise.resolve();
    }
    if (this.#listenerReady === undefined) {
      this.#listenerReady = this.#startListener().catch((error: unknown) => {
        this.#listenerReady = undefined;
        throw error;
      });
    }
    return this.#listenerReady;
  }

  async #startListener(): Promise<void> {
    const client = new PgListener({ connectionString: this.#url, application_name: 'snodra-messaging-listener' });
    try {
      await client.connect();
      client.on('notification', (message) => {
        if (message.channel === 'snodra_outbox') {
          this.#wake();
        }
      });
      // A lost listener leaves the relay polling until the next registration starts a new one.
      client.on('error', () => this.#listenerLost(client));
      client.on('end', () => this.#listenerLost(client));
      await client.query('LISTEN snodra_outbox');
    } catch (error) {
      await client.end().catch(() => undefined);
      throw error;
    }
    this.#listener = client;
  }

  /** Forgets a listener that ended or failed, so a later registration opens a new one instead of reusing it. */
  #listenerLost(client: PgListener): void {
    if (this.#listener !== client) {
      return;
    }
    this.#listener = undefined;
    this.#listenerReady = undefined;
  }

  /** Calls every append listener once; one listener's failure neither fails the append nor starves the others. */
  #wake(): void {
    for (const wake of [...this.#listeners.values()]) {
      try {
        wake();
      } catch {
        // A wake is a nudge: the append committed already, and the relay polls next time.
      }
    }
  }

  #ensureOpen(): void {
    if (this.#closed) {
      throw new MessageStoreFailedError(`the SQL message store (${this.#driver}) is closed`);
    }
  }

  /** The column type a JSON value is cast to. */
  #jsonType(): string {
    return this.#driver === 'postgres' ? 'jsonb' : 'JSON';
  }
}

/**
 * The SQL message store over `config`: PostgreSQL 13 or later, or MySQL 8.0.17 or later. It does
 * not connect until the first call.
 */
export function sql(config: SqlConfig): SqlStore {
  return new SqlStore(config);
}

/**
 * The config from the environment: `SNODRA_STORE_SQL_URL` (required), `SNODRA_STORE_SQL_DRIVER`
 * (`postgres`, `postgresql` or `mysql`; empty reads the URL's scheme), `SNODRA_STORE_SQL_NOTIFY`
 * (`true`, `1`, `yes`, `false`, `0` or `no`; default true), `SNODRA_STORE_SQL_PURGE_INTERVAL_MS`
 * (a whole number of milliseconds, default 60000; 0 or negative turns the purge off, read as a
 * negative `purgeIntervalMs`) and the
 * retentions, each a positive whole number of milliseconds: `SNODRA_OUTBOX_RETENTION_MS`,
 * `SNODRA_IDEMPOTENCY_RETENTION_MS`, `SNODRA_EXTERNAL_CALLS_RETENTION_MS`,
 * `SNODRA_SAGAS_ENDED_RETENTION_MS`, `SNODRA_SAGAS_DISPATCH_RETENTION_MS`,
 * `SNODRA_SAGAS_FAILED_RETENTION_MS` and `SNODRA_DEADLINES_RETENTION_MS`. A blank variable keeps
 * its default and the pool keeps its own; a value it cannot read is a `ConfigurationError` naming
 * the variable.
 */
export function sqlConfigFromEnv(env: NodeJS.ProcessEnv = process.env): SqlConfig {
  const read = (name: string): string => (env[name] ?? '').trim();
  const config: { -readonly [Field in keyof SqlConfig]: SqlConfig[Field] } = { url: read('SNODRA_STORE_SQL_URL') };
  const driver = read('SNODRA_STORE_SQL_DRIVER').toLowerCase();
  if (driver !== '') {
    if (driver === 'postgres' || driver === 'postgresql') {
      config.driver = 'postgres';
    } else if (driver === 'mysql') {
      config.driver = 'mysql';
    } else {
      throw new ConfigurationError(
        `SNODRA_STORE_SQL_DRIVER must be "postgres" or "mysql", got ${JSON.stringify(read('SNODRA_STORE_SQL_DRIVER'))}`,
      );
    }
  }
  const notify = read('SNODRA_STORE_SQL_NOTIFY').toLowerCase();
  if (notify !== '') {
    if (notify === 'true' || notify === '1' || notify === 'yes') {
      config.notify = true;
    } else if (notify === 'false' || notify === '0' || notify === 'no') {
      config.notify = false;
    } else {
      throw new ConfigurationError(
        `SNODRA_STORE_SQL_NOTIFY must be true or false, got ${JSON.stringify(read('SNODRA_STORE_SQL_NOTIFY'))}`,
      );
    }
  }
  const interval = read('SNODRA_STORE_SQL_PURGE_INTERVAL_MS');
  if (interval !== '') {
    if (!/^[+-]?[0-9]+$/.test(interval)) {
      throw new ConfigurationError(
        `SNODRA_STORE_SQL_PURGE_INTERVAL_MS must be a whole number of milliseconds, got ${JSON.stringify(interval)}`,
      );
    }
    const milliseconds = Number(interval);
    if (milliseconds > MAX_PURGE_INTERVAL_MS) {
      throw new ConfigurationError(
        `SNODRA_STORE_SQL_PURGE_INTERVAL_MS must be at most ${MAX_PURGE_INTERVAL_MS} milliseconds, got ${JSON.stringify(interval)}`,
      );
    }
    // 0 in the variable turns the purge off, which in code is a negative interval (0 there is the default).
    config.purgeIntervalMs = milliseconds <= 0 ? -1 : milliseconds;
  }
  for (const [field, variable] of RETENTIONS) {
    const text = read(variable);
    if (text !== '') {
      config[field] = positiveMilliseconds(variable, text);
    }
  }
  return config;
}

/** A retention variable's value: a positive whole number of milliseconds, else a refusal naming it. */
function positiveMilliseconds(variable: string, text: string): number {
  const milliseconds = /^[0-9]+$/.test(text) ? Number(text) : Number.NaN;
  if (!Number.isSafeInteger(milliseconds) || milliseconds < 1) {
    throw new ConfigurationError(`${variable} must be a positive number of milliseconds, got ${JSON.stringify(text)}`);
  }
  return milliseconds;
}

// ---- config ------------------------------------------------------------------------------------

/** The purge's interval and the retentions, in milliseconds. */
type Retention = { readonly purgeIntervalMs: number } & { readonly [Field in RetentionField]: number };

/** The store's normalized settings. */
interface Settings {
  readonly url: string;
  readonly driver: SqlDriver;
  readonly notify: boolean;
  readonly maxConnections: number;
  readonly retention: Retention;
}

/** Reads and refuses `config`, naming the field and never a part of the URL (it can hold a password). */
function resolveConfig(config: SqlConfig): Settings {
  const url = typeof config.url === 'string' ? config.url.trim() : '';
  if (url === '') {
    throw configuration('needs a database URL (SqlConfig.url, SNODRA_STORE_SQL_URL)');
  }
  const driver = config.driver ?? driverOf(url);
  if (driver !== 'postgres' && driver !== 'mysql') {
    throw configuration(`has an unknown driver ${JSON.stringify(config.driver)}; it supports "postgres" and "mysql"`);
  }
  const maxConnections = config.maxConnections ?? DEFAULT_MAX_CONNECTIONS;
  if (!Number.isInteger(maxConnections) || maxConnections < 2) {
    throw configuration(
      `needs a connection pool of at least 2 (maxConnections has ${maxConnections}): a write that commits on its own inside the service’s transaction takes a second one`,
    );
  }
  // As in Go and Python, an interval of 0 set in code is the default; only a negative one turns the purge off.
  const purgeIntervalMs =
    config.purgeIntervalMs === undefined || config.purgeIntervalMs === 0
      ? DEFAULT_PURGE_INTERVAL_MS
      : config.purgeIntervalMs;
  const purgeOff = purgeIntervalMs < 0;
  if (!purgeOff && !(Number.isInteger(purgeIntervalMs) && purgeIntervalMs <= MAX_PURGE_INTERVAL_MS)) {
    throw configuration(
      `needs a whole purgeIntervalMs of at most ${MAX_PURGE_INTERVAL_MS} (0 is the default, a negative one turns the purge off), has ${purgeIntervalMs}`,
    );
  }
  const retention: { -readonly [Field in keyof Retention]: number } = {
    purgeIntervalMs: purgeOff ? -1 : purgeIntervalMs,
    outboxRetentionMs: 0,
    idempotencyRetentionMs: 0,
    externalCallsRetentionMs: 0,
    sagasEndedRetentionMs: 0,
    sagasDispatchRetentionMs: 0,
    sagasFailedRetentionMs: 0,
    deadlinesRetentionMs: 0,
  };
  for (const [field, , fallback] of RETENTIONS) {
    const value = config[field] ?? fallback;
    if (!Number.isSafeInteger(value) || value < 1) {
      throw configuration(`needs a positive whole ${field} in milliseconds, has ${value}`);
    }
    retention[field] = value;
  }
  return { url, driver, notify: config.notify ?? true, maxConnections, retention };
}

/** The driver a URL's scheme names. */
function driverOf(url: string): SqlDriver {
  const scheme = /^([a-z][a-z0-9+.-]*):/i.exec(url)?.[1]?.toLowerCase();
  if (scheme === 'postgres' || scheme === 'postgresql') {
    return 'postgres';
  }
  if (scheme === 'mysql') {
    return 'mysql';
  }
  throw configuration(
    'cannot tell the database from the URL’s scheme; set SqlConfig.driver to "postgres" or "mysql" (SNODRA_STORE_SQL_DRIVER)',
  );
}

/**
 * Runs a driver's URL parse. Its error quotes the whole URL, password included, so it is replaced,
 * and never kept as the cause.
 */
function unreadableUrl<Result>(parse: () => Result): Result {
  try {
    return parse();
  } catch {
    throw configuration('cannot read the database URL (SqlConfig.url, SNODRA_STORE_SQL_URL)');
  }
}

/** A bad setting: the same class the core's own settings reader raises. */
function configuration(why: string): ConfigurationError {
  return new ConfigurationError(`the SQL message store ${why}`);
}

/** Whether a JSON payload holds U+0000 in a string or a name: `jsonb` cannot keep one. */
function payloadHasNUL(payload: Uint8Array): boolean {
  let value: unknown;
  try {
    value = JSON.parse(decoder.decode(payload)) as unknown;
  } catch {
    return false; // the shared payload check refused it already
  }
  return valueHasNUL(value);
}

function valueHasNUL(value: unknown): boolean {
  const pending: unknown[] = [value];
  while (pending.length > 0) {
    const item = pending.pop();
    if (typeof item === 'string') {
      if (item.includes('\u0000')) {
        return true;
      }
    } else if (Array.isArray(item)) {
      pending.push(...item);
    } else if (item !== null && typeof item === 'object') {
      for (const [name, child] of Object.entries(item)) {
        if (name.includes('\u0000')) {
          return true;
        }
        pending.push(child);
      }
    }
  }
  return false;
}

/** One claimed row as the outbox entry it was appended as. */
function readEntry(row: Row): OutboxEntry {
  const key = row.event_key;
  return {
    id: textOf(row, 'id'),
    type: textOf(row, 'type'),
    key: key === null || key === undefined ? undefined : textOf(row, 'event_key'),
    headers: headersFromJSON(textOf(row, 'headers')),
    payload: encoder.encode(textOf(row, 'payload')),
    createdAtMs: instant(row.created_at),
    seq: Number(textOf(row, 'seq')),
    attempts: Number(row.attempts),
  };
}

/** `text` with `?` placeholders as PostgreSQL's numbered `$1`, `$2`, …; MySQL keeps `?`. */
function numbered(text: string): string {
  let number = 0;
  return text.replace(/\?/g, () => {
    number += 1;
    return `$${number}`;
  });
}

/** The first three numbers of a version text such as "8.0.36"; missing ones are 0. */
function versionNumbers(version: string): [number, number, number] {
  const numbers = version.match(/\d+/g) ?? [];
  return [Number(numbers[0] ?? 0), Number(numbers[1] ?? 0), Number(numbers[2] ?? 0)];
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Resolves when `signal` aborts. */
function untilAborted(signal: AbortSignal): Promise<void> {
  return stopped(signal, Number.POSITIVE_INFINITY);
}

/** Resolves when `signal` aborts, or after `ms` (none for an infinite one), whichever comes first. */
function stopped(signal: AbortSignal, ms: number): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const onAbort = (): void => {
      clearTimeout(timer);
      resolve();
    };
    const timer = Number.isFinite(ms)
      ? setTimeout(() => {
          signal.removeEventListener('abort', onAbort);
          resolve();
        }, ms)
      : undefined;
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

/** The failure of applying the schema, naming the file and what to do instead. */
function refusedSchema(driver: 'postgresql' | 'mysql', error: unknown): MessageStoreFailedError {
  return new MessageStoreFailedError(
    `could not apply its schema (schema/${driver}/V1__snodra.sql): apply that file yourself and set SNODRA_STORE_INIT_SCHEMA=false, or grant the service’s database user the right to create tables`,
    { cause: error instanceof Error ? error : new Error(String(error)) },
  );
}

// ---- the schema script -------------------------------------------------------------------------

/**
 * Splits a schema script into its statements, dropping comments. Single and double quotes (with
 * their doubled-quote escape), MySQL backticks and backslash escapes in quoted strings are
 * understood, so a semicolon inside one does not end a statement.
 */
function splitSql(script: string): string[] {
  const statements: string[] = [];
  let statement = '';
  let index = 0;
  while (index < script.length) {
    const character = script[index] as string;
    if (character === '-' && script[index + 1] === '-') {
      while (index < script.length && script[index] !== '\n') {
        index += 1;
      }
    } else if (character === '/' && script[index + 1] === '*') {
      index += 2;
      while (index + 1 < script.length && !(script[index] === '*' && script[index + 1] === '/')) {
        index += 1;
      }
      index = Math.min(script.length, index + 2);
      statement += ' ';
    } else if (character === "'" || character === '"' || character === '`') {
      const quote = character;
      statement += character;
      index += 1;
      while (index < script.length) {
        statement += script[index];
        if (script[index] === quote) {
          if (script[index + 1] === quote) {
            statement += script[index + 1];
            index += 2;
            continue;
          }
          index += 1;
          break;
        }
        if (script[index] === '\\' && quote !== '`') {
          index += 1;
          if (index < script.length) {
            statement += script[index];
            index += 1;
          }
          continue;
        }
        index += 1;
      }
    } else if (character === ';') {
      const text = statement.trim();
      if (text !== '') {
        statements.push(text);
      }
      statement = '';
      index += 1;
    } else {
      statement += character;
      index += 1;
    }
  }
  const text = statement.trim();
  if (text !== '') {
    statements.push(text);
  }
  return statements;
}

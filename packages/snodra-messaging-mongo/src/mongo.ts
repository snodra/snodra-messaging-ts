/**
 * The MongoDB message store: the message-store contract in the service's own MongoDB database, in
 * the collections and document fields of the published MongoDB layout, so documents written by
 * another Snodra library stay readable without a migration.
 *
 * - **A replica set.** The store's transactions are MongoDB multi-document transactions on a
 *   client session, which MongoDB runs only on a replica set (a single-node one is enough).
 *   `store.transaction(body)` opens a session, runs `body` once in a transaction with the store
 *   bound to the current context and commits it; `begin`, `commit` and `rollback` map onto the
 *   session's `startTransaction`, `commitTransaction` and `abortTransaction`. `plain()` is no
 *   transaction.
 * - **A body runs once.** The store never uses the driver's `withTransaction`, which runs its
 *   callback again on a `TransientTransactionError`: a handler inside it would run twice below the
 *   caller's attempts. A write conflict or a transient error, in the body or at commit, rolls back
 *   and is `MessageStoreConflictError`, the caller's to retry; a commit whose outcome is unknown is
 *   committed again (the commit only, never the body; see `COMMIT_RETRY_MS` for the bound).
 * - **The layout's documents.** The outbox entry is `{_id, type, key, headers, payload, createdAt,
 *   seq, attempts, sentAt, failedAt}` with `owner` and `leaseUntil` added by a claim: camelCase
 *   names, `_id` a string, `seq` a `Long`, `attempts` an `Int32`, times BSON dates from the
 *   application's clock. The optional fields `key`, `sentAt` and `failedAt` are written as `null`
 *   (the rule the Rust and Go add-ons follow); a reader treats `null` and absent the same, and
 *   ignores a field it does not know. A marker is `{_id, type, processedAt}`, plus `processor`,
 *   `topic`, `partition` and `offset` on a stage-1 marker, a canonical segment stored as an `Int32`
 *   and a canonical position as a `Long`.
 * - **The payload keeps its digits (SG-1).** The client is opened with `promoteValues: false`, so
 *   the store reads the stored BSON types instead of the driver's promoted JavaScript values, and
 *   it re-encodes the payload to compact relaxed Extended JSON itself: a `Long` keeps its digits
 *   instead of passing through a `number`, so an integer above 2^53 is refused on decode rather
 *   than published rounded.
 * - **The level-2 ports.** The outbox (append, claim under a lease, the sent/failed marks, the
 *   purge, the pending counts, the append wake) and the processed-event markers (record once,
 *   exists, the reset's range deletion, the purge).
 * - **The level-3 ports.** The dead letters and the processor control, in their own modules
 *   (`./dead-letters.ts`, `./control.ts`) over a seam of the store's collections, clock,
 *   transactions and value helpers: the letters are the layout's `dead_letters` documents, expired
 *   by their own `expireAt` through the TTL index, and the control state is the layout's
 *   `processor_control` document, every field written.
 * - **The level-4 ports.** The external calls (`./external-calls.ts`, every write its own) and the
 *   five saga ports (`./sagas.ts`, the runtime's calls in its transaction), on the layout's
 *   `external_calls`, `sagas`, `saga_dispatch`, `saga_dispatch_leases`, `deadlines` and
 *   `saga_failures` documents, optional fields left out, and the saga markers in
 *   `processed_events`.
 * - **The schema is the indexes.** `initSchema` creates the layout's indexes of every collection
 *   but `processor_control` (which has none besides `_id`), idempotently, which also creates the
 *   collections before the first transaction writes to them; `checkSchema` verifies them and
 *   creates nothing. Each TTL index's `expireAfterSeconds` is its retention in whole seconds,
 *   rounded down (`MongoConfig`'s `…RetentionMs`, the layout's defaults unless set); an existing
 *   index is never changed, so `checkSchema` refuses one whose TTL differs, naming the setting.
 *
 * The package's runtime dependency is `mongodb` and nothing else; the core never loads it.
 */

import {
  BSON,
  type ClientSession,
  type Collection,
  type Db,
  type Document,
  type IndexDescriptionInfo,
  MongoClient,
  type MongoClientOptions,
  MongoError,
} from 'mongodb';
import { durationText } from 'snodra-messaging';
import {
  ConfigurationError,
  checkOutboxPayload,
  currentTransaction,
  type DeadLetterStore,
  type ExternalCallStore,
  envDuration,
  envValue,
  type MessageStore,
  MessageStoreConflictError,
  MessageStoreError,
  MessageStoreFailedError,
  MessageStoreInvalidMessageError,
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
  selfTrackingStorePort,
  type Tx,
  trackStoreOperation,
  trackStorePort,
} from 'snodra-messaging';
import { MongoControl } from './control.js';
import { MongoDeadLetters } from './dead-letters.js';
import { MongoExternalCalls } from './external-calls.js';
import { mongoSagaStores } from './sagas.js';

/** The store's name, for logs and errors. */
const NAME = 'mongo';

/** The `outbox` collection. */
const OUTBOX = 'outbox';

/** The `processed_events` collection. */
const PROCESSED_EVENTS = 'processed_events';

/** The `dead_letters` collection. */
const DEAD_LETTERS = 'dead_letters';

/**
 * The ten collections of the published layout, in its order. The names are fixed: no prefix, no
 * setting changes them.
 */
export const COLLECTIONS: readonly string[] = Object.freeze([
  OUTBOX,
  PROCESSED_EVENTS,
  DEAD_LETTERS,
  'processor_control',
  'external_calls',
  'sagas',
  'saga_dispatch',
  'saga_dispatch_leases',
  'deadlines',
  'saga_failures',
]);

/**
 * The two collections the level-2 ports write. Level 3 adds the dead letters (whose indexes create
 * their collection) and the processor control (whose collection its first write creates, as it has
 * no index besides `_id`); level 4 adds the other six, which their indexes create too.
 */
export const LEVEL2_COLLECTIONS: readonly string[] = Object.freeze([OUTBOX, PROCESSED_EVENTS]);

/**
 * How long a commit whose outcome is unknown is tried again: no new commit attempt starts once
 * 120 s (the bound of the driver's own `withTransaction`) have passed since the first. The deadline
 * is checked only before a new attempt, and one attempt can take up to the server selection timeout
 * (30 s) plus the commit's `wtimeoutMS` (10 s), so a commit can take about 160 s before it fails.
 * Only the commit is tried again, never the transaction's body.
 */
const COMMIT_RETRY_MS = 120_000;

/** The smallest and largest `Int32` MongoDB stores. */
const INT32_MIN = -(2 ** 31);
const INT32_MAX = 2 ** 31 - 1;

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: false });

/** How the store reaches its database. */
export interface MongoConfig {
  /** The connection string: `mongodb://…` or `mongodb+srv://…` (`SNODRA_STORE_MONGO_URI`). */
  readonly uri: string;
  /** The service's own database, which holds the shared collections (`SNODRA_STORE_MONGO_DATABASE`). */
  readonly database: string;
  /** The connection pool's size: 100, the official driver's default; TypeScript-only. */
  readonly maxPoolSize?: number;
  /** How long a sent outbox entry is kept, in milliseconds: `sentAt_ttl` (default 7 days, `SNODRA_OUTBOX_RETENTION_MS`). */
  readonly outboxRetention?: number;
  /** How long a processed-event marker is kept: `processedAt_ttl` (default 30 days, `SNODRA_IDEMPOTENCY_RETENTION_MS`). */
  readonly idempotencyRetention?: number;
  /** How long an external call is kept after its last update: `updatedAt_ttl` (default 30 days, `SNODRA_EXTERNAL_CALLS_RETENTION_MS`). */
  readonly externalCallsRetention?: number;
  /** How long an ended saga is kept: `endedAt_ttl` (default 30 days, `SNODRA_SAGAS_ENDED_RETENTION_MS`). */
  readonly sagasEndedRetention?: number;
  /** How long a dispatched saga entry is kept: `dispatchedAt_ttl` (default 7 days, `SNODRA_SAGAS_DISPATCH_RETENTION_MS`). */
  readonly sagasDispatchRetention?: number;
  /**
   * How long what failed for good is kept: `saga_dispatch` `failedAt_ttl` and `saga_failures`
   * `lastFailedAt_ttl` (default 30 days, `SNODRA_SAGAS_FAILED_RETENTION_MS`).
   */
  readonly sagasFailedRetention?: number;
  /** How long a fired or cancelled deadline is kept: `finishedAt_ttl` (default 7 days, `SNODRA_DEADLINES_RETENTION_MS`). */
  readonly deadlinesRetention?: number;
}

/** A retention field of {@link MongoConfig}. */
type RetentionField =
  | 'outboxRetention'
  | 'idempotencyRetention'
  | 'externalCallsRetention'
  | 'sagasEndedRetention'
  | 'sagasDispatchRetention'
  | 'sagasFailedRetention'
  | 'deadlinesRetention';

const DAY_MS = 86_400_000;

/**
 * The retentions: each field, the variable `mongoConfigFromEnv` reads it from, and the layout's
 * default ("Retentions" of the MongoDB layout).
 */
const RETENTIONS: readonly (readonly [RetentionField, string, number])[] = [
  ['outboxRetention', 'SNODRA_OUTBOX_RETENTION_MS', 7 * DAY_MS],
  ['idempotencyRetention', 'SNODRA_IDEMPOTENCY_RETENTION_MS', 30 * DAY_MS],
  ['externalCallsRetention', 'SNODRA_EXTERNAL_CALLS_RETENTION_MS', 30 * DAY_MS],
  ['sagasEndedRetention', 'SNODRA_SAGAS_ENDED_RETENTION_MS', 30 * DAY_MS],
  ['sagasDispatchRetention', 'SNODRA_SAGAS_DISPATCH_RETENTION_MS', 7 * DAY_MS],
  ['sagasFailedRetention', 'SNODRA_SAGAS_FAILED_RETENTION_MS', 30 * DAY_MS],
  ['deadlinesRetention', 'SNODRA_DEADLINES_RETENTION_MS', 7 * DAY_MS],
];

/**
 * One index of the layout: its name, its ascending keys, and its TTL (a fixed number of seconds, or
 * the retention it is read from), uniqueness and partial filter when it has them.
 */
interface IndexSpec {
  readonly name: string;
  readonly keys: readonly (readonly [string, 1])[];
  readonly ttlSeconds?: number;
  readonly retention?: RetentionField;
  readonly unique?: boolean;
  readonly partial?: Document;
}

/**
 * The indexes `initSchema` creates and `checkSchema` verifies, by collection. A TTL read from a
 * retention is resolved per store by {@link MongoStore}'s `#indexes`.
 */
const INDEXES: Readonly<Record<string, readonly IndexSpec[]>> = Object.freeze({
  [OUTBOX]: Object.freeze([
    Object.freeze({
      name: 'sentAt_1_createdAt_1_seq_1',
      keys: Object.freeze([
        ['sentAt', 1],
        ['createdAt', 1],
        ['seq', 1],
      ] as const),
    }),
    Object.freeze({
      name: 'sentAt_ttl',
      keys: Object.freeze([['sentAt', 1]] as const),
      retention: 'outboxRetention',
    }),
  ]),
  [PROCESSED_EVENTS]: Object.freeze([
    Object.freeze({
      name: 'processedAt_ttl',
      keys: Object.freeze([['processedAt', 1]] as const),
      retention: 'idempotencyRetention',
    }),
  ]),
  [DEAD_LETTERS]: Object.freeze([
    Object.freeze({
      name: 'dead_letters_processor_key_offset',
      keys: Object.freeze([
        ['processor', 1],
        ['key', 1],
        ['offset', 1],
      ] as const),
    }),
    Object.freeze({
      name: 'dead_letters_processor_parked',
      keys: Object.freeze([
        ['processor', 1],
        ['parkedAt', 1],
      ] as const),
    }),
    // Each letter carries its own expiry: the TTL index deletes it at its `expireAt`, never after
    // a fixed retention from a field's write.
    Object.freeze({
      name: 'dead_letters_expire',
      keys: Object.freeze([['expireAt', 1]] as const),
      ttlSeconds: 0,
    }),
  ]),
  external_calls: Object.freeze([
    Object.freeze({
      name: 'updatedAt_ttl',
      keys: Object.freeze([['updatedAt', 1]] as const),
      retention: 'externalCallsRetention',
    }),
  ]),
  // Ended instances neither route events nor hold their start key: both partial filters leave them out.
  sagas: Object.freeze([
    Object.freeze({
      name: 'type_associations_live',
      keys: Object.freeze([
        ['type', 1],
        ['associations.k', 1],
        ['associations.v', 1],
      ] as const),
      partial: Object.freeze({ ended: false }),
    }),
    Object.freeze({
      name: 'startKey_live_unique',
      keys: Object.freeze([['startKey', 1]] as const),
      unique: true,
      partial: Object.freeze({ ended: false, startKey: Object.freeze({ $exists: true }) }),
    }),
    Object.freeze({
      name: 'endedAt_ttl',
      keys: Object.freeze([['endedAt', 1]] as const),
      retention: 'sagasEndedRetention',
    }),
  ]),
  saga_dispatch: Object.freeze([
    Object.freeze({
      name: 'sagaId_1_seq_1',
      keys: Object.freeze([
        ['sagaId', 1],
        ['seq', 1],
      ] as const),
    }),
    Object.freeze({
      name: 'dispatchedAt_1_failedAt_1_sagaId_1_seq_1',
      keys: Object.freeze([
        ['dispatchedAt', 1],
        ['failedAt', 1],
        ['sagaId', 1],
        ['seq', 1],
      ] as const),
    }),
    Object.freeze({
      name: 'dispatchedAt_ttl',
      keys: Object.freeze([['dispatchedAt', 1]] as const),
      retention: 'sagasDispatchRetention',
    }),
    Object.freeze({
      name: 'failedAt_ttl',
      keys: Object.freeze([['failedAt', 1]] as const),
      retention: 'sagasFailedRetention',
    }),
    Object.freeze({
      name: 'noticePending_noticeNextAt',
      keys: Object.freeze([['noticeNextAt', 1]] as const),
      partial: Object.freeze({ noticePending: true }),
    }),
  ]),
  saga_dispatch_leases: Object.freeze([
    // An expired lease is as good as none: the TTL index only tidies up.
    Object.freeze({
      name: 'until_ttl',
      keys: Object.freeze([['until', 1]] as const),
      ttlSeconds: 0,
    }),
  ]),
  deadlines: Object.freeze([
    Object.freeze({
      name: 'status_1_dueAt_1',
      keys: Object.freeze([
        ['status', 1],
        ['dueAt', 1],
      ] as const),
    }),
    Object.freeze({
      name: 'sagaId_1_status_1',
      keys: Object.freeze([
        ['sagaId', 1],
        ['status', 1],
      ] as const),
    }),
    Object.freeze({
      name: 'finishedAt_ttl',
      keys: Object.freeze([['finishedAt', 1]] as const),
      retention: 'deadlinesRetention',
    }),
  ]),
  saga_failures: Object.freeze([
    Object.freeze({
      name: 'sagaType_1_lastFailedAt_1',
      keys: Object.freeze([
        ['sagaType', 1],
        ['lastFailedAt', 1],
      ] as const),
    }),
    Object.freeze({
      name: 'lastFailedAt_ttl',
      keys: Object.freeze([['lastFailedAt', 1]] as const),
      retention: 'sagasFailedRetention',
    }),
  ]),
});

/** One document of the store's collections: every `_id` is a string, never an ObjectId. */
export interface Stored extends Document {
  _id: string;
}

/**
 * What the level-3 and level-4 port modules borrow from the store: its collections, so a closed store refuses
 * them; its clock and its transactions; and the value helpers its documents are written and read
 * with, so a letter and a control document hold the same BSON types as the outbox entry does.
 *
 * Internal to the package: `index.ts` does not re-export it.
 */
export interface PortSeam {
  /** The named collection of the store's database; refuses a closed store. */
  collection(name: string): Collection<Stored>;
  /** The application's clock, in epoch milliseconds. */
  now(): number;
  /** The session of this store's open transaction in `tx` (or the bound one); none outside one. */
  session(tx: Tx | undefined): ClientSession | undefined;
  /** A segment as the layout stores it: an `Int32` when it is a canonical decimal, else the string. */
  segmentValue(segment: string): unknown;
  /** A position as the layout stores it: a `Long` when it is a canonical decimal, else the string. */
  positionValue(position: string): unknown;
  /** A stored segment or position as text: a number as its digits, a string as itself. */
  storedText(value: unknown): string;
  /** A count as a number: `promoteValues: false` hands back an `Int32` or a `Long`. */
  countOf(value: unknown): number;
  /** A stored date as epoch milliseconds. */
  instantOf(value: unknown): number;
  /** Refuses text that is not well-formed Unicode (a BSON string cannot keep a lone surrogate). */
  checkText(field: string, value: string): void;
  /** A refusal of a value no store may hold, naming the field and never the value. */
  invalid(why: string): MessageStoreInvalidMessageError;
  /** A store failure. */
  failed(why: string): MessageStoreFailedError;
  /** A driver error as the store's own. */
  translate(error: unknown): unknown;
  /** Whether the driver error is a duplicate key (code 11000). */
  isDuplicateKey(error: unknown): boolean;
  /** Headers as the layout stores them: an object whose values are all strings. */
  headersDocument(headers: Readonly<Record<string, string>>): Document;
  /** Stored headers: a missing object is empty, and a value that is not a string is read as its text. */
  headersOf(value: unknown): Readonly<Record<string, string>>;
  /**
   * Runs `body` with the session of `tx` (the given one, else the bound one), or with none outside a
   * transaction; tracked as work on that transaction, or as independent work, and its driver error
   * translated.
   */
  joined<Result>(tx: Tx | undefined, body: (session: ClientSession | undefined) => Promise<Result>): Promise<Result>;
  /** Runs `body` on its own, outside any transaction, tracked as independent work. */
  own<Result>(body: () => Promise<Result>): Promise<Result>;
  /**
   * Runs `body` in `tx` (the given one, else the bound one), or in a short transaction of the
   * store's own that runs `body` once and commits it.
   */
  atomic<Result>(tx: Tx | undefined, body: (session: ClientSession) => Promise<Result>): Promise<Result>;
}

/** One transaction's state, as the store's operations resolve it. */
interface TransactionState {
  readonly session: ClientSession;
  ended: boolean;
  /** Whether the transaction appended an outbox entry, so its commit wakes the relay. */
  appended: boolean;
}

/**
 * The MongoDB message store: see the module comment. Construct it with {@link mongo}.
 */
export class MongoStore implements MessageStore<ClientSession>, StoreLifecycle {
  readonly name = NAME;
  readonly outbox: OutboxStore;
  readonly processed: ProcessedStore;
  readonly deadLetters: DeadLetterStore;
  readonly control: ProcessorControlStore;

  readonly #client: MongoClient;
  readonly #database: Db;
  readonly #retentions: Retentions;
  readonly #outbox: Collection<Stored>;
  readonly #processed: Collection<Stored>;
  readonly #external: ExternalCallStore;
  readonly #sagas: SagaStores;
  readonly #transactions = new WeakMap<Tx, TransactionState>();
  readonly #listeners = new Map<number, () => void>();
  #nextListener = 1;
  #clock: () => number = Date.now;
  #closed = false;

  constructor(config: MongoConfig) {
    const settings = resolveConfig(config);
    const options: MongoClientOptions = { promoteValues: false, appName: 'snodra-messaging' };
    if (settings.maxPoolSize !== undefined) {
      options.maxPoolSize = settings.maxPoolSize;
    }
    this.#client = new MongoClient(settings.uri, options);
    this.#database = this.#client.db(settings.database);
    this.#retentions = settings.retentions;
    this.#outbox = this.#database.collection(OUTBOX);
    this.#processed = this.#database.collection(PROCESSED_EVENTS);
    this.outbox = trackStorePort<OutboxStore>({
      append: (entry, tx) => this.#append(entry, tx),
      appendNow: (entry) => this.#appendNow(entry),
      claim: (owner, leaseMs, limit) => this.#claim(owner, leaseMs, limit),
      markSent: (ids) => this.#markSent(ids),
      markAttemptFailed: (id, error) => this.#markAttemptFailed(id, error),
      markFailed: (id, error) => this.#markFailed(id, error),
      purge: (sentBeforeMs) => this.#purge(sentBeforeMs),
      pending: () => this.#pending(),
      oldestPending: () => this.#oldestPending(),
      onAppend: (wake) => this.#onAppend(wake),
    });
    this.processed = trackStorePort<ProcessedStore>({
      record: (marker, tx) => this.#record(marker, tx),
      exists: (id) => this.#exists(id),
      deleteMarkers: (processor, ranges) => this.#deleteMarkers(processor, ranges),
      purge: (beforeMs) => this.#purgeProcessed(beforeMs),
    });
    const seam: PortSeam = {
      collection: (name) => {
        this.#ensureOpen();
        return this.#database.collection<Stored>(name);
      },
      now: () => this.#clock(),
      session: (tx) => this.#resolve(tx)?.session,
      segmentValue,
      positionValue,
      storedText,
      countOf,
      instantOf,
      checkText,
      invalid,
      failed,
      translate,
      isDuplicateKey,
      headersDocument,
      headersOf,
      joined: (tx, body) => this.#joined(tx, body),
      own: (body) => this.#own(body),
      atomic: (tx, body) => this.#atomic(tx, body),
    };
    this.deadLetters = trackStorePort(new MongoDeadLetters(seam));
    this.control = trackStorePort(new MongoControl(seam));
    this.#external = selfTrackingStorePort(new MongoExternalCalls(seam));
    this.#sagas = mongoSagaStores(seam, selfTrackingStorePort);
  }

  /** The idempotency records of external calls (level 4): every operation commits on its own. */
  get external(): ExternalCallStore {
    return this.#external;
  }

  /** The saga ports (level 4): the runtime's calls join its transaction, the relays' and scheduler's commit on their own. */
  get sagas(): SagaStores {
    return this.#sagas;
  }

  /**
   * Runs `body` in a transaction: joins the bound one, or opens a session and runs `body` once in a
   * transaction of its own, which commits when `body` resolves and rolls back when it throws. The
   * body is never run again below the caller: a transient conflict (a write conflict, or an error
   * labelled `TransientTransactionError`, in `body` or at commit) rolls back and is
   * `MessageStoreConflictError`, the caller's to retry; only a commit whose outcome is unknown is
   * committed again, which never runs `body` again.
   */
  async transaction<Result>(body: (tx: Tx<ClientSession>) => Promise<Result>): Promise<Result> {
    this.#ensureOpen();
    const bound = currentTransaction<ClientSession>();
    if (bound !== undefined && !bound.isNone) {
      return body(bound);
    }
    const session = this.#client.startSession();
    const tx: Tx<ClientSession> = Object.freeze({ inner: session, isNone: false });
    const state: TransactionState = { session, ended: false, appended: false };
    this.#transactions.set(tx, state);
    try {
      const result = await runOnce(state, () => runInTransaction(tx, () => body(tx)));
      if (state.appended) {
        this.#wake();
      }
      return result;
    } finally {
      await session.endSession().catch(() => undefined);
    }
  }

  /** A transaction, held by the caller until it commits or rolls back. */
  async begin(): Promise<Tx<ClientSession>> {
    return trackStoreOperation(() => this.#begin());
  }

  async #begin(): Promise<Tx<ClientSession>> {
    this.#ensureOpen();
    const session = this.#client.startSession();
    try {
      session.startTransaction();
    } catch (error) {
      await session.endSession().catch(() => undefined);
      throw translate(error);
    }
    const tx: Tx<ClientSession> = Object.freeze({ inner: session, isNone: false });
    this.#transactions.set(tx, { session, ended: false, appended: false });
    return tx;
  }

  /** Commits what `tx` wrote, all or nothing; a write conflict is `MessageStoreConflictError`. */
  async commit(tx: Tx<ClientSession>): Promise<void> {
    return trackStoreOperation(() => this.#commit(tx));
  }

  async #commit(tx: Tx<ClientSession>): Promise<void> {
    if (tx.isNone) {
      return;
    }
    const state = this.#transactions.get(tx);
    if (state === undefined) {
      throw new MessageStoreFailedError('the MongoDB message store was given another store’s transaction');
    }
    if (state.ended) {
      return;
    }
    state.ended = true;
    try {
      await commitSession(state.session);
    } finally {
      await state.session.endSession().catch(() => undefined);
    }
    if (state.appended) {
      this.#wake();
    }
  }

  /** Abandons the transaction's writes; never fails, not even for another store's transaction. */
  async rollback(tx: Tx<ClientSession>): Promise<void> {
    return trackStoreOperation(() => this.#rollback(tx));
  }

  async #rollback(tx: Tx<ClientSession>): Promise<void> {
    if (tx.isNone) {
      return;
    }
    const state = this.#transactions.get(tx);
    if (state === undefined || state.ended) {
      return;
    }
    state.ended = true;
    await state.session.abortTransaction().catch(() => undefined);
    await state.session.endSession().catch(() => undefined);
  }

  /** No transaction: what a read or a write outside any transaction uses. */
  plain(): Tx<ClientSession> {
    return NO_TRANSACTION;
  }

  /** The retentions that guard the core's leases (the app refuses one not longer than its lease). */
  retentions(): { readonly externalCalls: number; readonly sagasDispatch: number } {
    return {
      externalCalls: this.#retentions.externalCallsRetention,
      sagasDispatch: this.#retentions.sagasDispatchRetention,
    };
  }

  useClock(clock: () => number): void {
    this.#clock = clock;
  }

  /**
   * Creates every index of the layout, idempotently, each TTL from its retention. Creating them also
   * creates the collections, before any transaction writes to them: a transaction must not be a
   * collection's first write. An index that exists is left as it is and its options are never
   * changed (no `collMod`), so every instance sharing a database needs the same retentions:
   * `checkSchema` refuses a TTL that differs, and MongoDB refuses to create an index under an
   * existing name with another TTL.
   */
  async initSchema(): Promise<void> {
    this.#ensureOpen();
    for (const [collection, indexes] of this.#indexes()) {
      const models: IndexDescriptionInfo[] = indexes.map((index) => {
        const model: IndexDescriptionInfo = { key: Object.fromEntries(index.keys), name: index.name };
        if (index.ttlSeconds !== undefined) {
          model.expireAfterSeconds = index.ttlSeconds;
        }
        if (index.unique === true) {
          model.unique = true;
        }
        if (index.partial !== undefined) {
          model.partialFilterExpression = index.partial;
        }
        return model;
      });
      try {
        await this.#database.collection(collection).createIndexes(models);
      } catch (error) {
        throw translate(error);
      }
    }
  }

  /** Fails unless the database has every indexed collection and the layout's indexes, keys, TTLs, uniqueness and partial filters; creates nothing. */
  async checkSchema(): Promise<void> {
    this.#ensureOpen();
    let present: ReadonlySet<string>;
    try {
      present = new Set((await this.#database.listCollections().toArray()).map((collection) => collection.name));
    } catch (error) {
      throw translate(error);
    }
    for (const [collection, indexes] of this.#indexes()) {
      if (!present.has(collection)) {
        throw new MessageStoreFailedError(
          `the MongoDB message store’s schema has no '${collection}' collection: call initSchema(), or prepare the layout’s indexes yourself`,
        );
      }
      let listed: readonly IndexDescriptionInfo[];
      try {
        listed = await this.#database.collection(collection).indexes();
      } catch (error) {
        throw translate(error);
      }
      for (const index of indexes) {
        const actual = listed.find((candidate) => candidate.name === index.name);
        if (actual === undefined) {
          throw new MessageStoreFailedError(
            `the MongoDB message store’s schema has no '${index.name}' index on '${collection}': call initSchema(), or prepare the layout’s indexes yourself`,
          );
        }
        const keys = Object.entries(actual.key);
        if (!sameKeys(keys, index.keys)) {
          throw new MessageStoreFailedError(
            `the MongoDB message store’s index '${index.name}' on '${collection}' has the keys ${shownKeys(keys)}, not ${shownKeys(index.keys)}: drop it and call initSchema()`,
          );
        }
        if (index.ttlSeconds !== undefined && ttlOf(actual.expireAfterSeconds) !== index.ttlSeconds) {
          const setting =
            index.retention === undefined
              ? ''
              : ` (${RETENTIONS.find(([field]) => field === index.retention)?.[1]}, MongoConfig.${index.retention} = ${durationText(this.#retentions[index.retention])})`;
          throw new MessageStoreFailedError(
            `the MongoDB message store’s index '${index.name}' on '${collection}' has the TTL ${ttlText(actual.expireAfterSeconds)}, not ${ttlText(index.ttlSeconds)}${setting}: every instance sharing a database needs the same retentions`,
          );
        }
        if (
          (index.unique === true) !== (actual.unique === true) ||
          (index.partial !== undefined) !== (actual.partialFilterExpression !== undefined)
        ) {
          throw new MessageStoreFailedError(
            `the MongoDB message store’s index '${index.name}' on '${collection}' is not ${index.unique === true ? 'unique' : 'plain'}${index.partial === undefined ? '' : ' and partial'} as the layout says: drop it and call initSchema()`,
          );
        }
      }
    }
  }

  /** The layout's indexes by collection, each TTL read from a retention resolved in whole seconds. */
  #indexes(): readonly (readonly [string, readonly IndexSpec[]])[] {
    return Object.entries(INDEXES).map(([collection, indexes]) => [
      collection,
      indexes.map((index) =>
        index.retention === undefined
          ? index
          : { ...index, ttlSeconds: ttlSecondsOf(this.#retentions[index.retention]) },
      ),
    ]);
  }

  /** Waits until the application stops, then closes the client. */
  async background(signal: AbortSignal): Promise<void> {
    if (signal.aborted) {
      await this.close();
      return;
    }
    await new Promise<void>((resolve) => {
      signal.addEventListener('abort', () => resolve(), { once: true });
    });
    await this.close();
  }

  /** Closes the client. Idempotent; the store is not usable afterwards. */
  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    this.#listeners.clear();
    await this.#client.close().catch(() => undefined);
  }

  // ---- the outbox ------------------------------------------------------------------------------

  async #append(entry: OutboxEntry, tx: Tx | undefined): Promise<void> {
    this.#ensureOpen();
    const document = outboxDocument(entry);
    const state = this.#resolve(tx);
    try {
      await this.#outbox.insertOne(document, sessionOptions(state));
    } catch (error) {
      if (isDuplicateKey(error)) {
        throw new MessageStoreConflictError(`duplicate key: an outbox entry '${entry.id}' exists`);
      }
      throw translate(error);
    }
    if (state === undefined) {
      this.#wake();
    } else {
      state.appended = true;
    }
  }

  async #appendNow(entry: OutboxEntry): Promise<void> {
    await this.#append(entry, NO_TRANSACTION);
  }

  /**
   * At most `limit` pending entries, now held by `owner` for `leaseMs` from the application's clock,
   * in `(createdAt, seq)` order: the candidates come from one `find`, and each is won by its own
   * conditional `findOneAndUpdate`, so of two relays racing for an entry exactly one wins it. Never
   * joins a transaction.
   */
  async #claim(owner: string, leaseMs: number, limit: number): Promise<readonly OutboxEntry[]> {
    this.#ensureOpen();
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the MongoDB message store needs a non-empty claim owner');
    }
    if (!(limit > 0)) {
      return [];
    }
    if (!Number.isFinite(leaseMs) || leaseMs <= 0) {
      throw new MessageStoreInvalidMessageError('the MongoDB message store needs a positive lease in milliseconds');
    }
    const won: Stored[] = [];
    const wonIds: string[] = [];
    while (won.length < limit) {
      const now = this.#clock();
      const filter: Document = { ...unfinished(), ...claimableBy(owner, now) };
      if (wonIds.length > 0) {
        filter._id = { $nin: wonIds };
      }
      let candidates: Stored[];
      try {
        candidates = await this.#outbox
          .find(filter, { sort: { createdAt: 1, seq: 1 }, limit: limit - won.length })
          .toArray();
      } catch (error) {
        throw translate(error);
      }
      if (candidates.length === 0) {
        break;
      }
      for (const candidate of candidates) {
        const at = this.#clock();
        let claimed: Stored | null;
        try {
          claimed = await this.#outbox.findOneAndUpdate(
            { ...unfinished(), ...claimableBy(owner, at), _id: candidate._id },
            { $set: { owner, leaseUntil: new Date(at + leaseMs) } },
            { returnDocument: 'after' },
          );
        } catch (error) {
          throw translate(error);
        }
        if (claimed !== null) {
          won.push(claimed);
          wonIds.push(String(claimed._id));
          if (won.length >= limit) {
            break;
          }
        }
      }
    }
    won.sort((left, right) => instantOf(left.createdAt) - instantOf(right.createdAt) || seqOf(left) - seqOf(right));
    return won.map(readEntry);
  }

  async #markSent(ids: readonly string[]): Promise<void> {
    this.#ensureOpen();
    if (ids.length === 0) {
      return;
    }
    try {
      await this.#outbox.updateMany({ _id: { $in: [...ids] } }, { $set: { sentAt: new Date(this.#clock()) } });
    } catch (error) {
      throw translate(error);
    }
  }

  async #markAttemptFailed(id: string, _error: string): Promise<void> {
    this.#ensureOpen();
    try {
      await this.#outbox.updateOne({ _id: id }, { $inc: { attempts: 1 } });
    } catch (error) {
      throw translate(error);
    }
  }

  async #markFailed(id: string, _error: string): Promise<void> {
    this.#ensureOpen();
    try {
      await this.#outbox.updateOne({ _id: id }, { $inc: { attempts: 1 }, $set: { failedAt: new Date(this.#clock()) } });
    } catch (error) {
      throw translate(error);
    }
  }

  async #purge(sentBeforeMs: number): Promise<number> {
    this.#ensureOpen();
    try {
      const result = await this.#outbox.deleteMany({ sentAt: { $lt: new Date(sentBeforeMs) } });
      return countOf(result.deletedCount);
    } catch (error) {
      throw translate(error);
    }
  }

  async #pending(): Promise<number> {
    this.#ensureOpen();
    try {
      return countOf(await this.#outbox.countDocuments(unfinished()));
    } catch (error) {
      throw translate(error);
    }
  }

  async #oldestPending(): Promise<number | undefined> {
    this.#ensureOpen();
    try {
      const oldest = await this.#outbox.findOne(unfinished(), {
        sort: { createdAt: 1, seq: 1 },
        projection: { createdAt: 1 },
      });
      return oldest === null ? undefined : instantOf(oldest.createdAt);
    } catch (error) {
      throw translate(error);
    }
  }

  /**
   * Registers `wake` for every append this instance commits, on its own or with its transaction. An
   * instance cannot see another instance's appends (the store has no change feed), so a relay polls
   * for those.
   */
  #onAppend(wake: () => void): () => void {
    if (this.#closed) {
      return () => undefined;
    }
    const id = this.#nextListener;
    this.#nextListener += 1;
    this.#listeners.set(id, wake);
    let removed = false;
    return () => {
      if (!removed) {
        removed = true;
        this.#listeners.delete(id);
      }
    };
  }

  /** Calls every append listener once; one listener's failure neither fails the append nor starves the others. */
  #wake(): void {
    const listeners = [...this.#listeners.values()];
    // No transaction is bound while a wake runs: a task it starts must not inherit the append's.
    runInTransaction(NO_TRANSACTION, () => {
      for (const wake of listeners) {
        try {
          wake();
        } catch {
          // A wake is a nudge: the append committed already, and the relay polls next time.
        }
      }
    });
  }

  // ---- the processed-event markers --------------------------------------------------------------

  async #record(marker: ProcessedMarker, tx: Tx | undefined): Promise<boolean> {
    this.#ensureOpen();
    const document = markerDocument(marker);
    const state = this.#resolve(tx);
    try {
      await this.#processed.insertOne(document, sessionOptions(state));
      return true;
    } catch (error) {
      if (isDuplicateKey(error)) {
        return false;
      }
      throw translate(error);
    }
  }

  async #exists(id: string): Promise<boolean> {
    this.#ensureOpen();
    checkText('a marker’s id', id);
    try {
      const found = await this.#processed.findOne({ _id: id }, { projection: { _id: 1 } });
      return found !== null;
    } catch (error) {
      throw translate(error);
    }
  }

  /** Deletes the markers of `processor` in `ranges`, each value encoded as it is stored. Never joins a transaction. */
  async #deleteMarkers(processor: string, ranges: readonly ReplayRange[]): Promise<number> {
    this.#ensureOpen();
    if (ranges.length === 0) {
      return 0;
    }
    let deleted = 0;
    for (const range of ranges) {
      try {
        const result = await this.#processed.deleteMany({
          processor,
          topic: range.source,
          partition: segmentValue(range.segment),
          offset: { $gte: positionValue(range.start), $lt: positionValue(range.until) },
        });
        deleted += countOf(result.deletedCount);
      } catch (error) {
        throw translate(error);
      }
    }
    return deleted;
  }

  async #purgeProcessed(beforeMs: number): Promise<number> {
    this.#ensureOpen();
    try {
      const result = await this.#processed.deleteMany({ processedAt: { $lt: new Date(beforeMs) } });
      return countOf(result.deletedCount);
    } catch (error) {
      throw translate(error);
    }
  }

  // ---- transactions ----------------------------------------------------------------------------

  /**
   * Runs `body` with the session of `tx` (the given one, else the bound one), tracked as work on that
   * transaction; outside a transaction, with no session, on its own.
   */
  async #joined<Result>(
    tx: Tx | undefined,
    body: (session: ClientSession | undefined) => Promise<Result>,
  ): Promise<Result> {
    this.#ensureOpen();
    const candidate: Tx = tx ?? currentTransaction() ?? NO_TRANSACTION;
    const state = this.#resolve(candidate);
    if (state === undefined) {
      return this.#own(() => body(undefined));
    }
    return trackStoreOperation(async () => {
      try {
        return await body(state.session);
      } catch (error) {
        throw translate(error);
      }
    }, candidate);
  }

  /** Runs `body` outside any transaction, tracked as work independent of the caller's. */
  async #own<Result>(body: () => Promise<Result>): Promise<Result> {
    return trackStoreOperation(async () => {
      this.#ensureOpen();
      try {
        return await body();
      } catch (error) {
        throw translate(error);
      }
    }, 'independent');
  }

  /**
   * Runs `body` in `tx` (the given one, else the bound one), or in a short transaction of the
   * store's own that runs `body` once and commits it.
   */
  async #atomic<Result>(tx: Tx | undefined, body: (session: ClientSession) => Promise<Result>): Promise<Result> {
    this.#ensureOpen();
    const candidate: Tx = tx ?? currentTransaction() ?? NO_TRANSACTION;
    if (this.#resolve(candidate) !== undefined) {
      return this.#joined(candidate, (session) => body(session as ClientSession));
    }
    return trackStoreOperation(async () => {
      this.#ensureOpen();
      const session = this.#client.startSession();
      try {
        return await runOnce({ session, ended: false, appended: false }, () => body(session));
      } finally {
        await session.endSession().catch(() => undefined);
      }
    }, 'independent');
  }

  /** The open transaction of this store in `tx`, none for no transaction, or a failure for another store's. */
  #resolve(tx: Tx | undefined): TransactionState | undefined {
    const candidate: Tx | undefined = tx === undefined ? currentTransaction() : tx;
    if (candidate === undefined || candidate.isNone) {
      return undefined;
    }
    const state = this.#transactions.get(candidate);
    if (state === undefined) {
      throw new MessageStoreFailedError('the MongoDB message store was given another store’s transaction');
    }
    return state.ended ? undefined : state;
  }

  #ensureOpen(): void {
    if (this.#closed) {
      throw new MessageStoreFailedError('the MongoDB message store is closed');
    }
  }
}

/** The MongoDB message store over `config`. It does not connect until the first call. */
export function mongo(config: MongoConfig): MongoStore {
  return new MongoStore(config);
}

/**
 * The config from the environment: `SNODRA_STORE_MONGO_URI` (required), `SNODRA_STORE_MONGO_DATABASE`
 * (optional when the URI names a database; set, it wins), and the retentions, each a positive
 * duration with its unit form: `SNODRA_OUTBOX_RETENTION_MS`, `SNODRA_IDEMPOTENCY_RETENTION_MS`,
 * `SNODRA_EXTERNAL_CALLS_RETENTION_MS`, `SNODRA_SAGAS_ENDED_RETENTION_MS`,
 * `SNODRA_SAGAS_DISPATCH_RETENTION_MS`, `SNODRA_SAGAS_FAILED_RETENTION_MS` and
 * `SNODRA_DEADLINES_RETENTION_MS`. A blank retention keeps its default; a value it cannot read is
 * a `ConfigurationError` naming the variable. The pool keeps the driver's default.
 */
export function mongoConfigFromEnv(env: NodeJS.ProcessEnv = process.env): MongoConfig {
  const config: { -readonly [Field in keyof MongoConfig]: MongoConfig[Field] } = {
    uri: envValue(env, 'SNODRA_STORE_MONGO_URI') ?? '',
    database: envValue(env, 'SNODRA_STORE_MONGO_DATABASE') ?? '',
  };
  for (const [field, variable] of RETENTIONS) {
    const milliseconds = envDuration(env, variable, { min: 1, max: Number.MAX_SAFE_INTEGER });
    if (milliseconds !== undefined) {
      config[field] = milliseconds;
    }
  }
  return config;
}

/** The database the connection string's path names, when it names one. */
function databaseOfUri(uri: string): string | undefined {
  const match = /^mongodb(?:\+srv)?:\/\/[^/?#]*\/([^/?#]+)/i.exec(uri);
  const raw = match?.[1];
  if (raw === undefined || raw.trim() === '') return undefined;
  try {
    const decoded = decodeURIComponent(raw).trim();
    return decoded === '' ? undefined : decoded;
  } catch {
    return raw.trim();
  }
}

// ---- config ------------------------------------------------------------------------------------

/** The retentions, in milliseconds. */
type Retentions = { readonly [Field in RetentionField]: number };

/** The store's normalized settings. */
interface Settings {
  readonly uri: string;
  readonly database: string;
  readonly maxPoolSize: number | undefined;
  readonly retentions: Retentions;
}

/** Reads and refuses `config`, naming the field and never a part of the connection string. */
function resolveConfig(config: MongoConfig): Settings {
  const uri = typeof config.uri === 'string' ? config.uri.trim() : '';
  if (uri === '') {
    throw configuration('needs a connection string (MongoConfig.uri, SNODRA_STORE_MONGO_URI)');
  }
  const database = (typeof config.database === 'string' ? config.database.trim() : '') || (databaseOfUri(uri) ?? '');
  if (database === '') {
    throw configuration(
      'needs a database (MongoConfig.database, SNODRA_STORE_MONGO_DATABASE): the URI names none either',
    );
  }
  const maxPoolSize = config.maxPoolSize;
  if (maxPoolSize !== undefined && (!Number.isInteger(maxPoolSize) || maxPoolSize < 1)) {
    throw configuration(`needs a positive whole maxPoolSize, got ${maxPoolSize}`);
  }
  const retentions: { -readonly [Field in RetentionField]: number } = {
    outboxRetention: 0,
    idempotencyRetention: 0,
    externalCallsRetention: 0,
    sagasEndedRetention: 0,
    sagasDispatchRetention: 0,
    sagasFailedRetention: 0,
    deadlinesRetention: 0,
  };
  for (const [field, variable, fallback] of RETENTIONS) {
    const value = config[field] ?? fallback;
    if (!Number.isSafeInteger(value) || value < 1) {
      throw configuration(`needs a positive whole ${field} (${variable}) in milliseconds, has ${Number.isFinite(value) ? durationText(value) : String(value)}`);
    }
    if (Math.floor(value / 1000) > INT32_MAX) {
      throw configuration(
        `needs ${field} (${variable}) of at most ${durationText(INT32_MAX * 1000)} (a TTL index's largest), has ${durationText(value)}`,
      );
    }
    retentions[field] = value;
  }
  return { uri, database, maxPoolSize, retentions };
}

/**
 * A retention as a TTL index's `expireAfterSeconds`: its whole seconds, rounded down as the Python
 * and Go add-ons do (Python `math.floor`, Go integer division of a `time.Duration`), so 90 999 ms is
 * 90 s and a retention below one second is a TTL of 0, which MongoDB's monitor may expire at once.
 */
function ttlSecondsOf(retentionMs: number): number {
  return Math.floor(retentionMs / 1000);
}

/** A bad setting: the same class the core's own settings reader raises. */
function configuration(why: string): ConfigurationError {
  return new ConfigurationError(`the MongoDB message store ${why}`);
}

// ---- the documents -----------------------------------------------------------------------------

/** The document an outbox entry is appended as: the layout's fields, with the nulls Rust and Go write. */
function outboxDocument(entry: OutboxEntry): Stored {
  checkOutboxPayload(entry.type, entry.payload);
  checkText('an outbox entry’s id', entry.id);
  checkText('an outbox entry’s type', entry.type);
  if (entry.key !== undefined) {
    checkText('an outbox entry’s key', entry.key);
  }
  checkInstant('an outbox entry’s createdAtMs', entry.createdAtMs);
  if (!Number.isSafeInteger(entry.seq) || entry.seq < 0) {
    throw invalid('keeps an outbox entry’s seq as a signed 64-bit integer a JavaScript number holds exactly');
  }
  if (!Number.isInteger(entry.attempts) || entry.attempts < INT32_MIN || entry.attempts > INT32_MAX) {
    throw invalid('keeps an outbox entry’s attempts in a signed 32-bit integer');
  }
  return {
    _id: entry.id,
    type: entry.type,
    // TODO(spec-gap): SG-25
    key: entry.key ?? null,
    headers: headersDocument(entry.headers),
    payload: payloadDocument(entry.type, entry.payload),
    createdAt: new Date(entry.createdAtMs),
    seq: BSON.Long.fromNumber(entry.seq),
    attempts: new BSON.Int32(entry.attempts),
    sentAt: null,
    failedAt: null,
  };
}

/** The document a processed-event marker is recorded as. */
function markerDocument(marker: ProcessedMarker): Stored {
  checkText('a marker’s id', marker.id);
  checkText('a marker’s type', marker.type);
  checkInstant('a marker’s processedAtMs', marker.processedAtMs);
  const document: Stored = {
    _id: marker.id,
    type: marker.type,
    processedAt: new Date(marker.processedAtMs),
  };
  // The four stage-1 fields are written together on a delivered event's marker, or none of them:
  // a marker with only some of them is no marker the layout describes.
  const processor = marker.processor ?? '';
  const source = marker.source ?? '';
  const segment = marker.segment ?? '';
  const position = marker.position ?? '';
  const present = [processor, source, segment, position].filter((value) => value !== '').length;
  if (present !== 0 && present !== 4) {
    throw invalid('writes a marker’s processor, source, segment and position together, or none of them');
  }
  if (present === 4) {
    checkText('a marker’s processor', processor);
    checkText('a marker’s source', source);
    checkText('a marker’s segment', segment);
    checkText('a marker’s position', position);
    document.processor = processor;
    document.topic = source;
    document.partition = segmentValue(segment);
    document.offset = positionValue(position);
  }
  return document;
}

/** The headers as the layout stores them: an object whose values are all strings. */
function headersDocument(headers: Readonly<Record<string, string>>): Document {
  const stored: Document = {};
  for (const [name, value] of Object.entries(headers)) {
    checkText('a header name', name);
    if (typeof value !== 'string') {
      throw invalid(`refuses a header value of '${name}' that is not a string`);
    }
    checkText('a header value', value);
    stored[name] = value;
  }
  return stored;
}

/**
 * The event's JSON object as the BSON document the layout stores. The number's own form decides its
 * BSON type: a number written with a fraction or an exponent is a `Double`, an integer an `Int32` or
 * a `Long`, so a payload that says "float" keeps its float form. Extended JSON keywords are
 * interpreted as the other add-ons do. The outbox payload contract is checked by the caller.
 */
function payloadDocument(type: string, payload: Uint8Array): Document {
  let parsed: unknown;
  try {
    // The source-text access of JSON.parse is the only place a number's form survives the parse: a
    // reviver alone sees `1` for both `1` and `1.0`, and a number is stored as the type it was written as.
    parsed = JSON.parse(
      decoder.decode(payload),
      (_key: string, value: unknown, context?: { readonly source?: string }) =>
        typeof value === 'number' ? new JsonNumber(context?.source ?? String(value), value) : value,
    ) as unknown;
  } catch (error) {
    throw invalid(`cannot read the payload of event '${type}' as JSON: ${messageOf(error)}`);
  }
  const stored = storedValue(parsed, 'payload');
  if (!isDocument(stored)) {
    throw invalid(`the payload of event '${type}' is not a BSON document`);
  }
  return stored;
}

/** One number of the payload text with the lexeme it was written with: the only place its form survives. */
class JsonNumber {
  /** The number exactly as the payload wrote it (`1`, `1.0`, `1e10`). */
  readonly source: string;
  /** Its value, as the JSON parser read it. */
  readonly value: number;

  constructor(source: string, value: number) {
    this.source = source;
    this.value = value;
  }
}

/** One value of a payload as it is stored: JSON values, numbers by their form, documents and keywords. */
function storedValue(value: unknown, where: string): unknown {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') {
    return value;
  }
  if (value instanceof JsonNumber) {
    return numberValue(value);
  }
  if (Array.isArray(value)) {
    return value.map((child, index) => storedValue(child, `${where}[${index}]`));
  }
  if (isDocument(value)) {
    // An Extended JSON keyword object (`{"$numberLong":"5"}`, `{"$date":"…"}`) becomes the BSON value
    // it names; any other object, a `$`-named field included, is a document.
    const collapsed = collapsedKeyword(value);
    if (collapsed !== undefined) {
      return collapsed.value;
    }
    const document: Document = {};
    for (const [name, child] of Object.entries(value)) {
      document[name] = storedValue(child, `${where}.${name}`);
    }
    return document;
  }
  throw invalid(`cannot store the ${where} value ${shownValue(value)} as BSON`);
}

/** The BSON value an Extended JSON keyword object names, or `undefined` when the object is a document. */
function collapsedKeyword(value: Document): { readonly value: unknown } | undefined {
  if (!Object.keys(value).some((name) => name.startsWith('$'))) {
    return undefined;
  }
  let collapsed: unknown;
  try {
    collapsed = BSON.EJSON.parse(jsonText(value), { relaxed: false });
  } catch {
    return undefined;
  }
  return isDocument(collapsed) ? undefined : { value: collapsed };
}

/** The JSON text of a payload tree with every number as it was written: what a keyword object is read from. */
function jsonText(value: unknown): string {
  if (value === null) {
    return 'null';
  }
  if (value instanceof JsonNumber) {
    return value.source;
  }
  if (typeof value === 'string') {
    return JSON.stringify(value);
  }
  if (typeof value === 'boolean') {
    return value ? 'true' : 'false';
  }
  if (Array.isArray(value)) {
    return `[${value.map((child) => jsonText(child)).join(',')}]`;
  }
  if (isDocument(value)) {
    return `{${Object.entries(value)
      .map(([name, child]) => `${JSON.stringify(name)}:${jsonText(child)}`)
      .join(',')}}`;
  }
  throw invalid('cannot read a payload value as JSON');
}

/** A payload number as the layout stores it: a number with a fraction or an exponent is a `Double`. */
function numberValue(number: JsonNumber): unknown {
  if (/[.eE]/.test(number.source)) {
    return new BSON.Double(number.value);
  }
  if (!Number.isSafeInteger(number.value)) {
    // The payload contract refuses an integer outside ±(2^53 - 1) before this runs.
    throw invalid('cannot store a payload integer a JavaScript number cannot hold exactly');
  }
  return number.value >= INT32_MIN && number.value <= INT32_MAX
    ? new BSON.Int32(number.value)
    : BSON.Long.fromNumber(number.value);
}

/**
 * The stored payload as compact relaxed Extended JSON, written here rather than by the driver's
 * `EJSON.stringify`, which turns a `Long` into a JavaScript number and would round an integer above
 * 2^53 (SG-1). A `Long` keeps its digits.
 */
function payloadText(document: Document): string {
  return relaxedJSON(document, 'payload');
}

/** One value as compact relaxed Extended JSON. */
function relaxedJSON(value: unknown, where: string): string {
  if (value === null || value === undefined) {
    return 'null';
  }
  if (typeof value === 'string') {
    return JSON.stringify(value);
  }
  if (typeof value === 'boolean') {
    return value ? 'true' : 'false';
  }
  if (typeof value === 'number') {
    return numberText(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((child, index) => relaxedJSON(child, `${where}[${index}]`)).join(',')}]`;
  }
  if (value instanceof BSON.Int32) {
    return String(value.value);
  }
  if (value instanceof BSON.Long) {
    return value.toString();
  }
  if (value instanceof BSON.Double) {
    return doubleText(value.value);
  }
  if (value instanceof BSON.Decimal128) {
    return `{"$numberDecimal":${JSON.stringify(value.toString())}}`;
  }
  if (value instanceof Date) {
    return `{"$date":${JSON.stringify(value.toISOString())}}`;
  }
  if (value instanceof BSON.ObjectId) {
    return `{"$oid":${JSON.stringify(value.toHexString())}}`;
  }
  if (value instanceof BSON.Binary) {
    const base64 = Buffer.from(value.value()).toString('base64');
    const subType = value.sub_type.toString(16).padStart(2, '0');
    return `{"$binary":{"base64":${JSON.stringify(base64)},"subType":${JSON.stringify(subType)}}}`;
  }
  if (value instanceof BSON.Timestamp) {
    return `{"$timestamp":{"t":${value.t},"i":${value.i}}}`;
  }
  if (value instanceof BSON.BSONRegExp) {
    return `{"$regularExpression":{"pattern":${JSON.stringify(value.pattern)},"options":${JSON.stringify(value.options)}}}`;
  }
  if (value instanceof BSON.Code) {
    const scope =
      value.scope === null || value.scope === undefined ? '' : `,"$scope":${relaxedJSON(value.scope, where)}`;
    return `{"$code":${JSON.stringify(value.code)}${scope}}`;
  }
  if (value instanceof BSON.BSONSymbol) {
    return JSON.stringify(value.value);
  }
  if (value instanceof BSON.MinKey) {
    return '{"$minKey":1}';
  }
  if (value instanceof BSON.MaxKey) {
    return '{"$maxKey":1}';
  }
  if (value instanceof BSON.DBRef) {
    const db = value.db === undefined ? '' : `,"$db":${JSON.stringify(value.db)}`;
    return `{"$ref":${JSON.stringify(value.collection)},"$id":${relaxedJSON(value.oid, where)}${db}}`;
  }
  if (isDocument(value)) {
    const fields = Object.entries(value).map(
      ([name, child]) => `${JSON.stringify(name)}:${relaxedJSON(child, `${where}.${name}`)}`,
    );
    return `{${fields.join(',')}}`;
  }
  throw failed(`cannot read the ${where} value ${shownValue(value)} as Extended JSON`);
}

/** A plain number's JSON text (a stored BSON value is an `Int32`, a `Long` or a `Double`, never this). */
function numberText(value: number): string {
  if (!Number.isFinite(value)) {
    throw failed('cannot read a stored payload holding a number that no JSON payload holds');
  }
  return JSON.stringify(value);
}

/**
 * A stored `Double` as a float literal: `12.0`, never `12`. The layout's relayed text is relaxed
 * Extended JSON, and every other add-on writes a double with a decimal point (Rust
 * `10000000000.0`, Kotlin `1.0E+10`), so a typed consumer in another language reads a float; a bare
 * `JSON.stringify` drops the point of an integral double, and Rust's `f64` then refuses the integer.
 */
function doubleText(value: number): string {
  if (!Number.isFinite(value)) {
    throw failed('cannot read a stored payload holding a number that no JSON payload holds');
  }
  if (Object.is(value, -0)) {
    return '-0.0';
  }
  const text = JSON.stringify(value);
  return /[.eE]/.test(text) ? text : `${text}.0`;
}

/** One claimed outbox document as the entry it was appended as, a missing optional field read as none. */
function readEntry(document: Stored): OutboxEntry {
  const createdAtMs = instantOf(document.createdAt);
  const payload = document.payload ?? {};
  if (!isDocument(payload)) {
    throw failed(`cannot read the payload of outbox entry '${String(document._id)}': it is not a document`);
  }
  return {
    id: textOf(document._id, 'an outbox entry’s id'),
    type: textOf(document.type, 'an outbox entry’s type'),
    key:
      document.key === null || document.key === undefined ? undefined : textOf(document.key, 'an outbox entry’s key'),
    headers: headersOf(document.headers),
    payload: encoder.encode(payloadText(payload)),
    createdAtMs,
    seq: seqOf(document),
    attempts: attemptsOf(document),
  };
}

/** A stored headers object: a missing one is empty, and a value that is not a string is read as its text. */
function headersOf(value: unknown): Readonly<Record<string, string>> {
  if (value === null || value === undefined) {
    return {};
  }
  if (!isDocument(value)) {
    throw failed('cannot read a stored headers field: it is not an object');
  }
  const headers: Record<string, string> = {};
  for (const [name, header] of Object.entries(value)) {
    headers[name] = typeof header === 'string' ? header : relaxedJSON(header, `headers.${name}`);
  }
  return headers;
}

/** A stored `seq` as a number, refusing a value a JavaScript number cannot hold rather than rounding it. */
function seqOf(document: Stored): number {
  const value = document.seq;
  if (value instanceof BSON.Long) {
    const digits = value.toString();
    const number = Number(digits);
    if (!Number.isSafeInteger(number) || String(number) !== digits) {
      throw failed(`cannot read an outbox entry’s seq ${digits}: it is outside the range a JavaScript number holds`);
    }
    return number;
  }
  if (value instanceof BSON.Int32) {
    return value.value;
  }
  if (typeof value === 'number' && Number.isSafeInteger(value)) {
    return value;
  }
  if (value === null || value === undefined) {
    return 0;
  }
  throw failed('cannot read an outbox entry’s seq: it is not an integer');
}

/** A stored `attempts` as a number; a missing one is zero. */
function attemptsOf(document: Stored): number {
  const value = document.attempts;
  if (value instanceof BSON.Int32) {
    return value.value;
  }
  if (typeof value === 'number' && Number.isInteger(value)) {
    return value;
  }
  if (value === null || value === undefined) {
    return 0;
  }
  throw failed('cannot read an outbox entry’s attempts: it is not an integer');
}

/** A count as a number: `promoteValues: false` hands back an `Int32` or a `Long`. */
function countOf(value: unknown): number {
  if (value instanceof BSON.Int32) {
    return value.value;
  }
  if (value instanceof BSON.Long) {
    return Number(value.toString());
  }
  if (value instanceof BSON.Double) {
    return value.value;
  }
  return typeof value === 'number' ? value : Number(String(value));
}

/** A stored date as epoch milliseconds. */
function instantOf(value: unknown): number {
  if (value instanceof Date) {
    return value.getTime();
  }
  if (typeof value === 'number' && Number.isFinite(value)) {
    return value;
  }
  throw failed('cannot read a stored time: it is not a date');
}

/** A stored string value. */
function textOf(value: unknown, field: string): string {
  if (typeof value === 'string') {
    return value;
  }
  throw failed(`cannot read ${field}: it is not a string`);
}

/** A segment as the layout stores it: an `Int32` when it is a canonical decimal, else the string. */
function segmentValue(segment: string): unknown {
  if (!/^(0|-?[1-9][0-9]*)$/.test(segment)) {
    return segment;
  }
  const value = BigInt(segment);
  if (value < BigInt(INT32_MIN) || value > BigInt(INT32_MAX)) {
    return segment;
  }
  return new BSON.Int32(Number(value));
}

/** A position as the layout stores it: a `Long` when it is a canonical decimal, else the string. */
function positionValue(position: string): unknown {
  if (!/^(0|-?[1-9][0-9]*)$/.test(position)) {
    return position;
  }
  const value = BigInt(position);
  if (value < -(2n ** 63n) || value > 2n ** 63n - 1n) {
    return position;
  }
  return BSON.Long.fromString(position);
}

/** A stored segment or position as text: a number as its digits, a string as itself, none as empty. */
function storedText(value: unknown): string {
  if (value === null || value === undefined) {
    return '';
  }
  if (typeof value === 'string') {
    return value;
  }
  if (value instanceof BSON.Int32) {
    return String(value.value);
  }
  if (value instanceof BSON.Long) {
    return value.toString();
  }
  if (value instanceof BSON.Double) {
    return String(value.value);
  }
  if (typeof value === 'number') {
    return String(value);
  }
  throw failed('cannot read a stored segment or position: it is not a number nor a string');
}

/** The filter of an entry neither sent nor given up on (a missing field is null). */
function unfinished(): Document {
  return { sentAt: null, failedAt: null };
}

/** The filter of an entry `owner` may claim at `nowMs`: nobody's, its own, or one whose lease has passed. */
function claimableBy(owner: string, nowMs: number): Document {
  return { $or: [{ owner: null }, { owner }, { leaseUntil: { $lte: new Date(nowMs) } }] };
}

/** The session option of an operation, or none outside a transaction. */
function sessionOptions(state: TransactionState | undefined): { session?: ClientSession } {
  return state === undefined ? {} : { session: state.session };
}

/**
 * Runs `body` once in a transaction on `state`'s session and commits it. Not the driver's
 * `withTransaction`, which runs its callback again on a `TransientTransactionError` (in the callback
 * or at commit): a saga handler or a stage-1 handler inside it would run twice below the caller's
 * attempt loop. A transient conflict here rolls back and is `MessageStoreConflictError`, once.
 *
 * The transaction reads one storage snapshot: a document it read and then writes fails at once with
 * a write conflict when another writer changed, deleted or replaced it since.
 */
async function runOnce<Result>(state: TransactionState, body: () => Promise<Result>): Promise<Result> {
  const session = state.session;
  try {
    session.startTransaction();
  } catch (error) {
    state.ended = true;
    throw translate(error);
  }
  let result: Result;
  try {
    result = await body();
  } catch (error) {
    state.ended = true;
    await session.abortTransaction().catch(() => undefined);
    throw translate(error);
  }
  state.ended = true;
  await commitSession(session);
  return result;
}

/**
 * Commits the session's transaction. A commit whose outcome is unknown (the driver labels it
 * `UnknownTransactionCommitResult`) is committed again, for as long as the driver's own
 * `withTransaction` would; committing again never runs the transaction's body again. Any other
 * failure is the store's error: a transient one is `MessageStoreConflictError`.
 */
// TODO(spec-gap): SG-42
async function commitSession(session: ClientSession): Promise<void> {
  const deadline = performance.now() + COMMIT_RETRY_MS;
  for (;;) {
    try {
      await session.commitTransaction();
      return;
    } catch (error) {
      if (
        error instanceof MongoError &&
        error.hasErrorLabel('UnknownTransactionCommitResult') &&
        codeOf(error) !== MAX_TIME_MS_EXPIRED &&
        performance.now() < deadline
      ) {
        continue;
      }
      throw translate(error);
    }
  }
}

/** The server's code of an operation that ran out of its `maxTimeMS`: never committed again. */
const MAX_TIME_MS_EXPIRED = 50;

/** Whether `value` is a plain object or a BSON document, not a wrapper or an array. */
function isDocument(value: unknown): value is Document {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

/** Whether two index key lists are the same keys in the same order. */
function sameKeys(
  left: readonly (readonly [string, unknown])[],
  right: readonly (readonly [string, unknown])[],
): boolean {
  return (
    left.length === right.length &&
    left.every(
      (entry, index) => entry[0] === right[index]?.[0] && directionOf(entry[1]) === directionOf(right[index]?.[1]),
    )
  );
}

/** An index direction as a number or a word: `promoteValues: false` hands back an `Int32`. */
function directionOf(value: unknown): number | string {
  if (value instanceof BSON.Int32) {
    return value.value;
  }
  if (value instanceof BSON.Double) {
    return value.value;
  }
  return typeof value === 'number' ? value : String(value);
}

/** A TTL as a number of seconds: `promoteValues: false` hands back an `Int32` or a `Long`. */
function ttlOf(value: unknown): number | undefined {
  if (value === null || value === undefined) {
    return undefined;
  }
  if (value instanceof BSON.Int32) {
    return value.value;
  }
  if (value instanceof BSON.Long) {
    return Number(value.toString());
  }
  if (value instanceof BSON.Double) {
    return value.value;
  }
  return typeof value === 'number' ? value : Number(String(value));
}

/** An index key list for a message. */
function shownKeys(keys: readonly (readonly [string, unknown])[]): string {
  return `{${keys.map(([name, direction]) => `${name}: ${String(direction)}`).join(', ')}}`;
}

/** A value for a message, cut so a bad value cannot make the message long. */
function shownValue(value: unknown): string {
  const text = typeof value === 'string' ? value : (value as { constructor?: { name?: string } })?.constructor?.name;
  return typeof text === 'string' ? JSON.stringify(text.slice(0, 64)) : 'of an unknown type';
}

// ---- values and errors -------------------------------------------------------------------------

/** A refusal of a value no store may hold, naming the field and never the value (it may be personal data). */
function invalid(why: string): MessageStoreInvalidMessageError {
  return new MessageStoreInvalidMessageError(`the MongoDB message store ${why}`);
}

/** A store failure. */
function failed(why: string): MessageStoreFailedError {
  return new MessageStoreFailedError(why);
}

/** Refuses text that is not well-formed Unicode (a BSON string cannot keep a lone surrogate). */
function checkText(field: string, value: string): void {
  if (typeof value !== 'string' || !value.isWellFormed()) {
    throw invalid(`refuses text that is not well-formed Unicode in ${field}`);
  }
}

/** Refuses a time that is not a whole number of epoch milliseconds. */
function checkInstant(field: string, value: number): void {
  if (!Number.isSafeInteger(value)) {
    throw invalid(`needs a whole number of epoch milliseconds in ${field}`);
  }
}

/** Whether the driver error is a duplicate key (code 11000). */
function isDuplicateKey(error: unknown): boolean {
  return error instanceof MongoError && codeOf(error) === 11000;
}

/** A server error code as a number: `promoteValues: false` hands back an `Int32`. */
function codeOf(error: unknown): number | undefined {
  const code = (error as { code?: unknown }).code;
  if (code instanceof BSON.Int32) {
    return code.value;
  }
  if (code instanceof BSON.Double) {
    return code.value;
  }
  return typeof code === 'number' ? code : undefined;
}

/** Whether the driver error is a retryable conflict: a write conflict, a duplicate key or a transient transaction error. */
function isConflict(error: unknown): boolean {
  if (!(error instanceof MongoError)) {
    return false;
  }
  if (error.hasErrorLabel('TransientTransactionError')) {
    return true;
  }
  const code = codeOf(error);
  return code === 112 || code === 11000;
}

/**
 * A driver error as the store's own: a retryable conflict, or a failure that may succeed later.
 * Anything else (the caller's own error, or one of this store's) is returned as it is.
 */
function translate(error: unknown): unknown {
  if (error instanceof MessageStoreError) {
    return error;
  }
  if (error instanceof MongoError) {
    return isConflict(error)
      ? new MessageStoreConflictError(error.message)
      : new MessageStoreFailedError(error.message, { cause: error });
  }
  return error;
}

/** `error`'s message, for a refusal. */
function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** A TTL in the shared duration form with its raw seconds, for the schema check's message. */
function ttlText(seconds: unknown): string {
  if (typeof seconds !== 'number' || !Number.isFinite(seconds)) {
    return `none (expireAfterSeconds ${String(seconds)})`;
  }
  return `${durationText(seconds * 1000)} (expireAfterSeconds ${seconds})`;
}

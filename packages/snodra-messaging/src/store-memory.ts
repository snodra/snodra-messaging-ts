/**
 * The in-memory message store: the message-store contract inside one process, for tests, local runs
 * and single-process demos, with no database.
 *
 * - **Real transactions.** What a transaction writes is visible to others only once it commits and
 *   is gone after a rollback; the transaction's own later operations see its earlier writes. A
 *   transaction reserves every record it writes, so a second live transaction writing one of them
 *   is refused at once with `MessageStoreConflictError`, and a commit is refused when a record it
 *   wrote was changed meanwhile (a write outside any transaction). What runs outside a transaction
 *   commits at once. A transaction dropped without a commit releases its reservations when it is
 *   collected, as a database's connection releases them when it closes.
 * - **The outbox and the processed events** implement their level-2 contract: atomic claims under a
 *   lease in `(createdAtMs, seq)` order, the pending counts, the purge of what was sent, the payload
 *   refusal and one marker per id, and the relay's wake-up after every committed append.
 * - **The dead letters and the processor control** implement their level-3 contract: the letters
 *   sequenced per `(processor, key)` and gone once their retention passed, each write its own
 *   except a retry's delete; the pause, the reset lock and the replay ranges, each write its own.
 * - **External calls and sagas** implement the level-4 store contract. External calls, relay
 *   bookkeeping and scheduler claims commit on their own; saga work joins the caller's transaction.
 * - **Times** the store stamps itself (an entry's sending, a claim's lease) and the instant a dead
 *   letter's retention passes are the application's clock in epoch milliseconds: the `clock` option,
 *   replaced by `useClock`. Nothing else in the store reads a clock.
 * - **Not durable**: one process, and everything is lost when it ends.
 *
 * Every operation does its work without waiting, so each claim and each transaction step is atomic
 * with respect to the others.
 */

import { type ProcessedMarker, type ReplayRange, segmentOrder } from './eventstore.js';
import { checkOutboxPayload } from './internal/outbox-payload.js';
import { currentTransaction, runInTransaction, trackStoreOperation, trackStorePort } from './internal/transaction.js';
import {
  type DeadLetter,
  type DeadLetterError,
  type DeadLetterStore,
  type DeadLetterSummary,
  type DeadlineDocument,
  type DeadlineStore,
  type DispatchFailure,
  type ExternalCall,
  type ExternalCallStatus,
  type ExternalCallStore,
  type FailureStore,
  type Locked,
  type MessageStore,
  MessageStoreConflictError,
  MessageStoreFailedError,
  MessageStoreInvalidMessageError,
  NO_TRANSACTION,
  type OutboxEntry,
  type OutboxStore,
  type Parked,
  type ProcessedStore,
  type ProcessorControlState,
  type ProcessorControlStore,
  RESET_KIND,
  type SagaDispatchDocument,
  type SagaDispatchStore,
  type SagaDocument,
  type SagaFailureDocument,
  type SagaMarkerStore,
  type SagaRepository,
  type SagaStores,
  type StoreLifecycle,
  type Tx,
} from './store.js';

/** The store's name, for logs and errors. */
const NAME = 'memory';
const encoder = new TextEncoder();

/** One committed row and the version of its last committed write. */
interface Row<T> {
  version: number;
  value: T;
}

/** One collection's committed rows by id. */
class Table<T> {
  readonly rows = new Map<string, Row<T>>();

  /** The record `id` as `overlay` sees it; `undefined` when it is absent or deleted there. */
  get(overlay: Overlay<T> | undefined, id: string): T | undefined {
    const write = overlay?.writes.get(id);
    return write === undefined ? this.rows.get(id)?.value : write.value;
  }

  *values(overlay?: Overlay<T>): IterableIterator<T> {
    for (const [id, row] of this.rows) {
      if (!overlay?.writes.has(id)) {
        yield row.value;
      }
    }
    if (overlay !== undefined) {
      for (const { value } of overlay.writes.values()) {
        if (value !== undefined) {
          yield value;
        }
      }
    }
  }
}

/** One transaction's write of a record: the version it saw and what it wrote (`undefined`: deleted). */
interface Write<T> {
  readonly base: number | undefined;
  value: T | undefined;
}

/** One transaction's writes to one collection, by id. */
class Overlay<T> {
  readonly writes = new Map<string, Write<T>>();
}

/** One outbox entry and the relay's marks on it. */
interface OutboxRow {
  entry: OutboxEntry;
  sentAtMs: number | undefined;
  failedAtMs: number | undefined;
  owner: string | undefined;
  leaseUntilMs: number | undefined;
}

/** Whether the entry is neither sent nor failed. */
function pending(row: OutboxRow): boolean {
  return row.sentAtMs === undefined && row.failedAtMs === undefined;
}

/** One transaction's writes, kept apart until its commit. */
interface Transaction {
  readonly number: number;
  ended: boolean;
  /** A write met a record another live transaction reserved, so the commit fails. */
  doomed: boolean;
  /** The records this transaction reserved, as (collection, id). */
  readonly reserved: Array<[string, string]>;
  readonly outbox: Overlay<OutboxRow>;
  readonly processed: Overlay<ProcessedMarker>;
  readonly deadLetters: Overlay<DeadLetter>;
  readonly sagas: Overlay<SagaDocument>;
  readonly dispatch: Overlay<SagaDispatchDocument>;
  readonly deadlines: Overlay<DeadlineDocument>;
  readonly failures: Overlay<SagaFailureDocument>;
  readonly failureReads: Map<string, number | undefined>;
}

interface DispatchLease {
  readonly owner: string;
  readonly untilMs: number;
}

interface Reservation {
  readonly transaction: number;
  /** A committed delete can leave the row absent just as it was before the staged write. */
  deleted: boolean;
}

/** Everything the store holds, committed, and the reservations of its live transactions. */
class Data {
  /** Counts every committed write: a record's version is this count at its last write. */
  version = 0;
  nextTx = 1;
  readonly outbox = new Table<OutboxRow>();
  readonly processed = new Table<ProcessedMarker>();
  readonly deadLetters = new Table<DeadLetter>();
  readonly control = new Table<ProcessorControlState>();
  readonly external = new Table<ExternalCall>();
  readonly sagas = new Table<SagaDocument>();
  readonly dispatch = new Table<SagaDispatchDocument>();
  readonly deadlines = new Table<DeadlineDocument>();
  readonly failures = new Table<SagaFailureDocument>();
  readonly dispatchLeases = new Table<DispatchLease>();
  /** The records a live transaction wrote, by collection name and id. */
  readonly reserved = new Map<string, Map<string, Reservation>>();
}

/** A copy of an entry a caller cannot change behind the store's back. */
function copyEntry(entry: OutboxEntry): OutboxEntry {
  return { ...entry, headers: { ...entry.headers }, payload: entry.payload.slice() };
}

/**
 * The store's state and the operations its ports share: transactions, records, the clock and the
 * append listeners. Only `MemoryStore` and its port objects hold one.
 */
class Memory {
  readonly data = new Data();
  readonly transactions = new WeakMap<Tx, Transaction>();
  /** Releases the reservations of a transaction collected before it committed or rolled back. */
  readonly abandoned = new FinalizationRegistry<Transaction>((state) => {
    this.release(state);
  });
  readonly listeners = new Map<number, () => void>();
  nextListener = 1;
  clock: () => number;

  constructor(clock: (() => number) | undefined) {
    this.clock = clock ?? Date.now;
  }

  /** The application's clock in epoch milliseconds. */
  now(): number {
    return this.clock();
  }

  /** A transaction, held by the caller until it commits or rolls back. */
  begin<Inner>(): Tx<Inner> {
    const state: Transaction = {
      number: this.data.nextTx,
      ended: false,
      doomed: false,
      reserved: [],
      outbox: new Overlay(),
      processed: new Overlay(),
      deadLetters: new Overlay(),
      sagas: new Overlay(),
      dispatch: new Overlay(),
      deadlines: new Overlay(),
      failures: new Overlay(),
      failureReads: new Map(),
    };
    this.data.nextTx += 1;
    const handle: Tx<Inner> = Object.freeze({ inner: undefined, isNone: false });
    this.transactions.set(handle, state);
    this.abandoned.register(handle, state, handle);
    return handle;
  }

  /** The transaction an operation runs in: the one it was given, else the bound one, else none. */
  resolve(tx: Tx | undefined): Transaction | undefined {
    return this.open(tx === undefined ? currentTransaction() : tx);
  }

  /** This store's open transaction in `tx`; none for no transaction and for one that ended. */
  open(tx: Tx | undefined): Transaction | undefined {
    if (tx === undefined || tx.isNone) {
      return undefined;
    }
    const state = this.transactions.get(tx);
    if (state === undefined) {
      throw new MessageStoreFailedError("the in-memory store was given another store's transaction");
    }
    return state.ended ? undefined : state;
  }

  /** Commits the transaction's writes, all or nothing; ends it either way. */
  commit(tx: Tx): void {
    const state = this.open(tx);
    if (state === undefined) {
      return;
    }
    state.ended = true;
    this.abandoned.unregister(tx);
    let committed = false;
    try {
      if (state.doomed) {
        throw new MessageStoreConflictError('write conflict: the transaction met a record another transaction writes');
      }
      this.checkStale(state);
      this.apply(state);
      committed = true;
    } finally {
      this.release(state);
    }
    if (committed && state.outbox.writes.size > 0) {
      this.wake();
    }
  }

  /** Abandons the transaction's writes; never fails, not even for another store's transaction. */
  rollback(tx: Tx | undefined): void {
    if (tx === undefined) {
      return;
    }
    let state: Transaction | undefined;
    try {
      state = this.open(tx);
    } catch (error) {
      if (!(error instanceof MessageStoreFailedError)) {
        throw error;
      }
      // Another store's transaction: this store has nothing of it to abandon.
      return;
    }
    if (state === undefined) {
      return;
    }
    state.ended = true;
    this.abandoned.unregister(tx);
    state.outbox.writes.clear();
    state.processed.writes.clear();
    state.deadLetters.writes.clear();
    state.sagas.writes.clear();
    state.dispatch.writes.clear();
    state.deadlines.writes.clear();
    state.failures.writes.clear();
    this.release(state);
  }

  /** Runs `body` in a transaction: joins the bound one, or begins one and binds it. */
  async transaction<Inner, Result>(body: (tx: Tx<Inner>) => Promise<Result>): Promise<Result> {
    const bound = currentTransaction<Inner>();
    if (bound !== undefined && !bound.isNone) {
      return body(bound);
    }
    const tx = this.begin<Inner>();
    try {
      const result = await runInTransaction(tx, () => body(tx));
      this.commit(tx);
      return result;
    } catch (error) {
      this.rollback(tx);
      throw error;
    }
  }

  /** Writes `value` as `id` (deletes when it is `undefined`), committed or in `state`'s transaction. */
  write<T>(
    table: Table<T>,
    collection: string,
    overlay: Overlay<T> | undefined,
    state: Transaction | undefined,
    id: string,
    value: T | undefined,
  ): void {
    if (state === undefined || overlay === undefined) {
      this.data.version += 1;
      if (value === undefined) {
        const deleted = table.rows.delete(id);
        const reservation = this.data.reserved.get(collection)?.get(id);
        if (deleted && reservation !== undefined) {
          reservation.deleted = true;
        }
      } else {
        table.rows.set(id, { version: this.data.version, value });
      }
      return;
    }
    this.reserve(state, collection, id);
    const existing = overlay.writes.get(id);
    if (existing === undefined) {
      overlay.writes.set(id, { base: table.rows.get(id)?.version, value });
    } else {
      existing.value = value;
    }
  }

  /** Appends `entry` in `state`'s transaction, or at once and wakes the relay. */
  appendEntry(entry: OutboxEntry, state: Transaction | undefined): void {
    checkOutboxPayload(entry.type, entry.payload);
    const table = this.data.outbox;
    const overlay = state?.outbox;
    if (table.get(overlay, entry.id) !== undefined) {
      throw new MessageStoreConflictError(`duplicate key: an outbox entry '${entry.id}' exists`);
    }
    const row: OutboxRow = {
      entry: copyEntry(entry),
      sentAtMs: undefined,
      failedAtMs: undefined,
      owner: undefined,
      leaseUntilMs: undefined,
    };
    this.write(table, 'outbox', overlay, state, entry.id, row);
    if (state === undefined) {
      this.wake();
    }
  }

  /** At most `limit` pending entries, now held by `owner` for `leaseMs` from the application's clock. */
  claim(owner: string, leaseMs: number, limit: number): readonly OutboxEntry[] {
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the in-memory message store needs a non-empty claim owner');
    }
    if (!(limit > 0)) {
      return [];
    }
    const now = this.now();
    const until = now + leaseMs;
    const candidates: Array<{ createdAtMs: number; seq: number; id: string }> = [];
    for (const [id, row] of this.data.outbox.rows) {
      if (!pending(row.value)) {
        continue;
      }
      const held = row.value.owner;
      const lease = row.value.leaseUntilMs;
      const heldByOther = held !== undefined && held !== owner && (lease === undefined || lease > now);
      if (heldByOther) {
        continue;
      }
      candidates.push({ createdAtMs: row.value.entry.createdAtMs, seq: row.value.entry.seq, id });
    }
    candidates.sort(
      (a, b) => a.createdAtMs - b.createdAtMs || a.seq - b.seq || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0),
    );
    const claimed: OutboxEntry[] = [];
    for (const candidate of candidates.slice(0, limit)) {
      const row = this.data.outbox.rows.get(candidate.id);
      if (row === undefined) {
        continue;
      }
      const renewed: OutboxRow = { ...row.value, owner, leaseUntilMs: until };
      this.write(this.data.outbox, 'outbox', undefined, undefined, candidate.id, renewed);
      claimed.push(copyEntry(renewed.entry));
    }
    return claimed;
  }

  /** Records that `marker` was handled once: `false` when its id is recorded already. */
  recordMarker(marker: ProcessedMarker, state: Transaction | undefined): boolean {
    const table = this.data.processed;
    const overlay = state?.processed;
    if (table.get(overlay, marker.id) !== undefined) {
      return false;
    }
    this.write(table, 'processed', overlay, state, marker.id, { ...marker });
    return true;
  }

  /** Deletes the markers of `processor` in `ranges`, a position in `[start, until)` of the event store's order. */
  deleteMarkers(processor: string, ranges: readonly ReplayRange[]): number {
    const gone: string[] = [];
    for (const [id, row] of this.data.processed.rows) {
      const marker = row.value;
      if (marker.processor !== processor || marker.source === undefined || marker.segment === undefined) {
        continue;
      }
      const position = marker.position;
      if (position === undefined) {
        continue;
      }
      const matched = ranges.some(
        (range) =>
          range.source === marker.source &&
          range.segment === marker.segment &&
          segmentOrder(position, range.start) >= 0 &&
          segmentOrder(position, range.until) < 0,
      );
      if (matched) {
        gone.push(id);
      }
    }
    for (const id of gone) {
      this.write(this.data.processed, 'processed', undefined, undefined, id, undefined);
    }
    return gone.length;
  }

  /** Calls every append listener once; one listener's failure neither fails the append nor starves the others. */
  wake(): void {
    const listeners = [...this.listeners.values()];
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

  /** Reserves `id` of `collection` for `state`; a conflict when another live transaction holds it. */
  reserve(state: Transaction, collection: string, id: string): void {
    this.checkReservation(state, collection, id);
    let holders = this.data.reserved.get(collection);
    if (holders === undefined) {
      holders = new Map();
      this.data.reserved.set(collection, holders);
    }
    if (holders.has(id)) {
      return;
    }
    holders.set(id, { transaction: state.number, deleted: false });
    state.reserved.push([collection, id]);
  }

  /** Checks an entire batch before it writes, or a start key before a plain write. */
  checkReservation(state: Transaction | undefined, collection: string, id: string): void {
    const holder = this.data.reserved.get(collection)?.get(id);
    if (holder !== undefined && holder.transaction !== state?.number) {
      if (state !== undefined) {
        state.doomed = true;
      }
      throw new MessageStoreConflictError(
        `write conflict: ${collection} record '${id}' is written by another transaction`,
      );
    }
  }

  /** Lets go of the records `state` reserved. */
  release(state: Transaction): void {
    for (const [collection, id] of state.reserved) {
      const holders = this.data.reserved.get(collection);
      if (holders?.get(id)?.transaction === state.number) {
        holders.delete(id);
        if (holders.size === 0) {
          this.data.reserved.delete(collection);
        }
      }
    }
    state.reserved.length = 0;
  }

  /** Refuses a commit when a record it wrote changed since the transaction saw it. */
  private checkStale(state: Transaction): void {
    this.checkTable(this.data.outbox, 'outbox', state.outbox);
    this.checkTable(this.data.processed, 'processed', state.processed);
    this.checkTable(this.data.deadLetters, 'deadLetters', state.deadLetters);
    this.checkTable(this.data.sagas, 'sagas', state.sagas);
    this.checkTable(this.data.dispatch, 'dispatch', state.dispatch);
    this.checkTable(this.data.deadlines, 'deadlines', state.deadlines);
    this.checkTable(this.data.failures, 'failures', state.failures);
  }

  private checkTable<T>(table: Table<T>, collection: string, overlay: Overlay<T>): void {
    const reservations = this.data.reserved.get(collection);
    for (const [id, write] of overlay.writes) {
      if (reservations?.get(id)?.deleted || table.rows.get(id)?.version !== write.base) {
        throw new MessageStoreConflictError(
          `write conflict: ${collection} record '${id}' changed since the transaction read it`,
        );
      }
    }
  }

  /** Commits the transaction's writes, each with a fresh version. */
  private apply(state: Transaction): void {
    this.applyTable(this.data.outbox, 'outbox', state.outbox);
    this.applyTable(this.data.processed, 'processed', state.processed);
    this.applyTable(this.data.deadLetters, 'deadLetters', state.deadLetters);
    this.applyTable(this.data.sagas, 'sagas', state.sagas);
    this.applyTable(this.data.dispatch, 'dispatch', state.dispatch);
    this.applyTable(this.data.deadlines, 'deadlines', state.deadlines);
    this.applyTable(this.data.failures, 'failures', state.failures);
  }

  private applyTable<T>(table: Table<T>, collection: string, overlay: Overlay<T>): void {
    for (const [id, write] of overlay.writes) {
      this.write(table, collection, undefined, undefined, id, write.value);
    }
  }
}

/** The outbox of the in-memory store. */
class MemoryOutbox implements OutboxStore {
  readonly #memory: Memory;

  constructor(memory: Memory) {
    this.#memory = memory;
  }

  async append(entry: OutboxEntry, tx?: Tx): Promise<void> {
    this.#memory.appendEntry(entry, this.#memory.resolve(tx));
  }

  async appendNow(entry: OutboxEntry): Promise<void> {
    this.#memory.appendEntry(entry, undefined);
  }

  async claim(owner: string, leaseMs: number, limit: number): Promise<readonly OutboxEntry[]> {
    return this.#memory.claim(owner, leaseMs, limit);
  }

  async markSent(ids: readonly string[]): Promise<void> {
    const memory = this.#memory;
    const now = memory.now();
    for (const id of ids) {
      const row = memory.data.outbox.rows.get(id);
      if (row !== undefined) {
        memory.write(memory.data.outbox, 'outbox', undefined, undefined, id, { ...row.value, sentAtMs: now });
      }
    }
  }

  async markAttemptFailed(id: string, _error: string): Promise<void> {
    const memory = this.#memory;
    const row = memory.data.outbox.rows.get(id);
    if (row !== undefined) {
      const entry = { ...row.value.entry, attempts: row.value.entry.attempts + 1 };
      memory.write(memory.data.outbox, 'outbox', undefined, undefined, id, { ...row.value, entry });
    }
  }

  async markFailed(id: string, _error: string): Promise<void> {
    const memory = this.#memory;
    const row = memory.data.outbox.rows.get(id);
    if (row !== undefined) {
      const entry = { ...row.value.entry, attempts: row.value.entry.attempts + 1 };
      memory.write(memory.data.outbox, 'outbox', undefined, undefined, id, {
        ...row.value,
        entry,
        failedAtMs: memory.now(),
      });
    }
  }

  async purge(sentBeforeMs: number): Promise<number> {
    const memory = this.#memory;
    const gone: string[] = [];
    for (const [id, row] of memory.data.outbox.rows) {
      if (row.value.sentAtMs !== undefined && row.value.sentAtMs < sentBeforeMs) {
        gone.push(id);
      }
    }
    for (const id of gone) {
      memory.write(memory.data.outbox, 'outbox', undefined, undefined, id, undefined);
    }
    return gone.length;
  }

  async pending(): Promise<number> {
    let count = 0;
    for (const row of this.#memory.data.outbox.rows.values()) {
      if (pending(row.value)) {
        count += 1;
      }
    }
    return count;
  }

  async oldestPending(): Promise<number | undefined> {
    let oldest: number | undefined;
    for (const row of this.#memory.data.outbox.rows.values()) {
      if (pending(row.value) && (oldest === undefined || row.value.entry.createdAtMs < oldest)) {
        oldest = row.value.entry.createdAtMs;
      }
    }
    return oldest;
  }

  onAppend(wake: () => void): () => void {
    const memory = this.#memory;
    const id = memory.nextListener;
    memory.nextListener += 1;
    memory.listeners.set(id, wake);
    let removed = false;
    return () => {
      if (!removed) {
        removed = true;
        memory.listeners.delete(id);
      }
    };
  }
}

/** The processed-event markers of the in-memory store. */
class MemoryProcessed implements ProcessedStore {
  readonly #memory: Memory;

  constructor(memory: Memory) {
    this.#memory = memory;
  }

  async record(marker: ProcessedMarker, tx?: Tx): Promise<boolean> {
    return this.#memory.recordMarker(marker, this.#memory.resolve(tx));
  }

  async exists(id: string): Promise<boolean> {
    return this.#memory.data.processed.rows.has(id);
  }

  async deleteMarkers(processor: string, ranges: readonly ReplayRange[]): Promise<number> {
    return this.#memory.deleteMarkers(processor, ranges);
  }

  async purge(beforeMs: number): Promise<number> {
    const memory = this.#memory;
    const gone: string[] = [];
    for (const [id, row] of memory.data.processed.rows) {
      if (row.value.processedAtMs < beforeMs) {
        gone.push(id);
      }
    }
    for (const id of gone) {
      memory.write(memory.data.processed, 'processed', undefined, undefined, id, undefined);
    }
    return gone.length;
  }
}

/** A copy of a letter and everything a caller could change behind the store's back. */
function copyLetter(letter: DeadLetter): DeadLetter {
  return { ...letter, headers: { ...letter.headers }, payload: letter.payload.slice(), error: { ...letter.error } };
}

/** One processor's control state, copied so a caller cannot change the store's. */
function copyControl(state: ProcessorControlState): ProcessorControlState {
  return {
    ...state,
    operation: state.operation === undefined ? undefined : { ...state.operation },
    replay: state.replay.map((range) => ({ ...range })),
  };
}

/** The state of a processor the store has none of: not paused, not locked, nothing replaying. */
function zeroControl(processor: string): ProcessorControlState {
  return {
    processor,
    paused: false,
    pausedAtMs: undefined,
    pausedBy: undefined,
    operation: undefined,
    replay: [],
    updatedAtMs: undefined,
  };
}

/** The order of two ids. */
function compareIds(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** The order of two letters as a key's letters are headed: by position, then id. */
function byPosition(
  a: { readonly position: string; readonly id: string },
  b: { readonly position: string; readonly id: string },
): number {
  return segmentOrder(a.position, b.position) || compareIds(a.id, b.id);
}

/** The order of two letters as `list` reads them: by parked time, then id. */
function byParkedAt(a: DeadLetter, b: DeadLetter): number {
  return a.parkedAtMs - b.parkedAtMs || compareIds(a.id, b.id);
}

/** Whether two positions are of the same kind: both decimal names, or both other names. */
// TODO(spec-gap): SG-34: `earlier` compares only positions of the same kind.
function sameKind(a: string, b: string): boolean {
  return isDecimal(a) === isDecimal(b);
}

/** Whether `position` is a decimal name: ASCII digits, as the event store's order reads one. */
function isDecimal(position: string): boolean {
  return /^[0-9]+$/.test(position);
}

/** The dead letters of the in-memory store. */
class MemoryDeadLetters implements DeadLetterStore {
  readonly #memory: Memory;

  constructor(memory: Memory) {
    this.#memory = memory;
  }

  async park(letter: DeadLetter): Promise<Parked> {
    const memory = this.#memory;
    const existing = memory.data.deadLetters.rows.get(letter.id)?.value;
    if (existing !== undefined && !this.#expired(existing, memory.now())) {
      return 'already';
    }
    memory.write(memory.data.deadLetters, 'deadLetters', undefined, undefined, letter.id, copyLetter(letter));
    return 'new';
  }

  async head(processor: string, key: string): Promise<string | undefined> {
    return this.#first(processor, key)?.id;
  }

  async earlier(processor: string, key: string, position: string): Promise<string | undefined> {
    return this.#first(processor, key, position)?.id;
  }

  async parkedKeys(processor: string, source: string, segments: readonly string[]): Promise<ReadonlySet<string>> {
    const wanted = new Set(segments);
    const keys = new Set<string>();
    if (wanted.size === 0) {
      return keys;
    }
    for (const letter of this.#letters()) {
      if (
        letter.processor === processor &&
        letter.source === source &&
        letter.key !== undefined &&
        letter.reason !== 'INVALID' &&
        wanted.has(letter.segment)
      ) {
        keys.add(letter.key);
      }
    }
    return keys;
  }

  async get(id: string): Promise<DeadLetter | undefined> {
    const letter = this.#memory.data.deadLetters.rows.get(id)?.value;
    return letter === undefined || this.#expired(letter, this.#memory.now()) ? undefined : copyLetter(letter);
  }

  async list(processor?: string, limit?: number): Promise<readonly DeadLetter[]> {
    const letters = this.#letters()
      .filter((letter) => processor === undefined || letter.processor === processor)
      .sort(byParkedAt);
    return (limit === undefined ? letters : letters.slice(0, limit)).map(copyLetter);
  }

  async summaries(processor: string): Promise<readonly DeadLetterSummary[]> {
    return this.#letters()
      .filter((letter) => letter.processor === processor)
      .sort(byPosition)
      .map((letter) => ({
        id: letter.id,
        key: letter.key,
        position: letter.position,
        reason: letter.reason,
        parkedAtMs: letter.parkedAtMs,
      }));
  }

  async count(processor?: string): Promise<number> {
    return this.#letters().filter((letter) => processor === undefined || letter.processor === processor).length;
  }

  async delete(id: string): Promise<boolean> {
    const memory = this.#memory;
    const letter = memory.data.deadLetters.rows.get(id)?.value;
    if (letter === undefined || this.#expired(letter, memory.now())) {
      return false;
    }
    memory.write(memory.data.deadLetters, 'deadLetters', undefined, undefined, id, undefined);
    return true;
  }

  async deleteIn(id: string, tx?: Tx): Promise<boolean> {
    const memory = this.#memory;
    const state = memory.resolve(tx);
    const overlay = state?.deadLetters;
    const letter = memory.data.deadLetters.get(overlay, id);
    if (letter === undefined || this.#expired(letter, memory.now())) {
      return false;
    }
    memory.write(memory.data.deadLetters, 'deadLetters', overlay, state, id, undefined);
    return true;
  }

  async recordFailure(id: string, error: DeadLetterError, nowMs: number): Promise<boolean> {
    const memory = this.#memory;
    const letter = memory.data.deadLetters.rows.get(id)?.value;
    if (letter === undefined || this.#expired(letter, memory.now())) {
      return false;
    }
    memory.write(memory.data.deadLetters, 'deadLetters', undefined, undefined, id, {
      ...letter,
      attempts: letter.attempts + 1,
      error: { ...error },
      lastAttemptAtMs: nowMs,
      reason: 'HANDLER_FAILED',
      blockedBy: undefined,
    });
    return true;
  }

  /**
   * The head of `(processor, key)`: the earliest position among its letters that are not
   * `INVALID`, then the lowest id; only at a position before `before`, of the same kind, when given.
   */
  #first(processor: string, key: string, before?: string): DeadLetter | undefined {
    const candidates = this.#letters().filter(
      (letter) =>
        letter.processor === processor &&
        letter.key === key &&
        letter.reason !== 'INVALID' &&
        (before === undefined || (sameKind(letter.position, before) && segmentOrder(letter.position, before) < 0)),
    );
    candidates.sort(byPosition);
    return candidates[0];
  }

  /** The committed letters that have not expired at the store's clock. */
  #letters(): DeadLetter[] {
    const now = this.#memory.now();
    const live: DeadLetter[] = [];
    for (const row of this.#memory.data.deadLetters.rows.values()) {
      if (!this.#expired(row.value, now)) {
        live.push(row.value);
      }
    }
    return live;
  }

  /** Whether the letter's retention passed at `nowMs`: `expireAtMs` is the first instant it is gone. */
  // TODO(spec-gap): SG-33: a letter is gone at `expireAtMs` (inclusive), as Kotlin and the Go SQL store read it.
  #expired(letter: DeadLetter, nowMs: number): boolean {
    return letter.expireAtMs <= nowMs;
  }
}

/** The processors' control state of the in-memory store. */
class MemoryProcessorControl implements ProcessorControlStore {
  readonly #memory: Memory;

  constructor(memory: Memory) {
    this.#memory = memory;
  }

  async get(processor: string): Promise<ProcessorControlState> {
    return copyControl(this.#read(processor));
  }

  async setPaused(processor: string, paused: boolean, by: string, nowMs: number): Promise<void> {
    const current = this.#read(processor);
    this.#write({
      ...current,
      paused,
      pausedAtMs: paused ? nowMs : undefined,
      pausedBy: paused ? by : undefined,
      updatedAtMs: nowMs,
    });
  }

  async lock(processor: string, operation: string, leaseUntilMs: number, nowMs: number): Promise<Locked> {
    const current = this.#read(processor);
    const held = current.operation;
    if (held !== undefined && held.id === operation) {
      this.#write({ ...current, operation: { ...held, leaseUntilMs }, updatedAtMs: nowMs });
      return { taken: true, holder: undefined };
    }
    if (held !== undefined && held.leaseUntilMs > nowMs) {
      return { taken: false, holder: { ...held } };
    }
    this.#write({
      ...current,
      operation: { id: operation, kind: RESET_KIND, leaseUntilMs, preparedAtMs: nowMs },
      updatedAtMs: nowMs,
    });
    return { taken: true, holder: undefined };
  }

  async extend(processor: string, operation: string, leaseUntilMs: number, nowMs: number): Promise<boolean> {
    const current = this.#read(processor);
    const held = current.operation;
    if (held === undefined || held.id !== operation) {
      return false;
    }
    this.#write({ ...current, operation: { ...held, leaseUntilMs }, updatedAtMs: nowMs });
    return true;
  }

  async release(processor: string, operation: string, nowMs: number): Promise<boolean> {
    const current = this.#read(processor);
    const held = current.operation;
    if (held === undefined || held.id !== operation) {
      return false;
    }
    this.#write({ ...current, operation: undefined, updatedAtMs: nowMs });
    return true;
  }

  async expire(processor: string, operation: string, nowMs: number): Promise<boolean> {
    const current = this.#read(processor);
    const held = current.operation;
    if (held === undefined || held.id !== operation || held.leaseUntilMs > nowMs) {
      return false;
    }
    this.#write({ ...current, operation: undefined, updatedAtMs: nowMs });
    return true;
  }

  async setReplay(processor: string, ranges: readonly ReplayRange[], nowMs: number): Promise<void> {
    const current = this.#read(processor);
    this.#write({ ...current, replay: ranges.map((range) => ({ ...range })), updatedAtMs: nowMs });
  }

  async removeRange(processor: string, replayRange: ReplayRange, nowMs: number): Promise<boolean> {
    const current = this.#read(processor);
    const index = current.replay.findIndex(
      (range) =>
        range.source === replayRange.source &&
        range.segment === replayRange.segment &&
        range.start === replayRange.start &&
        range.until === replayRange.until,
    );
    if (index < 0) {
      return false;
    }
    const replay = [...current.replay];
    replay.splice(index, 1);
    this.#write({ ...current, replay, updatedAtMs: nowMs });
    return true;
  }

  /** The committed state of `processor`; the zero state when the store has none. */
  #read(processor: string): ProcessorControlState {
    return this.#memory.data.control.rows.get(processor)?.value ?? zeroControl(processor);
  }

  /** Commits `state` as its processor's, outside any transaction. */
  #write(state: ProcessorControlState): void {
    const memory = this.#memory;
    memory.write(memory.data.control, 'control', undefined, undefined, state.processor, copyControl(state));
  }
}

/** External-call records are always read and written in committed state. */
class MemoryExternalCalls implements ExternalCallStore {
  constructor(private readonly memory: Memory) {}

  async insert(call: ExternalCall): Promise<boolean> {
    if (this.#get(call.key) !== undefined) {
      return false;
    }
    this.#write(call.key, { ...call });
    return true;
  }

  async find(key: string): Promise<ExternalCall | undefined> {
    const call = this.#get(key);
    return call === undefined ? undefined : { ...call };
  }

  async takeOver(
    seen: ExternalCall,
    owner: string,
    leaseUntilMs: number,
    nowMs: number,
  ): Promise<ExternalCall | undefined> {
    const current = this.#asRead(seen);
    if (current === undefined) {
      return undefined;
    }
    const taken = { ...current, owner, leaseUntilMs, updatedAtMs: nowMs, attempts: current.attempts + 1 };
    this.#write(taken.key, taken);
    return { ...taken };
  }

  async expire(seen: ExternalCall, nowMs: number): Promise<boolean> {
    return this.#settle(this.#asRead(seen), 'UNKNOWN', nowMs);
  }

  async succeed(key: string, owner: string, reply: string, nowMs: number): Promise<boolean> {
    return this.#settle(this.#owned(key, owner), 'SUCCEEDED', nowMs, { reply, error: undefined });
  }

  async fail(key: string, owner: string, error: string, nowMs: number): Promise<boolean> {
    return this.#settle(this.#owned(key, owner), 'FAILED', nowMs, { error });
  }

  async markUnknown(key: string, owner: string, nowMs: number): Promise<boolean> {
    return this.#settle(this.#owned(key, owner), 'UNKNOWN', nowMs);
  }

  async reset(key: string, owner: string): Promise<boolean> {
    if (this.#owned(key, owner) === undefined) {
      return false;
    }
    this.#write(key, undefined);
    return true;
  }

  #get(key: string): ExternalCall | undefined {
    return this.memory.data.external.get(undefined, key);
  }

  #write(key: string, call: ExternalCall | undefined): void {
    this.memory.write(this.memory.data.external, 'external', undefined, undefined, key, call);
  }

  #owned(key: string, owner: string): ExternalCall | undefined {
    const current = this.#get(key);
    return current?.status === 'IN_PROGRESS' && current.owner === owner ? current : undefined;
  }

  #asRead(seen: ExternalCall): ExternalCall | undefined {
    const current = this.#get(seen.key);
    if (
      current?.status === 'IN_PROGRESS' &&
      current.status === seen.status &&
      current.owner === seen.owner &&
      current.leaseUntilMs === seen.leaseUntilMs &&
      current.updatedAtMs === seen.updatedAtMs &&
      current.attempts === seen.attempts &&
      current.reply === seen.reply &&
      current.error === seen.error
    ) {
      return current;
    }
    return undefined;
  }

  #settle(
    call: ExternalCall | undefined,
    status: ExternalCallStatus,
    nowMs: number,
    outcome: Partial<Pick<ExternalCall, 'reply' | 'error'>> = {},
  ): boolean {
    if (call === undefined) {
      return false;
    }
    this.#write(call.key, {
      ...call,
      ...outcome,
      status,
      updatedAtMs: nowMs,
      owner: undefined,
      leaseUntilMs: undefined,
    });
    return true;
  }
}

function copySaga(saga: SagaDocument): SagaDocument {
  return { ...saga, associations: saga.associations.map((association) => ({ ...association })) };
}

function countBy<T>(values: Iterable<T>, key: (value: T) => string): Readonly<Record<string, number>> {
  const counts = new Map<string, number>();
  for (const value of values) {
    const name = key(value);
    counts.set(name, (counts.get(name) ?? 0) + 1);
  }
  return Object.fromEntries(counts);
}

class MemorySagaRepository implements SagaRepository {
  constructor(private readonly memory: Memory) {}

  async findById(id: string, tx?: Tx): Promise<SagaDocument | undefined> {
    const saga = this.memory.data.sagas.get(this.memory.resolve(tx)?.sagas, id);
    return saga === undefined ? undefined : copySaga(saga);
  }

  async findLive(type: string, key: string, value: string, tx?: Tx): Promise<readonly SagaDocument[]> {
    return [...this.memory.data.sagas.values(this.memory.resolve(tx)?.sagas)]
      .filter(
        (saga) =>
          !saga.ended && saga.type === type && saga.associations.some((a) => a.key === key && a.value === value),
      )
      .sort((a, b) => a.createdAtMs - b.createdAtMs || compareIds(a.id, b.id))
      .map(copySaga);
  }

  async insert(saga: SagaDocument, tx?: Tx): Promise<void> {
    const state = this.memory.resolve(tx);
    if (this.memory.data.sagas.get(state?.sagas, saga.id) !== undefined) {
      throw new MessageStoreConflictError(`duplicate key: a saga '${saga.id}' exists`);
    }
    this.#save(saga, state);
  }

  async update(saga: SagaDocument, expectedVersion: number, tx?: Tx): Promise<boolean> {
    const state = this.memory.resolve(tx);
    if (this.memory.data.sagas.get(state?.sagas, saga.id)?.version !== expectedVersion) {
      return false;
    }
    this.#save(saga, state);
    return true;
  }

  async countLiveByType(): Promise<Readonly<Record<string, number>>> {
    return countBy(
      [...this.memory.data.sagas.values()].filter((saga) => !saga.ended),
      (saga) => saga.type,
    );
  }

  #save(saga: SagaDocument, state: Transaction | undefined): void {
    const memory = this.memory;
    const table = memory.data.sagas;
    const key = saga.startKey;
    if (!saga.ended && key !== undefined) {
      for (const other of table.values(state?.sagas)) {
        if (other.id !== saga.id && !other.ended && other.startKey === key) {
          throw new MessageStoreConflictError(`duplicate key: saga start key '${key}' is held by a live saga`);
        }
      }
      if (state === undefined) {
        // Keeping a committed key acquires nothing, even when a transaction staged a handoff.
        // The committed row's new version makes that transaction stale instead.
        const committed = table.get(undefined, saga.id);
        if (committed === undefined || committed.ended || committed.startKey !== key) {
          memory.checkReservation(state, 'saga start key', key);
        }
      } else {
        // The row reservation alone cannot catch two inserts with distinct ids for one start key.
        memory.checkReservation(state, 'sagas', saga.id);
        memory.reserve(state, 'saga start key', key);
      }
    }
    memory.write(table, 'sagas', state?.sagas, state, saga.id, copySaga(saga));
  }
}

function copyDispatch(entry: SagaDispatchDocument): SagaDispatchDocument {
  return { ...entry, headers: { ...entry.headers } };
}

function dispatchPending(entry: SagaDispatchDocument): boolean {
  return entry.dispatchedAtMs === undefined && entry.failedAtMs === undefined;
}

class MemorySagaDispatch implements SagaDispatchStore {
  constructor(private readonly memory: Memory) {}

  async record(entries: readonly SagaDispatchDocument[], tx?: Tx): Promise<void> {
    const memory = this.memory;
    const state = memory.resolve(tx);
    const table = memory.data.dispatch;
    const ids = new Set<string>();
    // Validate the entire batch before writing a prefix, even when called outside a transaction.
    for (const entry of entries) {
      if (entry.kind === 'EVENT') {
        checkOutboxPayload(entry.type, encoder.encode(entry.payload));
      }
      if (ids.has(entry.id) || table.get(state?.dispatch, entry.id) !== undefined) {
        throw new MessageStoreConflictError(`duplicate key: a saga dispatch entry '${entry.id}' exists`);
      }
      if (state !== undefined) {
        memory.checkReservation(state, 'dispatch', entry.id);
      }
      ids.add(entry.id);
    }
    for (const entry of entries) {
      memory.write(table, 'dispatch', state?.dispatch, state, entry.id, copyDispatch(entry));
    }
  }

  async dueSagas(nowMs: number, exceptSagas: readonly string[], limit: number): Promise<readonly string[]> {
    if (!(limit > 0)) {
      return [];
    }
    const excluded = new Set(exceptSagas);
    const heads = new Map<string, SagaDispatchDocument>();
    for (const entry of this.memory.data.dispatch.values()) {
      if (!dispatchPending(entry) || excluded.has(entry.sagaId)) {
        continue;
      }
      const head = heads.get(entry.sagaId);
      if (head === undefined || entry.seq < head.seq) {
        heads.set(entry.sagaId, entry);
      }
    }
    return [...heads.values()]
      .filter((entry) => entry.nextAttemptAtMs === undefined || entry.nextAttemptAtMs <= nowMs)
      .sort((a, b) => a.createdAtMs - b.createdAtMs || compareIds(a.sagaId, b.sagaId))
      .slice(0, limit)
      .map((entry) => entry.sagaId);
  }

  async nextPending(sagaId: string): Promise<SagaDispatchDocument | undefined> {
    let head: SagaDispatchDocument | undefined;
    for (const entry of this.memory.data.dispatch.values()) {
      if (entry.sagaId === sagaId && dispatchPending(entry) && (head === undefined || entry.seq < head.seq)) {
        head = entry;
      }
    }
    return head === undefined ? undefined : copyDispatch(head);
  }

  async markDispatched(id: string, nowMs: number, tx?: Tx): Promise<void> {
    this.#update(id, { dispatchedAtMs: nowMs }, this.memory.resolve(tx));
  }

  async scheduleRetry(id: string, attempts: number, nextAttemptAtMs: number): Promise<void> {
    this.#update(id, { attempts, nextAttemptAtMs });
  }

  async markFailed(id: string, failure: DispatchFailure): Promise<void> {
    const notice = failure.noticeAtMs !== undefined;
    this.#update(id, {
      ...(failure.attempts === undefined ? {} : { attempts: failure.attempts }),
      failedAtMs: failure.failedAtMs,
      failureReason: failure.reason,
      failureMessage: failure.message,
      noticePending: notice ? true : undefined,
      noticeAttempts: notice ? 0 : undefined,
      noticeNextAtMs: failure.noticeAtMs,
    });
  }

  async claimDueNotice(nowMs: number, reserveUntilMs: number): Promise<SagaDispatchDocument | undefined> {
    const due = [...this.memory.data.dispatch.values()]
      .filter(
        (entry) =>
          entry.noticePending === true && (entry.noticeNextAtMs === undefined || entry.noticeNextAtMs <= nowMs),
      )
      .sort((a, b) => (a.noticeNextAtMs ?? -Infinity) - (b.noticeNextAtMs ?? -Infinity) || compareIds(a.id, b.id))[0];
    if (due === undefined) {
      return undefined;
    }
    const claimed = { ...due, noticeNextAtMs: reserveUntilMs };
    this.memory.write(this.memory.data.dispatch, 'dispatch', undefined, undefined, due.id, claimed);
    return copyDispatch(claimed);
  }

  async clearNotice(id: string): Promise<void> {
    this.#update(id, { noticePending: undefined, noticeAttempts: undefined, noticeNextAtMs: undefined });
  }

  async scheduleNoticeRetry(id: string, noticeAttempts: number, nextAtMs: number): Promise<void> {
    this.#update(id, { noticeAttempts, noticeNextAtMs: nextAtMs });
  }

  async claimLease(sagaId: string, owner: string, nowMs: number, untilMs: number): Promise<boolean> {
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the in-memory message store needs a non-empty claim owner');
    }
    const lease = this.memory.data.dispatchLeases.get(undefined, sagaId);
    if (lease !== undefined && lease.untilMs >= nowMs) {
      return false;
    }
    this.#writeLease(sagaId, { owner, untilMs });
    return true;
  }

  async renewLease(sagaId: string, owner: string, untilMs: number): Promise<boolean> {
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the in-memory message store needs a non-empty claim owner');
    }
    if (this.memory.data.dispatchLeases.get(undefined, sagaId)?.owner !== owner) {
      return false;
    }
    this.#writeLease(sagaId, { owner, untilMs });
    return true;
  }

  async releaseLease(sagaId: string, owner: string): Promise<void> {
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the in-memory message store needs a non-empty claim owner');
    }
    if (this.memory.data.dispatchLeases.get(undefined, sagaId)?.owner === owner) {
      this.#writeLease(sagaId, undefined);
    }
  }

  async pending(): Promise<number> {
    return [...this.memory.data.dispatch.values()].filter(dispatchPending).length;
  }

  #update(id: string, change: Partial<SagaDispatchDocument>, state?: Transaction): void {
    const table = this.memory.data.dispatch;
    const entry = table.get(state?.dispatch, id);
    if (entry !== undefined) {
      this.memory.write(table, 'dispatch', state?.dispatch, state, id, { ...entry, ...change });
    }
  }

  #writeLease(id: string, lease: DispatchLease | undefined): void {
    this.memory.write(this.memory.data.dispatchLeases, 'dispatch leases', undefined, undefined, id, lease);
  }
}

class MemoryDeadlines implements DeadlineStore {
  constructor(private readonly memory: Memory) {}

  async insert(deadline: DeadlineDocument, tx?: Tx): Promise<void> {
    const state = this.memory.resolve(tx);
    if (this.memory.data.deadlines.get(state?.deadlines, deadline.id) !== undefined) {
      throw new MessageStoreConflictError(`duplicate key: a deadline '${deadline.id}' exists`);
    }
    this.#write({ ...deadline, correlationId: deadline.correlationId || undefined }, state);
  }

  async findScheduled(id: string, tx?: Tx): Promise<DeadlineDocument | undefined> {
    const deadline = this.memory.data.deadlines.get(this.memory.resolve(tx)?.deadlines, id);
    return deadline?.status === 'SCHEDULED' ? { ...deadline } : undefined;
  }

  async cancel(sagaId: string, deadlineId: string, nowMs: number, tx?: Tx): Promise<void> {
    this.#cancelWhere(sagaId, nowMs, (deadline) => deadline.id === deadlineId, tx);
  }

  async cancelByName(sagaId: string, name: string, nowMs: number, tx?: Tx): Promise<void> {
    this.#cancelWhere(sagaId, nowMs, (deadline) => deadline.name === name, tx);
  }

  async cancelAll(sagaId: string, nowMs: number, tx?: Tx): Promise<void> {
    this.#cancelWhere(sagaId, nowMs, () => true, tx);
  }

  async markFired(id: string, nowMs: number, tx?: Tx): Promise<boolean> {
    const state = this.memory.resolve(tx);
    const deadline = this.memory.data.deadlines.get(state?.deadlines, id);
    if (deadline?.status !== 'SCHEDULED') {
      return false;
    }
    this.#write({ ...deadline, status: 'FIRED', finishedAtMs: nowMs }, state);
    return true;
  }

  async claimDue(owner: string, nowMs: number, claimedUntilMs: number): Promise<DeadlineDocument | undefined> {
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the in-memory message store needs a non-empty claim owner');
    }
    const due = this.#due(nowMs)
      .filter((deadline) => deadline.claimedUntilMs === undefined || deadline.claimedUntilMs < nowMs)
      .sort((a, b) => a.dueAtMs - b.dueAtMs || compareIds(a.id, b.id))[0];
    if (due === undefined) {
      return undefined;
    }
    const claimed = { ...due, claimedBy: owner, claimedUntilMs };
    this.#write(claimed);
    return { ...claimed };
  }

  async countOverdueByName(nowMs: number): Promise<Readonly<Record<string, number>>> {
    return countBy(this.#due(nowMs), (deadline) => deadline.name);
  }

  #due(nowMs: number): DeadlineDocument[] {
    return [...this.memory.data.deadlines.values()].filter(
      (deadline) => deadline.status === 'SCHEDULED' && deadline.dueAtMs <= nowMs,
    );
  }

  #cancelWhere(sagaId: string, nowMs: number, matches: (deadline: DeadlineDocument) => boolean, tx?: Tx): void {
    const state = this.memory.resolve(tx);
    const deadlines = [...this.memory.data.deadlines.values(state?.deadlines)].filter(
      (deadline) => deadline.sagaId === sagaId && deadline.status === 'SCHEDULED' && matches(deadline),
    );
    if (state !== undefined) {
      for (const deadline of deadlines) {
        this.memory.checkReservation(state, 'deadlines', deadline.id);
      }
    }
    for (const deadline of deadlines) {
      this.#write({ ...deadline, status: 'CANCELLED', finishedAtMs: nowMs }, state);
    }
  }

  #write(deadline: DeadlineDocument, state?: Transaction): void {
    this.memory.write(this.memory.data.deadlines, 'deadlines', state?.deadlines, state, deadline.id, deadline);
  }
}

function copyFailure(failure: SagaFailureDocument): SagaFailureDocument {
  return { ...failure, headers: { ...failure.headers } };
}

class MemorySagaFailures implements FailureStore {
  constructor(private readonly memory: Memory) {}

  async find(id: string, tx?: Tx): Promise<SagaFailureDocument | undefined> {
    const state = this.memory.resolve(tx);
    const table = this.memory.data.failures;
    if (state !== undefined && !state.failureReads.has(id)) {
      state.failureReads.set(id, table.rows.get(id)?.version);
    }
    const failure = table.get(state?.failures, id);
    return failure === undefined ? undefined : copyFailure(failure);
  }

  async save(failure: SagaFailureDocument, tx?: Tx): Promise<void> {
    this.#write(failure.id, copyFailure(failure), this.memory.resolve(tx));
  }

  async delete(id: string, tx?: Tx): Promise<boolean> {
    const state = this.memory.resolve(tx);
    if (this.memory.data.failures.get(state?.failures, id) === undefined) {
      return false;
    }
    this.#write(id, undefined, state);
    return true;
  }

  async failedAgain(id: string, error: string, attempts: number, nowMs: number, tx?: Tx): Promise<boolean> {
    const state = this.memory.resolve(tx);
    const failure = this.memory.data.failures.get(state?.failures, id);
    if (failure === undefined) {
      return false;
    }
    this.#write(id, { ...failure, error, attempts: failure.attempts + attempts, lastFailedAtMs: nowMs }, state);
    return true;
  }

  async list(sagaType?: string, tx?: Tx): Promise<readonly SagaFailureDocument[]> {
    return [...this.memory.data.failures.values(this.memory.resolve(tx)?.failures)]
      .filter((failure) => sagaType === undefined || failure.sagaType === sagaType)
      .sort((a, b) => a.lastFailedAtMs - b.lastFailedAtMs || compareIds(a.id, b.id))
      .map(copyFailure);
  }

  #write(id: string, failure: SagaFailureDocument | undefined, state: Transaction | undefined): void {
    const table = this.memory.data.failures;
    // A transactional find guards the subsequent write, even if a plain mutation slipped between them.
    if (state?.failureReads.has(id) && state.failureReads.get(id) !== table.rows.get(id)?.version) {
      state.doomed = true;
      throw new MessageStoreConflictError(`write conflict: failures record '${id}' changed since it was read`);
    }
    this.memory.write(table, 'failures', state?.failures, state, id, failure);
  }
}

class MemorySagaMarkers implements SagaMarkerStore {
  constructor(private readonly memory: Memory) {}

  async exists(id: string, tx?: Tx): Promise<boolean> {
    return this.memory.data.processed.get(this.memory.resolve(tx)?.processed, id) !== undefined;
  }

  async insert(id: string, type: string, nowMs: number, tx?: Tx): Promise<void> {
    if (!this.memory.recordMarker({ id, type, processedAtMs: nowMs }, this.memory.resolve(tx))) {
      throw new MessageStoreConflictError(`duplicate key: a processed marker '${id}' exists`);
    }
  }
}

/** @internal Copies of the committed saga records of a `MemoryStore`, each in insertion order. */
export interface MemorySagaRecords {
  sagas(): SagaDocument[];
  dispatch(): SagaDispatchDocument[];
  scheduledDeadlines(): DeadlineDocument[];
}

let readSagaRecords: (store: MemoryStore<unknown>) => MemorySagaRecords;

/** @internal What the saga fixture reads; the package root does not export it. */
export function memorySagaRecords(store: MemoryStore<unknown>): MemorySagaRecords {
  return readSagaRecords(store);
}

/** The in-memory message store: see the module comment. */
export class MemoryStore<Inner = never> implements MessageStore<Inner>, StoreLifecycle {
  static {
    readSagaRecords = (store) => {
      const data = store.#memory.data;
      return {
        sagas: () => [...data.sagas.values()].map(copySaga),
        dispatch: () => [...data.dispatch.values()].map(copyDispatch),
        scheduledDeadlines: () =>
          [...data.deadlines.values()]
            .filter((deadline) => deadline.status === 'SCHEDULED')
            .map((deadline) => ({ ...deadline })),
      };
    };
  }

  readonly name = NAME;
  readonly outbox: OutboxStore;
  readonly processed: ProcessedStore;
  readonly deadLetters: DeadLetterStore;
  readonly control: ProcessorControlStore;
  readonly external: ExternalCallStore;
  readonly sagas: SagaStores;
  readonly #memory: Memory;

  /** `clock` is the application's clock in epoch milliseconds (the wall clock by default). */
  constructor(options: { readonly clock?: () => number } = {}) {
    this.#memory = new Memory(options.clock);
    this.outbox = trackStorePort(new MemoryOutbox(this.#memory));
    this.processed = trackStorePort(new MemoryProcessed(this.#memory));
    this.deadLetters = trackStorePort(new MemoryDeadLetters(this.#memory));
    this.control = trackStorePort(new MemoryProcessorControl(this.#memory));
    this.external = trackStorePort(new MemoryExternalCalls(this.#memory));
    this.sagas = {
      sagas: trackStorePort(new MemorySagaRepository(this.#memory)),
      dispatch: trackStorePort(new MemorySagaDispatch(this.#memory)),
      deadlines: trackStorePort(new MemoryDeadlines(this.#memory)),
      failures: trackStorePort(new MemorySagaFailures(this.#memory)),
      markers: trackStorePort(new MemorySagaMarkers(this.#memory)),
    };
  }

  transaction<Result>(body: (tx: Tx<Inner>) => Promise<Result>): Promise<Result> {
    return this.#memory.transaction(body);
  }

  async begin(): Promise<Tx<Inner>> {
    return trackStoreOperation(() => this.#memory.begin<Inner>());
  }

  async commit(tx: Tx<Inner>): Promise<void> {
    trackStoreOperation(() => this.#memory.commit(tx));
  }

  async rollback(tx: Tx<Inner>): Promise<void> {
    trackStoreOperation(() => this.#memory.rollback(tx));
  }

  plain(): Tx<Inner> {
    return NO_TRANSACTION;
  }

  useClock(clock: () => number): void {
    this.#memory.clock = clock;
  }

  async initSchema(): Promise<void> {
    // The in-memory store prepares nothing.
  }

  async checkSchema(): Promise<void> {
    // The in-memory store needs nothing checked.
  }

  /** Runs nothing: it waits until the application ends, as the lifecycle's background work does. */
  async background(signal: AbortSignal): Promise<void> {
    if (signal.aborted) {
      return;
    }
    await new Promise<void>((resolve) => {
      signal.addEventListener('abort', () => resolve(), { once: true });
    });
  }
}

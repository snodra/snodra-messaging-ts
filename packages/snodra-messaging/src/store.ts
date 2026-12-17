/**
 * The message store: everything the library keeps in the service's own database, behind one
 * interface per collection, with one add-on per database implementing all of them
 * (`MessageStore`). The outbox and the processed events join the service's transaction (`Tx`), so
 * they commit or roll back with the service's own writes.
 *
 * - **The transaction is the service's.** `store.transaction(body)` begins one (or joins the one
 *   already bound), binds it to the current context, commits on a clean exit and rolls back on an
 *   exception. A low-level operation that takes `tx` joins the transaction it is given, else the
 *   bound one, else runs in a short transaction of its own. `plain()` is what a read or a write
 *   outside any transaction uses.
 * - **Payloads** cross these interfaces as JSON bytes, never as a database's own document format;
 *   every store refuses the same inputs (`checkOutboxPayload`, `MAX_PAYLOAD_DEPTH`).
 * - **Times** are epoch milliseconds. A time a store stamps itself (an entry's sending, a lease) is
 *   the application's clock, never the database's, so a lease means the same on every instance
 *   whatever the database's clock says.
 * - **The ports are frozen at level 2**, so a third-party add-on compiles once. The dead letters,
 *   the processor control, the external calls and the sagas are declared with their operations and
 *   throw `MessageStoreUnsupportedError(<port>)` until the level that gives them behaviour.
 */

import { SnodraError, type StableCode } from './errors.js';
import type { ProcessedMarker, ReplayRange } from './eventstore.js';

export { currentTransaction, runInTransaction } from './internal/transaction.js';

/**
 * One transaction of the store, opaque to the caller, or `NO_TRANSACTION` for none. `inner` is the
 * add-on's own transaction object; the core only carries it. A transaction that has ended counts
 * as none: a write with it commits at once, as the reference store does.
 */
export interface Tx<Inner = unknown> {
  /** The add-on's own transaction object, or `undefined` for none. */
  readonly inner: Inner | undefined;
  /** Whether this is no transaction. */
  readonly isNone: boolean;
}

/**
 * No transaction: what reads and writes outside one use, and what `Transactions.plain()` hands
 * out. One frozen value, so a caller cannot bind something else by mutating it.
 */
export const NO_TRANSACTION: Tx<never> = Object.freeze({ inner: undefined, isNone: true });

/**
 * Starting, committing and abandoning a transaction, and the transaction a context binds.
 * `MessageStore` is this and the six ports.
 */
export interface Transactions<Inner = unknown> {
  /**
   * Runs `body` in a transaction: one this store begins and binds to the current context, or the
   * one already bound (a nested call joins it rather than opening a second). It commits when
   * `body` resolves and rolls back when it throws, and returns or rethrows what `body` did.
   */
  transaction<Result>(body: (tx: Tx<Inner>) => Promise<Result>): Promise<Result>;
  /** A transaction, held by the caller until it commits or rolls back. */
  begin(): Promise<Tx<Inner>>;
  /**
   * Commits what `tx` wrote, all or nothing: `MessageStoreConflictError` when another writer got
   * to one of its records first. Ends the transaction either way.
   */
  commit(tx: Tx<Inner>): Promise<void>;
  /** Abandons `tx`'s writes; never fails. */
  rollback(tx: Tx<Inner>): Promise<void>;
  /** No transaction: what a read or a write outside any transaction uses. */
  plain(): Tx<Inner>;
}

/** One event in the outbox. */
export interface OutboxEntry {
  /** The event's id (its `id` header). */
  readonly id: string;
  /** The event's wire type name. */
  readonly type: string;
  /** The event's order key; `undefined` for none. */
  readonly key: string | undefined;
  /**
   * The headers the entry keeps in the outbox: the `correlationId`, the `userId` and, when the work
   * that published the event carried one, the `traceparent`. The relay adds `type`, `id`,
   * `timestamp` and `source` from the entry, so a store never holds a stale copy of them.
   */
  readonly headers: Readonly<Record<string, string>>;
  /**
   * The event as JSON: a JSON object whose integers fit in ±(2^53 - 1), at most
   * `MAX_PAYLOAD_DEPTH` deep. A store refuses every other payload with
   * `MessageStoreInvalidMessageError` (`checkOutboxPayload`).
   */
  readonly payload: Uint8Array;
  /** When the publishing instance created the entry (the application's clock). */
  readonly createdAtMs: number;
  /**
   * The appending instance's counter: it breaks `createdAtMs` ties, so per-key order holds for
   * what one instance publishes.
   */
  readonly seq: number;
  /** The relay's failed sends so far. */
  readonly attempts: number;
}

/**
 * The outbox: events appended in the service's transaction, relayed by whichever instance claims
 * them. An entry is *pending* until it is sent or failed. A claim holds the entries under a lease,
 * so two instances relaying one outbox never both hold an entry, and a crashed instance's entries
 * are claimed again once its lease has passed.
 */
export interface OutboxStore {
  /**
   * Appends `entry` in `tx` (by default the bound transaction): rolled back with it. A payload the
   * outbox contract refuses is `MessageStoreInvalidMessageError` and nothing is appended; an id
   * that exists is a `MessageStoreConflictError`.
   */
  append(entry: OutboxEntry, tx?: Tx): Promise<void>;
  /** Appends `entry` on its own, outside any transaction, and wakes the relay. */
  appendNow(entry: OutboxEntry): Promise<void>;
  /**
   * At most `limit` pending entries, now held by `owner` for `leaseMs` from the application's
   * clock: those nobody holds, those whose holder's lease has passed, and those `owner` holds
   * already (its lease renewed); never an entry another owner holds. `owner` must not be empty: an
   * empty owner is the store's mark for "nobody holds this entry". Each is returned as appended,
   * with its attempts so far. `(createdAtMs, seq)` is the order.
   */
  claim(owner: string, leaseMs: number, limit: number): Promise<readonly OutboxEntry[]>;
  /** The entries were sent: never claimed again, purged after the retention. */
  markSent(ids: readonly string[]): Promise<void>;
  /**
   * Counts a failed send that will be retried: `attempts + 1`; the entry stays pending and held by
   * its owner until the lease passes. `error` is for diagnosis; a store may keep it or not.
   */
  markAttemptFailed(id: string, error: string): Promise<void>;
  /**
   * Gives the entry up (out of attempts, or a failure no retry cures): `attempts + 1`, never
   * claimed again, never purged. `error` is for diagnosis; a store may keep it or not.
   */
  markFailed(id: string, error: string): Promise<void>;
  /** Removes the entries sent before `sentBeforeMs`; how many. */
  purge(sentBeforeMs: number): Promise<number>;
  /** How many entries are pending (neither sent nor failed), held or not. */
  pending(): Promise<number>;
  /** The `createdAtMs` of the oldest pending entry (held or not); `undefined` when none. */
  oldestPending(): Promise<number | undefined>;
  /**
   * Registers `wake`, called each time an append commits (on its own, or with its transaction), so
   * the relay publishes at once instead of at its next poll. Returns the unsubscribe, safe to call
   * more than once. A store that cannot tell registers nothing and returns a no-op; the relay then
   * polls. `wake` must return at once.
   */
  onAppend(wake: () => void): () => void;
}

/** The marker-recording port alone: what the event-store kit needs. */
export interface ProcessedEvents {
  /**
   * Records `marker` in `tx` (by default the bound transaction): `false` when it is recorded
   * already. A redelivered event is skipped because its marker is there.
   */
  record(marker: ProcessedMarker, tx?: Tx): Promise<boolean>;
}

/**
 * The processed-event markers: the ids of the events a handler has handled, recorded in its
 * transaction, so a redelivered event is skipped (at-least-once delivery, exactly-once effects). A
 * marker also records when it was handled (the retention counts from it); a marker of a delivered
 * event carries its processor, source, segment and position, so a reset deletes exactly the markers
 * of its replay range, while every other marker leaves them undefined and is never deleted by a
 * reset.
 */
export interface ProcessedStore extends ProcessedEvents {
  /** Whether a marker with `id` is committed. A marker recorded in a transaction is not visible yet. */
  exists(id: string): Promise<boolean>;
  /**
   * Deletes the markers of `processor` in `ranges` (a range's source and segment, a position in
   * `[start, until)` in the event store's order) and nothing else; how many. Markers without a
   * position are never deleted. Runs outside any transaction.
   */
  deleteMarkers(processor: string, ranges: readonly ReplayRange[]): Promise<number>;
  /** Removes the markers processed before `beforeMs`; how many. */
  purge(beforeMs: number): Promise<number>;
}

/** Why a record was parked as a dead letter. */
export type DeadLetterReason = 'HANDLER_FAILED' | 'SEQUENCED' | 'INVALID';

/** A letter's error: `type` is the error variant's name, `message` cut to `MAX_ERROR_MESSAGE_CHARS`. */
export interface DeadLetterError {
  readonly type: string;
  readonly message: string;
}

/** Whether `park` inserted the letter or found it parked already (a redelivery). */
export type Parked = 'new' | 'already';

/** The most characters of a dead letter's `error.message`. */
export const MAX_ERROR_MESSAGE_CHARS = 2000;

/** A letter's id: `<processor>:<source>:<segment>:<position>`. */
export function letterId(processor: string, source: string, segment: string, position: string): string {
  return `${processor}:${source}:${segment}:${position}`;
}

/** One parked record. */
export interface DeadLetter {
  /** `letterId(processor, source, segment, position)`, so parking a redelivered record finds the first letter. */
  readonly id: string;
  readonly processor: string;
  /** The source the record was read from. */
  readonly source: string;
  /** The record's segment in it. */
  readonly segment: string;
  /** The record's position in the segment. */
  readonly position: string;
  /** The record's key; `undefined` when it had none. */
  readonly key: string | undefined;
  /** The record's `id` header; `undefined` when it had none. */
  readonly eventId: string | undefined;
  /** The record's `type` header; `undefined` when it had none. */
  readonly eventType: string | undefined;
  /** Every record header. */
  readonly headers: Readonly<Record<string, string>>;
  /** The record's value, byte for byte. */
  readonly payload: Uint8Array;
  readonly reason: DeadLetterReason;
  readonly error: DeadLetterError;
  /** For a `SEQUENCED` letter, the key's head letter when it was parked (display only). */
  readonly blockedBy: string | undefined;
  readonly attempts: number;
  /** The application's clock. */
  readonly parkedAtMs: number;
  readonly lastAttemptAtMs: number;
  readonly expireAtMs: number;
  readonly replay: boolean;
}

/** What `DeadLetterStore.summaries` reads of a letter. */
export interface DeadLetterSummary {
  readonly id: string;
  readonly key: string | undefined;
  readonly position: string;
  readonly reason: DeadLetterReason;
  readonly parkedAtMs: number;
}

/**
 * The dead letters (level 3): what exhausted its attempts. Every operation is a write of its own,
 * outside any transaction, but a retry's `deleteIn`.
 */
export interface DeadLetterStore {
  /** Inserts `letter`; `'already'` when a letter of that id exists (a redelivery). */
  park(letter: DeadLetter): Promise<Parked>;
  /**
   * The id of the head letter of `(processor, key)`: the earliest position among its letters that
   * are not `INVALID` (then the lowest id); `undefined` when there is none.
   */
  head(processor: string, key: string): Promise<string | undefined>;
  /**
   * The id of the earliest letter of `(processor, key)` at a position before `position` that is not
   * `INVALID`. Positions are compared within their kind.
   */
  earlier(processor: string, key: string, position: string): Promise<string | undefined>;
  /** The keys with a letter (not `INVALID`) of `processor` on the given segments of `source`; each key once. */
  parkedKeys(processor: string, source: string, segments: readonly string[]): Promise<ReadonlySet<string>>;
  /** The letter, or `undefined` when there is none. */
  get(id: string): Promise<DeadLetter | undefined>;
  /** Letters by `parkedAtMs`, then id, every processor's when `processor` is absent, at most `limit` when given. */
  list(processor?: string, limit?: number): Promise<readonly DeadLetter[]>;
  /** Every letter of `processor`, without its record, by position as `head` orders them, then id. */
  summaries(processor: string): Promise<readonly DeadLetterSummary[]>;
  /** How many letters there are; every processor's when `processor` is absent. */
  count(processor?: string): Promise<number>;
  /** Deletes the letter; `false` when there was none. */
  delete(id: string): Promise<boolean>;
  /**
   * Deletes the letter in `tx`: a retry's transaction, which commits with the record's marker and
   * its handlers' effects or not at all. `false` when there was none.
   */
  deleteIn(id: string, tx?: Tx): Promise<boolean>;
  /**
   * Records that a retry failed again: `attempts + 1`, the error, the last attempt at `nowMs`, the
   * reason `HANDLER_FAILED` and no `blockedBy` any more. `false` when the letter is gone.
   */
  recordFailure(id: string, error: DeadLetterError, nowMs: number): Promise<boolean>;
}

/** The kind of a reset's control operation, the only kind there is. */
export const RESET_KIND = 'reset';

/** The lock of a reset: held until `leaseUntilMs` unless renewed; `preparedAtMs` is the first prepare's time. */
export interface ControlOperation {
  readonly id: string;
  /** `RESET_KIND` for a reset, the only kind there is. */
  readonly kind: string;
  readonly leaseUntilMs: number;
  readonly preparedAtMs: number;
}

/**
 * One processor's control state; a processor the store knows nothing of is not paused, not locked
 * and not replaying.
 */
export interface ProcessorControlState {
  readonly processor: string;
  readonly paused: boolean;
  readonly pausedAtMs: number | undefined;
  /** The control id of the request that paused it, or `local`. */
  readonly pausedBy: string | undefined;
  /** The reset holding the processor's lock. */
  readonly operation: ControlOperation | undefined;
  /** The open replay ranges. */
  readonly replay: readonly ReplayRange[];
  readonly updatedAtMs: number | undefined;
}

/** What `ProcessorControlStore.lock` reports. */
export interface Locked {
  /** The operation holds (or renewed) the lock. */
  readonly taken: boolean;
  /** The other operation holding the lock when `taken` is false. */
  readonly holder: ControlOperation | undefined;
}

/**
 * The processors' control state (level 3): per processor its pause, its reset lock and its replay
 * ranges, the source of truth of all three. Every operation is a write of its own, outside any
 * transaction; the times are the caller's clock.
 */
export interface ProcessorControlStore {
  /** The state of `processor`; the zero state when the store has none. */
  get(processor: string): Promise<ProcessorControlState>;
  /** Pauses (by the control id, or `local`) or resumes `processor`, idempotently; a resume clears the pause. */
  setPaused(processor: string, paused: boolean, by: string, nowMs: number): Promise<void>;
  /**
   * Takes the lock of `processor` for `operation` until `leaseUntilMs`, atomically: when nothing
   * holds it or the holder's lease has passed (`leaseUntilMs <= nowMs`); a renewal (the operation
   * holds it already) moves the lease only. Names the holder when another holds it.
   */
  lock(processor: string, operation: string, leaseUntilMs: number, nowMs: number): Promise<Locked>;
  /** Moves the lease of `operation`; `false` when it does not hold the lock. */
  extend(processor: string, operation: string, leaseUntilMs: number, nowMs: number): Promise<boolean>;
  /** Clears the lock when `operation` holds it (never another operation's); `false` when it did not. */
  release(processor: string, operation: string, nowMs: number): Promise<boolean>;
  /** Clears the lock when `operation` holds it and its lease has passed at `nowMs`; `false` otherwise. */
  expire(processor: string, operation: string, nowMs: number): Promise<boolean>;
  /** Replaces the replay ranges of `processor`. */
  setReplay(processor: string, ranges: readonly ReplayRange[], nowMs: number): Promise<void>;
  /** Removes that exact range from the replay ranges of `processor`; `false` when it was not there. */
  removeRange(processor: string, replayRange: ReplayRange, nowMs: number): Promise<boolean>;
}

/** Where an external call stands; the values are the stored names. */
export type ExternalCallStatus = 'IN_PROGRESS' | 'SUCCEEDED' | 'FAILED' | 'UNKNOWN';

/** The record of one idempotent external call. */
export interface ExternalCall {
  readonly key: string;
  readonly status: ExternalCallStatus;
  /** The JSON text of the handler's reply. */
  readonly reply: string | undefined;
  /** The JSON text of a failed call's error. */
  readonly error: string | undefined;
  readonly attempts: number;
  readonly updatedAtMs: number;
  readonly leaseUntilMs: number | undefined;
  /** The running call's random token. */
  readonly owner: string | undefined;
}

/**
 * The records of idempotent external calls (level 4), keyed by their idempotency key. Every
 * operation is a write of its own, outside any transaction (a rolled-back handler never forgets a
 * call that happened); the times are the caller's clock. Every write after `insert` matches the
 * record a call owns or the one it read, so a call whose lease ran out never overwrites the record
 * of the call that took it over.
 */
export interface ExternalCallStore {
  /** Inserts `call`; `false` when a record of its key exists. */
  insert(call: ExternalCall): Promise<boolean>;
  /** The record of `key`, or `undefined` when there is none. */
  find(key: string): Promise<ExternalCall | undefined>;
  /** Takes the lapsed call `seen` over for `owner` when the record is still `seen`; the record as written, else `undefined`. */
  takeOver(seen: ExternalCall, owner: string, leaseUntilMs: number, nowMs: number): Promise<ExternalCall | undefined>;
  /** Gives the lapsed call `seen` up as `UNKNOWN` when the record is still `seen`. */
  expire(seen: ExternalCall, nowMs: number): Promise<boolean>;
  /** Settles the record `owner` owns as `SUCCEEDED` with `reply`. */
  succeed(key: string, owner: string, reply: string, nowMs: number): Promise<boolean>;
  /** Settles the record `owner` owns as `FAILED` with `error`. */
  fail(key: string, owner: string, error: string, nowMs: number): Promise<boolean>;
  /** Settles the record `owner` owns as `UNKNOWN`. */
  markUnknown(key: string, owner: string, nowMs: number): Promise<boolean>;
  /** Deletes the record `owner` owns (a retryable failure: the next call begins afresh). */
  reset(key: string, owner: string): Promise<boolean>;
}

/** An association `key = value` of a saga instance. */
export interface Association {
  readonly key: string;
  readonly value: string;
}

/**
 * One saga instance. `state` is the saga object as JSON text; `version` is the optimistic version
 * every write checks (0 at creation, +1 per write). While `ended` is false the instance is live:
 * its associations route events to it and its `startKey` (`<type>|<key>=<value>`, absent for
 * `forceNew` instances) is unique.
 */
export interface SagaDocument {
  readonly id: string;
  readonly type: string;
  /** The saga object as JSON text. */
  readonly state: string;
  readonly associations: readonly Association[];
  readonly startKey: string | undefined;
  readonly ended: boolean;
  readonly endedAtMs: number | undefined;
  readonly version: number;
  readonly createdAtMs: number;
  readonly updatedAtMs: number;
}

/** The sagas (level 4). */
export interface SagaRepository {
  /** The instance, or `undefined` when there is none. */
  findById(sagaId: string, tx?: Tx): Promise<SagaDocument | undefined>;
  /**
   * The live (not ended) instances of `type` associated with `key = value`, oldest first: by
   * `createdAtMs`, then id.
   */
  findLive(type: string, key: string, value: string, tx?: Tx): Promise<readonly SagaDocument[]>;
  /** Inserts a new instance; `MessageStoreConflictError` when its `startKey` is held by a live instance. */
  insert(saga: SagaDocument, tx?: Tx): Promise<void>;
  /** Replaces the stored instance by `saga` when the stored version is `expectedVersion`; `false` when it is not. */
  update(saga: SagaDocument, expectedVersion: number, tx?: Tx): Promise<boolean>;
  /** How many live instances there are per saga type; a type without one is absent. */
  countLiveByType(): Promise<Readonly<Record<string, number>>>;
}

/** Whether a saga dispatch entry is a command (through the hub or the service's own handler) or an event (through the outbox). */
export type DispatchKind = 'COMMAND' | 'EVENT';

/** Why a saga command failed, stored by name. */
export type FailureReason = 'NO_HANDLER' | 'DENIED' | 'INVALID' | 'FAILED' | 'UNKNOWN_OUTCOME' | 'EXHAUSTED';

/**
 * One command or event a saga recorded in its transaction, waiting in the saga-side outbox. `seq`
 * orders the entries of one saga (`version * 1000 + index`); the id `<sagaId>:<seq>` is the
 * command's idempotency key. A command given up on carries its outcome; `noticePending` stays true
 * until the failure notice was delivered locally.
 */
export interface SagaDispatchDocument {
  readonly id: string;
  readonly sagaId: string;
  readonly seq: number;
  readonly kind: DispatchKind;
  readonly type: string;
  /** The command or event payload as JSON text. */
  readonly payload: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly routingKey: string | undefined;
  readonly createdAtMs: number;
  readonly dispatchedAtMs: number | undefined;
  readonly attempts: number;
  readonly nextAttemptAtMs: number | undefined;
  readonly failedAtMs: number | undefined;
  readonly failureReason: FailureReason | undefined;
  readonly failureMessage: string | undefined;
  readonly noticePending: boolean | undefined;
  readonly noticeAttempts: number | undefined;
  readonly noticeNextAtMs: number | undefined;
}

/**
 * How the dispatch relay gives an entry up: the time, the reason and the message, with the attempt
 * count when given, and a pending failure notice due at `noticeAtMs` when given.
 */
export interface DispatchFailure {
  readonly attempts: number | undefined;
  readonly reason: FailureReason;
  readonly message: string;
  readonly failedAtMs: number;
  readonly noticeAtMs: number | undefined;
}

/**
 * The saga-side outbox and its per-saga dispatch leases (level 4). The runtime records what a saga
 * sends in the saga's transaction; the dispatch relay works through it. An entry is pending until
 * it is dispatched or failed. Every relay operation is a write of its own, outside any transaction,
 * but `markDispatched`, which joins the transaction the relay appends the event to the outbox in.
 */
export interface SagaDispatchStore {
  /** Records `entries` in `tx`. An `EVENT` entry whose payload the outbox would refuse is refused too. */
  record(entries: readonly SagaDispatchDocument[], tx?: Tx): Promise<void>;
  /**
   * The ids of the sagas whose first pending entry (lowest `seq`) is due, oldest first pending
   * entry first (its `createdAtMs`, then the saga id), at most `limit`, leaving out `exceptSagas`.
   */
  dueSagas(nowMs: number, exceptSagas: readonly string[], limit: number): Promise<readonly string[]>;
  /** The first pending entry of `sagaId` (lowest `seq`), due or not; `undefined` when there is none. */
  nextPending(sagaId: string): Promise<SagaDispatchDocument | undefined>;
  /** Records the entry dispatched at `nowMs`, in `tx` (an event: with its outbox append). */
  markDispatched(entryId: string, nowMs: number, tx?: Tx): Promise<void>;
  /** Records a transient failure: the attempt count and the next attempt. */
  scheduleRetry(entryId: string, attempts: number, nextAttemptAtMs: number): Promise<void>;
  /** Gives the entry up: see `DispatchFailure`. */
  markFailed(entryId: string, failure: DispatchFailure): Promise<void>;
  /**
   * Claims the pending failure notice due first, moving its next attempt to `reserveUntilMs` (which
   * reserves it for the caller), atomically; the entry as claimed, else `undefined`.
   */
  claimDueNotice(nowMs: number, reserveUntilMs: number): Promise<SagaDispatchDocument | undefined>;
  /** Records that the failure notice was delivered (or given up): no notice is pending any more. */
  clearNotice(entryId: string): Promise<void>;
  /** Records that a delivery of the notice failed: the attempt count and the next try. */
  scheduleNoticeRetry(entryId: string, noticeAttempts: number, nextAtMs: number): Promise<void>;
  /** Takes the dispatch lease of `sagaId` for `owner` until `untilMs`, when nobody holds it or its lease has passed. */
  claimLease(sagaId: string, owner: string, nowMs: number, untilMs: number): Promise<boolean>;
  /** Moves the lease `owner` holds to `untilMs`; `false` when it holds it no longer. */
  renewLease(sagaId: string, owner: string, untilMs: number): Promise<boolean>;
  /** Lets go of the lease when `owner` holds it. */
  releaseLease(sagaId: string, owner: string): Promise<void>;
  /** How many entries are pending. */
  pending(): Promise<number>;
}

/** The lifecycle of a deadline; the values are the stored names. */
export type DeadlineStatus = 'SCHEDULED' | 'FIRED' | 'CANCELLED';

/**
 * A deadline of a saga instance. `payload` is the JSON text of the payload and `payloadType` its
 * type name, both absent when there is none. A scheduler claims a due deadline with `claimedBy` and
 * `claimedUntilMs` (a lease: an expired one lets it fire again); `finishedAtMs` is set when it is
 * `FIRED` or `CANCELLED`.
 */
export interface DeadlineDocument {
  readonly id: string;
  readonly sagaType: string;
  readonly sagaId: string;
  readonly name: string;
  /** The payload as JSON text; `undefined` when there is none. */
  readonly payload: string | undefined;
  readonly payloadType: string | undefined;
  readonly dueAtMs: number;
  readonly status: DeadlineStatus;
  readonly claimedBy: string | undefined;
  readonly claimedUntilMs: number | undefined;
  readonly finishedAtMs: number | undefined;
  /** The correlation id of the message that scheduled it. */
  readonly correlationId: string | undefined;
}

/** The deadlines and their scheduler (level 4). */
export interface DeadlineStore {
  /** Inserts `deadline`. */
  insert(deadline: DeadlineDocument, tx?: Tx): Promise<void>;
  /** The deadline when it is still `SCHEDULED`, else `undefined`. */
  findScheduled(deadlineId: string, tx?: Tx): Promise<DeadlineDocument | undefined>;
  /** Cancels the `SCHEDULED` deadline `deadlineId` of `sagaId`; no effect on any other. */
  cancel(sagaId: string, deadlineId: string, nowMs: number, tx?: Tx): Promise<void>;
  /** Cancels the `SCHEDULED` deadlines of `sagaId` named `name`. */
  cancelByName(sagaId: string, name: string, nowMs: number, tx?: Tx): Promise<void>;
  /** Cancels every `SCHEDULED` deadline of `sagaId`. */
  cancelAll(sagaId: string, nowMs: number, tx?: Tx): Promise<void>;
  /** Sets the `SCHEDULED` deadline `deadlineId` to `FIRED`; `false` when it was not `SCHEDULED`. */
  markFired(deadlineId: string, nowMs: number, tx?: Tx): Promise<boolean>;
  /**
   * Claims the `SCHEDULED` deadline due first (`dueAtMs <= nowMs`) that nobody holds or whose claim
   * has passed, for `owner` until `claimedUntilMs`, atomically. Runs outside any transaction;
   * `undefined` when nothing is due.
   */
  claimDue(owner: string, nowMs: number, claimedUntilMs: number): Promise<DeadlineDocument | undefined>;
  /** How many `SCHEDULED` deadlines are due per name, claimed or not; a name without one is absent. */
  countOverdueByName(nowMs: number): Promise<Readonly<Record<string, number>>>;
}

/** A saga event that failed all its attempts, parked in `saga_failures`. */
export interface SagaFailureDocument {
  readonly id: string;
  readonly sagaType: string;
  readonly eventId: string;
  readonly eventType: string;
  readonly payload: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly error: string;
  readonly attempts: number;
  readonly firstFailedAtMs: number;
  readonly lastFailedAtMs: number;
}

/** The parked saga events (level 4). */
export interface FailureStore {
  /** The failure, or `undefined` when there is none. */
  find(failureId: string, tx?: Tx): Promise<SagaFailureDocument | undefined>;
  /** Inserts or replaces the failure with that id. */
  save(failure: SagaFailureDocument, tx?: Tx): Promise<void>;
  /** Deletes the failure; `false` when there was none. */
  delete(failureId: string, tx?: Tx): Promise<boolean>;
  /**
   * Records that a retry of the failure failed again: the attempt count grows by `attempts`, the
   * error and the last failure time are replaced. It never inserts: `false` when the failure no
   * longer exists, so the bookkeeping of a failed retry cannot bring a discarded failure back.
   */
  failedAgain(failureId: string, error: string, attempts: number, nowMs: number, tx?: Tx): Promise<boolean>;
  /** The failures of `sagaType` (every type when absent), oldest last failure first. */
  list(sagaType?: string, tx?: Tx): Promise<readonly SagaFailureDocument[]>;
}

/** The exactly-once markers of the saga stage: processed-event ids `saga:<sagaType>:<eventId>`. */
export interface SagaMarkerStore {
  /** Whether the marker is recorded. */
  exists(markerId: string, tx?: Tx): Promise<boolean>;
  /** Inserts the marker; `MessageStoreConflictError` when it exists. */
  insert(markerId: string, type: string, nowMs: number, tx?: Tx): Promise<void>;
}

/** The saga ports (level 4), all in the store's transactions. */
export interface SagaStores {
  /** The sagas themselves. */
  readonly sagas: SagaRepository;
  /** The saga-side outbox and its leases. */
  readonly dispatch: SagaDispatchStore;
  /** The deadlines and their scheduler. */
  readonly deadlines: DeadlineStore;
  /** The parked saga events. */
  readonly failures: FailureStore;
  /** The exactly-once markers of the saga stage. */
  readonly markers: SagaMarkerStore;
}

/**
 * The retentions of a message store that guard a lease of the core: a record purged while its
 * lease still holds it is lost to its holder. Both are in milliseconds.
 */
export interface StoreRetentions {
  /** `SNODRA_EXTERNAL_CALLS_RETENTION_MS`: longer than `SNODRA_EXTERNAL_CALLS_LEASE_MS`. */
  readonly externalCalls: number;
  /** `SNODRA_SAGAS_DISPATCH_RETENTION_MS`: longer than `SNODRA_SAGAS_RELAY_LEASE_MS`. */
  readonly sagasDispatch: number;
}

/**
 * A message-store add-on: every store the library uses in the service's own database, sharing one
 * transaction. `App.start` hands the store the application's clock, prepares its schema or checks
 * it, and then starts what it runs in the background, when it also implements `StoreLifecycle`.
 */
export interface MessageStore<Inner = unknown> extends Transactions<Inner> {
  /**
   * The retentions that guard leases of the core, when the store reports them: the app refuses a
   * retention not longer than the lease it guards, naming both settings.
   */
  retentions?(): StoreRetentions;
  /** The add-on's name (`mongo`, `postgres`, `mysql`, `memory` or a third party's), for logs and errors. */
  readonly name: string;
  /** The events appended in the service's transaction and relayed afterwards. */
  readonly outbox: OutboxStore;
  /** The processed-event markers, the marker of a delivered event included. */
  readonly processed: ProcessedStore;
  /** What exhausted its attempts (level 3). */
  readonly deadLetters: DeadLetterStore;
  /** The processors' pause, reset lock and replay ranges (level 3). */
  readonly control: ProcessorControlStore;
  /** The idempotency records of external calls (level 4). */
  readonly external: ExternalCallStore;
  /** The saga ports (level 4). */
  readonly sagas: SagaStores;
}

/**
 * What a message store may implement besides `MessageStore`: the application calls these around
 * the store's life, and the six ports stay as they are, so a third-party add-on compiles against
 * `MessageStore` alone. A store that does not implement it is used as it is.
 */
export interface StoreLifecycle {
  /**
   * The application's clock: what the store stamps the times it sets itself with (an outbox
   * entry's sending, a claim's lease). The clock must not call the store.
   */
  useClock(clock: () => number): void;
  /** Prepares what the store needs in its database, idempotently: indexes, tables, nothing (memory). */
  initSchema(): Promise<void>;
  /** Fails unless the database has what the store needs, when the service applies the schema itself. */
  checkSchema(): Promise<void>;
  /** What the store runs on its own while the app runs, until `signal` aborts. */
  background(signal: AbortSignal): Promise<void>;
}

/** Whether `store` also implements `StoreLifecycle`. */
export function isStoreLifecycle(store: MessageStore): store is MessageStore & StoreLifecycle {
  const candidate = store as Partial<StoreLifecycle>;
  return (
    typeof candidate.useClock === 'function' &&
    typeof candidate.initSchema === 'function' &&
    typeof candidate.checkSchema === 'function' &&
    typeof candidate.background === 'function'
  );
}

/** The base of every message-store failure. */
export abstract class MessageStoreError extends SnodraError {
  protected constructor(message: string, options: { readonly code: StableCode; readonly cause?: unknown }) {
    super(message, { code: options.code, cause: options.cause });
  }
}

/**
 * Another writer got there first: a duplicate marker or outbox id, a write conflict, a transient
 * transaction error. Retrying the whole attempt resolves it.
 */
export class MessageStoreConflictError extends MessageStoreError {
  override readonly code = 'STORE_CONFLICT' as const;

  /** `conflict: <why>` — retry the whole attempt. */
  constructor(why: string) {
    super(`conflict: ${why}`, { code: 'STORE_CONFLICT' });
  }
}

/** A payload no store may hold (see `checkOutboxPayload`), or a value outside the stored contract. */
export class MessageStoreInvalidMessageError extends MessageStoreError {
  override readonly code = 'STORE_INVALID_MESSAGE' as const;

  /** `invalid message: <why>` — no retry can change it. */
  constructor(why: string) {
    super(`invalid message: ${why}`, { code: 'STORE_INVALID_MESSAGE' });
  }
}

/** The store failed or cannot be reached; trying again may succeed. */
export class MessageStoreFailedError extends MessageStoreError {
  override readonly code = 'STORE_FAILED' as const;

  /** `store: <why>` — may succeed later. */
  constructor(why: string, options: { readonly cause?: unknown } = {}) {
    super(`store: ${why}`, { code: 'STORE_FAILED', cause: options.cause });
  }
}

/** The store does not implement the port yet (or lacks the feature); the message names it. */
export class MessageStoreUnsupportedError extends MessageStoreError {
  override readonly code = 'STORE_UNSUPPORTED' as const;

  /** The port or feature the store does not implement yet. */
  readonly feature: string;

  /** `unsupported: <feature>` */
  constructor(feature: string) {
    super(`unsupported: ${feature}`, { code: 'STORE_UNSUPPORTED' });
    this.feature = feature;
  }
}

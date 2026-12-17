/**
 * The saga ports of the MongoDB message store, on the published layout's `sagas`, `saga_dispatch`,
 * `saga_dispatch_leases`, `deadlines`, `saga_failures` and the saga markers in `processed_events`.
 *
 * - **What the saga runtime calls joins its transaction** (the given one, else the bound one); with
 *   none it is a single-document write of its own, but a batch of dispatch entries, which is
 *   recorded in a short transaction of the store's own. The dispatch relay's and the scheduler's
 *   bookkeeping, claims and leases commit on their own, outside any session.
 * - **Two transactions writing one document never wait for each other**: the second write fails at
 *   once with MongoDB's write conflict, which the store reports as `MessageStoreConflictError` and
 *   the saga runtime retries. A start whose live start key another transaction is inserting meets
 *   that transaction's uncommitted key in `startKey_live_unique` the same way; one whose key a
 *   committed live saga holds fails with a duplicate key, also `MessageStoreConflictError`.
 * - **A document read in a transaction is the one its later write in that transaction changes**:
 *   the transaction reads one storage snapshot, and a write to a document another writer changed,
 *   deleted or replaced since fails with the write conflict. So the failure a retry validated is the
 *   one it deletes or updates.
 * - **Claims are single-document `findOneAndUpdate`s**: a due deadline and a due failure notice go
 *   to exactly one claimer; a dispatch lease is an upsert that fails with a duplicate key while
 *   another relay holds it.
 * - **An optional field without a value is left out**, never `null`: the partial unique index on a
 *   live `startKey` relies on it.
 * - **Messages name a saga's type**, never a start key or an association (personal data).
 */

import { BSON, type ClientSession, type Document } from 'mongodb';
import {
  type Association,
  checkOutboxPayload,
  type DeadlineDocument,
  type DeadlineStatus,
  type DeadlineStore,
  type DispatchFailure,
  type DispatchKind,
  type FailureReason,
  type FailureStore,
  MessageStoreConflictError,
  MessageStoreInvalidMessageError,
  type SagaDispatchDocument,
  type SagaDispatchStore,
  type SagaDocument,
  type SagaFailureDocument,
  type SagaMarkerStore,
  type SagaRepository,
  type SagaStores,
  type Tx,
} from 'snodra-messaging';
import type { PortSeam, Stored } from './mongo.js';

const SAGAS = 'sagas';
const DISPATCH = 'saga_dispatch';
const LEASES = 'saga_dispatch_leases';
const DEADLINES = 'deadlines';
const FAILURES = 'saga_failures';
const PROCESSED_EVENTS = 'processed_events';

const encoder = new TextEncoder();

const KINDS: ReadonlySet<string> = new Set(['COMMAND', 'EVENT']);
const REASONS: ReadonlySet<string> = new Set([
  'NO_HANDLER',
  'DENIED',
  'INVALID',
  'FAILED',
  'UNKNOWN_OUTCOME',
  'EXHAUSTED',
]);
const DEADLINE_STATUSES: ReadonlySet<string> = new Set(['SCHEDULED', 'FIRED', 'CANCELLED']);

/** The five saga ports over one seam. */
export function mongoSagaStores(seam: PortSeam, track: <Port extends object>(port: Port) => Port): SagaStores {
  return Object.freeze({
    sagas: track(new MongoSagaRepository(seam)),
    dispatch: track(new MongoSagaDispatch(seam)),
    deadlines: track(new MongoDeadlines(seam)),
    failures: track(new MongoSagaFailures(seam)),
    markers: track(new MongoSagaMarkers(seam)),
  });
}

/** The session option of an operation, or none outside a transaction. */
function inSession(session: ClientSession | undefined): { session?: ClientSession } {
  return session === undefined ? {} : { session };
}

// ---- the sagas -----------------------------------------------------------------------------------

/** The saga instances. */
class MongoSagaRepository implements SagaRepository {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async findById(sagaId: string, tx?: Tx): Promise<SagaDocument | undefined> {
    const seam = this.#seam;
    seam.checkText('a saga’s id', sagaId);
    return seam.joined(tx, async (session) => {
      const found = await seam.collection(SAGAS).findOne({ _id: sagaId }, inSession(session));
      return found === null ? undefined : readSaga(seam, found);
    });
  }

  async findLive(type: string, key: string, value: string, tx?: Tx): Promise<readonly SagaDocument[]> {
    const seam = this.#seam;
    seam.checkText('a saga’s type', type);
    seam.checkText('an association’s key', key);
    seam.checkText('an association’s value', value);
    return seam.joined(tx, async (session) => {
      const found = await seam
        .collection(SAGAS)
        .find(
          { type, ended: false, associations: { $elemMatch: { k: key, v: value } } },
          { ...inSession(session), sort: { createdAt: 1, _id: 1 } },
        )
        .toArray();
      return found.map((document) => readSaga(seam, document));
    });
  }

  async insert(saga: SagaDocument, tx?: Tx): Promise<void> {
    const seam = this.#seam;
    const document = sagaDocument(seam, saga);
    await seam.joined(tx, async (session) => {
      try {
        await seam.collection(SAGAS).insertOne(document, inSession(session));
      } catch (error) {
        // The driver's message carries the duplicate key's value: the start key, which may be personal data.
        if (seam.isDuplicateKey(error)) {
          throw new MessageStoreConflictError(
            `duplicate key: a saga of type ${saga.type} with that id exists, or a live one holds its start key`,
          );
        }
        throw error;
      }
    });
  }

  async update(saga: SagaDocument, expectedVersion: number, tx?: Tx): Promise<boolean> {
    const seam = this.#seam;
    const document = sagaDocument(seam, saga);
    checkVersion(seam, expectedVersion);
    return seam.joined(tx, async (session) => {
      try {
        const result = await seam
          .collection(SAGAS)
          .replaceOne({ _id: saga.id, version: BSON.Long.fromNumber(expectedVersion) }, document, inSession(session));
        return seam.countOf(result.matchedCount) === 1;
      } catch (error) {
        if (seam.isDuplicateKey(error)) {
          throw new MessageStoreConflictError(`duplicate key: a live saga of type ${saga.type} holds its start key`);
        }
        throw error;
      }
    });
  }

  async countLiveByType(): Promise<Readonly<Record<string, number>>> {
    const seam = this.#seam;
    return seam.own(async () =>
      countsOf(
        seam,
        await seam
          .collection(SAGAS)
          .aggregate([{ $match: { ended: false } }, { $group: { _id: '$type', n: { $sum: 1 } } }])
          .toArray(),
      ),
    );
  }
}

/** The layout's `sagas` document: `startKey` and `endedAt` left out when they have no value. */
function sagaDocument(seam: PortSeam, saga: SagaDocument): Stored {
  seam.checkText('a saga’s id', saga.id);
  seam.checkText('a saga’s type', saga.type);
  seam.checkText('a saga’s state', saga.state);
  checkVersion(seam, saga.version);
  const document: Stored = {
    _id: saga.id,
    type: saga.type,
    state: saga.state,
    associations: saga.associations.map((association) => {
      seam.checkText('an association’s key', association.key);
      seam.checkText('an association’s value', association.value);
      return { k: association.key, v: association.value };
    }),
  };
  if (saga.startKey !== undefined) {
    seam.checkText('a saga’s start key', saga.startKey);
    document.startKey = saga.startKey;
  }
  document.ended = saga.ended;
  if (saga.endedAtMs !== undefined) {
    document.endedAt = new Date(saga.endedAtMs);
  }
  document.version = BSON.Long.fromNumber(saga.version);
  document.createdAt = new Date(saga.createdAtMs);
  document.updatedAt = new Date(saga.updatedAtMs);
  return document;
}

function readSaga(seam: PortSeam, document: Stored): SagaDocument {
  const associations: Association[] = [];
  const stored = document.associations;
  if (Array.isArray(stored)) {
    for (const item of stored as unknown[]) {
      if (item !== null && typeof item === 'object') {
        const { k, v } = item as { k?: unknown; v?: unknown };
        if (typeof k === 'string' && typeof v === 'string') {
          associations.push({ key: k, value: v });
        }
      }
    }
  }
  return {
    id: String(document._id),
    type: textOf(seam, document.type, 'a saga’s type'),
    state: textOf(seam, document.state, 'a saga’s state'),
    associations,
    startKey: optionalText(seam, document.startKey, 'a saga’s start key'),
    ended: document.ended === true,
    endedAtMs: optionalInstant(seam, document.endedAt),
    version: wholeOf(seam, document.version, 'a saga’s version'),
    createdAtMs: seam.instantOf(document.createdAt),
    updatedAtMs: seam.instantOf(document.updatedAt),
  };
}

function checkVersion(seam: PortSeam, version: number): void {
  if (!Number.isSafeInteger(version) || version < 0) {
    throw seam.invalid('keeps a saga’s version as a signed 64-bit integer a JavaScript number holds exactly');
  }
}

// ---- the saga-side outbox ------------------------------------------------------------------------

/** The saga-side outbox and its per-saga dispatch leases. */
class MongoSagaDispatch implements SagaDispatchStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  /**
   * Checks the whole batch before anything is written (an event the outbox would refuse is refused
   * here, inside the saga's transaction, never committed and then stuck), then inserts it in the
   * caller's transaction, or in a short one of the store's own: all of it or none.
   */
  async record(entries: readonly SagaDispatchDocument[], tx?: Tx): Promise<void> {
    const seam = this.#seam;
    const documents = entries.map((entry) => {
      if (entry.kind === 'EVENT') {
        checkOutboxPayload(entry.type, encoder.encode(entry.payload));
      }
      return dispatchDocument(seam, entry);
    });
    if (documents.length === 0) {
      return;
    }
    await seam.atomic(tx, async (session) => {
      await seam.collection(DISPATCH).insertMany(documents, { session, ordered: true });
    });
  }

  async dueSagas(nowMs: number, exceptSagas: readonly string[], limit: number): Promise<readonly string[]> {
    if (!(limit > 0)) {
      return [];
    }
    const seam = this.#seam;
    const found = await seam.own(() =>
      seam
        .collection(DISPATCH)
        .aggregate(
          [
            { $match: { dispatchedAt: null, failedAt: null, sagaId: { $nin: [...exceptSagas] } } },
            { $sort: { sagaId: 1, seq: 1 } },
            { $group: { _id: '$sagaId', next: { $first: '$nextAttemptAt' }, since: { $first: '$createdAt' } } },
            { $match: { $or: [{ next: null }, { next: { $lte: new Date(nowMs) } }] } },
            { $sort: { since: 1, _id: 1 } },
            { $limit: Math.max(1, Math.floor(Math.min(limit, Number.MAX_SAFE_INTEGER))) },
          ],
          { allowDiskUse: true },
        )
        .toArray(),
    );
    return found.map((document) => String(document._id));
  }

  async nextPending(sagaId: string): Promise<SagaDispatchDocument | undefined> {
    const seam = this.#seam;
    seam.checkText('a saga id', sagaId);
    return seam.own(async () => {
      const found = await seam
        .collection(DISPATCH)
        .findOne({ sagaId, dispatchedAt: null, failedAt: null }, { sort: { seq: 1 } });
      return found === null ? undefined : readDispatch(seam, found);
    });
  }

  async markDispatched(entryId: string, nowMs: number, tx?: Tx): Promise<void> {
    const seam = this.#seam;
    seam.checkText('a saga-dispatch entry’s id', entryId);
    await seam.joined(tx, (session) =>
      seam
        .collection(DISPATCH)
        .updateOne({ _id: entryId }, { $set: { dispatchedAt: new Date(nowMs) } }, inSession(session)),
    );
  }

  async scheduleRetry(entryId: string, attempts: number, nextAttemptAtMs: number): Promise<void> {
    checkInt32(this.#seam, 'a saga-dispatch entry’s attempts', attempts);
    await this.#update(entryId, {
      $set: { attempts: new BSON.Int32(attempts), nextAttemptAt: new Date(nextAttemptAtMs) },
    });
  }

  /**
   * One update: the time, the reason and the message, the attempts when given, and a pending notice
   * when one is due — else no notice fields at all.
   */
  async markFailed(entryId: string, failure: DispatchFailure): Promise<void> {
    const seam = this.#seam;
    if (!REASONS.has(failure.reason)) {
      throw seam.invalid('refuses a dispatch failure reason the layout does not name');
    }
    seam.checkText('a saga-dispatch entry’s failure message', failure.message);
    const set: Document = {
      failedAt: new Date(failure.failedAtMs),
      failureReason: failure.reason,
      failureMessage: failure.message,
    };
    if (failure.attempts !== undefined) {
      checkInt32(seam, 'a saga-dispatch entry’s attempts', failure.attempts);
      set.attempts = new BSON.Int32(failure.attempts);
    }
    const update: Document = { $set: set };
    if (failure.noticeAtMs === undefined) {
      update.$unset = { noticePending: '', noticeAttempts: '', noticeNextAt: '' };
    } else {
      set.noticePending = true;
      set.noticeAttempts = new BSON.Int32(0);
      set.noticeNextAt = new Date(failure.noticeAtMs);
    }
    await this.#update(entryId, update);
  }

  async claimDueNotice(nowMs: number, reserveUntilMs: number): Promise<SagaDispatchDocument | undefined> {
    const seam = this.#seam;
    return seam.own(async () => {
      const claimed = await seam
        .collection(DISPATCH)
        .findOneAndUpdate(
          { noticePending: true, $or: [{ noticeNextAt: null }, { noticeNextAt: { $lte: new Date(nowMs) } }] },
          { $set: { noticeNextAt: new Date(reserveUntilMs) } },
          { sort: { noticeNextAt: 1, _id: 1 }, returnDocument: 'after' },
        );
      return claimed === null ? undefined : readDispatch(seam, claimed);
    });
  }

  async clearNotice(entryId: string): Promise<void> {
    await this.#update(entryId, { $unset: { noticePending: '', noticeAttempts: '', noticeNextAt: '' } });
  }

  async scheduleNoticeRetry(entryId: string, noticeAttempts: number, nextAtMs: number): Promise<void> {
    checkInt32(this.#seam, 'a saga-dispatch entry’s notice attempts', noticeAttempts);
    await this.#update(entryId, {
      $set: { noticeAttempts: new BSON.Int32(noticeAttempts), noticeNextAt: new Date(nextAtMs) },
    });
  }

  /**
   * An upsert on `{_id, until < now}`: a lapsed lease is updated in place and a missing one
   * inserted; while a lease holds, the filter misses the existing document, the insert meets its
   * `_id`, and the duplicate key is the claim lost.
   */
  async claimLease(sagaId: string, owner: string, nowMs: number, untilMs: number): Promise<boolean> {
    const seam = this.#seam;
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the MongoDB message store needs a non-empty claim owner');
    }
    seam.checkText('a saga id', sagaId);
    seam.checkText('a dispatch lease’s owner', owner);
    return seam.own(async () => {
      try {
        await seam
          .collection(LEASES)
          .updateOne(
            { _id: sagaId, until: { $lt: new Date(nowMs) } },
            { $set: { owner, until: new Date(untilMs) } },
            { upsert: true },
          );
        return true;
      } catch (error) {
        if (seam.isDuplicateKey(error)) {
          return false;
        }
        throw error;
      }
    });
  }

  async renewLease(sagaId: string, owner: string, untilMs: number): Promise<boolean> {
    const seam = this.#seam;
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the MongoDB message store needs a non-empty claim owner');
    }
    seam.checkText('a saga id', sagaId);
    seam.checkText('a dispatch lease’s owner', owner);
    return seam.own(async () => {
      const result = await seam
        .collection(LEASES)
        .updateOne({ _id: sagaId, owner }, { $set: { until: new Date(untilMs) } });
      return seam.countOf(result.matchedCount) === 1;
    });
  }

  async releaseLease(sagaId: string, owner: string): Promise<void> {
    const seam = this.#seam;
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the MongoDB message store needs a non-empty claim owner');
    }
    seam.checkText('a saga id', sagaId);
    seam.checkText('a dispatch lease’s owner', owner);
    await seam.own(() => seam.collection(LEASES).deleteOne({ _id: sagaId, owner }));
  }

  async pending(): Promise<number> {
    const seam = this.#seam;
    return seam.own(async () =>
      seam.countOf(await seam.collection(DISPATCH).countDocuments({ dispatchedAt: null, failedAt: null })),
    );
  }

  /** One update of an entry, on its own. */
  async #update(entryId: string, update: Document): Promise<void> {
    const seam = this.#seam;
    seam.checkText('a saga-dispatch entry’s id', entryId);
    await seam.own(() => seam.collection(DISPATCH).updateOne({ _id: entryId }, update));
  }
}

/** The layout's `saga_dispatch` document: every optional field left out when it has no value. */
function dispatchDocument(seam: PortSeam, entry: SagaDispatchDocument): Stored {
  seam.checkText('a saga-dispatch entry’s id', entry.id);
  seam.checkText('a saga-dispatch entry’s saga id', entry.sagaId);
  seam.checkText('a saga-dispatch entry’s type', entry.type);
  seam.checkText('a saga-dispatch entry’s payload', entry.payload);
  if (!KINDS.has(entry.kind)) {
    throw seam.invalid('refuses a saga-dispatch kind the layout does not name');
  }
  if (!Number.isSafeInteger(entry.seq) || entry.seq < 0) {
    throw seam.invalid(
      'keeps a saga-dispatch entry’s seq as a signed 64-bit integer a JavaScript number holds exactly',
    );
  }
  checkInt32(seam, 'a saga-dispatch entry’s attempts', entry.attempts);
  const document: Stored = {
    _id: entry.id,
    sagaId: entry.sagaId,
    seq: BSON.Long.fromNumber(entry.seq),
    kind: entry.kind,
    type: entry.type,
    payload: entry.payload,
    headers: seam.headersDocument(entry.headers),
  };
  if (entry.routingKey !== undefined) {
    seam.checkText('a saga-dispatch entry’s routing key', entry.routingKey);
    document.routingKey = entry.routingKey;
  }
  document.createdAt = new Date(entry.createdAtMs);
  if (entry.dispatchedAtMs !== undefined) {
    document.dispatchedAt = new Date(entry.dispatchedAtMs);
  }
  document.attempts = new BSON.Int32(entry.attempts);
  if (entry.nextAttemptAtMs !== undefined) {
    document.nextAttemptAt = new Date(entry.nextAttemptAtMs);
  }
  if (entry.failedAtMs !== undefined) {
    document.failedAt = new Date(entry.failedAtMs);
  }
  if (entry.failureReason !== undefined) {
    if (!REASONS.has(entry.failureReason)) {
      throw seam.invalid('refuses a dispatch failure reason the layout does not name');
    }
    document.failureReason = entry.failureReason;
  }
  if (entry.failureMessage !== undefined) {
    seam.checkText('a saga-dispatch entry’s failure message', entry.failureMessage);
    document.failureMessage = entry.failureMessage;
  }
  if (entry.noticePending !== undefined) {
    document.noticePending = entry.noticePending;
  }
  if (entry.noticeAttempts !== undefined) {
    checkInt32(seam, 'a saga-dispatch entry’s notice attempts', entry.noticeAttempts);
    document.noticeAttempts = new BSON.Int32(entry.noticeAttempts);
  }
  if (entry.noticeNextAtMs !== undefined) {
    document.noticeNextAt = new Date(entry.noticeNextAtMs);
  }
  return document;
}

function readDispatch(seam: PortSeam, document: Stored): SagaDispatchDocument {
  const kind = document.kind;
  if (typeof kind !== 'string' || !KINDS.has(kind)) {
    throw seam.failed(`cannot read the kind of saga-dispatch entry '${String(document._id)}'`);
  }
  const reason = optionalText(seam, document.failureReason, 'a saga-dispatch entry’s failure reason');
  if (reason !== undefined && !REASONS.has(reason)) {
    throw seam.failed(`cannot read the failure reason of saga-dispatch entry '${String(document._id)}'`);
  }
  const pending = document.noticePending;
  return {
    id: String(document._id),
    sagaId: textOf(seam, document.sagaId, 'a saga-dispatch entry’s saga id'),
    seq: wholeOf(seam, document.seq, 'a saga-dispatch entry’s seq'),
    kind: kind as DispatchKind,
    type: textOf(seam, document.type, 'a saga-dispatch entry’s type'),
    payload: textOf(seam, document.payload, 'a saga-dispatch entry’s payload'),
    headers: seam.headersOf(document.headers),
    routingKey: optionalText(seam, document.routingKey, 'a saga-dispatch entry’s routing key'),
    createdAtMs: seam.instantOf(document.createdAt),
    dispatchedAtMs: optionalInstant(seam, document.dispatchedAt),
    attempts: document.attempts === null || document.attempts === undefined ? 0 : seam.countOf(document.attempts),
    nextAttemptAtMs: optionalInstant(seam, document.nextAttemptAt),
    failedAtMs: optionalInstant(seam, document.failedAt),
    failureReason: reason as FailureReason | undefined,
    failureMessage: optionalText(seam, document.failureMessage, 'a saga-dispatch entry’s failure message'),
    noticePending: pending === null || pending === undefined ? undefined : pending === true,
    noticeAttempts:
      document.noticeAttempts === null || document.noticeAttempts === undefined
        ? undefined
        : seam.countOf(document.noticeAttempts),
    noticeNextAtMs: optionalInstant(seam, document.noticeNextAt),
  };
}

// ---- the deadlines -------------------------------------------------------------------------------

/** The deadlines and their scheduler. */
class MongoDeadlines implements DeadlineStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async insert(deadline: DeadlineDocument, tx?: Tx): Promise<void> {
    const seam = this.#seam;
    const document = deadlineDocument(seam, deadline);
    await seam.joined(tx, (session) => seam.collection(DEADLINES).insertOne(document, inSession(session)));
  }

  async findScheduled(deadlineId: string, tx?: Tx): Promise<DeadlineDocument | undefined> {
    const seam = this.#seam;
    seam.checkText('a deadline’s id', deadlineId);
    return seam.joined(tx, async (session) => {
      const found = await seam
        .collection(DEADLINES)
        .findOne({ _id: deadlineId, status: 'SCHEDULED' }, inSession(session));
      return found === null ? undefined : readDeadline(seam, found);
    });
  }

  async cancel(sagaId: string, deadlineId: string, nowMs: number, tx?: Tx): Promise<void> {
    this.#seam.checkText('a deadline’s id', deadlineId);
    await this.#cancelWhere({ _id: deadlineId, sagaId }, sagaId, nowMs, tx);
  }

  async cancelByName(sagaId: string, name: string, nowMs: number, tx?: Tx): Promise<void> {
    this.#seam.checkText('a deadline’s name', name);
    await this.#cancelWhere({ sagaId, name }, sagaId, nowMs, tx);
  }

  async cancelAll(sagaId: string, nowMs: number, tx?: Tx): Promise<void> {
    await this.#cancelWhere({ sagaId }, sagaId, nowMs, tx);
  }

  async markFired(deadlineId: string, nowMs: number, tx?: Tx): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('a deadline’s id', deadlineId);
    return seam.joined(tx, async (session) => {
      const result = await seam
        .collection(DEADLINES)
        .updateOne(
          { _id: deadlineId, status: 'SCHEDULED' },
          { $set: { status: 'FIRED', finishedAt: new Date(nowMs) } },
          inSession(session),
        );
      return seam.countOf(result.modifiedCount) === 1;
    });
  }

  async claimDue(owner: string, nowMs: number, claimedUntilMs: number): Promise<DeadlineDocument | undefined> {
    const seam = this.#seam;
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the MongoDB message store needs a non-empty claim owner');
    }
    seam.checkText('a deadline’s claim owner', owner);
    const now = new Date(nowMs);
    return seam.own(async () => {
      const claimed = await seam
        .collection(DEADLINES)
        .findOneAndUpdate(
          { status: 'SCHEDULED', dueAt: { $lte: now }, $or: [{ claimedUntil: null }, { claimedUntil: { $lt: now } }] },
          { $set: { claimedBy: owner, claimedUntil: new Date(claimedUntilMs) } },
          { sort: { dueAt: 1, _id: 1 }, returnDocument: 'after' },
        );
      return claimed === null ? undefined : readDeadline(seam, claimed);
    });
  }

  async countOverdueByName(nowMs: number): Promise<Readonly<Record<string, number>>> {
    const seam = this.#seam;
    return seam.own(async () =>
      countsOf(
        seam,
        await seam
          .collection(DEADLINES)
          .aggregate([
            { $match: { status: 'SCHEDULED', dueAt: { $lte: new Date(nowMs) } } },
            { $group: { _id: '$name', n: { $sum: 1 } } },
          ])
          .toArray(),
      ),
    );
  }

  async #cancelWhere(filter: Document, sagaId: string, nowMs: number, tx: Tx | undefined): Promise<void> {
    const seam = this.#seam;
    seam.checkText('a deadline’s saga id', sagaId);
    await seam.joined(tx, (session) =>
      seam
        .collection(DEADLINES)
        .updateMany(
          { ...filter, status: 'SCHEDULED' },
          { $set: { status: 'CANCELLED', finishedAt: new Date(nowMs) } },
          inSession(session),
        ),
    );
  }
}

/** The layout's `deadlines` document: an empty correlation id is no field, as every optional one without a value. */
function deadlineDocument(seam: PortSeam, deadline: DeadlineDocument): Stored {
  seam.checkText('a deadline’s id', deadline.id);
  seam.checkText('a deadline’s saga type', deadline.sagaType);
  seam.checkText('a deadline’s saga id', deadline.sagaId);
  seam.checkText('a deadline’s name', deadline.name);
  if (!DEADLINE_STATUSES.has(deadline.status)) {
    throw seam.invalid('refuses a deadline status the layout does not name');
  }
  const document: Stored = {
    _id: deadline.id,
    sagaType: deadline.sagaType,
    sagaId: deadline.sagaId,
    name: deadline.name,
  };
  if (deadline.payload !== undefined) {
    seam.checkText('a deadline’s payload', deadline.payload);
    document.payload = deadline.payload;
  }
  if (deadline.payloadType !== undefined) {
    seam.checkText('a deadline’s payload type', deadline.payloadType);
    document.payloadType = deadline.payloadType;
  }
  document.dueAt = new Date(deadline.dueAtMs);
  if (deadline.correlationId !== undefined && deadline.correlationId !== '') {
    seam.checkText('a deadline’s correlation id', deadline.correlationId);
    document.correlationId = deadline.correlationId;
  }
  document.status = deadline.status;
  if (deadline.claimedBy !== undefined) {
    seam.checkText('a deadline’s claim owner', deadline.claimedBy);
    document.claimedBy = deadline.claimedBy;
  }
  if (deadline.claimedUntilMs !== undefined) {
    document.claimedUntil = new Date(deadline.claimedUntilMs);
  }
  if (deadline.finishedAtMs !== undefined) {
    document.finishedAt = new Date(deadline.finishedAtMs);
  }
  return document;
}

function readDeadline(seam: PortSeam, document: Stored): DeadlineDocument {
  const status = document.status;
  if (typeof status !== 'string' || !DEADLINE_STATUSES.has(status)) {
    throw seam.failed(`cannot read the status of deadline '${String(document._id)}'`);
  }
  return {
    id: String(document._id),
    sagaType: textOf(seam, document.sagaType, 'a deadline’s saga type'),
    sagaId: textOf(seam, document.sagaId, 'a deadline’s saga id'),
    name: textOf(seam, document.name, 'a deadline’s name'),
    payload: optionalText(seam, document.payload, 'a deadline’s payload'),
    payloadType: optionalText(seam, document.payloadType, 'a deadline’s payload type'),
    dueAtMs: seam.instantOf(document.dueAt),
    status: status as DeadlineStatus,
    claimedBy: optionalText(seam, document.claimedBy, 'a deadline’s claim owner'),
    claimedUntilMs: optionalInstant(seam, document.claimedUntil),
    finishedAtMs: optionalInstant(seam, document.finishedAt),
    // An empty correlation id is never written: an absent one, or an empty one another writer left, is none.
    correlationId: optionalText(seam, document.correlationId, 'a deadline’s correlation id') || undefined,
  };
}

// ---- the parked saga events ----------------------------------------------------------------------

/**
 * The parked saga events. In a transaction every operation runs on its session: the failure a
 * `find` read is the one the transaction's `delete` or `failedAgain` writes, or that write fails
 * with the write conflict.
 */
class MongoSagaFailures implements FailureStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async find(failureId: string, tx?: Tx): Promise<SagaFailureDocument | undefined> {
    const seam = this.#seam;
    seam.checkText('a saga failure’s id', failureId);
    return seam.joined(tx, async (session) => {
      const found = await seam.collection(FAILURES).findOne({ _id: failureId }, inSession(session));
      return found === null ? undefined : readFailure(seam, found);
    });
  }

  async save(failure: SagaFailureDocument, tx?: Tx): Promise<void> {
    const seam = this.#seam;
    const document = failureDocument(seam, failure);
    await seam.joined(tx, (session) =>
      seam.collection(FAILURES).replaceOne({ _id: failure.id }, document, { ...inSession(session), upsert: true }),
    );
  }

  async delete(failureId: string, tx?: Tx): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('a saga failure’s id', failureId);
    return seam.joined(tx, async (session) => {
      const result = await seam.collection(FAILURES).deleteOne({ _id: failureId }, inSession(session));
      return seam.countOf(result.deletedCount) === 1;
    });
  }

  async failedAgain(failureId: string, error: string, attempts: number, nowMs: number, tx?: Tx): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('a saga failure’s id', failureId);
    seam.checkText('a saga failure’s error', error);
    checkInt32(seam, 'a saga failure’s attempts', attempts);
    return seam.joined(tx, async (session) => {
      const result = await seam
        .collection(FAILURES)
        .updateOne(
          { _id: failureId },
          { $inc: { attempts: new BSON.Int32(attempts) }, $set: { error, lastFailedAt: new Date(nowMs) } },
          inSession(session),
        );
      return seam.countOf(result.matchedCount) === 1;
    });
  }

  async list(sagaType?: string, tx?: Tx): Promise<readonly SagaFailureDocument[]> {
    const seam = this.#seam;
    const filter: Document = {};
    if (sagaType !== undefined) {
      seam.checkText('a saga failure’s saga type', sagaType);
      filter.sagaType = sagaType;
    }
    return seam.joined(tx, async (session) => {
      const found = await seam
        .collection(FAILURES)
        .find(filter, { ...inSession(session), sort: { lastFailedAt: 1, _id: 1 } })
        .toArray();
      return found.map((document) => readFailure(seam, document));
    });
  }
}

function failureDocument(seam: PortSeam, failure: SagaFailureDocument): Stored {
  seam.checkText('a saga failure’s id', failure.id);
  seam.checkText('a saga failure’s saga type', failure.sagaType);
  seam.checkText('a saga failure’s event id', failure.eventId);
  seam.checkText('a saga failure’s event type', failure.eventType);
  seam.checkText('a saga failure’s payload', failure.payload);
  seam.checkText('a saga failure’s error', failure.error);
  checkInt32(seam, 'a saga failure’s attempts', failure.attempts);
  return {
    _id: failure.id,
    sagaType: failure.sagaType,
    eventId: failure.eventId,
    eventType: failure.eventType,
    payload: failure.payload,
    headers: seam.headersDocument(failure.headers),
    error: failure.error,
    attempts: new BSON.Int32(failure.attempts),
    firstFailedAt: new Date(failure.firstFailedAtMs),
    lastFailedAt: new Date(failure.lastFailedAtMs),
  };
}

function readFailure(seam: PortSeam, document: Stored): SagaFailureDocument {
  return {
    id: String(document._id),
    sagaType: textOf(seam, document.sagaType, 'a saga failure’s saga type'),
    eventId: textOf(seam, document.eventId, 'a saga failure’s event id'),
    eventType: textOf(seam, document.eventType, 'a saga failure’s event type'),
    payload: textOf(seam, document.payload, 'a saga failure’s payload'),
    headers: seam.headersOf(document.headers),
    error: textOf(seam, document.error, 'a saga failure’s error'),
    attempts: document.attempts === null || document.attempts === undefined ? 0 : seam.countOf(document.attempts),
    firstFailedAtMs: seam.instantOf(document.firstFailedAt),
    lastFailedAtMs: seam.instantOf(document.lastFailedAt),
  };
}

// ---- the saga stage's markers --------------------------------------------------------------------

/** The saga stage's exactly-once markers, `{_id, type, processedAt}` in `processed_events`. */
class MongoSagaMarkers implements SagaMarkerStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async exists(markerId: string, tx?: Tx): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('a marker’s id', markerId);
    return seam.joined(tx, async (session) => {
      const found = await seam
        .collection(PROCESSED_EVENTS)
        .findOne({ _id: markerId }, { ...inSession(session), projection: { _id: 1 } });
      return found !== null;
    });
  }

  /** A plain insert: a duplicate is the driver's duplicate key, `MessageStoreConflictError`. */
  async insert(markerId: string, type: string, nowMs: number, tx?: Tx): Promise<void> {
    const seam = this.#seam;
    seam.checkText('a marker’s id', markerId);
    seam.checkText('a marker’s type', type);
    await seam.joined(tx, (session) =>
      seam
        .collection(PROCESSED_EVENTS)
        .insertOne({ _id: markerId, type, processedAt: new Date(nowMs) }, inSession(session)),
    );
  }
}

// ---- values --------------------------------------------------------------------------------------

function textOf(seam: PortSeam, value: unknown, field: string): string {
  if (typeof value !== 'string') {
    throw seam.failed(`cannot read ${field}: it is not a string`);
  }
  return value;
}

function optionalText(seam: PortSeam, value: unknown, field: string): string | undefined {
  return value === null || value === undefined ? undefined : textOf(seam, value, field);
}

function optionalInstant(seam: PortSeam, value: unknown): number | undefined {
  return value === null || value === undefined ? undefined : seam.instantOf(value);
}

/** A stored `long` (or `int`) as a number, refusing one a JavaScript number cannot hold exactly. */
function wholeOf(seam: PortSeam, value: unknown, field: string): number {
  if (value === null || value === undefined) {
    return 0;
  }
  const number = seam.countOf(value);
  if (!Number.isSafeInteger(number)) {
    throw seam.failed(`cannot read ${field}: it is not an integer a JavaScript number holds exactly`);
  }
  return number;
}

function checkInt32(seam: PortSeam, field: string, value: number): void {
  if (!Number.isInteger(value) || value < -(2 ** 31) || value > 2 ** 31 - 1) {
    throw seam.invalid(`keeps ${field} in a signed 32-bit integer`);
  }
}

function countsOf(seam: PortSeam, documents: readonly Document[]): Readonly<Record<string, number>> {
  const counts: Record<string, number> = {};
  for (const document of documents) {
    counts[String(document._id)] = seam.countOf(document.n);
  }
  return counts;
}

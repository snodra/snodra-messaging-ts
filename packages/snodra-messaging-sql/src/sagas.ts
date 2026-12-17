/**
 * The saga ports of the SQL message store, on the published layout's `snodra_sagas` (with
 * `snodra_saga_associations`), `snodra_saga_dispatch`, `snodra_saga_dispatch_leases`,
 * `snodra_deadlines`, `snodra_saga_failures` and the saga markers in `snodra_processed_events`.
 *
 * - **What the saga runtime calls joins its transaction** (the given one, else the bound one, else
 *   a short one of the store's own); the dispatch relay's and the scheduler's bookkeeping, claims
 *   and leases commit on their own.
 * - **Two transactions writing one saga never wait long for each other**: the loser fails with
 *   `MessageStoreConflictError`, which the saga runtime retries. An update locks the saga's row
 *   with `FOR UPDATE NOWAIT`. A start (a live start key) takes, on PostgreSQL, the
 *   transaction-scoped advisory lock `pg_try_advisory_xact_lock(1397638226, hashtext(start_key_hash))`
 *   (another transaction's insert is invisible until it commits); on MySQL the insert meets the
 *   other transaction's uncommitted row in the unique index on `live_start_key_hash` and waits for
 *   it at most 1 s (`innodb_lock_wait_timeout`, for that statement only).
 * - **Claims skip what another claim holds**: a due deadline and a due failure notice are claimed
 *   with `FOR UPDATE SKIP LOCKED`, one at a time, in a transaction of their own.
 * - **A parked failure read in a transaction is locked** (`FOR UPDATE`) until that transaction
 *   ends, so the failure a retry validated is the one it deletes or updates: a concurrent update,
 *   delete or replacement waits for it, and one that committed first is seen by the read. A read
 *   outside a transaction locks nothing.
 * - **Messages name a saga's type and a key's hash**, never a start key or an association
 *   (personal data).
 */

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
import type { PortSeam, PortSession, StatementResult } from './seam.js';
import {
  checkText,
  count,
  cutFreeText,
  encoder,
  flag,
  hash,
  headersFromJSON,
  headersJSON,
  instant,
  isUniqueViolation,
  MAX_ID,
  MAX_NAME,
  placeholders,
  type Row,
  textOf,
} from './values.js';

/** The first key of the transaction-scoped advisory lock that serialises saga starts per start key (PostgreSQL). */
const SAGA_START_LOCK = 1397638226;

/** How long a saga start waits on MySQL for another transaction's uncommitted start with the same key. */
const MYSQL_START_WAIT_SECONDS = 1;

/** The five saga ports over one seam. */
export function sqlSagaStores(seam: PortSeam, track: <Port extends object>(port: Port) => Port): SagaStores {
  return Object.freeze({
    sagas: track(new SqlSagaRepository(seam)),
    dispatch: track(new SqlSagaDispatch(seam)),
    deadlines: track(new SqlDeadlines(seam)),
    failures: track(new SqlSagaFailures(seam)),
    markers: track(new SqlSagaMarkers(seam)),
  });
}

// ---- the sagas -----------------------------------------------------------------------------------

const SAGA_COLUMNS = 'id, type, state, start_key, ended, ended_at, version, created_at, updated_at';

/** The saga instances and their associations. */
class SqlSagaRepository implements SagaRepository {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async findById(sagaId: string, tx?: Tx): Promise<SagaDocument | undefined> {
    checkText('a saga’s id', sagaId, MAX_ID);
    return this.#seam.with(tx, async (session) => {
      const result = await session.run(`SELECT ${SAGA_COLUMNS} FROM snodra_sagas WHERE id = ?`, [sagaId]);
      const row = result.rows[0];
      if (row === undefined) {
        return undefined;
      }
      const associations = await associationsOf(session, [sagaId]);
      return readSaga(row, associations.get(sagaId) ?? []);
    });
  }

  async findLive(type: string, key: string, value: string, tx?: Tx): Promise<readonly SagaDocument[]> {
    checkText('a saga’s type', type, MAX_NAME);
    checkText('an association’s key', key, -1);
    checkText('an association’s value', value, -1);
    return this.#seam.with(tx, async (session) => {
      const result = await session.run(
        `SELECT ${SAGA_COLUMNS} FROM snodra_sagas s WHERE s.type = ? AND s.ended = FALSE AND EXISTS ` +
          '(SELECT 1 FROM snodra_saga_associations a WHERE a.saga_id = s.id AND a.assoc_hash = ? ' +
          'AND a.assoc_key = ? AND a.assoc_value = ?) ORDER BY s.created_at, s.id',
        [type, associationHash(key, value), key, value],
      );
      const associations = await associationsOf(
        session,
        result.rows.map((row) => textOf(row, 'id')),
      );
      return result.rows.map((row) => readSaga(row, associations.get(textOf(row, 'id')) ?? []));
    });
  }

  async insert(saga: SagaDocument, tx?: Tx): Promise<void> {
    checkSaga(saga);
    const startKeyHash = saga.startKey === undefined ? undefined : hash(saga.startKey);
    const live = startKeyHash !== undefined && !saga.ended ? startKeyHash : undefined;
    const statement =
      'INSERT INTO snodra_sagas (id, type, state, start_key, start_key_hash, ended, ended_at, version, created_at, updated_at) ' +
      'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)';
    const values = [
      saga.id,
      saga.type,
      saga.state,
      saga.startKey ?? null,
      startKeyHash ?? null,
      saga.ended,
      time(saga.endedAtMs),
      saga.version,
      new Date(saga.createdAtMs),
      new Date(saga.updatedAtMs),
    ];
    await this.#seam.with(tx, async (session) => {
      try {
        await this.#startKeyWrite(session, saga.type, live, statement, values);
      } catch (error) {
        if (live !== undefined && isUniqueViolation(error)) {
          throw startKeyHeld(saga.type, live);
        }
        throw error;
      }
      await insertAssociations(session, saga);
    });
  }

  async update(saga: SagaDocument, expectedVersion: number, tx?: Tx): Promise<boolean> {
    checkSaga(saga);
    const startKeyHash = saga.startKey === undefined ? undefined : hash(saga.startKey);
    return this.#seam.with(tx, async (session) => {
      // NOWAIT: a transaction holding the row fails this one at once, retryably, instead of making
      // it wait for the holder's commit.
      const stored = (await session.run('SELECT version FROM snodra_sagas WHERE id = ? FOR UPDATE NOWAIT', [saga.id]))
        .rows[0];
      if (stored === undefined || Number(textOf(stored, 'version')) !== expectedVersion) {
        return false;
      }
      await session.run(
        'UPDATE snodra_sagas SET type = ?, state = ?, start_key = ?, start_key_hash = ?, ended = ?, ended_at = ?, ' +
          'version = ?, created_at = ?, updated_at = ? WHERE id = ? AND version = ?',
        [
          saga.type,
          saga.state,
          saga.startKey ?? null,
          startKeyHash ?? null,
          saga.ended,
          time(saga.endedAtMs),
          saga.version,
          new Date(saga.createdAtMs),
          new Date(saga.updatedAtMs),
          saga.id,
          expectedVersion,
        ],
      );
      const current = (await associationsOf(session, [saga.id])).get(saga.id) ?? [];
      if (!sameAssociations(current, saga.associations)) {
        await session.run('DELETE FROM snodra_saga_associations WHERE saga_id = ?', [saga.id]);
        await insertAssociations(session, saga);
      }
      return true;
    });
  }

  async countLiveByType(): Promise<Readonly<Record<string, number>>> {
    const result = await this.#seam.own((session) =>
      session.run('SELECT type, COUNT(*) AS n FROM snodra_sagas WHERE ended = FALSE GROUP BY type'),
    );
    return countsBy(result, 'type');
  }

  /**
   * Runs `statement`, which inserts a saga row; when the row holds the live start key `live`, it
   * first holds that key: PostgreSQL's transaction-scoped advisory lock, tried once (a holder is
   * another transaction starting the same key: a conflict), or MySQL's lock wait bounded at
   * {@link MYSQL_START_WAIT_SECONDS} for that statement. On MySQL the three statements are issued
   * together, in order on the connection, so the session's own timeout is put back even when the
   * write fails, and even when the transaction starts ending meanwhile.
   */
  async #startKeyWrite(
    session: PortSession,
    type: string,
    live: string | undefined,
    statement: string,
    values: readonly unknown[],
  ): Promise<void> {
    if (live === undefined) {
      await session.run(statement, values);
      return;
    }
    if (this.#seam.driver === 'postgres') {
      const got = await session.run('SELECT pg_try_advisory_xact_lock(?, hashtext(?)) AS got', [SAGA_START_LOCK, live]);
      if (!flag(got.rows[0]?.got)) {
        throw new MessageStoreConflictError(
          `sagas: another transaction is starting a saga of type ${type} with the start key ${live} (hash)`,
        );
      }
      await session.run(statement, values);
      return;
    }
    const steps = [
      session.run('SET @snodra_lock_wait_timeout = @@SESSION.innodb_lock_wait_timeout'),
      session.run(`SET SESSION innodb_lock_wait_timeout = ${MYSQL_START_WAIT_SECONDS}`),
      session.run(statement, values),
      session.run('SET SESSION innodb_lock_wait_timeout = @snodra_lock_wait_timeout'),
    ];
    const settled = await Promise.allSettled(steps);
    // The write's own failure first: a failure to put the timeout back never hides it.
    for (const step of [settled[2], settled[0], settled[1], settled[3]]) {
      if (step?.status === 'rejected') {
        throw step.reason;
      }
    }
  }
}

function checkSaga(saga: SagaDocument): void {
  checkText('a saga’s id', saga.id, MAX_ID);
  checkText('a saga’s type', saga.type, MAX_NAME);
  checkText('a saga’s state', saga.state, -1);
  if (saga.startKey !== undefined) {
    checkText('a saga’s start key', saga.startKey, -1);
  }
  for (const association of saga.associations) {
    checkText('an association’s key', association.key, -1);
    checkText('an association’s value', association.value, -1);
  }
}

function startKeyHeld(type: string, live: string): MessageStoreConflictError {
  return new MessageStoreConflictError(`sagas: a live saga of type ${type} holds the start key ${live} (hash)`);
}

/** The layout's association hash: SHA-256 of the key, a zero byte and the value (neither holds U+0000). */
function associationHash(key: string, value: string): string {
  return hash(`${key}\u0000${value}`);
}

async function insertAssociations(session: PortSession, saga: SagaDocument): Promise<void> {
  for (const [index, association] of saga.associations.entries()) {
    await session.run(
      'INSERT INTO snodra_saga_associations (saga_id, idx, assoc_key, assoc_value, assoc_hash) VALUES (?, ?, ?, ?, ?)',
      [saga.id, index, association.key, association.value, associationHash(association.key, association.value)],
    );
  }
}

async function associationsOf(session: PortSession, ids: readonly string[]): Promise<Map<string, Association[]>> {
  const byId = new Map<string, Association[]>();
  if (ids.length === 0) {
    return byId;
  }
  const result = await session.run(
    'SELECT saga_id, assoc_key, assoc_value FROM snodra_saga_associations ' +
      `WHERE saga_id IN (${placeholders(ids.length)}) ORDER BY saga_id, idx`,
    ids,
  );
  for (const row of result.rows) {
    const id = textOf(row, 'saga_id');
    const list = byId.get(id) ?? [];
    list.push({ key: textOf(row, 'assoc_key'), value: textOf(row, 'assoc_value') });
    byId.set(id, list);
  }
  return byId;
}

function sameAssociations(a: readonly Association[], b: readonly Association[]): boolean {
  return (
    a.length === b.length && a.every((item, index) => item.key === b[index]?.key && item.value === b[index]?.value)
  );
}

function readSaga(row: Row, associations: readonly Association[]): SagaDocument {
  return {
    id: textOf(row, 'id'),
    type: textOf(row, 'type'),
    state: textOf(row, 'state'),
    associations,
    startKey: nullableText(row, 'start_key'),
    ended: flag(row.ended),
    endedAtMs: nullableTime(row.ended_at),
    version: Number(textOf(row, 'version')),
    createdAtMs: instant(row.created_at),
    updatedAtMs: instant(row.updated_at),
  };
}

// ---- the saga-side outbox ------------------------------------------------------------------------

const DISPATCH_COLUMNS =
  'id, saga_id, seq, kind, type, payload, headers, routing_key, created_at, dispatched_at, attempts, ' +
  'next_attempt_at, failed_at, failure_reason, failure_message, notice_pending, notice_attempts, notice_next_at';

/** The saga-side outbox and its per-saga dispatch leases. */
class SqlSagaDispatch implements SagaDispatchStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async record(entries: readonly SagaDispatchDocument[], tx?: Tx): Promise<void> {
    // The whole batch is checked before a row is written: an event the outbox would refuse is
    // refused here, inside the saga's transaction, never committed and then stuck.
    const rows = entries.map((entry) => {
      checkText('a saga-dispatch entry’s id', entry.id, MAX_ID);
      checkText('a saga-dispatch entry’s saga id', entry.sagaId, MAX_ID);
      checkText('a saga-dispatch entry’s type', entry.type, MAX_NAME);
      checkText('a saga-dispatch entry’s payload', entry.payload, -1);
      if (entry.routingKey !== undefined) {
        checkText('a saga-dispatch entry’s routing key', entry.routingKey, -1);
      }
      if (entry.kind === 'EVENT') {
        checkOutboxPayload(entry.type, encoder.encode(entry.payload));
      }
      return [
        entry.id,
        entry.sagaId,
        entry.seq,
        entry.kind,
        entry.type,
        entry.payload,
        headersJSON(entry.headers),
        entry.routingKey ?? null,
        new Date(entry.createdAtMs),
        time(entry.dispatchedAtMs),
        entry.attempts,
        time(entry.nextAttemptAtMs),
        time(entry.failedAtMs),
        entry.failureReason ?? null,
        entry.failureMessage === undefined ? null : cutFreeText(entry.failureMessage),
        entry.noticePending ?? null,
        entry.noticeAttempts ?? null,
        time(entry.noticeNextAtMs),
      ];
    });
    if (rows.length === 0) {
      return;
    }
    const statement =
      `INSERT INTO snodra_saga_dispatch (${DISPATCH_COLUMNS}) ` +
      `VALUES (?, ?, ?, ?, ?, ?, CAST(? AS ${this.#seam.jsonType()}), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`;
    await this.#seam.with(tx, async (session) => {
      for (const values of rows) {
        await session.run(statement, values);
      }
    });
  }

  async dueSagas(nowMs: number, exceptSagas: readonly string[], limit: number): Promise<readonly string[]> {
    if (!(limit > 0)) {
      return [];
    }
    const excluded = exceptSagas.length === 0 ? '' : `AND d.saga_id NOT IN (${placeholders(exceptSagas.length)}) `;
    const result = await this.#seam.own((session) =>
      session.run(
        'SELECT d.saga_id FROM snodra_saga_dispatch d WHERE d.dispatched_at IS NULL AND d.failed_at IS NULL ' +
          excluded +
          'AND d.seq = (SELECT MIN(x.seq) FROM snodra_saga_dispatch x WHERE x.saga_id = d.saga_id ' +
          'AND x.dispatched_at IS NULL AND x.failed_at IS NULL) ' +
          'AND (d.next_attempt_at IS NULL OR d.next_attempt_at <= ?) ORDER BY d.created_at, d.saga_id LIMIT ?',
        [...exceptSagas, new Date(nowMs), Math.floor(limit)],
      ),
    );
    return result.rows.map((row) => textOf(row, 'saga_id'));
  }

  async nextPending(sagaId: string): Promise<SagaDispatchDocument | undefined> {
    const result = await this.#seam.own((session) =>
      session.run(
        `SELECT ${DISPATCH_COLUMNS} FROM snodra_saga_dispatch ` +
          'WHERE saga_id = ? AND dispatched_at IS NULL AND failed_at IS NULL ORDER BY seq LIMIT 1',
        [sagaId],
      ),
    );
    const row = result.rows[0];
    return row === undefined ? undefined : readDispatch(row);
  }

  async markDispatched(entryId: string, nowMs: number, tx?: Tx): Promise<void> {
    await this.#seam.with(tx, (session) =>
      session.run('UPDATE snodra_saga_dispatch SET dispatched_at = ? WHERE id = ?', [new Date(nowMs), entryId]),
    );
  }

  async scheduleRetry(entryId: string, attempts: number, nextAttemptAtMs: number): Promise<void> {
    await this.#update(entryId, 'attempts = ?, next_attempt_at = ?', [attempts, new Date(nextAttemptAtMs)]);
  }

  async markFailed(entryId: string, failure: DispatchFailure): Promise<void> {
    const sets = ['failed_at = ?', 'failure_reason = ?', 'failure_message = ?'];
    const values: unknown[] = [new Date(failure.failedAtMs), failure.reason, cutFreeText(failure.message)];
    if (failure.attempts !== undefined) {
      sets.push('attempts = ?');
      values.push(failure.attempts);
    }
    if (failure.noticeAtMs === undefined) {
      sets.push('notice_pending = NULL', 'notice_attempts = NULL', 'notice_next_at = NULL');
    } else {
      sets.push('notice_pending = TRUE', 'notice_attempts = 0', 'notice_next_at = ?');
      values.push(new Date(failure.noticeAtMs));
    }
    await this.#update(entryId, sets.join(', '), values);
  }

  async claimDueNotice(nowMs: number, reserveUntilMs: number): Promise<SagaDispatchDocument | undefined> {
    return this.#seam.own(async (session) => {
      const row = (
        await session.run(
          `SELECT ${DISPATCH_COLUMNS} FROM snodra_saga_dispatch ` +
            'WHERE notice_pending = TRUE AND (notice_next_at IS NULL OR notice_next_at <= ?) ' +
            'ORDER BY CASE WHEN notice_next_at IS NULL THEN 0 ELSE 1 END, notice_next_at, id ' +
            'LIMIT 1 FOR UPDATE SKIP LOCKED',
          [new Date(nowMs)],
        )
      ).rows[0];
      if (row === undefined) {
        return undefined;
      }
      const claimed = readDispatch(row);
      await session.run('UPDATE snodra_saga_dispatch SET notice_next_at = ? WHERE id = ?', [
        new Date(reserveUntilMs),
        claimed.id,
      ]);
      return { ...claimed, noticeNextAtMs: reserveUntilMs };
    });
  }

  async clearNotice(entryId: string): Promise<void> {
    await this.#update(entryId, 'notice_pending = NULL, notice_attempts = NULL, notice_next_at = NULL', []);
  }

  async scheduleNoticeRetry(entryId: string, noticeAttempts: number, nextAtMs: number): Promise<void> {
    await this.#update(entryId, 'notice_attempts = ?, notice_next_at = ?', [noticeAttempts, new Date(nextAtMs)]);
  }

  /**
   * PostgreSQL: one upsert, conditional on the lease having passed. MySQL: the takeover first (an
   * update conditional on the lease having passed), else an insert. A duplicate or a lock conflict
   * with another claim is that claim winning: `false`.
   */
  async claimLease(sagaId: string, owner: string, nowMs: number, untilMs: number): Promise<boolean> {
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the SQL message store needs a non-empty claim owner');
    }
    checkText('a saga id', sagaId, MAX_ID);
    checkText('a dispatch lease’s owner', owner, -1);
    const until = new Date(untilMs);
    const now = new Date(nowMs);
    try {
      return await this.#seam.own(async (session) => {
        if (this.#seam.driver === 'postgres') {
          const upsert = await session.run(
            'INSERT INTO snodra_saga_dispatch_leases (saga_id, owner, lease_until) VALUES (?, ?, ?) ' +
              'ON CONFLICT (saga_id) DO UPDATE SET owner = EXCLUDED.owner, lease_until = EXCLUDED.lease_until ' +
              'WHERE snodra_saga_dispatch_leases.lease_until < ?',
            [sagaId, owner, until, now],
          );
          return upsert.affected === 1;
        }
        const taken = await session.run(
          'UPDATE snodra_saga_dispatch_leases SET owner = ?, lease_until = ? WHERE saga_id = ? AND lease_until < ?',
          [owner, until, sagaId, now],
        );
        if (taken.affected === 1) {
          return true;
        }
        await session.run('INSERT INTO snodra_saga_dispatch_leases (saga_id, owner, lease_until) VALUES (?, ?, ?)', [
          sagaId,
          owner,
          until,
        ]);
        return true;
      });
    } catch (error) {
      if (error instanceof MessageStoreConflictError) {
        return false;
      }
      throw error;
    }
  }

  async renewLease(sagaId: string, owner: string, untilMs: number): Promise<boolean> {
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the SQL message store needs a non-empty claim owner');
    }
    const renewed = await this.#seam.own((session) =>
      session.run('UPDATE snodra_saga_dispatch_leases SET lease_until = ? WHERE saga_id = ? AND owner = ?', [
        new Date(untilMs),
        sagaId,
        owner,
      ]),
    );
    return renewed.affected === 1;
  }

  async releaseLease(sagaId: string, owner: string): Promise<void> {
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the SQL message store needs a non-empty claim owner');
    }
    await this.#seam.own((session) =>
      session.run('DELETE FROM snodra_saga_dispatch_leases WHERE saga_id = ? AND owner = ?', [sagaId, owner]),
    );
  }

  async pending(): Promise<number> {
    const result = await this.#seam.own((session) =>
      session.run('SELECT COUNT(*) AS n FROM snodra_saga_dispatch WHERE dispatched_at IS NULL AND failed_at IS NULL'),
    );
    return count(result.rows[0]?.n);
  }

  async #update(entryId: string, set: string, values: readonly unknown[]): Promise<void> {
    await this.#seam.own((session) =>
      session.run(`UPDATE snodra_saga_dispatch SET ${set} WHERE id = ?`, [...values, entryId]),
    );
  }
}

function readDispatch(row: Row): SagaDispatchDocument {
  const reason = nullableText(row, 'failure_reason');
  const pending = row.notice_pending;
  const attempts = row.notice_attempts;
  return {
    id: textOf(row, 'id'),
    sagaId: textOf(row, 'saga_id'),
    seq: Number(textOf(row, 'seq')),
    kind: textOf(row, 'kind') as DispatchKind,
    type: textOf(row, 'type'),
    payload: textOf(row, 'payload'),
    headers: headersFromJSON(textOf(row, 'headers')),
    routingKey: nullableText(row, 'routing_key'),
    createdAtMs: instant(row.created_at),
    dispatchedAtMs: nullableTime(row.dispatched_at),
    attempts: Number(row.attempts),
    nextAttemptAtMs: nullableTime(row.next_attempt_at),
    failedAtMs: nullableTime(row.failed_at),
    failureReason: reason as FailureReason | undefined,
    failureMessage: nullableText(row, 'failure_message'),
    noticePending: pending === null || pending === undefined ? undefined : flag(pending),
    noticeAttempts: attempts === null || attempts === undefined ? undefined : Number(attempts),
    noticeNextAtMs: nullableTime(row.notice_next_at),
  };
}

// ---- the deadlines -------------------------------------------------------------------------------

const DEADLINE_COLUMNS =
  'id, saga_type, saga_id, name, payload, payload_type, due_at, correlation_id, status, claimed_by, claimed_until, finished_at';

/** The deadlines and their scheduler. */
class SqlDeadlines implements DeadlineStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async insert(deadline: DeadlineDocument, tx?: Tx): Promise<void> {
    checkText('a deadline’s id', deadline.id, MAX_ID);
    checkText('a deadline’s saga id', deadline.sagaId, MAX_ID);
    checkText('a deadline’s saga type', deadline.sagaType, MAX_NAME);
    checkText('a deadline’s name', deadline.name, MAX_NAME);
    for (const [field, value] of [
      ['a deadline’s payload', deadline.payload],
      ['a deadline’s payload type', deadline.payloadType],
      ['a deadline’s correlation id', deadline.correlationId],
      ['a deadline’s claim owner', deadline.claimedBy],
    ] as const) {
      if (value !== undefined) {
        checkText(field, value, -1);
      }
    }
    await this.#seam.with(tx, (session) =>
      session.run(`INSERT INTO snodra_deadlines (${DEADLINE_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
        deadline.id,
        deadline.sagaType,
        deadline.sagaId,
        deadline.name,
        deadline.payload ?? null,
        deadline.payloadType ?? null,
        new Date(deadline.dueAtMs),
        // The column is NOT NULL: no correlation id is stored as '' and read back as none.
        deadline.correlationId ?? '',
        deadline.status,
        deadline.claimedBy ?? null,
        time(deadline.claimedUntilMs),
        time(deadline.finishedAtMs),
      ]),
    );
  }

  async findScheduled(deadlineId: string, tx?: Tx): Promise<DeadlineDocument | undefined> {
    const result = await this.#seam.with(tx, (session) =>
      session.run(`SELECT ${DEADLINE_COLUMNS} FROM snodra_deadlines WHERE id = ? AND status = 'SCHEDULED'`, [
        deadlineId,
      ]),
    );
    const row = result.rows[0];
    return row === undefined ? undefined : readDeadline(row);
  }

  async cancel(sagaId: string, deadlineId: string, nowMs: number, tx?: Tx): Promise<void> {
    await this.#cancelWhere('id = ? AND saga_id = ?', [deadlineId, sagaId], nowMs, tx);
  }

  async cancelByName(sagaId: string, name: string, nowMs: number, tx?: Tx): Promise<void> {
    await this.#cancelWhere('saga_id = ? AND name = ?', [sagaId, name], nowMs, tx);
  }

  async cancelAll(sagaId: string, nowMs: number, tx?: Tx): Promise<void> {
    await this.#cancelWhere('saga_id = ?', [sagaId], nowMs, tx);
  }

  async markFired(deadlineId: string, nowMs: number, tx?: Tx): Promise<boolean> {
    const fired = await this.#seam.with(tx, (session) =>
      session.run(
        "UPDATE snodra_deadlines SET status = 'FIRED', finished_at = ? WHERE id = ? AND status = 'SCHEDULED'",
        [new Date(nowMs), deadlineId],
      ),
    );
    return fired.affected === 1;
  }

  async claimDue(owner: string, nowMs: number, claimedUntilMs: number): Promise<DeadlineDocument | undefined> {
    if (owner === '') {
      throw new MessageStoreInvalidMessageError('the SQL message store needs a non-empty claim owner');
    }
    checkText('a deadline’s claim owner', owner, -1);
    const now = new Date(nowMs);
    return this.#seam.own(async (session) => {
      const row = (
        await session.run(
          `SELECT ${DEADLINE_COLUMNS} FROM snodra_deadlines WHERE status = 'SCHEDULED' AND due_at <= ? ` +
            'AND (claimed_until IS NULL OR claimed_until < ?) ORDER BY due_at, id LIMIT 1 FOR UPDATE SKIP LOCKED',
          [now, now],
        )
      ).rows[0];
      if (row === undefined) {
        return undefined;
      }
      const due = readDeadline(row);
      await session.run('UPDATE snodra_deadlines SET claimed_by = ?, claimed_until = ? WHERE id = ?', [
        owner,
        new Date(claimedUntilMs),
        due.id,
      ]);
      return { ...due, claimedBy: owner, claimedUntilMs };
    });
  }

  async countOverdueByName(nowMs: number): Promise<Readonly<Record<string, number>>> {
    const result = await this.#seam.own((session) =>
      session.run(
        "SELECT name, COUNT(*) AS n FROM snodra_deadlines WHERE status = 'SCHEDULED' AND due_at <= ? GROUP BY name",
        [new Date(nowMs)],
      ),
    );
    return countsBy(result, 'name');
  }

  async #cancelWhere(condition: string, values: readonly unknown[], nowMs: number, tx: Tx | undefined): Promise<void> {
    await this.#seam.with(tx, (session) =>
      session.run(
        `UPDATE snodra_deadlines SET status = 'CANCELLED', finished_at = ? WHERE ${condition} AND status = 'SCHEDULED'`,
        [new Date(nowMs), ...values],
      ),
    );
  }
}

function readDeadline(row: Row): DeadlineDocument {
  return {
    id: textOf(row, 'id'),
    sagaType: textOf(row, 'saga_type'),
    sagaId: textOf(row, 'saga_id'),
    name: textOf(row, 'name'),
    payload: nullableText(row, 'payload'),
    payloadType: nullableText(row, 'payload_type'),
    dueAtMs: instant(row.due_at),
    status: textOf(row, 'status') as DeadlineStatus,
    claimedBy: nullableText(row, 'claimed_by'),
    claimedUntilMs: nullableTime(row.claimed_until),
    finishedAtMs: nullableTime(row.finished_at),
    // None stored is '': read as absent (the runtime then uses the deadline id).
    correlationId: textOf(row, 'correlation_id') || undefined,
  };
}

// ---- the parked saga events ----------------------------------------------------------------------

const FAILURE_COLUMNS =
  'id, saga_type, event_id, event_type, payload, headers, error, attempts, first_failed_at, last_failed_at';

/** MySQL's update of a failure saved again: every column from the row the statement tried to insert. */
const MYSQL_FAILURE_SET =
  'id = VALUES(id), saga_type = VALUES(saga_type), event_id = VALUES(event_id), event_type = VALUES(event_type), ' +
  'payload = VALUES(payload), headers = VALUES(headers), error = VALUES(error), attempts = VALUES(attempts), ' +
  'first_failed_at = VALUES(first_failed_at), last_failed_at = VALUES(last_failed_at)';

/** PostgreSQL's update of a failure saved again. */
const POSTGRES_FAILURE_SET =
  'id = EXCLUDED.id, saga_type = EXCLUDED.saga_type, event_id = EXCLUDED.event_id, event_type = EXCLUDED.event_type, ' +
  'payload = EXCLUDED.payload, headers = EXCLUDED.headers, error = EXCLUDED.error, attempts = EXCLUDED.attempts, ' +
  'first_failed_at = EXCLUDED.first_failed_at, last_failed_at = EXCLUDED.last_failed_at';

/** The parked saga events, keyed by the SHA-256 of `<sagaType>:<eventId>` (`id_hash`; the id itself in `id`). */
class SqlSagaFailures implements FailureStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  /**
   * In a transaction the read locks the row (`FOR UPDATE`) until the transaction ends, so the
   * delete or the update that follows it writes the failure it read; outside one it locks nothing.
   */
  async find(failureId: string, tx?: Tx): Promise<SagaFailureDocument | undefined> {
    checkText('a saga failure’s id', failureId, -1);
    const result = await this.#seam.with(tx, (session, joined) =>
      session.run(
        `SELECT ${FAILURE_COLUMNS} FROM snodra_saga_failures WHERE id_hash = ?${joined ? ' FOR UPDATE' : ''}`,
        [hash(failureId)],
      ),
    );
    const row = result.rows[0];
    return row === undefined ? undefined : readFailure(row);
  }

  /**
   * Inserts or replaces the failure in one statement (`ON CONFLICT … DO UPDATE` on PostgreSQL,
   * `ON DUPLICATE KEY UPDATE` on MySQL): never a delete first, which on MySQL would take a gap lock
   * and deadlock two first-time saves.
   */
  async save(failure: SagaFailureDocument, tx?: Tx): Promise<void> {
    checkText('a saga failure’s id', failure.id, -1);
    checkText('a saga failure’s saga type', failure.sagaType, MAX_NAME);
    checkText('a saga failure’s event id', failure.eventId, -1);
    checkText('a saga failure’s event type', failure.eventType, -1);
    checkText('a saga failure’s payload', failure.payload, -1);
    checkText('a saga failure’s error', failure.error, -1);
    const postgres = this.#seam.driver === 'postgres';
    const statement =
      `INSERT INTO snodra_saga_failures (id_hash, ${FAILURE_COLUMNS}) ` +
      `VALUES (?, ?, ?, ?, ?, ?, CAST(? AS ${this.#seam.jsonType()}), ?, ?, ?, ?) ` +
      (postgres
        ? `ON CONFLICT (id_hash) DO UPDATE SET ${POSTGRES_FAILURE_SET}`
        : `ON DUPLICATE KEY UPDATE ${MYSQL_FAILURE_SET}`);
    const values = [
      hash(failure.id),
      failure.id,
      failure.sagaType,
      failure.eventId,
      failure.eventType,
      failure.payload,
      headersJSON(failure.headers),
      cutFreeText(failure.error),
      failure.attempts,
      new Date(failure.firstFailedAtMs),
      new Date(failure.lastFailedAtMs),
    ];
    await this.#seam.with(tx, (session) => session.run(statement, values));
  }

  async delete(failureId: string, tx?: Tx): Promise<boolean> {
    checkText('a saga failure’s id', failureId, -1);
    const deleted = await this.#seam.with(tx, (session) =>
      session.run('DELETE FROM snodra_saga_failures WHERE id_hash = ?', [hash(failureId)]),
    );
    return deleted.affected === 1;
  }

  async failedAgain(failureId: string, error: string, attempts: number, nowMs: number, tx?: Tx): Promise<boolean> {
    checkText('a saga failure’s id', failureId, -1);
    checkText('a saga failure’s error', error, -1);
    const updated = await this.#seam.with(tx, (session) =>
      session.run(
        'UPDATE snodra_saga_failures SET attempts = attempts + ?, error = ?, last_failed_at = ? WHERE id_hash = ?',
        [attempts, cutFreeText(error), new Date(nowMs), hash(failureId)],
      ),
    );
    return updated.affected === 1;
  }

  async list(sagaType?: string, tx?: Tx): Promise<readonly SagaFailureDocument[]> {
    if (sagaType !== undefined) {
      checkText('a saga failure’s saga type', sagaType, MAX_NAME);
    }
    const result = await this.#seam.with(tx, (session) =>
      session.run(
        `SELECT ${FAILURE_COLUMNS} FROM snodra_saga_failures` +
          (sagaType === undefined ? '' : ' WHERE saga_type = ?') +
          ' ORDER BY last_failed_at, id_hash',
        sagaType === undefined ? [] : [sagaType],
      ),
    );
    return result.rows.map(readFailure);
  }
}

function readFailure(row: Row): SagaFailureDocument {
  return {
    id: textOf(row, 'id'),
    sagaType: textOf(row, 'saga_type'),
    eventId: textOf(row, 'event_id'),
    eventType: textOf(row, 'event_type'),
    payload: textOf(row, 'payload'),
    headers: headersFromJSON(textOf(row, 'headers')),
    error: textOf(row, 'error'),
    attempts: Number(row.attempts),
    firstFailedAtMs: instant(row.first_failed_at),
    lastFailedAtMs: instant(row.last_failed_at),
  };
}

// ---- the saga stage's markers --------------------------------------------------------------------

/** The saga stage's exactly-once markers, in `snodra_processed_events`. */
class SqlSagaMarkers implements SagaMarkerStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async exists(markerId: string, tx?: Tx): Promise<boolean> {
    checkText('a marker’s id', markerId, -1);
    const result = await this.#seam.with(tx, (session) =>
      session.run('SELECT id_hash FROM snodra_processed_events WHERE id_hash = ?', [hash(markerId)]),
    );
    return result.rows.length > 0;
  }

  /** A plain insert: a duplicate is the driver's duplicate key, `MessageStoreConflictError`. */
  async insert(markerId: string, type: string, nowMs: number, tx?: Tx): Promise<void> {
    checkText('a marker’s id', markerId, -1);
    checkText('a marker’s type', type, -1);
    await this.#seam.with(tx, (session) =>
      session.run('INSERT INTO snodra_processed_events (id_hash, id, type, processed_at) VALUES (?, ?, ?, ?)', [
        hash(markerId),
        markerId,
        type,
        new Date(nowMs),
      ]),
    );
  }
}

// ---- values --------------------------------------------------------------------------------------

function time(ms: number | undefined): Date | null {
  return ms === undefined ? null : new Date(ms);
}

function nullableText(row: Row, name: string): string | undefined {
  const value = row[name];
  return value === null || value === undefined ? undefined : textOf(row, name);
}

function nullableTime(value: unknown): number | undefined {
  return value === null || value === undefined ? undefined : instant(value);
}

function countsBy(result: StatementResult, name: string): Readonly<Record<string, number>> {
  const counts: Record<string, number> = {};
  for (const row of result.rows) {
    counts[textOf(row, name)] = count(row.n);
  }
  return counts;
}

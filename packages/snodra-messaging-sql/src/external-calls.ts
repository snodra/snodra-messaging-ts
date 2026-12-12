/**
 * The idempotent external calls of the SQL message store, on the published layout's
 * `snodra_external_calls` table: one row per idempotency key, keyed by the key's SHA-256
 * (`id_hash`, the key itself in `id`), `reply` and `error` the JSON text written.
 *
 * - **Every operation commits on its own**, on a session of the store's, never in the caller's
 *   transaction: a handler that rolls back never forgets a call that happened.
 * - **Every write after the insert is conditional**: on the record the caller owns (`IN_PROGRESS`
 *   and its owner) or on the record it read (`IN_PROGRESS` with the same owner, lease, attempts and
 *   update time), so a call whose lease ran out never overwrites the record of the call that took
 *   it over.
 */

import type { ExternalCall, ExternalCallStatus, ExternalCallStore } from 'snodra-messaging';
import type { PortSeam, PortSession } from './seam.js';
import { checkText, hash, instant, isUniqueViolation, type Row, textOf } from './values.js';

/** The columns one record is read from. */
const COLUMNS = 'id, status, reply, error, attempts, updated_at, lease_until, owner';

/** A settled record: no owner, no lease, updated now. */
const SETTLE = 'updated_at = ?, lease_until = NULL, owner = NULL';

/** The record of a key in progress, owned by the caller. */
const OWNED = "id_hash = ? AND status = 'IN_PROGRESS' AND owner = ?";

/** The external calls of the SQL message store: see the module comment. */
export class SqlExternalCalls implements ExternalCallStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async insert(call: ExternalCall): Promise<boolean> {
    checkText('an external call’s key', call.key, -1);
    checkOptional('an external call’s reply', call.reply);
    checkOptional('an external call’s error', call.error);
    checkOptional('an external call’s owner', call.owner);
    const postgres = this.#seam.driver === 'postgres';
    const statement =
      'INSERT INTO snodra_external_calls (id_hash, id, status, reply, error, attempts, updated_at, lease_until, owner) ' +
      `VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)${postgres ? ' ON CONFLICT (id_hash) DO NOTHING' : ''}`;
    const values = [
      hash(call.key),
      call.key,
      call.status,
      call.reply ?? null,
      call.error ?? null,
      call.attempts,
      new Date(call.updatedAtMs),
      time(call.leaseUntilMs),
      call.owner ?? null,
    ];
    return this.#seam.own(async (session) => {
      try {
        return (await session.run(statement, values)).affected === 1;
      } catch (error) {
        // On MySQL a duplicate key is an error, not an affected row of 0.
        if (!postgres && isUniqueViolation(error)) {
          return false;
        }
        throw error;
      }
    });
  }

  async find(key: string): Promise<ExternalCall | undefined> {
    checkText('an external call’s key', key, -1);
    return this.#seam.own((session) => this.#read(session, key));
  }

  async takeOver(
    seen: ExternalCall,
    owner: string,
    leaseUntilMs: number,
    nowMs: number,
  ): Promise<ExternalCall | undefined> {
    checkText('an external call’s key', seen.key, -1);
    checkText('an external call’s owner', owner, -1);
    const read = asRead(seen);
    return this.#seam.own(async (session) => {
      const updated = await session.run(
        'UPDATE snodra_external_calls SET lease_until = ?, updated_at = ?, owner = ?, attempts = attempts + 1 ' +
          `WHERE ${read.sql}`,
        [new Date(leaseUntilMs), new Date(nowMs), owner, ...read.values],
      );
      // The row is this transaction's until it commits: the read sees the update.
      return updated.affected === 1 ? this.#read(session, seen.key) : undefined;
    });
  }

  async expire(seen: ExternalCall, nowMs: number): Promise<boolean> {
    checkText('an external call’s key', seen.key, -1);
    const read = asRead(seen);
    return this.#write(`UPDATE snodra_external_calls SET ${SETTLE}, status = 'UNKNOWN' WHERE ${read.sql}`, [
      new Date(nowMs),
      ...read.values,
    ]);
  }

  async succeed(key: string, owner: string, reply: string, nowMs: number): Promise<boolean> {
    checkText('an external call’s key', key, -1);
    checkText('an external call’s reply', reply, -1);
    return this.#settle('SUCCEEDED', 'reply = ?, error = NULL', [reply], key, owner, nowMs);
  }

  async fail(key: string, owner: string, error: string, nowMs: number): Promise<boolean> {
    checkText('an external call’s key', key, -1);
    checkText('an external call’s error', error, -1);
    return this.#settle('FAILED', 'error = ?', [error], key, owner, nowMs);
  }

  async markUnknown(key: string, owner: string, nowMs: number): Promise<boolean> {
    checkText('an external call’s key', key, -1);
    return this.#settle('UNKNOWN', undefined, [], key, owner, nowMs);
  }

  async reset(key: string, owner: string): Promise<boolean> {
    checkText('an external call’s key', key, -1);
    return this.#write(`DELETE FROM snodra_external_calls WHERE ${OWNED}`, [hash(key), owner]);
  }

  #settle(
    status: ExternalCallStatus,
    outcome: string | undefined,
    outcomeValues: readonly unknown[],
    key: string,
    owner: string,
    nowMs: number,
  ): Promise<boolean> {
    const set = `${SETTLE}, status = '${status}'${outcome === undefined ? '' : `, ${outcome}`}`;
    return this.#write(`UPDATE snodra_external_calls SET ${set} WHERE ${OWNED}`, [
      new Date(nowMs),
      ...outcomeValues,
      hash(key),
      owner,
    ]);
  }

  async #write(statement: string, values: readonly unknown[]): Promise<boolean> {
    return this.#seam.own(async (session) => (await session.run(statement, values)).affected === 1);
  }

  async #read(session: PortSession, key: string): Promise<ExternalCall | undefined> {
    const result = await session.run(`SELECT ${COLUMNS} FROM snodra_external_calls WHERE id_hash = ?`, [hash(key)]);
    const row = result.rows[0];
    return row === undefined ? undefined : readCall(row);
  }
}

/**
 * The record `seen` as read, still in progress: its owner, lease, attempts and update time (a null
 * one as null). Stricter than the owner and lease alone, so a record taken over and lapsed again
 * by the same owner token is never mistaken for the one read.
 */
// TODO(spec-gap): SG-40
function asRead(seen: ExternalCall): { sql: string; values: unknown[] } {
  const values: unknown[] = [hash(seen.key), seen.attempts, new Date(seen.updatedAtMs)];
  let sql = "id_hash = ? AND status = 'IN_PROGRESS' AND attempts = ? AND updated_at = ?";
  if (seen.owner === undefined) {
    sql += ' AND owner IS NULL';
  } else {
    sql += ' AND owner = ?';
    values.push(seen.owner);
  }
  if (seen.leaseUntilMs === undefined) {
    sql += ' AND lease_until IS NULL';
  } else {
    sql += ' AND lease_until = ?';
    values.push(new Date(seen.leaseUntilMs));
  }
  return { sql, values };
}

function checkOptional(field: string, value: string | undefined): void {
  if (value !== undefined) {
    checkText(field, value, -1);
  }
}

function time(ms: number | undefined): Date | null {
  return ms === undefined ? null : new Date(ms);
}

function nullable(row: Row, name: string): string | undefined {
  const value = row[name];
  return value === null || value === undefined ? undefined : textOf(row, name);
}

function readCall(row: Row): ExternalCall {
  const lease = row.lease_until;
  return {
    key: textOf(row, 'id'),
    status: textOf(row, 'status') as ExternalCallStatus,
    reply: nullable(row, 'reply'),
    error: nullable(row, 'error'),
    attempts: Number(row.attempts),
    updatedAtMs: instant(row.updated_at),
    leaseUntilMs: lease === null || lease === undefined ? undefined : instant(lease),
    owner: nullable(row, 'owner'),
  };
}

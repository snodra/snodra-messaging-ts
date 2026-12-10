/**
 * The processors' control state of the SQL message store, on the published layout's
 * `snodra_processor_control` table: one row per processor, created by the first write that needs
 * it, holding the pause, the reset operation whose lock it holds and the open replay ranges.
 *
 * - **Every write commits on its own**, on a session of the store's, never in the caller's
 *   transaction: a pause or a reset lock outlives a handler that rolls back.
 * - **A lock is one conditional update after a renewal.** The holder renews by its own operation id
 *   (whatever the lease says); otherwise the lock is taken only when it is free or the holder's
 *   lease has passed (`op_id IS NULL OR op_lease_until <= ?`), and a refusal reads the row once to
 *   name the holder. A take that matched no row but finds the same operation holding it is a
 *   renewal from a second instance whose read ran before the holder's prepare committed.
 * - **The replay ranges are one JSON document**, an array of `{ "source", "segment", "from",
 *   "until" }` — `from` is the range's start, the key every library of the layout writes — in the
 *   order they were set.
 */

import {
  type ControlOperation,
  type Locked,
  MessageStoreFailedError,
  type ProcessorControlState,
  type ProcessorControlStore,
  RESET_KIND,
  type ReplayRange,
} from 'snodra-messaging';
import type { PortSeam, PortSession } from './seam.js';
import {
  checkOptionalText,
  checkText,
  flag,
  instant,
  MAX_POSITION,
  MAX_PROCESSOR,
  MAX_SEGMENT,
  MAX_SOURCE,
  messageOf,
  type Row,
  textOf,
} from './values.js';

/** The columns one processor's state is read from. */
const COLUMNS =
  'processor, paused, paused_at, paused_by, op_id, op_kind, op_lease_until, op_prepared_at, replay, updated_at';

/** The processors' control state of the SQL message store: see the module comment. */
export class SqlControl implements ProcessorControlStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async get(processor: string): Promise<ProcessorControlState> {
    checkOptionalText('a processor’s name', processor, MAX_PROCESSOR);
    const result = await this.#seam.own((session) =>
      session.run(`SELECT ${COLUMNS} FROM snodra_processor_control WHERE processor = ?`, [processor]),
    );
    return controlState(processor, result.rows[0]);
  }

  async setPaused(processor: string, paused: boolean, by: string, nowMs: number): Promise<void> {
    checkText('a processor’s name', processor, MAX_PROCESSOR);
    checkText('a pause’s control id', by, -1);
    const now = new Date(nowMs);
    await this.#seam.own(async (session) => {
      await this.#ensure(session, processor);
      await session.run(
        'UPDATE snodra_processor_control SET paused = ?, paused_at = ?, paused_by = ?, updated_at = ? ' +
          'WHERE processor = ?',
        [paused, paused ? now : null, paused ? by : null, now, processor],
      );
    });
  }

  async lock(processor: string, operation: string, leaseUntilMs: number, nowMs: number): Promise<Locked> {
    checkText('a processor’s name', processor, MAX_PROCESSOR);
    checkText('a reset’s operation id', operation, -1);
    const lease = new Date(leaseUntilMs);
    const now = new Date(nowMs);
    return this.#seam.own(async (session) => {
      await this.#ensure(session, processor);
      if ((await this.#renew(session, processor, operation, lease, now)) === 1) {
        return { taken: true, holder: undefined };
      }
      const taken = await session.run(
        'UPDATE snodra_processor_control SET op_id = ?, op_kind = ?, op_lease_until = ?, op_prepared_at = ?, ' +
          'updated_at = ? WHERE processor = ? AND (op_id IS NULL OR op_lease_until <= ?)',
        [operation, RESET_KIND, lease, now, now, processor, now],
      );
      if (taken.affected === 1) {
        return { taken: true, holder: undefined };
      }
      const state = await this.#getOn(session, processor);
      if (state.operation !== undefined && state.operation.id === operation) {
        // Another instance prepared the same operation concurrently: this transaction's renewal ran
        // before that prepare committed. A fresh statement sees the commit, and a prepare for the
        // operation that holds the lock is a renewal, not a refusal.
        if ((await this.#renew(session, processor, operation, lease, now)) === 1) {
          return { taken: true, holder: undefined };
        }
      }
      return { taken: false, holder: state.operation };
    });
  }

  async extend(processor: string, operation: string, leaseUntilMs: number, nowMs: number): Promise<boolean> {
    checkText('a processor’s name', processor, MAX_PROCESSOR);
    checkText('a reset’s operation id', operation, -1);
    const renewed = await this.#seam.own((session) =>
      this.#renew(session, processor, operation, new Date(leaseUntilMs), new Date(nowMs)),
    );
    return renewed === 1;
  }

  async release(processor: string, operation: string, nowMs: number): Promise<boolean> {
    return this.#clear(processor, operation, nowMs, false);
  }

  async expire(processor: string, operation: string, nowMs: number): Promise<boolean> {
    return this.#clear(processor, operation, nowMs, true);
  }

  async setReplay(processor: string, ranges: readonly ReplayRange[], nowMs: number): Promise<void> {
    checkText('a processor’s name', processor, MAX_PROCESSOR);
    const replay = encodeReplay(ranges);
    await this.#seam.own(async (session) => {
      await this.#ensure(session, processor);
      await session.run(
        `UPDATE snodra_processor_control SET replay = CAST(? AS ${this.#seam.jsonType()}), updated_at = ? ` +
          'WHERE processor = ?',
        [replay, new Date(nowMs), processor],
      );
    });
  }

  async removeRange(processor: string, replayRange: ReplayRange, nowMs: number): Promise<boolean> {
    checkText('a processor’s name', processor, MAX_PROCESSOR);
    encodeReplay([replayRange]);
    return this.#seam.own(async (session) => {
      const row = await session.run(
        `SELECT CAST(replay AS ${this.#seam.driver === 'postgres' ? 'TEXT' : 'CHAR'}) AS replay ` +
          'FROM snodra_processor_control WHERE processor = ? FOR UPDATE',
        [processor],
      );
      const stored = row.rows[0];
      if (stored === undefined) {
        return false;
      }
      const ranges = decodeReplay(stored);
      const index = ranges.findIndex((range) => sameRange(range, replayRange));
      if (index < 0) {
        return false;
      }
      ranges.splice(index, 1);
      await session.run(
        `UPDATE snodra_processor_control SET replay = CAST(? AS ${this.#seam.jsonType()}), updated_at = ? ` +
          'WHERE processor = ?',
        [encodeReplay(ranges), new Date(nowMs), processor],
      );
      return true;
    });
  }

  // TODO(spec-gap): SG-37
  /** Moves the lease of `operation` when it holds the lock; how many rows it wrote. */
  async #renew(session: PortSession, processor: string, operation: string, lease: Date, now: Date): Promise<number> {
    const result = await session.run(
      'UPDATE snodra_processor_control SET op_lease_until = ?, updated_at = ? WHERE processor = ? AND op_id = ?',
      [lease, now, processor, operation],
    );
    return result.affected;
  }

  /** Clears the lock when `operation` holds it (and its lease passed, for an expiry); whether it did. */
  async #clear(processor: string, operation: string, nowMs: number, expiredOnly: boolean): Promise<boolean> {
    checkText('a processor’s name', processor, MAX_PROCESSOR);
    checkText('a reset’s operation id', operation, -1);
    const now = new Date(nowMs);
    let statement =
      'UPDATE snodra_processor_control SET op_id = NULL, op_kind = NULL, op_lease_until = NULL, ' +
      'op_prepared_at = NULL, updated_at = ? WHERE processor = ? AND op_id = ?';
    const values: unknown[] = [now, processor, operation];
    if (expiredOnly) {
      statement += ' AND op_lease_until <= ?';
      values.push(now);
    }
    const result = await this.#seam.own((session) => session.run(statement, values));
    return result.affected === 1;
  }

  /** Creates the processor's row when it has none: not paused, no operation, no replay ranges. */
  async #ensure(session: PortSession, processor: string): Promise<void> {
    const statement =
      'INSERT INTO snodra_processor_control (processor, paused, replay) ' +
      `VALUES (?, FALSE, CAST(? AS ${this.#seam.jsonType()}))` +
      (this.#seam.driver === 'postgres'
        ? ' ON CONFLICT (processor) DO NOTHING'
        : ' ON DUPLICATE KEY UPDATE processor = processor');
    await session.run(statement, [processor, '[]']);
  }

  /** The state of `processor` in `session`, read inside the writing transaction. */
  async #getOn(session: PortSession, processor: string): Promise<ProcessorControlState> {
    const result = await session.run(`SELECT ${COLUMNS} FROM snodra_processor_control WHERE processor = ?`, [
      processor,
    ]);
    return controlState(processor, result.rows[0]);
  }
}

/** One row as the control state it holds; the zero state when there is no row. */
function controlState(processor: string, row: Row | undefined): ProcessorControlState {
  if (row === undefined) {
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
  let operation: ControlOperation | undefined;
  if (row.op_id !== null && row.op_id !== undefined) {
    operation = {
      id: textOf(row, 'op_id'),
      kind: row.op_kind === null || row.op_kind === undefined ? RESET_KIND : textOf(row, 'op_kind'),
      leaseUntilMs: row.op_lease_until === null || row.op_lease_until === undefined ? 0 : instant(row.op_lease_until),
      preparedAtMs: row.op_prepared_at === null || row.op_prepared_at === undefined ? 0 : instant(row.op_prepared_at),
    };
  }
  return {
    processor: textOf(row, 'processor'),
    paused: flag(row.paused),
    pausedAtMs: row.paused_at === null || row.paused_at === undefined ? undefined : instant(row.paused_at),
    pausedBy: row.paused_by === null || row.paused_by === undefined ? undefined : textOf(row, 'paused_by'),
    operation,
    replay: decodeReplay(row),
    updatedAtMs: row.updated_at === null || row.updated_at === undefined ? undefined : instant(row.updated_at),
  };
}

/** The replay ranges as the layout's JSON document: `from` is the range's start, the cross-language key. */
function encodeReplay(ranges: readonly ReplayRange[]): string {
  const stored: Array<Record<string, string>> = [];
  for (const range of ranges) {
    checkOptionalText('a replay range’s source', range.source, MAX_SOURCE);
    checkOptionalText('a replay range’s segment', range.segment, MAX_SEGMENT);
    checkOptionalText('a replay range’s from position', range.start, MAX_POSITION);
    checkOptionalText('a replay range’s until position', range.until, MAX_POSITION);
    stored.push({ source: range.source, segment: range.segment, from: range.start, until: range.until });
  }
  return JSON.stringify(stored);
}

/** Reads a replay column: its ranges in the order they were set; a document that is not one is a failure. */
function decodeReplay(row: Row): ReplayRange[] {
  const value = row.replay;
  if (value === null || value === undefined) {
    return [];
  }
  const text = String(value).trim();
  if (text === '' || text === 'null') {
    return [];
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch (error) {
    throw new MessageStoreFailedError(`the SQL message store cannot read a replay column: ${messageOf(error)}`, {
      cause: error instanceof Error ? error : undefined,
    });
  }
  if (!Array.isArray(parsed)) {
    throw new MessageStoreFailedError('the SQL message store cannot read a replay column: it is not a JSON array');
  }
  const ranges: ReplayRange[] = [];
  for (const item of parsed) {
    if (item === null || typeof item !== 'object' || Array.isArray(item)) {
      continue;
    }
    const stored = item as Record<string, unknown>;
    const source = stored.source;
    const segment = stored.segment;
    const start = stored.from;
    const until = stored.until;
    if (typeof source !== 'string' || typeof segment !== 'string') {
      continue;
    }
    if (typeof start !== 'string' || typeof until !== 'string') {
      continue;
    }
    ranges.push({ source, segment, start, until });
  }
  return ranges;
}

/** Whether two ranges are the same range, field for field. */
function sameRange(a: ReplayRange, b: ReplayRange): boolean {
  return a.source === b.source && a.segment === b.segment && a.start === b.start && a.until === b.until;
}

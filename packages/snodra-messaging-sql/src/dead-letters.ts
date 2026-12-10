/**
 * The dead letters of the SQL message store, on the published layout's `snodra_dead_letters`
 * table: one row per `(processor, source, segment, position)` — the id — sequenced per
 * `(processor, key)` by position. A decimal position is compared by value through `position_num`
 * and any other by its bytes, and a bound only ever meets positions of its own kind; the order is
 * `position_num IS NULL, position_num, position, id`, so the decimal positions come first by value
 * and the others after them.
 *
 * - **Every write commits on its own**, but a retry's `deleteIn`, which joins the caller's
 *   transaction so the letter goes with the record's marker and its handlers' effects.
 * - **The expired are gone.** Every read and write filters `expire_at > now`, so a letter whose
 *   retention passed never blocks its key (and can be parked again), and the store's background
 *   sweep deletes it in batches.
 * - **The payload is the record's bytes.** The layout holds it as text when it is UTF-8 without
 *   U+0000 and as `payload_binary` otherwise, so a payload that is not JSON is returned byte for
 *   byte.
 */

import type { DeadLetter, DeadLetterError, DeadLetterStore, DeadLetterSummary, Parked, Tx } from 'snodra-messaging';
import type { PortSeam } from './seam.js';
import {
  checkOptionalText,
  checkText,
  count,
  cutFreeText,
  encoder,
  hash,
  headersFromJSON,
  headersJSON,
  instant,
  isUniqueViolation,
  MAX_LETTER_ID,
  MAX_POSITION,
  MAX_PROCESSOR,
  MAX_SEGMENT,
  MAX_SOURCE,
  placeholders,
  positionBound,
  positionNumber,
  type Row,
  textOf,
} from './values.js';

/** The columns one letter is read from, in the order `readLetter` takes them by name. */
const COLUMNS =
  'id, processor, source, segment, position, event_key, event_id, event_type, headers, payload, payload_binary, ' +
  'reason, error_type, error_message, blocked_by, attempts, parked_at, last_attempt_at, expire_at, replay';

/** The order of a key's letters: the decimal positions by value first, then the others by bytes, then the id. */
const ORDER = 'ORDER BY position_num IS NULL, position_num, position, id';

/** The dead letters of the SQL message store: see the module comment. */
export class SqlDeadLetters implements DeadLetterStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async park(letter: DeadLetter): Promise<Parked> {
    const seam = this.#seam;
    checkText('a dead letter’s id', letter.id, MAX_LETTER_ID);
    checkText('a dead letter’s processor', letter.processor, MAX_PROCESSOR);
    checkText('a dead letter’s source', letter.source, MAX_SOURCE);
    checkText('a dead letter’s segment', letter.segment, MAX_SEGMENT);
    checkText('a dead letter’s position', letter.position, MAX_POSITION);
    if (letter.key !== undefined) {
      checkText('a dead letter’s key', letter.key, -1);
    }
    if (letter.eventId !== undefined) {
      checkText('a dead letter’s event id', letter.eventId, -1);
    }
    if (letter.eventType !== undefined) {
      checkText('a dead letter’s event type', letter.eventType, -1);
    }
    if (letter.blockedBy !== undefined) {
      checkText('a dead letter’s blocked-by id', letter.blockedBy, -1);
    }
    const headers = headersJSON(letter.headers);
    const payload = letterPayload(letter.payload);
    const statement =
      'INSERT INTO snodra_dead_letters (id, processor, source, segment, position, position_num, event_key, ' +
      'event_key_hash, event_id, event_type, headers, payload, payload_binary, reason, error_type, error_message, ' +
      'blocked_by, attempts, parked_at, last_attempt_at, expire_at, replay) ' +
      `VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS ${seam.jsonType()}), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)` +
      (seam.driver === 'postgres' ? ' ON CONFLICT (id) DO NOTHING' : '');
    const values = [
      letter.id,
      letter.processor,
      letter.source,
      letter.segment,
      letter.position,
      positionNumber(letter.position) ?? null,
      letter.key ?? null,
      letter.key === undefined ? null : hash(letter.key),
      letter.eventId ?? null,
      letter.eventType ?? null,
      headers,
      payload.text,
      payload.binary,
      letter.reason,
      cutFreeText(letter.error.type),
      cutFreeText(letter.error.message),
      letter.blockedBy ?? null,
      letter.attempts,
      new Date(letter.parkedAtMs),
      new Date(letter.lastAttemptAtMs),
      new Date(letter.expireAtMs),
      letter.replay,
    ];
    return seam.own(async (session) => {
      // A letter of the same id whose retention passed is gone: its id is free again.
      await session.run('DELETE FROM snodra_dead_letters WHERE id = ? AND expire_at <= ?', [
        letter.id,
        new Date(seam.now()),
      ]);
      try {
        const result = await session.run(statement, values);
        return result.affected === 1 ? 'new' : 'already';
      } catch (error) {
        // On MySQL a duplicate key is an error rather than an affected row of 0.
        if (seam.driver === 'mysql' && isUniqueViolation(error)) {
          return 'already';
        }
        throw error;
      }
    });
  }

  async head(processor: string, key: string): Promise<string | undefined> {
    checkOptionalText('a dead letter’s processor', processor, MAX_PROCESSOR);
    checkText('a dead letter’s key', key, -1);
    const result = await this.#seam.own((session) =>
      session.run(
        'SELECT id FROM snodra_dead_letters WHERE processor = ? AND event_key_hash = ? ' +
          `AND reason <> 'INVALID' AND expire_at > ? ${ORDER} LIMIT 1`,
        [processor, hash(key), new Date(this.#seam.now())],
      ),
    );
    return result.rows[0] === undefined ? undefined : textOf(result.rows[0], 'id');
  }

  async earlier(processor: string, key: string, position: string): Promise<string | undefined> {
    checkOptionalText('a dead letter’s processor', processor, MAX_PROCESSOR);
    checkText('a dead letter’s key', key, -1);
    checkText('a dead letter’s position', position, MAX_POSITION);
    const bound = positionBound('<', position);
    const result = await this.#seam.own((session) =>
      session.run(
        'SELECT id FROM snodra_dead_letters WHERE processor = ? AND event_key_hash = ? ' +
          `AND reason <> 'INVALID' AND expire_at > ? AND ${bound.sql} ${ORDER} LIMIT 1`,
        [processor, hash(key), new Date(this.#seam.now()), bound.value],
      ),
    );
    return result.rows[0] === undefined ? undefined : textOf(result.rows[0], 'id');
  }

  async parkedKeys(processor: string, source: string, segments: readonly string[]): Promise<ReadonlySet<string>> {
    if (segments.length === 0) {
      return new Set();
    }
    checkOptionalText('a dead letter’s processor', processor, MAX_PROCESSOR);
    checkOptionalText('a dead letter’s source', source, MAX_SOURCE);
    for (const segment of segments) {
      checkText('a dead letter’s segment', segment, MAX_SEGMENT);
    }
    const result = await this.#seam.own((session) =>
      session.run(
        'SELECT DISTINCT event_key FROM snodra_dead_letters ' +
          `WHERE processor = ? AND source = ? AND segment IN (${placeholders(segments.length)}) ` +
          "AND event_key IS NOT NULL AND reason <> 'INVALID' AND expire_at > ?",
        [processor, source, ...segments, new Date(this.#seam.now())],
      ),
    );
    return new Set(result.rows.map((row) => textOf(row, 'event_key')));
  }

  async get(id: string): Promise<DeadLetter | undefined> {
    checkText('a dead letter’s id', id, MAX_LETTER_ID);
    const result = await this.#seam.own((session) =>
      session.run(`SELECT ${COLUMNS} FROM snodra_dead_letters WHERE id = ? AND expire_at > ?`, [
        id,
        new Date(this.#seam.now()),
      ]),
    );
    const row = result.rows[0];
    return row === undefined ? undefined : readLetter(row);
  }

  async list(processor?: string, limit?: number): Promise<readonly DeadLetter[]> {
    checkOptionalText('a dead letter’s processor', processor, MAX_PROCESSOR);
    const values: unknown[] = [new Date(this.#seam.now())];
    let statement = `SELECT ${COLUMNS} FROM snodra_dead_letters WHERE expire_at > ?`;
    if (processor !== undefined) {
      statement += ' AND processor = ?';
      values.push(processor);
    }
    statement += ' ORDER BY parked_at, id';
    if (limit !== undefined) {
      statement += ' LIMIT ?';
      values.push(Math.max(0, Math.trunc(limit)));
    }
    const result = await this.#seam.own((session) => session.run(statement, values));
    return result.rows.map(readLetter);
  }

  async summaries(processor: string): Promise<readonly DeadLetterSummary[]> {
    checkOptionalText('a dead letter’s processor', processor, MAX_PROCESSOR);
    const result = await this.#seam.own((session) =>
      session.run(
        'SELECT id, event_key, position, reason, parked_at FROM snodra_dead_letters ' +
          `WHERE processor = ? AND expire_at > ? ${ORDER}`,
        [processor, new Date(this.#seam.now())],
      ),
    );
    return result.rows.map((row) => ({
      id: textOf(row, 'id'),
      key: row.event_key === null || row.event_key === undefined ? undefined : textOf(row, 'event_key'),
      position: textOf(row, 'position'),
      reason: textOf(row, 'reason') as DeadLetterSummary['reason'],
      parkedAtMs: instant(row.parked_at),
    }));
  }

  async count(processor?: string): Promise<number> {
    checkOptionalText('a dead letter’s processor', processor, MAX_PROCESSOR);
    const values: unknown[] = [new Date(this.#seam.now())];
    let statement = 'SELECT COUNT(*) AS n FROM snodra_dead_letters WHERE expire_at > ?';
    if (processor !== undefined) {
      statement += ' AND processor = ?';
      values.push(processor);
    }
    const result = await this.#seam.own((session) => session.run(statement, values));
    return count(result.rows[0]?.n);
  }

  async delete(id: string): Promise<boolean> {
    checkText('a dead letter’s id', id, MAX_LETTER_ID);
    const result = await this.#seam.own((session) =>
      session.run('DELETE FROM snodra_dead_letters WHERE id = ? AND expire_at > ?', [id, new Date(this.#seam.now())]),
    );
    return result.affected > 0;
  }

  async deleteIn(id: string, tx?: Tx): Promise<boolean> {
    checkText('a dead letter’s id', id, MAX_LETTER_ID);
    const result = await this.#seam.with(tx, (session) =>
      session.run('DELETE FROM snodra_dead_letters WHERE id = ? AND expire_at > ?', [id, new Date(this.#seam.now())]),
    );
    return result.affected > 0;
  }

  async recordFailure(id: string, error: DeadLetterError, nowMs: number): Promise<boolean> {
    checkText('a dead letter’s id', id, MAX_LETTER_ID);
    const result = await this.#seam.own((session) =>
      session.run(
        'UPDATE snodra_dead_letters SET attempts = attempts + 1, error_type = ?, error_message = ?, ' +
          "last_attempt_at = ?, reason = 'HANDLER_FAILED', blocked_by = NULL WHERE id = ? AND expire_at > ?",
        [cutFreeText(error.type), cutFreeText(error.message), new Date(nowMs), id, new Date(this.#seam.now())],
      ),
    );
    return result.affected > 0;
  }
}

/** One letter's payload as the columns hold it: text when UTF-8 without U+0000, binary otherwise. */
function letterPayload(payload: Uint8Array): { text: string | null; binary: Buffer | null } {
  if (payload.length === 0) {
    return { text: '', binary: null };
  }
  let text: string;
  try {
    text = new TextDecoder('utf-8', { fatal: true }).decode(payload);
  } catch {
    return { text: null, binary: Buffer.from(payload) };
  }
  if (text.includes('\u0000')) {
    return { text: null, binary: Buffer.from(payload) };
  }
  return { text, binary: null };
}

/** One row as the letter it was parked as. */
function readLetter(row: Row): DeadLetter {
  const key = row.event_key;
  const eventId = row.event_id;
  const eventType = row.event_type;
  const blockedBy = row.blocked_by;
  return {
    id: textOf(row, 'id'),
    processor: textOf(row, 'processor'),
    source: textOf(row, 'source'),
    segment: textOf(row, 'segment'),
    position: textOf(row, 'position'),
    key: key === null || key === undefined ? undefined : textOf(row, 'event_key'),
    eventId: eventId === null || eventId === undefined ? undefined : textOf(row, 'event_id'),
    eventType: eventType === null || eventType === undefined ? undefined : textOf(row, 'event_type'),
    headers: headersFromJSON(textOf(row, 'headers')),
    payload: readPayload(row),
    reason: textOf(row, 'reason') as DeadLetter['reason'],
    error: { type: textOf(row, 'error_type'), message: textOf(row, 'error_message') },
    blockedBy: blockedBy === null || blockedBy === undefined ? undefined : textOf(row, 'blocked_by'),
    attempts: Number(String(row.attempts ?? 0)),
    parkedAtMs: instant(row.parked_at),
    lastAttemptAtMs: instant(row.last_attempt_at),
    expireAtMs: instant(row.expire_at),
    replay: row.replay === true || Number(row.replay) === 1,
  };
}

/** The record's bytes: the text column as UTF-8, or the binary one as stored. */
function readPayload(row: Row): Uint8Array {
  const text = row.payload;
  if (text !== null && text !== undefined) {
    return encoder.encode(String(text));
  }
  const binary = row.payload_binary;
  if (binary instanceof Uint8Array) {
    return Uint8Array.from(binary);
  }
  return new Uint8Array(0);
}

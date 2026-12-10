/**
 * The values the SQL message store reads, checks and writes, and what a driver's error means to it:
 * shared by the store and by the port modules beside it (the dead letters, the processor control),
 * so one bound, one hash and one free-text cut hold everywhere.
 *
 * Internal to the package: it is not part of the entry point's surface.
 */

import { createHash } from 'node:crypto';
import {
  MessageStoreConflictError,
  MessageStoreError,
  MessageStoreFailedError,
  MessageStoreInvalidMessageError,
} from 'snodra-messaging';

/** The bounds of the shared layout, in characters as `VARCHAR(n)` counts them. */
export const MAX_PROCESSOR = 64;
export const MAX_SOURCE = 255;
export const MAX_SEGMENT = 128;
export const MAX_POSITION = 128;
export const MAX_NAME = 255;
export const MAX_ID = 255;

/** The bound of a dead letter's id: `<processor>:<source>:<segment>:<position>`, 64 + 255 + 128 + 128. */
export const MAX_LETTER_ID = 578;

/** How much of a free text (an error) the store keeps: 16 KiB of UTF-8, never cut inside a character. */
export const FREE_TEXT_BYTES = 16 * 1024;

export const encoder = new TextEncoder();
export const decoder = new TextDecoder('utf-8', { fatal: false });

/** One row of a query, by column name. */
export type Row = Record<string, unknown>;

/** A refusal of a value no store may hold, naming the field and never the value (it may be personal data). */
export function invalid(why: string): MessageStoreInvalidMessageError {
  return new MessageStoreInvalidMessageError(`the SQL message store ${why}`);
}

/** Refuses text longer than `max` characters (`-1`: no bound) or holding U+0000. */
export function checkText(field: string, value: string, max: number): void {
  if (!value.isWellFormed()) {
    throw invalid(`refuses text that is not well-formed Unicode in ${field}`);
  }
  if (value.includes('\u0000')) {
    throw invalid(`refuses the character U+0000 in ${field}`);
  }
  if (max >= 0) {
    const length = [...value].length;
    if (length > max) {
      throw invalid(`keeps ${field} of at most ${max} characters; this one has ${length}`);
    }
  }
}

/** `checkText` for a value that may be absent. */
export function checkOptionalText(field: string, value: string | undefined, max: number): void {
  if (value === undefined || value === '') {
    return;
  }
  checkText(field, value, max);
}

/** An optional text as the column holds it: an empty text is no value. */
export function optional(value: string | undefined): string | undefined {
  return value === undefined || value === '' ? undefined : value;
}

/** Cuts free text to 16 KiB of UTF-8, never inside a character. */
export function cutFreeText(text: string): string {
  const bytes = Buffer.from(text, 'utf8');
  if (bytes.length <= FREE_TEXT_BYTES) {
    return text;
  }
  const strict = new TextDecoder('utf-8', { fatal: true });
  for (let end = FREE_TEXT_BYTES; end > 0; end -= 1) {
    try {
      return strict.decode(bytes.subarray(0, end));
    } catch {
      // The cut fell inside a character: one byte shorter is the last whole one.
    }
  }
  return '';
}

/** The lowercase hex SHA-256 of a value's UTF-8 bytes: what every `*_hash` column holds. */
export function hash(value: string): string {
  return createHash('sha256').update(value, 'utf8').digest('hex');
}

/**
 * A position as the number it stands for, when it is a canonical decimal int64 (`position_num`),
 * else `undefined`: positions of the two kinds never compare.
 */
export function positionNumber(position: string): string | undefined {
  if (!/^(0|-?[1-9][0-9]*)$/.test(position)) {
    return undefined;
  }
  const value = BigInt(position);
  if (value < -(2n ** 63n) || value > 2n ** 63n - 1n) {
    return undefined;
  }
  return position;
}

/** The SQL fragment and its argument for a position bound. */
export function positionBound(operator: string, position: string): { sql: string; value: unknown } {
  const number = positionNumber(position);
  if (number !== undefined) {
    return { sql: `position_num ${operator} ?`, value: number };
  }
  return { sql: `position_num IS NULL AND position ${operator} ?`, value: position };
}

/** The headers as the JSON object of strings the column holds, its keys sorted. */
export function headersJSON(headers: Readonly<Record<string, string>>): string {
  const sorted: Record<string, string> = {};
  for (const name of Object.keys(headers).sort()) {
    const value = headers[name] as string;
    checkText('a header name', name, -1);
    checkText('a header value', value, -1);
    sorted[name] = value;
  }
  return JSON.stringify(sorted);
}

/** Reads a headers column: an object of strings; a value that is not a string is read as its JSON text. */
export function headersFromJSON(text: string): Readonly<Record<string, string>> {
  const trimmed = text.trim();
  if (trimmed === '' || trimmed === 'null') {
    return {};
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch (error) {
    throw new MessageStoreFailedError(`cannot read a headers column: ${messageOf(error)}`, {
      cause: error instanceof Error ? error : undefined,
    });
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new MessageStoreFailedError('cannot read a headers column: it is not a JSON object');
  }
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(parsed as Record<string, unknown>)) {
    headers[name] = typeof value === 'string' ? value : value === null ? 'null' : JSON.stringify(value);
  }
  return headers;
}

/** A column as text; the JSON columns come back as text by the driver's own settings. */
export function textOf(row: Row | undefined, name: string): string {
  const value = row?.[name];
  if (value === null || value === undefined) {
    return '';
  }
  return typeof value === 'string' ? value : String(value);
}

/** A column as an epoch-millisecond instant. */
export function instant(value: unknown): number {
  if (value instanceof Date) {
    return value.getTime();
  }
  if (typeof value === 'number') {
    return value;
  }
  if (typeof value === 'string') {
    return Date.parse(value);
  }
  throw new MessageStoreFailedError('cannot read a stored time: the column is not a date');
}

/** A count column as a number (`BIGINT` reads as a decimal string on both drivers). */
export function count(value: unknown): number {
  if (typeof value === 'number') {
    return value;
  }
  return value === null || value === undefined ? 0 : Number(String(value));
}

/** A boolean column as a boolean: PostgreSQL reads `true`, MySQL `1`. */
export function flag(value: unknown): boolean {
  return value === true || value === 1 || value === '1' || value === 't';
}

/** `?, ?, …` for `n` parameters. */
export function placeholders(n: number): string {
  return Array.from({ length: n }, () => '?').join(', ');
}

export function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

// ---- the drivers' errors -----------------------------------------------------------------------

/** MySQL's error number, when `error` is one. */
export function mysqlErrno(error: unknown): number | undefined {
  const value = (error as { errno?: unknown } | undefined)?.errno;
  return typeof value === 'number' ? value : undefined;
}

/** PostgreSQL's SQLSTATE, when `error` is one. */
export function postgresCode(error: unknown): string | undefined {
  if (mysqlErrno(error) !== undefined) {
    return undefined;
  }
  const value = (error as { code?: unknown } | undefined)?.code;
  return typeof value === 'string' && /^[0-9A-Z]{5}$/.test(value) ? value : undefined;
}

/** Whether `error`, or a cause of it, is a duplicate key: PostgreSQL 23505, MySQL 1062 and 1586. */
export function isUniqueViolation(error: unknown): boolean {
  for (let current: unknown = error; current !== undefined; current = causeOf(current)) {
    const code = postgresCode(current);
    if (code === '23505' || mysqlErrno(current) === 1062 || mysqlErrno(current) === 1586) {
      return true;
    }
  }
  return false;
}

/** Whether `error`, or a cause of it, is "no such table": PostgreSQL 42P01, MySQL 1146. */
export function isMissingTable(error: unknown): boolean {
  for (let current: unknown = error; current !== undefined; current = causeOf(current)) {
    if (postgresCode(current) === '42P01' || mysqlErrno(current) === 1146) {
      return true;
    }
  }
  return false;
}

export function causeOf(error: unknown): unknown {
  return error instanceof Error ? (error as { cause?: unknown }).cause : undefined;
}

/**
 * What a database error means to the store: a duplicate key, a serialization failure, a deadlock or
 * a lock not available is `MessageStoreConflictError` (retrying the whole attempt resolves it);
 * every other failure is `MessageStoreFailedError`, carrying the driver's error as its cause.
 */
export function storeError(error: unknown): MessageStoreError {
  if (error instanceof MessageStoreError) {
    return error;
  }
  const code = postgresCode(error);
  if (code === '23505' || code === '40001' || code === '40P01' || code === '55P03') {
    return new MessageStoreConflictError(messageOf(error));
  }
  const errno = mysqlErrno(error);
  if (errno === 1062 || errno === 1586 || errno === 1213 || errno === 1205 || errno === 3572) {
    return new MessageStoreConflictError(messageOf(error));
  }
  return new MessageStoreFailedError(messageOf(error), {
    cause: error instanceof Error ? error : new Error(String(error)),
  });
}

/**
 * The MongoDB message store's dead letters, on the published layout's `dead_letters` collection:
 * one document per parked record, `_id` = `<processor>:<source>:<segment>:<position>`, sequenced
 * per `(processor, key)` by the stored `offset`.
 *
 * - **Every write commits on its own**, outside the caller's transaction, but a retry's `deleteIn`,
 *   which joins it so the letter goes only when the retry commits.
 * - **The expiry is the TTL index's.** `dead_letters_expire` deletes a letter at its own
 *   `expireAt`; every read also filters `expireAt > now`, so a TTL monitor that has not run yet
 *   cannot resurrect a letter.
 * - **The payload is the record's bytes.** The layout holds it as `payload` when it is valid UTF-8,
 *   as `payloadBinary` (subtype 0) when it is not, and as neither when it is empty.
 * - **The position is the stored `offset`**: a `Long` for a canonical decimal and the string
 *   otherwise, so MongoDB orders the numbers by value, before the strings, and a bound of one kind
 *   never meets a position of the other.
 */

import { BSON, type Collection, type Document } from 'mongodb';
import type { DeadLetter, DeadLetterError, DeadLetterStore, DeadLetterSummary, Parked, Tx } from 'snodra-messaging';
import type { PortSeam, Stored } from './mongo.js';

/** The `dead_letters` collection. */
const DEAD_LETTERS = 'dead_letters';

/** The smallest and largest `Int32` MongoDB stores. */
const INT32_MIN = -(2 ** 31);
const INT32_MAX = 2 ** 31 - 1;

const encoder = new TextEncoder();

/** The dead letters of the MongoDB message store: see the module comment. */
export class MongoDeadLetters implements DeadLetterStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  /** The collection, refused while the store is closed. */
  get #letters(): Collection<Stored> {
    return this.#seam.collection(DEAD_LETTERS);
  }

  /**
   * Inserts `letter` on its own, after deleting a letter of the same id whose retention passed
   * (the TTL monitor has not removed it yet, and its id is free again); a duplicate live id is
   * `'already'`, and the first letter stays as it is.
   */
  async park(letter: DeadLetter): Promise<Parked> {
    const seam = this.#seam;
    const document = letterDocument(seam, letter);
    try {
      // The delete and insert are not one transaction; if another instance parks this expired id
      // between them, this insert is a duplicate and one caller's 'new' beside the other's
      // 'already' is the result an atomic delete-then-insert would give.
      await this.#letters.deleteOne({ _id: letter.id, expireAt: { $lte: new Date(seam.now()) } });
      await this.#letters.insertOne(document);
      return 'new';
    } catch (error) {
      if (seam.isDuplicateKey(error)) {
        return 'already';
      }
      throw seam.translate(error);
    }
  }

  async head(processor: string, key: string): Promise<string | undefined> {
    const seam = this.#seam;
    seam.checkText('a dead letter’s processor', processor);
    seam.checkText('a dead letter’s key', key);
    try {
      const found = await this.#letters.findOne(
        { processor, key, reason: { $ne: 'INVALID' }, ...alive(seam) },
        { sort: { offset: 1, _id: 1 }, projection: { _id: 1 } },
      );
      return found === null ? undefined : idOf(found, seam);
    } catch (error) {
      throw seam.translate(error);
    }
  }

  async earlier(processor: string, key: string, position: string): Promise<string | undefined> {
    const seam = this.#seam;
    seam.checkText('a dead letter’s processor', processor);
    seam.checkText('a dead letter’s key', key);
    seam.checkText('a dead letter’s position', position);
    try {
      const found = await this.#letters.findOne(
        { processor, key, reason: { $ne: 'INVALID' }, offset: { $lt: seam.positionValue(position) }, ...alive(seam) },
        { sort: { offset: 1, _id: 1 }, projection: { _id: 1 } },
      );
      return found === null ? undefined : idOf(found, seam);
    } catch (error) {
      throw seam.translate(error);
    }
  }

  async parkedKeys(processor: string, source: string, segments: readonly string[]): Promise<ReadonlySet<string>> {
    if (segments.length === 0) {
      return new Set();
    }
    const seam = this.#seam;
    seam.checkText('a dead letter’s processor', processor);
    seam.checkText('a dead letter’s source', source);
    for (const segment of segments) {
      seam.checkText('a dead letter’s segment', segment);
    }
    try {
      const found = await this.#letters
        .find(
          {
            processor,
            topic: source,
            partition: { $in: segments.map((segment) => seam.segmentValue(segment)) },
            reason: { $ne: 'INVALID' },
            key: { $exists: true, $ne: null },
            ...alive(seam),
          },
          { projection: { key: 1 } },
        )
        .toArray();
      const keys = new Set<string>();
      for (const document of found) {
        if (typeof document.key !== 'string') {
          throw seam.failed(`cannot read a dead letter’s key of '${String(document._id)}': it is not a string`);
        }
        keys.add(document.key);
      }
      return keys;
    } catch (error) {
      throw seam.translate(error);
    }
  }

  async get(id: string): Promise<DeadLetter | undefined> {
    const seam = this.#seam;
    seam.checkText('a dead letter’s id', id);
    try {
      const found = await this.#letters.findOne({ _id: id, ...alive(seam) });
      return found === null ? undefined : readLetter(seam, found);
    } catch (error) {
      throw seam.translate(error);
    }
  }

  async list(processor?: string, limit?: number): Promise<readonly DeadLetter[]> {
    const seam = this.#seam;
    if (limit !== undefined && !(limit > 0)) {
      return [];
    }
    const filter: Document = { ...alive(seam) };
    if (processor !== undefined) {
      seam.checkText('a dead letter’s processor', processor);
      filter.processor = processor;
    }
    const options: { sort: Document; limit?: number } = { sort: { parkedAt: 1, _id: 1 } };
    if (limit !== undefined && Number.isFinite(limit)) {
      options.limit = Math.trunc(limit);
    }
    try {
      const found = await this.#letters.find(filter, options).toArray();
      return found.map((document) => readLetter(seam, document));
    } catch (error) {
      throw seam.translate(error);
    }
  }

  async summaries(processor: string): Promise<readonly DeadLetterSummary[]> {
    const seam = this.#seam;
    seam.checkText('a dead letter’s processor', processor);
    try {
      const found = await this.#letters
        .find(
          { processor, ...alive(seam) },
          { sort: { offset: 1, _id: 1 }, projection: { key: 1, offset: 1, reason: 1, parkedAt: 1 } },
        )
        .toArray();
      return found.map((document) => ({
        id: idOf(document, seam),
        key: optionalText(document.key, 'a dead letter’s key', seam),
        position: seam.storedText(document.offset),
        reason: reasonOf(document.reason, seam),
        parkedAtMs: seam.instantOf(document.parkedAt),
      }));
    } catch (error) {
      throw seam.translate(error);
    }
  }

  async count(processor?: string): Promise<number> {
    const seam = this.#seam;
    const filter: Document = { ...alive(seam) };
    if (processor !== undefined) {
      seam.checkText('a dead letter’s processor', processor);
      filter.processor = processor;
    }
    try {
      return seam.countOf(await this.#letters.countDocuments(filter));
    } catch (error) {
      throw seam.translate(error);
    }
  }

  async delete(id: string): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('a dead letter’s id', id);
    try {
      const result = await this.#letters.deleteOne({ _id: id, ...alive(seam) });
      return seam.countOf(result.deletedCount) > 0;
    } catch (error) {
      throw seam.translate(error);
    }
  }

  /** Deletes the letter in `tx`, the retry's transaction, or on its own when there is none. */
  async deleteIn(id: string, tx?: Tx): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('a dead letter’s id', id);
    const session = seam.session(tx);
    try {
      const result = await this.#letters.deleteOne(
        { _id: id, ...alive(seam) },
        session === undefined ? {} : { session },
      );
      return seam.countOf(result.deletedCount) > 0;
    } catch (error) {
      throw seam.translate(error);
    }
  }

  async recordFailure(id: string, error: DeadLetterError, nowMs: number): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('a dead letter’s id', id);
    errorFields(seam, error);
    checkInstant(seam, 'a dead letter’s last attempt', nowMs);
    try {
      const result = await this.#letters.updateOne(
        { _id: id, ...alive(seam) },
        {
          $inc: { attempts: 1 },
          $set: {
            reason: 'HANDLER_FAILED',
            error: { type: error.type, message: error.message },
            lastAttemptAt: new Date(nowMs),
          },
          $unset: { blockedBy: '' },
        },
      );
      return seam.countOf(result.matchedCount) === 1;
    } catch (cause) {
      throw seam.translate(cause);
    }
  }
}

// ---- the documents -----------------------------------------------------------------------------

/**
 * The layout's dead-letter document for `letter`: the optional fields absent, never null, and a
 * blank `eventId`, `eventType` or `blockedBy` absent too (a blank `id` or `type` header is still
 * kept in `headers`). `replay` is written only when true.
 */
function letterDocument(seam: PortSeam, letter: DeadLetter): Stored {
  seam.checkText('a dead letter’s id', letter.id);
  seam.checkText('a dead letter’s processor', letter.processor);
  seam.checkText('a dead letter’s source', letter.source);
  seam.checkText('a dead letter’s segment', letter.segment);
  seam.checkText('a dead letter’s position', letter.position);
  if (letter.key !== undefined) {
    seam.checkText('a dead letter’s key', letter.key);
  }
  if (letter.eventId !== undefined) {
    seam.checkText('a dead letter’s event id', letter.eventId);
  }
  if (letter.eventType !== undefined) {
    seam.checkText('a dead letter’s event type', letter.eventType);
  }
  if (letter.blockedBy !== undefined) {
    seam.checkText('a dead letter’s blocked-by id', letter.blockedBy);
  }
  const headers = headersDocument(seam, letter.headers);
  const error = errorFields(seam, letter.error);
  if (letter.reason !== 'HANDLER_FAILED' && letter.reason !== 'SEQUENCED' && letter.reason !== 'INVALID') {
    throw seam.invalid('writes a dead letter’s reason as HANDLER_FAILED, SEQUENCED or INVALID');
  }
  if (!Number.isInteger(letter.attempts) || letter.attempts < INT32_MIN || letter.attempts > INT32_MAX) {
    throw seam.invalid('keeps a dead letter’s attempts in a signed 32-bit integer');
  }
  checkInstant(seam, 'a dead letter’s parked time', letter.parkedAtMs);
  checkInstant(seam, 'a dead letter’s last attempt', letter.lastAttemptAtMs);
  checkInstant(seam, 'a dead letter’s expiry', letter.expireAtMs);
  if (!(letter.payload instanceof Uint8Array)) {
    throw seam.invalid('needs a dead letter’s payload as bytes');
  }
  const document: Stored = {
    _id: letter.id,
    processor: letter.processor,
    topic: letter.source,
    partition: seam.segmentValue(letter.segment),
    offset: seam.positionValue(letter.position),
    headers,
    reason: letter.reason,
    error,
    attempts: new BSON.Int32(letter.attempts),
    parkedAt: new Date(letter.parkedAtMs),
    lastAttemptAt: new Date(letter.lastAttemptAtMs),
    expireAt: new Date(letter.expireAtMs),
  };
  if (letter.key !== undefined) {
    document.key = letter.key;
  }
  if (letter.eventId !== undefined && letter.eventId !== '') {
    document.eventId = letter.eventId;
  }
  if (letter.eventType !== undefined && letter.eventType !== '') {
    document.eventType = letter.eventType;
  }
  if (letter.blockedBy !== undefined && letter.blockedBy !== '') {
    document.blockedBy = letter.blockedBy;
  }
  const payload = payloadFields(letter.payload);
  if (payload.text !== undefined) {
    document.payload = payload.text;
  }
  if (payload.binary !== undefined) {
    document.payloadBinary = payload.binary;
  }
  if (letter.replay) {
    document.replay = true;
  }
  return document;
}

/** One letter document as the letter it was parked as; a missing optional field reads as none. */
function readLetter(seam: PortSeam, document: Stored): DeadLetter {
  const parkedAtMs = seam.instantOf(document.parkedAt);
  const lastAttempt = document.lastAttemptAt;
  return {
    id: idOf(document, seam),
    processor: textOf(document.processor, 'a dead letter’s processor', seam),
    source: textOf(document.topic, 'a dead letter’s source', seam),
    segment: seam.storedText(document.partition),
    position: seam.storedText(document.offset),
    key: optionalText(document.key, 'a dead letter’s key', seam),
    eventId: optionalText(document.eventId, 'a dead letter’s event id', seam),
    eventType: optionalText(document.eventType, 'a dead letter’s event type', seam),
    headers: headersOf(document.headers, seam),
    payload: readPayload(document),
    reason: reasonOf(document.reason, seam),
    error: errorOf(document.error, seam),
    blockedBy: optionalText(document.blockedBy, 'a dead letter’s blocked-by id', seam),
    attempts: attemptsOf(document.attempts),
    parkedAtMs,
    lastAttemptAtMs: lastAttempt === null || lastAttempt === undefined ? parkedAtMs : seam.instantOf(lastAttempt),
    expireAtMs: seam.instantOf(document.expireAt),
    replay: document.replay === true,
  };
}

/**
 * The payload as the layout holds it: text when it is valid UTF-8 and not empty, a subtype-0 binary
 * when it is not, and neither when it is empty. The decoder keeps a leading byte-order mark, so the
 * text encodes back to the record's bytes exactly.
 */
function payloadFields(payload: Uint8Array): { text?: string; binary?: BSON.Binary } {
  if (payload.length === 0) {
    return {};
  }
  try {
    return { text: new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(payload) };
  } catch {
    return { binary: new BSON.Binary(Buffer.from(payload)) };
  }
}

/** The record's bytes: the text field as UTF-8, or the binary field as stored, or none. */
function readPayload(document: Stored): Uint8Array {
  const text = document.payload;
  if (typeof text === 'string') {
    return encoder.encode(text);
  }
  const binary = document.payloadBinary;
  if (binary instanceof BSON.Binary) {
    return Uint8Array.from(binary.value());
  }
  return new Uint8Array(0);
}

/** The headers as the layout stores them: an object whose values are all strings. */
function headersDocument(seam: PortSeam, headers: Readonly<Record<string, string>>): Document {
  const stored: Document = {};
  for (const [name, value] of Object.entries(headers ?? {})) {
    seam.checkText('a header name', name);
    if (typeof value !== 'string') {
      throw seam.invalid(`refuses a header value of '${name}' that is not a string`);
    }
    seam.checkText('a header value', value);
    stored[name] = value;
  }
  return stored;
}

/** A stored headers object: a missing one is empty, and a value that is not a string is a failure. */
function headersOf(value: unknown, seam: PortSeam): Readonly<Record<string, string>> {
  if (value === null || value === undefined) {
    return {};
  }
  if (!isDocument(value)) {
    throw seam.failed('cannot read a dead letter’s headers: they are not a document');
  }
  const headers: Record<string, string> = {};
  for (const [name, header] of Object.entries(value)) {
    if (typeof header !== 'string') {
      throw seam.failed(`cannot read the dead letter header '${name}': it is not a string`);
    }
    headers[name] = header;
  }
  return headers;
}

/** The error as the layout stores it: its type and its message, both text. */
function errorFields(seam: PortSeam, error: DeadLetterError): { type: string; message: string } {
  seam.checkText('a dead letter’s error type', error.type);
  seam.checkText('a dead letter’s error message', error.message);
  return { type: error.type, message: error.message };
}

/** A stored error: a missing type or message reads as empty, as the released libraries read one. */
function errorOf(value: unknown, seam: PortSeam): DeadLetterError {
  if (!isDocument(value)) {
    return { type: '', message: '' };
  }
  return {
    type: value.type === null || value.type === undefined ? '' : textOf(value.type, 'a dead letter’s error type', seam),
    message:
      value.message === null || value.message === undefined
        ? ''
        : textOf(value.message, 'a dead letter’s error message', seam),
  };
}

/** A stored reason, refused unless it is one of the layout's three. */
function reasonOf(value: unknown, seam: PortSeam): DeadLetter['reason'] {
  if (value === 'HANDLER_FAILED' || value === 'SEQUENCED' || value === 'INVALID') {
    return value;
  }
  throw seam.failed(`cannot read a dead letter’s reason: ${shownValue(value)} is not one of the layout’s three`);
}

/** A stored `attempts` as a number; a missing one is zero, as the released libraries read one. */
function attemptsOf(value: unknown): number {
  if (value instanceof BSON.Int32) {
    return value.value;
  }
  if (value instanceof BSON.Long) {
    return Number(value.toString());
  }
  if (value instanceof BSON.Double) {
    return value.value;
  }
  if (typeof value === 'number' && Number.isInteger(value)) {
    return value;
  }
  if (value === null || value === undefined) {
    return 0;
  }
  throw new Error('the MongoDB message store cannot read a dead letter’s attempts: it is not an integer');
}
// ---- values ------------------------------------------------------------------------------------

/** The filter of the letters whose retention has not passed: a TTL monitor lag resurrects none. */
function alive(seam: PortSeam): Document {
  return { expireAt: { $gt: new Date(seam.now()) } };
}

/** The id of a stored document, which is always a string. */
function idOf(document: Stored, seam: PortSeam): string {
  return textOf(document._id, 'a dead letter’s id', seam);
}

/** A stored string value. */
function textOf(value: unknown, field: string, seam: PortSeam): string {
  if (typeof value === 'string') {
    return value;
  }
  throw seam.failed(`cannot read ${field}: it is not a string`);
}

/** A stored optional text value: absent or null is none. */
function optionalText(value: unknown, field: string, seam: PortSeam): string | undefined {
  if (value === null || value === undefined) {
    return undefined;
  }
  return textOf(value, field, seam);
}

/** Refuses a time that is not a whole number of epoch milliseconds. */
function checkInstant(seam: PortSeam, field: string, value: number): void {
  if (!Number.isSafeInteger(value)) {
    throw seam.invalid(`needs a whole number of epoch milliseconds in ${field}`);
  }
}

/** Whether `value` is a plain object or a BSON document, not a wrapper or an array. */
function isDocument(value: unknown): value is Document {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

/** A value for a message, cut so a bad value cannot make the message long. */
function shownValue(value: unknown): string {
  const text = typeof value === 'string' ? value : (value as { constructor?: { name?: string } })?.constructor?.name;
  return typeof text === 'string' ? JSON.stringify(text.slice(0, 64)) : 'of an unknown type';
}

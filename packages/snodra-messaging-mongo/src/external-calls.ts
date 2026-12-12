/**
 * The idempotent external calls of the MongoDB message store, on the published layout's
 * `external_calls` collection: one document per idempotency key, `{_id, status, reply?, error?,
 * attempts, updatedAt, leaseUntil?, owner?}`, `reply` and `error` the JSON text written, an optional
 * field without a value left out.
 *
 * - **Every operation commits on its own**, a single-document write outside any session, never in
 *   the caller's transaction: a handler that rolls back never forgets a call that happened.
 * - **Every write after the insert is conditional**: on the record the caller owns (`IN_PROGRESS`
 *   and its owner) or on the record it read (`IN_PROGRESS` with the same owner, lease, attempts and
 *   update time), so a call whose lease ran out never overwrites the record of the call that took
 *   it over.
 */

import { BSON, type Document } from 'mongodb';
import type { ExternalCall, ExternalCallStatus, ExternalCallStore } from 'snodra-messaging';
import type { PortSeam, Stored } from './mongo.js';

/** The `external_calls` collection. */
const EXTERNAL_CALLS = 'external_calls';

const STATUSES: ReadonlySet<string> = new Set(['IN_PROGRESS', 'SUCCEEDED', 'FAILED', 'UNKNOWN']);

/** The external calls of the MongoDB message store: see the module comment. */
export class MongoExternalCalls implements ExternalCallStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  async insert(call: ExternalCall): Promise<boolean> {
    const seam = this.#seam;
    const document = callDocument(seam, call);
    return seam.own(async () => {
      try {
        await seam.collection(EXTERNAL_CALLS).insertOne(document);
        return true;
      } catch (error) {
        if (seam.isDuplicateKey(error)) {
          return false;
        }
        throw error;
      }
    });
  }

  async find(key: string): Promise<ExternalCall | undefined> {
    const seam = this.#seam;
    seam.checkText('an external call’s key', key);
    return seam.own(async () => {
      const found = await seam.collection(EXTERNAL_CALLS).findOne({ _id: key });
      return found === null ? undefined : readCall(seam, found);
    });
  }

  async takeOver(
    seen: ExternalCall,
    owner: string,
    leaseUntilMs: number,
    nowMs: number,
  ): Promise<ExternalCall | undefined> {
    const seam = this.#seam;
    seam.checkText('an external call’s key', seen.key);
    seam.checkText('an external call’s owner', owner);
    return seam.own(async () => {
      const taken = await seam.collection(EXTERNAL_CALLS).findOneAndUpdate(
        asRead(seen),
        {
          $set: { leaseUntil: new Date(leaseUntilMs), updatedAt: new Date(nowMs), owner },
          $inc: { attempts: 1 },
        },
        { returnDocument: 'after' },
      );
      return taken === null ? undefined : readCall(seam, taken);
    });
  }

  async expire(seen: ExternalCall, nowMs: number): Promise<boolean> {
    this.#seam.checkText('an external call’s key', seen.key);
    return this.#update(asRead(seen), settle('UNKNOWN', nowMs));
  }

  async succeed(key: string, owner: string, reply: string, nowMs: number): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('an external call’s key', key);
    seam.checkText('an external call’s reply', reply);
    const update = settle('SUCCEEDED', nowMs);
    update.$set.reply = reply;
    update.$unset.error = '';
    return this.#update(owned(key, owner), update);
  }

  async fail(key: string, owner: string, error: string, nowMs: number): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('an external call’s key', key);
    seam.checkText('an external call’s error', error);
    const update = settle('FAILED', nowMs);
    update.$set.error = error;
    return this.#update(owned(key, owner), update);
  }

  async markUnknown(key: string, owner: string, nowMs: number): Promise<boolean> {
    this.#seam.checkText('an external call’s key', key);
    return this.#update(owned(key, owner), settle('UNKNOWN', nowMs));
  }

  async reset(key: string, owner: string): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('an external call’s key', key);
    return seam.own(async () => {
      const result = await seam.collection(EXTERNAL_CALLS).deleteOne(owned(key, owner));
      return seam.countOf(result.deletedCount) === 1;
    });
  }

  /** One conditional single-document update of its own; whether it matched. */
  async #update(filter: Document, update: Document): Promise<boolean> {
    const seam = this.#seam;
    return seam.own(async () => {
      const result = await seam.collection(EXTERNAL_CALLS).updateOne(filter, update);
      return seam.countOf(result.matchedCount) === 1;
    });
  }
}

/** The record of `key` in progress, owned by `owner`. */
function owned(key: string, owner: string): Document {
  return { _id: key, status: 'IN_PROGRESS', owner };
}

/**
 * The record `seen` as read, still in progress: its owner, lease, attempts and update time (a field
 * read as absent matches absent or `null`). Stricter than the owner and lease alone, so a record
 * taken over and lapsed again by the same owner token is never mistaken for the one read.
 */
// TODO(spec-gap): SG-40
function asRead(seen: ExternalCall): Document {
  return {
    _id: seen.key,
    status: 'IN_PROGRESS',
    owner: seen.owner ?? null,
    leaseUntil: seen.leaseUntilMs === undefined ? null : new Date(seen.leaseUntilMs),
    attempts: seen.attempts,
    updatedAt: new Date(seen.updatedAtMs),
  };
}

/** A settled record: `status`, updated now, no lease and no owner. */
function settle(status: ExternalCallStatus, nowMs: number): { $set: Document; $unset: Document } {
  return {
    $set: { status, updatedAt: new Date(nowMs) },
    $unset: { leaseUntil: '', owner: '' },
  };
}

/** The layout's document of `call`: the optional fields left out when they have no value. */
function callDocument(seam: PortSeam, call: ExternalCall): Stored {
  seam.checkText('an external call’s key', call.key);
  if (!STATUSES.has(call.status)) {
    throw seam.invalid('refuses an external call status the layout does not name');
  }
  checkCount(seam, 'an external call’s attempts', call.attempts);
  const document: Stored = {
    _id: call.key,
    status: call.status,
    attempts: new BSON.Int32(call.attempts),
    updatedAt: new Date(call.updatedAtMs),
  };
  if (call.reply !== undefined) {
    seam.checkText('an external call’s reply', call.reply);
    document.reply = call.reply;
  }
  if (call.error !== undefined) {
    seam.checkText('an external call’s error', call.error);
    document.error = call.error;
  }
  if (call.leaseUntilMs !== undefined) {
    document.leaseUntil = new Date(call.leaseUntilMs);
  }
  if (call.owner !== undefined) {
    seam.checkText('an external call’s owner', call.owner);
    document.owner = call.owner;
  }
  return document;
}

/** One stored record as the port's call; a missing optional field, or `null`, is none. */
function readCall(seam: PortSeam, document: Stored): ExternalCall {
  const status = document.status;
  if (typeof status !== 'string' || !STATUSES.has(status)) {
    throw seam.failed(`cannot read the status of external call '${String(document._id)}'`);
  }
  return {
    key: String(document._id),
    status: status as ExternalCallStatus,
    reply: optionalText(seam, document.reply, 'an external call’s reply'),
    error: optionalText(seam, document.error, 'an external call’s error'),
    attempts: document.attempts === null || document.attempts === undefined ? 0 : seam.countOf(document.attempts),
    updatedAtMs: seam.instantOf(document.updatedAt),
    leaseUntilMs:
      document.leaseUntil === null || document.leaseUntil === undefined
        ? undefined
        : seam.instantOf(document.leaseUntil),
    owner: optionalText(seam, document.owner, 'an external call’s owner'),
  };
}

function optionalText(seam: PortSeam, value: unknown, field: string): string | undefined {
  if (value === null || value === undefined) {
    return undefined;
  }
  if (typeof value !== 'string') {
    throw seam.failed(`cannot read ${field}: it is not a string`);
  }
  return value;
}

/** Refuses a count the layout's `int` cannot hold. */
function checkCount(seam: PortSeam, field: string, value: number): void {
  if (!Number.isInteger(value) || value < -(2 ** 31) || value > 2 ** 31 - 1) {
    throw seam.invalid(`keeps ${field} in a signed 32-bit integer`);
  }
}

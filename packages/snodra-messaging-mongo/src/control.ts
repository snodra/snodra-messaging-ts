/**
 * The MongoDB message store's processor control, on the published layout's `processor_control`
 * collection: one document per processor, **every field always written**, `null` or `[]` when it
 * has no value, so a cross-language reader sees the same shape whatever wrote the document first.
 * The collection has no index besides `_id`, and the first write creates the document.
 *
 * - **Every write commits on its own**, outside any transaction (the `upsert`s below), so a pause,
 *   a lock or a replay range outlives a handler that rolls back.
 * - **A lock is a renewal after a conditional take.** The holder renews by its own operation id
 *   (whatever the lease says, SG-37); otherwise the take matches only a free lock or one whose
 *   holder's lease has passed (`operation: null` or `operation.leaseUntil <= now`), and a refusal
 *   reads the document once to name the holder. A take whose upsert failed on a duplicate key may
 *   still find the same operation holding it: another instance prepared it concurrently, and a
 *   prepare for the operation that holds the lock is a renewal, never a refusal.
 * - **The replay ranges are an array** of `{topic, partition, from, until}` — `from` is the range's
 *   start, the key the published layout names and every library of the layout writes — in the
 *   order they were set. A removal pulls the exact stored range once.
 */

import type { Collection, Document } from 'mongodb';
import {
  type ControlOperation,
  type Locked,
  type ProcessorControlState,
  type ProcessorControlStore,
  RESET_KIND,
  type ReplayRange,
} from 'snodra-messaging';
import type { PortSeam, Stored } from './mongo.js';

/** The `processor_control` collection. */
const PROCESSOR_CONTROL = 'processor_control';

/** The processors' control state of the MongoDB message store: see the module comment. */
export class MongoControl implements ProcessorControlStore {
  readonly #seam: PortSeam;

  constructor(seam: PortSeam) {
    this.#seam = seam;
  }

  /** The collection, refused while the store is closed. */
  get #control(): Collection<Stored> {
    return this.#seam.collection(PROCESSOR_CONTROL);
  }

  /** The state of `processor`; the zero state when the store has no document for it. */
  async get(processor: string): Promise<ProcessorControlState> {
    const seam = this.#seam;
    seam.checkText('a processor’s name', processor);
    try {
      return controlState(seam, processor, await this.#control.findOne({ _id: processor }));
    } catch (error) {
      throw seam.translate(error);
    }
  }

  async setPaused(processor: string, paused: boolean, by: string, nowMs: number): Promise<void> {
    const seam = this.#seam;
    seam.checkText('a processor’s name', processor);
    seam.checkText('a pause’s control id', by);
    checkInstant(seam, 'a pause’s time', nowMs);
    const now = new Date(nowMs);
    try {
      await this.#control.updateOne(
        { _id: processor },
        {
          $set: { paused, pausedAt: paused ? now : null, pausedBy: paused ? by : null, updatedAt: now },
          $setOnInsert: { operation: null, replay: [] },
        },
        { upsert: true },
      );
    } catch (error) {
      throw seam.translate(error);
    }
  }

  async lock(processor: string, operation: string, leaseUntilMs: number, nowMs: number): Promise<Locked> {
    const seam = this.#seam;
    seam.checkText('a processor’s name', processor);
    seam.checkText('a reset’s operation id', operation);
    checkInstant(seam, 'a reset’s lease time', leaseUntilMs);
    checkInstant(seam, 'a reset’s prepare time', nowMs);
    if ((await this.#renew(processor, operation, leaseUntilMs, nowMs)) === 1) {
      return { taken: true, holder: undefined };
    }
    const lease = new Date(leaseUntilMs);
    const now = new Date(nowMs);
    try {
      const taken = await this.#control.updateOne(
        { _id: processor, $or: [{ operation: null }, { 'operation.leaseUntil': { $lte: now } }] },
        {
          $set: {
            operation: { id: operation, kind: RESET_KIND, leaseUntil: lease, preparedAt: now },
            updatedAt: now,
          },
          $setOnInsert: { paused: false, pausedAt: null, pausedBy: null, replay: [] },
        },
        { upsert: true },
      );
      if (seam.countOf(taken.matchedCount) === 1 || taken.upsertedId !== null) {
        return { taken: true, holder: undefined };
      }
    } catch (error) {
      if (seam.isDuplicateKey(error)) {
        // Another operation holds the lock and its lease runs: the take's upsert failed on the
        // duplicate `_id`. The holder may still be this operation, prepared by another instance.
        return await this.#heldOrRenewed(processor, operation, leaseUntilMs, nowMs);
      }
      throw seam.translate(error);
    }
    return await this.#heldOrRenewed(processor, operation, leaseUntilMs, nowMs);
  }

  async extend(processor: string, operation: string, leaseUntilMs: number, nowMs: number): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('a processor’s name', processor);
    seam.checkText('a reset’s operation id', operation);
    checkInstant(seam, 'a reset’s lease time', leaseUntilMs);
    checkInstant(seam, 'a reset’s update time', nowMs);
    return (await this.#renew(processor, operation, leaseUntilMs, nowMs)) === 1;
  }

  async release(processor: string, operation: string, nowMs: number): Promise<boolean> {
    return await this.#clear(processor, operation, nowMs, false);
  }

  async expire(processor: string, operation: string, nowMs: number): Promise<boolean> {
    return await this.#clear(processor, operation, nowMs, true);
  }

  async setReplay(processor: string, ranges: readonly ReplayRange[], nowMs: number): Promise<void> {
    const seam = this.#seam;
    seam.checkText('a processor’s name', processor);
    checkInstant(seam, 'a replay range’s update time', nowMs);
    const replay = ranges.map((range) => replayDocument(seam, range));
    try {
      await this.#control.updateOne(
        { _id: processor },
        // The insert's empty values are the ones the `$set` does not write: the pause fields and the
        // lock. `replay` itself is in the `$set`, so it takes no `$setOnInsert` of its own.
        { $set: { replay, updatedAt: new Date(nowMs) }, $setOnInsert: emptyOnInsert(false) },
        { upsert: true },
      );
    } catch (error) {
      throw seam.translate(error);
    }
  }

  async removeRange(processor: string, replayRange: ReplayRange, nowMs: number): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('a processor’s name', processor);
    checkInstant(seam, 'a replay range’s update time', nowMs);
    const stored = replayDocument(seam, replayRange);
    // The `$pull` of a stored range is not one of the driver's `UpdateFilter` shapes, so the update
    // is written as the document it is.
    const update: Document = {
      $pull: { replay: stored },
      $set: { updatedAt: new Date(nowMs) },
    };
    try {
      const result = await this.#control.updateOne({ _id: processor, replay: { $elemMatch: stored } }, update);
      return seam.countOf(result.modifiedCount) === 1;
    } catch (error) {
      throw seam.translate(error);
    }
  }

  /**
   * Moves the lease of `operation` when it holds the lock, whatever the lease says: a lapsed holder
   * keeps it until another operation has taken it (SG-37). How many documents it wrote.
   */
  // TODO(spec-gap): SG-37
  async #renew(processor: string, operation: string, leaseUntilMs: number, nowMs: number): Promise<number> {
    const seam = this.#seam;
    try {
      const result = await this.#control.updateOne(
        { _id: processor, 'operation.id': operation },
        { $set: { 'operation.leaseUntil': new Date(leaseUntilMs), updatedAt: new Date(nowMs) } },
      );
      return seam.countOf(result.matchedCount);
    } catch (error) {
      throw seam.translate(error);
    }
  }

  /** Clears the lock when `operation` holds it (and its lease passed, for an expiry); whether it did. */
  async #clear(processor: string, operation: string, nowMs: number, expiredOnly: boolean): Promise<boolean> {
    const seam = this.#seam;
    seam.checkText('a processor’s name', processor);
    seam.checkText('a reset’s operation id', operation);
    checkInstant(seam, 'a lock’s update time', nowMs);
    const filter: Document = { _id: processor, 'operation.id': operation };
    if (expiredOnly) {
      filter['operation.leaseUntil'] = { $lte: new Date(nowMs) };
    }
    try {
      const result = await this.#control.updateOne(filter, {
        $set: { operation: null, updatedAt: new Date(nowMs) },
      });
      return seam.countOf(result.matchedCount) === 1;
    } catch (error) {
      throw seam.translate(error);
    }
  }

  /**
   * The lock when another instance prepared the same operation concurrently, else who holds it.
   * This call's renewal ran before that prepare committed; the fresh read sees it. A prepare for
   * the operation that holds the lock is a renewal, never a refusal.
   */
  async #heldOrRenewed(processor: string, operation: string, leaseUntilMs: number, nowMs: number): Promise<Locked> {
    const state = await this.get(processor);
    if (state.operation?.id === operation && (await this.#renew(processor, operation, leaseUntilMs, nowMs)) === 1) {
      return { taken: true, holder: undefined };
    }
    return { taken: false, holder: state.operation };
  }
}

/** A stored control document as the core's state; a missing document reads as the zero state. */
function controlState(seam: PortSeam, processor: string, document: Stored | null): ProcessorControlState {
  if (document === null) {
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
  const pausedAt = document.pausedAt;
  const updatedAt = document.updatedAt;
  return {
    processor: textOf(seam, document._id, 'a processor’s name'),
    paused: document.paused === true,
    pausedAtMs: pausedAt === null || pausedAt === undefined ? undefined : seam.instantOf(pausedAt),
    pausedBy:
      document.pausedBy === null || document.pausedBy === undefined
        ? undefined
        : textOf(seam, document.pausedBy, 'a processor’s pause author'),
    operation: operationOf(seam, document.operation),
    replay: replayOf(seam, document.replay),
    updatedAtMs: updatedAt === null || updatedAt === undefined ? undefined : seam.instantOf(updatedAt),
  };
}

/** A stored operation as the core's, or none when the document holds no lock. */
function operationOf(seam: PortSeam, value: unknown): ControlOperation | undefined {
  if (!isDocument(value)) {
    return undefined;
  }
  return {
    id: textOf(seam, value.id, 'a reset’s operation id'),
    kind:
      value.kind === null || value.kind === undefined
        ? RESET_KIND
        : textOf(seam, value.kind, 'a reset’s operation kind'),
    leaseUntilMs: instantOr(seam, value.leaseUntil),
    preparedAtMs: instantOr(seam, value.preparedAt),
  };
}

/** A stored replay array as the core's ranges, in their order; a missing one is empty. */
function replayOf(seam: PortSeam, value: unknown): ReplayRange[] {
  if (value === null || value === undefined) {
    return [];
  }
  if (!Array.isArray(value)) {
    throw seam.failed('cannot read a processor’s replay ranges: they are not an array');
  }
  const ranges: ReplayRange[] = [];
  for (const item of value) {
    if (!isDocument(item)) {
      continue;
    }
    const source = item.topic;
    if (typeof source !== 'string') {
      continue;
    }
    ranges.push({
      source,
      segment: seam.storedText(item.partition),
      start: seam.storedText(item.from),
      until: seam.storedText(item.until),
    });
  }
  return ranges;
}

/**
 * A range as `processor_control.replay` keeps it: `{topic, partition, from, until}`, in that order.
 * `from` is the range's start, the key the published layout names and every library writes.
 */
function replayDocument(seam: PortSeam, range: ReplayRange): Document {
  seam.checkText('a replay range’s source', range.source);
  seam.checkText('a replay range’s segment', range.segment);
  seam.checkText('a replay range’s from position', range.start);
  seam.checkText('a replay range’s until position', range.until);
  return {
    topic: range.source,
    partition: seam.segmentValue(range.segment),
    from: seam.positionValue(range.start),
    until: seam.positionValue(range.until),
  };
}

/**
 * The empty values an upsert writes on insert, so the document has every field from the first.
 * `withReplay` is false when the update's `$set` writes the `replay` path itself (the two would
 * conflict); the other fields are always safe to seed.
 */
function emptyOnInsert(withReplay: boolean): Document {
  const empty: Document = { paused: false, pausedAt: null, pausedBy: null, operation: null };
  if (withReplay) {
    empty.replay = [];
  }
  return empty;
}

/** A stored date as epoch milliseconds; a missing one is zero, as the released libraries read one. */
function instantOr(seam: PortSeam, value: unknown): number {
  if (value === null || value === undefined) {
    return 0;
  }
  return seam.instantOf(value);
}

/** A stored string value. */
function textOf(seam: PortSeam, value: unknown, field: string): string {
  if (typeof value === 'string') {
    return value;
  }
  throw seam.failed(`cannot read ${field}: it is not a string`);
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

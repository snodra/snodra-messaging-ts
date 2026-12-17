/**
 * The dead-letter runtime of one event processor: the letter a delivered record becomes, its two
 * variants (a record that can never be handled, and one waiting behind an earlier letter of its
 * key), and the publish to the event store's dead-letter source.
 *
 * A letter is the record itself: its headers and payload byte for byte, its `id` and `type`
 * headers as `eventId` and `eventType` (a blank one read as absent, as the consumer reads it), the
 * `<processor>:<source>:<segment>:<position>` id, and `expireAtMs` at the configured retention from
 * the park time. Letters are written by the processor's `DeadLetterStore` outside any transaction,
 * so a handler's rolled-back transaction never takes one back; a redelivery of the same record
 * finds its own letter again and is counted `duplicate`.
 *
 * The event-store sink publishes the record's headers (minus the six the library writes) plus the
 * six `snodra-dlt-*` ones to `deadLetterSource(source)`: the processor, the reason, the error as
 * `<type>: <message>` cut at 2000 code points, and the source, segment and position it came from.
 * The publish is bounded at `DEAD_LETTER_PUBLISH_TIMEOUT_MS`, and the record is acknowledged only
 * after the event store accepted it.
 *
 * `library-authors/writing-a-library.md`, "Level 3: the dead letters".
 */

import type { HandlerContext } from '../context.js';
import { ConfigurationError } from '../errors.js';
import type { ProcessedMarker } from '../eventstore.js';
import { type Delivery, deadLetterSource, EVENT_HEADERS, type EventStore, type OutgoingEvent } from '../eventstore.js';
import type { MessageDefinition } from '../message.js';
import type { DeadLetterMode } from '../settings.js';
import {
  type DeadLetter,
  type DeadLetterError,
  type DeadLetterReason,
  type DeadLetterSummary,
  letterId,
  MAX_ERROR_MESSAGE_CHARS,
  type MessageStore,
} from '../store.js';
import type { Clock, ClockTimer } from './clock.js';
import { durationText } from './duration.js';
import type { EventRegistry } from './event-registry.js';
import { processorMarker } from './event-registry.js';
import { runStageOne } from './stage1.js';
import { headerVersion } from './versions.js';

/**
 * The six headers a record gains on the event store's dead-letter source, keyed as what each one
 * says (the shape of `EVENT_HEADERS`): the processor that gave up, the reason, the error, and the
 * source, segment and position the record was read from (the original topic, partition and
 * offset).
 */
export const DLT_HEADERS = {
  /** The processor that parked the record. */
  processor: 'snodra-dlt-processor',
  /** `HANDLER_FAILED`, `SEQUENCED` or `INVALID`. */
  reason: 'snodra-dlt-reason',
  /** `<type>: <message>`, cut at 2000 code points. */
  error: 'snodra-dlt-error',
  /** The source the record was read from (on Kafka its topic). */
  originalTopic: 'snodra-dlt-original-topic',
  /** Its segment (on Kafka its partition). */
  originalPartition: 'snodra-dlt-original-partition',
  /** Its position (on Kafka its offset). */
  originalOffset: 'snodra-dlt-original-offset',
} as const;

/** The longest one publish to the dead-letter source may take: the references' 30 s. */
export const DEAD_LETTER_PUBLISH_TIMEOUT_MS = 30_000;

/** The six wire names, stripped from a record's own headers before the library writes them. */
const WIRE_HEADERS: ReadonlySet<string> = new Set(Object.values(DLT_HEADERS));

/** What one processor's letters need: its identity, its retention and the application's clock. */
export interface LetterRuntimeOptions {
  readonly processor: string;
  /** The source its records are read from; the dead letters go to its `.dlt` source. */
  readonly source: string;
  /** How long a parked letter is kept (`SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS`). */
  readonly retentionMs: number;
  readonly clock: Clock;
}

/** The optional parts of a letter: its attempts, the head it waits behind, and the replay flag. */
export interface LetterOptions {
  readonly attempts: number;
  readonly blockedBy?: string;
  /** The record was parked while its processor replayed it: its retry is a replay too. */
  readonly replay?: boolean;
}

/** One processor's dead-letter runtime: the letter factory and the three sinks' material. */
export class LetterRuntime {
  private readonly processor: string;
  private readonly source: string;
  private readonly retentionMs: number;
  private readonly clock: Clock;

  constructor(options: LetterRuntimeOptions) {
    this.processor = options.processor;
    this.source = options.source;
    this.retentionMs = options.retentionMs;
    this.clock = options.clock;
  }

  /** The letter of `delivery`, parked at the application's clock with the configured retention. */
  letter(delivery: Delivery, reason: DeadLetterReason, error: DeadLetterError, options: LetterOptions): DeadLetter {
    const now = this.clock.now();
    return {
      id: letterId(this.processor, this.source, delivery.segment, delivery.position),
      processor: this.processor,
      source: this.source,
      segment: delivery.segment,
      position: delivery.position,
      key: delivery.key,
      // A blank id or type is no id or type, as the consumer reads it: absent, never "".
      eventId: blankToAbsent(delivery.headers[EVENT_HEADERS.id]),
      eventType: blankToAbsent(delivery.headers[EVENT_HEADERS.type]),
      headers: { ...delivery.headers },
      payload: delivery.payload.slice(),
      reason,
      error,
      blockedBy: options.blockedBy,
      attempts: options.attempts,
      parkedAtMs: now,
      lastAttemptAtMs: now,
      expireAtMs: now + this.retentionMs,
      replay: options.replay ?? false,
    };
  }

  /** The letter of a record that exhausted its attempts (`HANDLER_FAILED`). */
  park(delivery: Delivery, error: DeadLetterError, attempts: number, replay = false): DeadLetter {
    return this.letter(delivery, 'HANDLER_FAILED', error, { attempts, replay });
  }

  /** The letter of a record that can never be handled: `INVALID`, never blocking its key. */
  parkInvalid(delivery: Delivery, why: string, replay = false): DeadLetter {
    return this.letter(delivery, 'INVALID', invalidError(why), { attempts: 0, replay });
  }

  /** The letter of a record waiting behind its key's head letter. */
  parkSequenced(delivery: Delivery, headId: string, replay = false): DeadLetter {
    return this.letter(delivery, 'SEQUENCED', sequencedError(headId), {
      attempts: 0,
      blockedBy: headId,
      replay,
    });
  }

  /**
   * Publishes `delivery` to the event store's dead-letter source, once, waiting at most
   * `DEAD_LETTER_PUBLISH_TIMEOUT_MS`; a failure (or the bound passing) is the caller's to retry
   * with the record's redelivery.
   */
  async publishDlt(
    events: EventStore,
    delivery: Delivery,
    reason: DeadLetterReason,
    error: DeadLetterError,
  ): Promise<void> {
    const headers: Record<string, string> = {};
    for (const [name, value] of Object.entries(delivery.headers)) {
      if (!WIRE_HEADERS.has(name)) {
        headers[name] = value;
      }
    }
    headers[DLT_HEADERS.processor] = this.processor;
    headers[DLT_HEADERS.reason] = reason;
    headers[DLT_HEADERS.error] = cutText(`${error.type}: ${error.message}`, MAX_ERROR_MESSAGE_CHARS);
    headers[DLT_HEADERS.originalTopic] = this.source;
    headers[DLT_HEADERS.originalPartition] = delivery.segment;
    headers[DLT_HEADERS.originalOffset] = delivery.position;
    const id = blankToAbsent(delivery.headers[EVENT_HEADERS.id]) ?? this.fallbackId(delivery);
    const event: OutgoingEvent = {
      source: deadLetterSource(this.source),
      id,
      type: delivery.headers[EVENT_HEADERS.type] ?? '',
      key: delivery.key,
      headers,
      payload: delivery.payload.slice(),
    };
    await bounded(
      this.clock,
      events.publish(event),
      DEAD_LETTER_PUBLISH_TIMEOUT_MS,
      `publishing ${id} to the dead-letter source ${event.source} did not answer within ${durationText(DEAD_LETTER_PUBLISH_TIMEOUT_MS)}`,
    );
  }

  private fallbackId(delivery: Delivery): string {
    return `${this.source}-${delivery.segment}-${delivery.position}`;
  }
}

/** What one retry did with a letter: the protocol's `DeadLetterRetryOutcome.result` and its detail. */
export type RetryResultKind = 'Retried' | 'Duplicate' | 'Failed' | 'Blocked' | 'Skipped' | 'NotRetriable' | 'NotFound';

/** One retry's outcome: `detail` is the error (`Failed`), the head letter (`Blocked`) or the versions (`Skipped`). */
export interface RetryResult {
  readonly result: RetryResultKind;
  readonly detail: string;
}

/** What one retry-all did: the protocol's four counts. */
export interface RetryAllResult {
  readonly retried: number;
  readonly failed: number;
  readonly blocked: number;
  readonly skipped: number;
}

/** What the dead-letter administration needs: the store, the registry, the clock and the decoder. */
export interface DeadLetterAdminOptions {
  readonly store: MessageStore | undefined;
  readonly registry: EventRegistry;
  readonly clock: Clock;
  /** Reads a letter's payload as one handler's message; the app passes `decodeMessageValue`. */
  readonly decode: (definition: MessageDefinition, bytes: Uint8Array) => unknown;
  /** The app's dead-letter mode; the default is `collection`. */
  readonly deadLetterMode?: DeadLetterMode;
  /** Called first by every public operation; the app requires it is started. */
  readonly requireStarted?: () => void;
}

/**
 * The dead-letter administration of one instance: the list, the four outcomes of a retry, the
 * per-key retry-all and the discard. The hub's control requests run it; it is the equivalent of
 * Kotlin's `DeadLetters`.
 *
 * A retry runs the letter's processor's stage 1 with the letter's record material, in the same
 * transaction as the letter's `deleteIn`: handling and deletion commit together or not at all. A
 * duplicate marker rolls the transaction back and the letter is deleted outside it; a failure
 * leaves the letter in place with `recordFailure` (attempts + 1, the new error). A letter of
 * another schema version is deleted without running anything (`Skipped`), as the consumer skips
 * such a record. A retry reaches only the processor it is asked for: a letter of another processor
 * is `NotFound`, as it is to a discard.
 *
 * `library-authors/writing-a-library.md`, "Level 3: Processors"; Kotlin's `deadletter/DeadLetters.kt`.
 */
export class DeadLetterAdmin {
  private readonly store: MessageStore | undefined;
  private readonly registry: EventRegistry;
  private readonly clock: Clock;
  private readonly decode: (definition: MessageDefinition, bytes: Uint8Array) => unknown;
  private readonly deadLetterMode: DeadLetterMode;
  private readonly requireStarted: (() => void) | undefined;

  constructor(options: DeadLetterAdminOptions) {
    this.store = options.store;
    this.registry = options.registry;
    this.clock = options.clock;
    this.decode = options.decode;
    this.deadLetterMode = options.deadLetterMode ?? 'collection';
    this.requireStarted = options.requireStarted;
  }

  private check(): MessageStore {
    this.requireStarted?.();
    if (this.deadLetterMode !== 'collection') {
      throw new ConfigurationError(
        `dead letters are not kept in mode ${this.deadLetterMode}: there is nothing to list, retry or discard`,
      );
    }
    if (this.store === undefined) {
      throw new ConfigurationError('dead letters need a message store: pass store in AppOptions');
    }
    return this.store;
  }

  /** The processor's letters, or every processor's, oldest first, at most `limit` (>= 1). */
  async list(processor?: string, limit = 100): Promise<readonly DeadLetter[]> {
    const store = this.check();
    if (!Number.isInteger(limit) || limit < 1) {
      throw new ConfigurationError(`limit must be at least 1, got ${String(limit)}`);
    }
    return store.deadLetters.list(processor, limit);
  }

  /** The letter `id`, or undefined when there is none. */
  async get(id: string): Promise<DeadLetter | undefined> {
    return this.check().deadLetters.get(id);
  }

  /** Every letter of the processor, or every processor's, however many. */
  async count(processor?: string): Promise<number> {
    return this.check().deadLetters.count(processor);
  }

  /** Retries the letter `id` once; see the class comment. */
  async retry(id: string): Promise<RetryResult> {
    const store = this.check();
    const letter = await store.deadLetters.get(id);
    if (letter === undefined) {
      return { result: 'NotFound', detail: '' };
    }
    return this.retryLetter(letter);
  }

  /** @internal Retries the letter `id` of `processor`; another processor's letter is NotFound. */
  async retryFor(processor: string, id: string): Promise<RetryResult> {
    const store = this.check();
    const letter = await store.deadLetters.get(id);
    if (letter === undefined || letter.processor !== processor) {
      return { result: 'NotFound', detail: '' };
    }
    return this.retryLetter(letter);
  }

  /**
   * Retries every letter of `processor`: per key in position order (the keys by their head's park
   * time, then id), a key stopping at its first failure (its later letters count `blocked`), then
   * the keyless letters; `INVALID` letters and letters of another version are skipped.
   */
  async retryAll(processor: string): Promise<RetryAllResult> {
    const store = this.check();
    const summaries = await store.deadLetters.summaries(processor);
    let retried = 0;
    let failed = 0;
    let blocked = 0;
    let skipped = 0;
    const order = (left: DeadLetterSummary, right: DeadLetterSummary): number => {
      const byParked = left.parkedAtMs - right.parkedAtMs;
      if (byParked !== 0) {
        return byParked;
      }
      return left.id === right.id ? 0 : left.id < right.id ? -1 : 1;
    };
    const byKey = new Map<string, DeadLetterSummary[]>();
    const keyless: DeadLetterSummary[] = [];
    for (const summary of summaries) {
      if (summary.reason === 'INVALID') {
        skipped += 1;
      } else if (summary.key === undefined) {
        keyless.push(summary);
      } else {
        const group = byKey.get(summary.key);
        if (group === undefined) {
          byKey.set(summary.key, [summary]);
        } else {
          group.push(summary);
        }
      }
    }
    // The store lists the letters by position: a key's letters keep that order.
    const groups = [...byKey.values()].sort((left, right) => {
      const headLeft = left[0];
      const headRight = right[0];
      if (headLeft === undefined || headRight === undefined) {
        return 0;
      }
      return order(headLeft, headRight);
    });
    for (const summary of keyless.sort(order)) {
      groups.push([summary]);
    }
    for (const group of groups) {
      let stopped = false;
      for (const summary of group) {
        if (stopped) {
          blocked += 1;
          continue;
        }
        const letter = await store.deadLetters.get(summary.id);
        if (letter === undefined) {
          skipped += 1;
          continue;
        }
        const outcome = await this.retryLetter(letter);
        switch (outcome.result) {
          case 'Retried':
          case 'Duplicate':
            retried += 1;
            break;
          case 'Failed':
            failed += 1;
            stopped = true;
            break;
          case 'Blocked':
            blocked += 1;
            stopped = true;
            break;
          default:
            skipped += 1;
            break;
        }
      }
    }
    return { retried, failed, blocked, skipped };
  }

  /** Deletes the letter `id`; false when there was none. */
  async discard(id: string): Promise<boolean> {
    const store = this.check();
    return store.deadLetters.delete(id);
  }

  /** @internal Deletes the letter `id` of `processor`; false when it is gone or another processor's. */
  async discardFor(processor: string, id: string): Promise<boolean> {
    const store = this.check();
    const letter = await store.deadLetters.get(id);
    if (letter === undefined || letter.processor !== processor) {
      return false;
    }
    return store.deadLetters.delete(id);
  }

  private async retryLetter(letter: DeadLetter): Promise<RetryResult> {
    const store = this.check();
    const letters = store.deadLetters;
    if (letter.reason === 'INVALID') {
      return { result: 'NotRetriable', detail: '' };
    }
    if (letter.key !== undefined) {
      const head = await letters.earlier(letter.processor, letter.key, letter.position);
      if (head !== undefined) {
        return { result: 'Blocked', detail: head };
      }
    }
    const type = letter.eventType;
    if (type === undefined) {
      return { result: 'NotRetriable', detail: '' };
    }
    const version = headerVersion(letter.headers);
    if (version === undefined) {
      return { result: 'NotRetriable', detail: 'the snodra-schema-version header is not a version' };
    }
    const registered = this.registry.version(letter.processor, type);
    if (registered !== undefined && registered !== version) {
      if (!(await letters.delete(letter.id))) {
        return { result: 'NotFound', detail: '' };
      }
      return {
        result: 'Skipped',
        detail: `letter is version ${version}, the processor consumes version ${registered}`,
      };
    }
    const handlers = this.registry.handlers(letter.processor, type);
    if (handlers.length === 0) {
      // Kotlin's dispatcher answers NO_HANDLER, which its retry records as a failure: a type no
      // handler of the processor takes cannot be retried, and the letter stays for a discard.
      return this.failure(letter, {
        type: 'NoHandler',
        message: `no handler for ${type} in processor ${letter.processor}`,
      });
    }
    const eventId = letter.eventId ?? `${letter.source}-${letter.segment}-${letter.position}`;
    const marker: ProcessedMarker = {
      id: processorMarker(letter.processor, eventId),
      type,
      processedAtMs: this.clock.now(),
      processor: letter.processor,
      source: letter.source,
      segment: letter.segment,
      position: letter.position,
    };
    const correlationId = letter.headers[EVENT_HEADERS.correlationId];
    const context: HandlerContext = {
      signal: new AbortController().signal,
      correlationId: correlationId === undefined || correlationId === '' ? eventId : correlationId,
      caller: undefined,
      headers: letter.headers,
    };
    const running = handlers.filter((handler) => handler.replay || !letter.replay);
    const skipping = letter.replay && running.length < handlers.length;
    const userId = letter.headers[EVENT_HEADERS.userId] ?? '';
    try {
      const payloads = handlers.map((handler) => this.decode(handler.definition, letter.payload));
      const duplicate = await runStageOne({
        store,
        marker,
        handlers,
        running,
        payloads,
        context,
        userId,
        skipping,
        // The letter's deletion commits with the record's handling, or not at all.
        inTransaction: async (tx) => {
          if (!(await letters.deleteIn(letter.id, tx))) {
            throw new Gone();
          }
        },
      });
      if (duplicate) {
        // The marker exists: the record was handled before, so the letter goes. The letter's
        // deletion is outside the rolled-back transaction, per the port's contract.
        await letters.delete(letter.id);
        return { result: 'Duplicate', detail: '' };
      }
      return { result: 'Retried', detail: '' };
    } catch (error) {
      if (error instanceof Gone) {
        return { result: 'NotFound', detail: '' };
      }
      return this.failure(letter, deadLetterFailure(error));
    }
  }

  /** Records that the retry failed again; the letter stays. */
  private async failure(letter: DeadLetter, failure: DeadLetterError): Promise<RetryResult> {
    const recorded = await this.check().deadLetters.recordFailure(letter.id, failure, this.clock.now());
    if (!recorded) {
      return { result: 'NotFound', detail: '' };
    }
    return { result: 'Failed', detail: failure.message };
  }
}

/** The letter was gone when the retry's transaction came to delete it (retried or discarded meanwhile). */
class Gone extends Error {}

/** The error of a handler failure: its class name and its message, cut at `MAX_ERROR_MESSAGE_CHARS`. */
export function deadLetterFailure(error: unknown): DeadLetterError {
  if (error instanceof Error) {
    return {
      type: error.name === '' ? 'Error' : error.name,
      message: cutText(error.message, MAX_ERROR_MESSAGE_CHARS),
    };
  }
  return { type: 'Error', message: cutText(String(error), MAX_ERROR_MESSAGE_CHARS) };
}

/** The error of an `INVALID` letter, as the references name it. */
export function invalidError(why: string): DeadLetterError {
  return { type: 'InvalidMessage', message: cutText(why, MAX_ERROR_MESSAGE_CHARS) };
}

/** The error of a `SEQUENCED` letter waiting behind `headId`. */
export function sequencedError(headId: string): DeadLetterError {
  return {
    type: 'Sequenced',
    message: `an earlier letter for this key is parked: ${headId}`,
  };
}

/** `value` when it is not blank, else undefined. */
function blankToAbsent(value: string | undefined): string | undefined {
  const text = value?.trim();
  return text === undefined || text === '' ? undefined : value;
}

/** `text` cut to at most `max` code points, never splitting a surrogate pair. */
export function cutText(text: string, max: number): string {
  const points = Array.from(text);
  return points.length <= max ? text : points.slice(0, max).join('');
}

/** Resolves as `call` does, rejecting when it has not settled within `ms`. */
function bounded(clock: Clock, call: Promise<unknown>, ms: number, why: string): Promise<void> {
  return new Promise((resolve, reject) => {
    let settled = false;
    let timer: ClockTimer | undefined;
    const finish = (ok: boolean, failure?: unknown) => {
      if (settled) {
        return;
      }
      settled = true;
      if (timer !== undefined) {
        clock.clearTimeout(timer);
      }
      if (ok) {
        resolve();
      } else {
        reject(failure);
      }
    };
    timer = clock.setTimeout(() => finish(false, new Error(why)), ms);
    call.then(
      () => finish(true),
      (error: unknown) => finish(false, error),
    );
  });
}

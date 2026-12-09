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

import { type Delivery, deadLetterSource, EVENT_HEADERS, type EventStore, type OutgoingEvent } from '../eventstore.js';
import {
  type DeadLetter,
  type DeadLetterError,
  type DeadLetterReason,
  letterId,
  MAX_ERROR_MESSAGE_CHARS,
} from '../store.js';
import type { Clock, ClockTimer } from './clock.js';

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
      `publishing ${id} to the dead-letter source ${event.source} did not answer within ${DEAD_LETTER_PUBLISH_TIMEOUT_MS} ms`,
    );
  }

  private fallbackId(delivery: Delivery): string {
    return `${this.source}-${delivery.segment}-${delivery.position}`;
  }
}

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

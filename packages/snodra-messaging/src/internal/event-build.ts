/**
 * Building an event: its headers from the work that publishes it, the outbox entry the service's
 * transaction holds, and the outgoing event the relay hands the event store.
 *
 * The seven headers every event carries are `EVENT_HEADERS`. The relay adds `type`, `id`,
 * `timestamp` and `source` from the outbox entry, so a store never sees a stale copy of them; the
 * entry keeps `correlationId`, `userId`, `traceparent` and `snodra-schema-version`.
 *
 * `library-authors/messages.md`, "Event headers"; `library-authors/message-store-add-ons.md`,
 * "The rule".
 */

import { randomUUID } from 'node:crypto';
import { EVENT_HEADERS, type OutgoingEvent } from '../eventstore.js';
import { encodeMessageValue, type MessageDefinition } from '../message.js';
import type { OutboxEntry } from '../store.js';
import { noTelemetry, type Telemetry } from '../telemetry.js';
import { checkOutboxPayload } from './outbox-payload.js';
import { currentEventUser, currentHandlerContext } from './scope.js';
import { validTraceparent } from './trace.js';

/** What building one outbox entry needs from the publishing app. */
export interface OutboxEntryInput {
  /** The event's order key; absent spreads it over the event store's segments. */
  readonly key?: string;
  /** The appending instance's counter, which breaks `createdAtMs` ties. */
  readonly seq: number;
  /** The application's clock: the event's creation time. */
  readonly createdAtMs: number;
  /** Where the trace context of a span the telemetry started is injected. */
  readonly telemetry: Telemetry;
}

/**
 * The headers of an event published now: its correlation id, the acting user id and, when the work
 * that publishes carries one, its valid trace context.
 *
 * The correlation id is the handled message's, or a fresh UUID when there is none or it is empty: a
 * published event never carries an empty `correlationId`. The user id is the verified caller's
 * subject for a command or a query and the handled event's `userId` inside an event handler; a
 * token never crosses into an event. Outside any handling there is no trace context.
 */
export function eventHeaders(telemetry: Telemetry): Record<string, string> {
  const context = currentHandlerContext();
  // TODO(spec-gap): SG-22
  const correlationId = context === undefined || context.correlationId === '' ? randomUUID() : context.correlationId;
  const headers: Record<string, string> = {
    [EVENT_HEADERS.correlationId]: correlationId,
    [EVENT_HEADERS.userId]: actingUser(),
  };
  const traceparent = validTraceparent(context?.headers[EVENT_HEADERS.traceparent]);
  if (traceparent !== undefined) {
    headers[EVENT_HEADERS.traceparent] = traceparent;
  }
  if (telemetry !== noTelemetry) {
    // A span the handling or the application started becomes the event's trace context, as for a
    // sent request; only a valid W3C `traceparent` is taken back.
    const scratch: Record<string, string> = {};
    if (traceparent !== undefined) {
      scratch[EVENT_HEADERS.traceparent] = traceparent;
    }
    telemetry.inject(scratch);
    const injected = validTraceparent(scratch[EVENT_HEADERS.traceparent]);
    if (injected !== undefined) {
      headers[EVENT_HEADERS.traceparent] = injected;
    }
  }
  return headers;
}

/**
 * The outbox entry of an event published now: a fresh id, the encoded and checked payload, the
 * headers of `eventHeaders` plus its type's version, and the caller's creation time and counter.
 *
 * The payload is checked by `checkOutboxPayload` before any store sees it: what every store refuses
 * is refused here, naming the event.
 *
 * @throws TypeError for a key that is not text, InvalidRequestError for a value that does not match
 * its definition, and MessageStoreInvalidMessageError for a payload no store may hold.
 */
export function outboxEntry(definition: MessageDefinition, value: unknown, input: OutboxEntryInput): OutboxEntry {
  if (input.key !== undefined && typeof input.key !== 'string') {
    throw new TypeError(`an event key is text or undefined, got ${typeof input.key}`);
  }
  const payload = encodeMessageValue(definition, value);
  checkOutboxPayload(definition.type, payload);
  const headers = eventHeaders(input.telemetry);
  headers[EVENT_HEADERS.schemaVersion] = String(definition.version);
  return {
    id: randomUUID(),
    type: definition.type,
    key: input.key,
    headers,
    payload,
    createdAtMs: input.createdAtMs,
    seq: input.seq,
    attempts: 0,
  };
}

/**
 * The event the outbox `entry` becomes on the event store's `source`: its stored headers, plus
 * `type`, `id`, `timestamp` (its creation, RFC 3339 in UTC with milliseconds) and `source` (the
 * publishing service).
 */
export function outgoingEvent(entry: OutboxEntry, source: string, service: string): OutgoingEvent {
  const headers: Record<string, string> = { ...entry.headers };
  headers[EVENT_HEADERS.type] = entry.type;
  headers[EVENT_HEADERS.id] = entry.id;
  headers[EVENT_HEADERS.timestamp] = new Date(entry.createdAtMs).toISOString();
  headers[EVENT_HEADERS.source] = service;
  return { source, id: entry.id, type: entry.type, key: entry.key, headers, payload: entry.payload };
}

/** The acting user: the handled event's `userId`, else the verified caller's subject, else empty. */
function actingUser(): string {
  const eventUser = currentEventUser();
  if (eventUser !== undefined) {
    return eventUser;
  }
  return currentHandlerContext()?.caller?.subject ?? '';
}

import type { HandlerContext } from './context.js';
import { HandlerError, SnodraError } from './errors.js';
import type { EventStoreSubscription } from './eventstore.js';
import { receivedErrorDetails } from './internal/error-wire.js';

export const IDEMPOTENCY_KEY_HEADER = 'idempotency-key';

export interface IdempotencyOptions<Value> {
  /** The call's key; the `idempotency-key` header by default. A missing or blank key fails the call. */
  readonly key?: (payload: Value, context: HandlerContext) => string;
  /** The partner de-duplicates by the key: a lapsed call is taken over and the body runs again. */
  readonly externalIdempotent?: boolean;
}
const markerDecoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
// Kotlin JVM Char.isWhitespace: Java's isWhitespace or isSpaceChar, excluding NEL and BOM.
const surroundingWhitespace =
  // biome-ignore lint/suspicious/noControlCharactersInRegex: Kotlin trims these control characters.
  /^[\u0009-\u000d\u001c-\u001f\p{Separator}]+|[\u0009-\u000d\u001c-\u001f\p{Separator}]+$/gu;

/** A transient external failure: the call can be retried. */
export class RetryableError extends HandlerError {
  constructor(cause?: unknown) {
    super(cause instanceof Error ? cause.message : 'retryable external failure', {
      cause,
      details: { snodra: 'retryable' },
    });
  }
}

/** An external failure whose effect is unknown. */
export class UnknownOutcomeError extends HandlerError {
  constructor(cause?: unknown) {
    super(cause instanceof Error ? cause.message : 'external call outcome is unknown', {
      cause,
      details: { snodra: 'unknown-outcome' },
    });
  }
}

export function retryable(cause?: unknown): RetryableError {
  return new RetryableError(cause);
}

export function unknownOutcome(cause?: unknown): UnknownOutcomeError {
  return new UnknownOutcomeError(cause);
}

function hasMarker(error: unknown, marker: string): boolean {
  if (!(error instanceof SnodraError) || error.code !== 'HANDLER_ERROR') return false;
  try {
    const raw = receivedErrorDetails(error);
    if (raw !== undefined) return markerDecoder.decode(raw).replace(surroundingWhitespace, '') === marker;
    return JSON.stringify(error.details)?.trim() === marker;
  } catch {
    return false;
  }
}

export function isRetryable(error: unknown): boolean {
  return hasMarker(error, '{"snodra":"retryable"}');
}

export function isUnknownOutcome(error: unknown): boolean {
  return hasMarker(error, '{"snodra":"unknown-outcome"}');
}

export type IngressResult = 'accepted' | 'duplicate';

export interface ExternalRecord {
  readonly source: string;
  readonly key: string | undefined;
  readonly headers: Readonly<Record<string, string>>;
  readonly payload: Uint8Array;
  readonly segment: string;
  readonly position: string;
}

export interface TranslatedEvent {
  /** A value built by its message definition. */
  readonly event: unknown;
  /** The partner's id; absent, the segment and position are used instead. */
  readonly dedupeKey?: string;
}

export type ExternalTranslator = (
  record: ExternalRecord,
) => TranslatedEvent | undefined | Promise<TranslatedEvent | undefined>;

export interface ExternalSourceProvider {
  /** The provider's logical name, if given; it must equal the registered name. */
  readonly name?: string;
  /** The partner's source it reads. */
  readonly source: string;
  /** The subscription it reads in, for logs. */
  readonly subscription: string;
  /** Joins the subscription as one more instance. */
  subscribe(): Promise<EventStoreSubscription>;
  /** Releases the provider's clients after the app stopped. */
  close?(): Promise<void>;
}

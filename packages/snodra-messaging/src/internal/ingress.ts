import { AsyncLocalStorage } from 'node:async_hooks';
import { ConfigurationError, InvalidRequestError } from '../errors.js';
import { EVENT_HEADERS } from '../eventstore.js';
import type { IngressResult } from '../external.js';
import { definitionOfValue, encodeMessageValue, type MessageDefinition } from '../message.js';
import { NO_TRANSACTION, type ProcessedStore, runInTransaction } from '../store.js';
import { untilAborted } from './abort.js';
import type { Clock } from './clock.js';
import type { LocalDispatcher } from './local-dispatch.js';
import { checkHandlerCancellation, runIndependentDelivery } from './transaction.js';

export const INGRESS_MARKER_PREFIX = 'ingress:';

export const RESERVED_SOURCES: ReadonlySet<string> = new Set(['processor', 'saga', 'ingress', 'failed']);
const INGRESS_OWNED_HEADERS = new Set(
  [
    'authorization',
    EVENT_HEADERS.userId,
    EVENT_HEADERS.id,
    EVENT_HEADERS.type,
    EVENT_HEADERS.source,
    EVENT_HEADERS.schemaVersion,
    EVENT_HEADERS.correlationId,
  ].map((name) => name.toLowerCase()),
);
const SKIP_LOG_INTERVAL_MS = 60_000;
const MAX_SKIPPED_VERSIONS = 1024;

interface IngressOptions {
  readonly headers?: Readonly<Record<string, string>>;
  readonly signal?: AbortSignal;
}

interface DeliveryScope {
  readonly ingress: ExternalIngress;
  readonly id: string;
  readonly parent: DeliveryScope | undefined;
  active: boolean;
}
const deliveryScope = new AsyncLocalStorage<DeliveryScope>();

/** @internal */
export function validateIngressKey(source: string, dedupeKey: string): void {
  if (typeof source !== 'string' || source.trim() === '') {
    throw new InvalidRequestError('acceptExternal: the source must not be blank');
  }
  // The source's first component becomes the marker prefix, even if the source contains a colon.
  // TODO(spec-gap): SG-41
  if (RESERVED_SOURCES.has(source.split(':', 1)[0] ?? '')) {
    throw new InvalidRequestError(`acceptExternal: the source '${source}' is reserved for library markers`);
  }
  if (typeof dedupeKey !== 'string' || dedupeKey.trim() === '') {
    throw new InvalidRequestError('acceptExternal: the dedupe key must not be blank');
  }
}

/**
 * @internal The headers of an event from outside the suite (ingress and partner sources): the
 * partner's own headers without a caller, a user or any header the app supplies itself, then the
 * event's id, type, source, version and correlation id (the partner's, else the event id).
 */
export function externalEventHeaders(
  extra: Readonly<Record<string, string>>,
  id: string,
  definition: MessageDefinition,
  source: string,
): Record<string, string> {
  const correlationId = extra[EVENT_HEADERS.correlationId];
  return {
    ...Object.fromEntries(Object.entries(extra).filter(([name]) => !INGRESS_OWNED_HEADERS.has(name.toLowerCase()))),
    [EVENT_HEADERS.id]: id,
    [EVENT_HEADERS.type]: definition.type,
    [EVENT_HEADERS.source]: source,
    [EVENT_HEADERS.schemaVersion]: String(definition.version),
    [EVENT_HEADERS.correlationId]: correlationId?.trim() ? correlationId : id,
  };
}

/** @internal Local webhook deliveries. An ingress marker is written only after dispatch has settled successfully. */
export class ExternalIngress {
  private readonly stopping = new AbortController();
  private readonly active = new Map<string, Promise<IngressResult>>();
  private readonly skipped = new Map<string, number>();
  private skippedFull = false;

  constructor(
    private readonly dispatcher: LocalDispatcher,
    private readonly markers: ProcessedStore,
    private readonly clock: Clock,
  ) {}

  async accept(source: string, dedupeKey: string, event: unknown, options: IngressOptions): Promise<IngressResult> {
    const signal =
      options.signal === undefined ? this.stopping.signal : AbortSignal.any([options.signal, this.stopping.signal]);
    signal.throwIfAborted();
    checkHandlerCancellation();
    const definition = definitionOfValue(event);
    if (definition === undefined) {
      throw new ConfigurationError(
        'acceptExternal needs an event value built by its message definition (message(...))',
      );
    }
    const id = `${source}:${dedupeKey}`;
    if (this.inDelivery(id)) throw new InvalidRequestError(`reentrant ingress for active delivery '${id}'`);
    const headers = externalEventHeaders(options.headers ?? {}, id, definition, source);

    // Let a failed or skipped delivery release the key, then recheck the store. A waiting
    // delivery has its own signal and must not cancel the delivery already running.
    for (let active = this.active.get(id); active !== undefined; active = this.active.get(id)) {
      const current = active;
      await untilAborted(signal, () => current.catch(() => {}));
    }
    signal.throwIfAborted();
    checkHandlerCancellation();
    const scope = { ingress: this, id, parent: deliveryScope.getStore(), active: true };
    const delivery = Promise.resolve()
      .then(() =>
        deliveryScope.run(scope, () =>
          runIndependentDelivery(() =>
            runInTransaction(NO_TRANSACTION, () => this.deliver(source, id, definition, event, headers, signal)),
          ),
        ),
      )
      .finally(() => {
        scope.active = false;
        this.active.delete(id);
      });
    this.active.set(id, delivery);
    return delivery;
  }

  inDelivery(id?: string): boolean {
    for (let scope = deliveryScope.getStore(); scope !== undefined; scope = scope.parent) {
      if (scope.active && scope.ingress === this && (id === undefined || id === scope.id)) return true;
    }
    return false;
  }

  async stop(): Promise<void> {
    this.stopping.abort();
    // Store operations cannot be cancelled; let the dispatched transactions and marker writes settle.
    await Promise.allSettled(this.active.values());
  }

  private async deliver(
    source: string,
    id: string,
    definition: MessageDefinition,
    event: unknown,
    headers: Readonly<Record<string, string>>,
    signal: AbortSignal,
  ): Promise<IngressResult> {
    const marker = INGRESS_MARKER_PREFIX + id;
    const { type, version } = definition;
    signal.throwIfAborted();
    const duplicate = await this.markers.exists(marker);
    signal.throwIfAborted();
    if (duplicate) return 'duplicate';

    const outcome = await this.dispatcher.dispatch(
      id,
      type,
      encodeMessageValue(definition, event),
      headers,
      signal,
      () => signal.throwIfAborted(),
    );
    signal.throwIfAborted();
    if (outcome === 'no-interest') {
      warn(`the ingress event of type ${type} (${id}) has no handler or saga in this service`);
      return 'accepted';
    }
    if (outcome === 'skipped') {
      this.logSkipped(source, type, version);
      return 'accepted';
    }
    return (await this.markers.record({ id: marker, type, processedAtMs: this.clock.now() }))
      ? 'accepted'
      : 'duplicate';
  }

  private logSkipped(source: string, type: string, version: number): void {
    const key = JSON.stringify([source, type, version]);
    const previous = this.skipped.get(key);
    if (previous === undefined && this.skipped.size >= MAX_SKIPPED_VERSIONS) {
      if (!this.skippedFull) {
        this.skippedFull = true;
        warn('too many distinct skipped ingress event versions; further first skips are not reported');
      }
      return;
    }
    const now = this.clock.now();
    if (previous !== undefined && now - previous < SKIP_LOG_INTERVAL_MS) return;
    this.skipped.set(key, now);
    warn(
      `ingress events of type ${type} from ${source} (version ${version}) are skipped: this service consumes another version`,
    );
  }
}

function warn(message: string): void {
  process.emitWarning(message, { code: 'SNODRA_EVENTS' });
}

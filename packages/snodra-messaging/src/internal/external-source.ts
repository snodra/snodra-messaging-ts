/**
 * Partner sources (D-33i; Kotlin `ExternalSources`, Go `external_source.go`, Python `_sources.py`):
 * one reader per registered source from `start()` to `shutdown()`, whatever `SNODRA_EVENTS_CONSUMER_ENABLED`
 * says. Each record is translated (a fresh record per attempt) and dispatched locally as
 * `acceptExternal` dispatches it (the ordinary handlers of every processor, then the sagas; no
 * caller, no user), then acknowledged once applied, ignored or given up. Nothing is dead-lettered.
 */

import { ConfigurationError, InvalidRequestError } from '../errors.js';
import type { EventStoreSubscription } from '../eventstore.js';
import type { ExternalRecord, ExternalSourceProvider, ExternalTranslator, TranslatedEvent } from '../external.js';
import { definitionOfValue, encodeMessageValue } from '../message.js';
import { MessageStoreInvalidMessageError, NO_TRANSACTION, runInTransaction } from '../store.js';
import { nextBackoff } from './backoff.js';
import type { Clock, ClockTimer } from './clock.js';
import { type BackoffSettings, CLOSE_TIMEOUT_MS, RECORD_DRAIN_MS, settleWithin } from './consumer.js';
import { durationText } from './duration.js';
import { externalEventHeaders, RESERVED_SOURCES } from './ingress.js';
import type { LocalDispatcher } from './local-dispatch.js';
import { runIndependentDelivery } from './transaction.js';

/** One registered partner source. */
export interface ExternalSource {
  readonly name: string;
  readonly provider: ExternalSourceProvider;
  readonly translate: ExternalTranslator;
}

interface ExternalSourcesDeps {
  readonly sources: readonly ExternalSource[];
  readonly dispatcher: LocalDispatcher;
  readonly clock: Clock;
  /** The invocations one record gets in all (`SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS`). */
  readonly maxAttempts: number;
  /** The event consumers' waits: a record's retry and the re-subscribe schedule. */
  readonly backoff: BackoffSettings;
}

/** @internal Refuses a source the app cannot read (D-33i), naming it. */
export function validateExternalSource(
  name: unknown,
  provider: unknown,
  translate: unknown,
  registered: readonly ExternalSource[],
): void {
  if (typeof name !== 'string' || name.trim() === '') {
    throw new ConfigurationError('an external source needs a name');
  }
  if (name.trim() !== name) {
    throw new ConfigurationError(`external source '${name}': the name must not start or end with a space`);
  }
  // The dedupe id `<name>:...` must not look like a failed notice's (`failed:<id>`) or one of the
  // library's own marker families.
  if (RESERVED_SOURCES.has(name.split(':', 1)[0] ?? '')) {
    throw new ConfigurationError(
      `external source '${name}': the name is reserved (its dedupe ids would collide with the library's marker families ${[...RESERVED_SOURCES].sort().join(', ')}): choose another name`,
    );
  }
  if (
    provider === null ||
    typeof provider !== 'object' ||
    typeof (provider as ExternalSourceProvider).subscribe !== 'function'
  ) {
    throw new ConfigurationError(
      `external source '${name}' needs a provider (the add-on that reads the partner's source)`,
    );
  }
  const providerName = (provider as ExternalSourceProvider).name;
  if (providerName !== undefined && providerName !== name) {
    throw new ConfigurationError(
      `external source '${name}' is given a provider named '${String(providerName)}': give both the same name (the provider's consumer group and the dedupe ids follow it)`,
    );
  }
  if (typeof translate !== 'function') {
    throw new ConfigurationError(
      `external source '${name}' needs a translator that turns the partner's records into events`,
    );
  }
  if (registered.some((source) => source.name === name)) {
    throw new ConfigurationError(`external source '${name}' is registered twice: source names must be unique`);
  }
}

/** A failure no retry can change: the record is given up at once. */
function permanent(error: unknown): boolean {
  return error instanceof InvalidRequestError || error instanceof MessageStoreInvalidMessageError;
}

/** How one subscription's reading ended. */
type Ended = { readonly kind: 'stopped' } | { readonly kind: 'failed'; readonly error: unknown };

/** @internal The readers of an app's partner sources. */
export class ExternalSources {
  private readonly stopController = new AbortController();
  private readonly readers: Promise<void>[] = [];
  /** The subscription each source reads now, so a stop can leave it. */
  private readonly open = new Map<string, EventStoreSubscription>();
  private readonly closed = new WeakSet<EventStoreSubscription>();
  private readonly stopped = new Set<string>();
  private stopPromise: Promise<void> | undefined;

  constructor(private readonly deps: ExternalSourcesDeps) {}

  /** The sources whose reader an error outside the translator and the handlers ended. */
  stoppedSources(): readonly string[] {
    return [...this.stopped].sort();
  }

  /** Starts one reader per source. */
  start(): void {
    for (const source of this.deps.sources) {
      this.readers.push(runIndependentDelivery(() => this.run(source)));
    }
  }

  /**
   * Stops reading: no new read or attempt starts, the records in hand are aborted (their store work
   * settles) and are not acknowledged, the subscriptions are left and the providers closed. A
   * second call returns the same promise.
   */
  stop(): Promise<void> {
    this.stopPromise ??= this.stopNow();
    return this.stopPromise;
  }

  private async stopNow(): Promise<void> {
    this.stopController.abort(new Error('the app is stopping'));
    const { clock } = this.deps;
    const readers = Promise.allSettled(this.readers);
    if (!(await settleWithin(clock, readers, RECORD_DRAIN_MS))) {
      warn(
        'an external source stopped with a record or a subscribe still in hand: it is left behind, and the record is not acknowledged and comes again',
      );
    }
    for (const [name, subscription] of this.open) {
      await this.close(name, subscription);
    }
    this.open.clear();
    for (const { name, provider } of this.deps.sources) {
      if (typeof provider.close !== 'function') continue;
      try {
        if (
          !(await settleWithin(
            clock,
            Promise.resolve().then(() => provider.close?.()),
            CLOSE_TIMEOUT_MS,
          ))
        ) {
          warn(
            `closing the provider of external source ${name} did not answer within ${durationText(CLOSE_TIMEOUT_MS)}`,
          );
        }
      } catch (error) {
        warn(`closing the provider of external source ${name} failed`, detail(error));
      }
    }
  }

  private get signal(): AbortSignal {
    return this.stopController.signal;
  }

  private async run(source: ExternalSource): Promise<void> {
    try {
      await this.read(source);
    } catch (error) {
      if (this.signal.aborted) return;
      this.stopped.add(source.name);
      warn(
        `external source ${source.name} stopped reading until the app is started again: an error outside its translator and handlers`,
        detail(error),
      );
    }
  }

  /** Subscribes, reads until the subscription fails, and subscribes again after a backoff. */
  private async read(source: ExternalSource): Promise<void> {
    const { backoff, clock } = this.deps;
    let wait = backoff.minMs;
    while (!this.signal.aborted) {
      const startedAt = clock.now();
      const reading = { delivered: false };
      let ended: Ended | undefined;
      let subscription: EventStoreSubscription | undefined;
      try {
        subscription = await source.provider.subscribe();
      } catch (error) {
        ended = { kind: 'failed', error };
      }
      if (ended === undefined) {
        if (typeof subscription !== 'object' || subscription === null) {
          ended = { kind: 'failed', error: new Error('the provider returned no subscription') };
        } else if (this.signal.aborted) {
          await this.close(source.name, subscription);
          return;
        } else {
          this.open.set(source.name, subscription);
          try {
            ended = await this.readSubscription(source, subscription, reading);
          } finally {
            this.open.delete(source.name);
            await this.close(source.name, subscription);
          }
        }
      }
      ended ??= { kind: 'stopped' };
      if (ended.kind === 'stopped' || this.signal.aborted) return;
      if (reading.delivered || clock.now() - startedAt >= backoff.stableMs) wait = backoff.minMs;
      warn(
        `external source ${source.name}: the subscription ${String(source.provider.subscription)} failed, subscribing again in ${durationText(wait)}`,
        detail(ended.error),
      );
      if (!(await this.sleep(wait))) return;
      wait = nextBackoff(wait, backoff.minMs, backoff.maxMs);
    }
  }

  /** Reads until the subscription fails or the sources stop; a record is acknowledged once applied, ignored or given up. */
  private async readSubscription(
    source: ExternalSource,
    subscription: EventStoreSubscription,
    reading: { delivered: boolean },
  ): Promise<Ended> {
    for (;;) {
      let event: Awaited<ReturnType<EventStoreSubscription['next']>> | undefined;
      try {
        event = await this.untilStopped(subscription.next());
      } catch (error) {
        if (this.signal.aborted) return { kind: 'stopped' };
        this.trouble(source, subscription);
        return { kind: 'failed', error };
      }
      // A read that came together with the stop is not handled and not acknowledged.
      if (this.signal.aborted) return { kind: 'stopped' };
      // A provider that ends its subscription without an event is a provider bug: the reader stops.
      if (event === undefined || event === null) {
        throw new Error(`the provider's subscription returned ${String(event)} instead of an event`);
      }
      // Assignment changes need nothing from a partner source's reader.
      if (event.kind === 'delivery') {
        reading.delivered = true;
        const delivery = event;
        if (!(await this.take(source, delivery))) return { kind: 'stopped' };
        try {
          await subscription.ack(delivery.segment, delivery.position);
        } catch (error) {
          // A later acknowledgement covers it; should it come again, its markers skip it.
          warn(
            `external source ${source.name}: acknowledging ${String(source.provider.source)}-${delivery.segment}@${delivery.position} failed; it may come again`,
            detail(error),
          );
        }
      }
      this.trouble(source, subscription);
    }
  }

  /** Applies one record with its attempts; false when the sources stopped first (not acknowledged). */
  private async take(
    source: ExternalSource,
    delivery: {
      segment: string;
      position: string;
      key: string | undefined;
      headers: Readonly<Record<string, string>>;
      payload: Uint8Array;
    },
  ): Promise<boolean> {
    const { maxAttempts, backoff } = this.deps;
    for (let attempt = 1; ; attempt += 1) {
      if (this.signal.aborted) return false;
      // A fresh record for every attempt: what an earlier attempt did to it cannot reach this one.
      const record: ExternalRecord = Object.freeze({
        source: source.provider.source,
        key: delivery.key,
        headers: Object.freeze({ ...delivery.headers }),
        payload: delivery.payload.slice(),
        segment: delivery.segment,
        position: delivery.position,
      });
      let failure: unknown;
      try {
        await this.apply(source, record);
        return true;
      } catch (error) {
        failure = error;
      }
      if (this.signal.aborted) return false;
      const where = `${String(source.provider.source)}-${record.segment}@${record.position}`;
      if (permanent(failure) || attempt >= maxAttempts) {
        // Never the payload: it is the partner's, and may hold what must not reach a log.
        warn(
          `giving up on a record of external source ${source.name} at ${where} after ${attempt} attempts; skipping it`,
          detail(failure),
        );
        return true;
      }
      warn(
        `a record of external source ${source.name} at ${where} failed on attempt ${attempt}, retrying in ${durationText(backoff.attemptMs)}`,
        detail(failure),
      );
      if (!(await this.sleep(backoff.attemptMs))) return false;
    }
  }

  /** Translates one record and dispatches the event locally. */
  private async apply(source: ExternalSource, record: ExternalRecord): Promise<void> {
    const translated: TranslatedEvent | undefined = await source.translate(record);
    if (translated === undefined || translated === null) return;
    if (typeof translated !== 'object') {
      throw new InvalidRequestError(
        `the translator of external source '${source.name}' returned ${typeof translated}: return { event, dedupeKey? }, or undefined to ignore the record`,
      );
    }
    const definition = definitionOfValue(translated.event);
    if (definition === undefined) {
      throw new InvalidRequestError(
        `the translation of a record of external source '${source.name}' holds no event built by its message definition (message(...))`,
      );
    }
    const key = translated.dedupeKey;
    if (key !== undefined && typeof key !== 'string') {
      throw new InvalidRequestError(`the dedupe key of external source '${source.name}' must be a string`);
    }
    const id = `${source.name}:${key === undefined || key.trim() === '' ? `${record.segment}:${record.position}` : key}`;
    // The version of the type the record became, whatever header the partner's record carried.
    const headers = externalEventHeaders(record.headers, id, definition, source.name);
    const payload = encodeMessageValue(definition, translated.event);
    const signal = this.signal;
    // Every outcome is applied: a skipped version or an event nobody handles is acknowledged
    // without running anything or writing a marker (Kotlin `ExternalSources` ignores it).
    await runIndependentDelivery(() =>
      runInTransaction(NO_TRANSACTION, () =>
        this.deps.dispatcher.dispatch(id, definition.type, payload, headers, signal, () => signal.throwIfAborted()),
      ),
    );
  }

  /** `call`'s result, or undefined once the sources stop first (the read is abandoned). */
  private untilStopped<Result>(call: Promise<Result>): Promise<Result | undefined> {
    call.catch(() => undefined);
    if (this.signal.aborted) return Promise.resolve(undefined);
    return new Promise((resolve, reject) => {
      const onStop = () => resolve(undefined);
      this.signal.addEventListener('abort', onStop, { once: true });
      call.then(
        (value) => {
          this.signal.removeEventListener('abort', onStop);
          resolve(value);
        },
        (error: unknown) => {
          this.signal.removeEventListener('abort', onStop);
          reject(error);
        },
      );
    });
  }

  private trouble(source: ExternalSource, subscription: EventStoreSubscription): void {
    const text = subscription.takeError();
    if (text !== undefined && !this.signal.aborted) warn(`external source ${source.name}: ${text}`);
  }

  private async close(name: string, subscription: EventStoreSubscription): Promise<void> {
    if (this.closed.has(subscription)) return;
    this.closed.add(subscription);
    try {
      if (
        !(await settleWithin(
          this.deps.clock,
          Promise.resolve().then(() => subscription.close()),
          CLOSE_TIMEOUT_MS,
        ))
      ) {
        warn(
          `closing the subscription of external source ${name} did not answer within ${durationText(CLOSE_TIMEOUT_MS)}`,
        );
      }
    } catch (error) {
      warn(`closing the subscription of external source ${name} failed`, detail(error));
    }
  }

  /** Waits `ms`, or less when the sources stop; whether the whole wait passed. */
  private sleep(ms: number): Promise<boolean> {
    if (this.signal.aborted) return Promise.resolve(false);
    const { clock } = this.deps;
    return new Promise((resolve) => {
      let timer: ClockTimer | undefined;
      const onStop = () => {
        if (timer !== undefined) clock.clearTimeout(timer);
        resolve(false);
      };
      this.signal.addEventListener('abort', onStop, { once: true });
      timer = clock.setTimeout(() => {
        this.signal.removeEventListener('abort', onStop);
        resolve(true);
      }, ms);
    });
  }
}

function warn(message: string, detailText?: string): void {
  process.emitWarning(message, { code: 'SNODRA_EVENTS', ...(detailText === undefined ? {} : { detail: detailText }) });
}

function detail(error: unknown): string {
  return error instanceof Error ? `${error.name}: ${error.message}` : String(error);
}

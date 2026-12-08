/**
 * What the probe's consumer did, in memory: the deliveries its stage-1 markers recorded, and the
 * message store the app runs on, with only its processed port observed.
 *
 * Every port is the add-on's; only `processed.record` is wrapped, so the probe can tell which
 * stage-1 marker the library's consumer inserted and which it found (a duplicate). The
 * transaction, the consumer and the relay stay the library's.
 *
 * The marker is written inside the consumer's transaction, so a handled event is shown only once
 * that transaction committed: the wrapper binds a record with `AsyncLocalStorage` and moves it into
 * the ledger after the inner transaction resolved. A duplicate is not committed (the consumer rolls
 * the transaction back) and is recorded at once.
 */

import { AsyncLocalStorage } from 'node:async_hooks';
import type {
  DeadLetterStore,
  ExternalCallStore,
  MessageStore,
  OutboxStore,
  ProcessedMarker,
  ProcessedStore,
  ProcessorControlStore,
  SagaStores,
  StoreLifecycle,
  Tx,
} from 'snodra-messaging';
import { isStoreLifecycle } from 'snodra-messaging';

import type { OrderPlacedValue } from './messages.js';

/** One delivery the ledger keeps: a handled event, or a duplicate its marker skipped. */
export interface Recorded {
  readonly id: string;
  readonly segment: string;
  readonly position: string;
  readonly outcome: 'handled' | 'duplicate';
  readonly publisher: string | null;
  readonly key: string | null;
}

/** What one transaction writes: its stage-1 markers and the events its handlers saw. */
interface TxRecord {
  readonly markers: { readonly marker: ProcessedMarker; readonly recorded: boolean }[];
  readonly handled: Map<string, OrderPlacedValue>;
}

const RECORD = new AsyncLocalStorage<TxRecord>();

/** The record of the transaction this task is in, or undefined. */
function currentRecord(): TxRecord | undefined {
  return RECORD.getStore();
}

/** One stage-1 marker the consumer recorded, before its event's handler data is looked up. */
interface MarkerRecord {
  readonly id: string;
  readonly segment: string;
  readonly position: string;
  readonly duplicate: boolean;
}

/** The deliveries of one probe instance, as the driver reads them. */
export class Ledger {
  readonly #markers: MarkerRecord[] = [];
  readonly #handled = new Map<string, OrderPlacedValue>();
  readonly #prefix: string;

  /** `processor` is the family's processor: only its stage-1 markers belong to this ledger. */
  constructor(processor: string) {
    this.#prefix = `processor:${processor}:`;
  }

  /** Records one processed-port call: in the current transaction when it inserted the marker. */
  observe(marker: ProcessedMarker, recorded: boolean): void {
    const record = currentRecord();
    if (recorded && record !== undefined) {
      record.markers.push({ marker, recorded });
      return;
    }
    this.#append(marker, recorded);
  }

  /** Records one event handler run: in the current transaction, or at once outside one. */
  observeHandled(event: OrderPlacedValue): void {
    const record = currentRecord();
    if (record !== undefined) {
      record.handled.set(event.id, event);
      return;
    }
    this.#handled.set(event.id, event);
  }

  /** Moves a committed transaction's records into the ledger. */
  commit(record: TxRecord): void {
    for (const { marker, recorded } of record.markers) {
      this.#append(marker, recorded);
    }
    for (const [id, event] of record.handled) {
      this.#handled.set(id, event);
    }
  }

  /** The deliveries, and the counts of the handled and the duplicate ones. */
  snapshot(): { readonly deliveries: Recorded[]; readonly handled: number; readonly duplicates: number } {
    let handled = 0;
    let duplicates = 0;
    const deliveries: Recorded[] = [];
    for (const marker of this.#markers) {
      const event = this.#handled.get(marker.id);
      if (marker.duplicate) {
        duplicates += 1;
        deliveries.push({ ...marker, outcome: 'duplicate', publisher: null, key: null });
        continue;
      }
      handled += 1;
      deliveries.push({
        id: marker.id,
        segment: marker.segment,
        position: marker.position,
        outcome: 'handled',
        publisher: event?.publisher ?? null,
        key: event?.key ?? null,
      });
    }
    return { deliveries, handled, duplicates };
  }

  #append(marker: ProcessedMarker, recorded: boolean): void {
    if (!marker.id.startsWith(this.#prefix)) {
      return;
    }
    this.#markers.push({
      id: marker.id.slice(this.#prefix.length),
      segment: marker.segment ?? '',
      position: marker.position ?? '',
      duplicate: !recorded,
    });
  }
}

/** The add-on's processed store, observed: the record's answer is what the consumer skips on. */
class ObservedProcessed<Inner> implements ProcessedStore {
  constructor(
    readonly inner: ProcessedStore,
    readonly ledger: Ledger,
  ) {}

  async record(marker: ProcessedMarker, tx?: Tx<Inner>): Promise<boolean> {
    const recorded = await this.inner.record(marker, tx);
    this.ledger.observe(marker, recorded);
    return recorded;
  }

  exists(id: string): Promise<boolean> {
    return this.inner.exists(id);
  }

  deleteMarkers(processor: string, ranges: Parameters<ProcessedStore['deleteMarkers']>[1]): Promise<number> {
    return this.inner.deleteMarkers(processor, ranges);
  }

  purge(beforeMs: number): Promise<number> {
    return this.inner.purge(beforeMs);
  }
}

/**
 * The add-on's message store, with its processed port observed and its transaction's records moved
 * into the ledger only after it committed.
 */
export class ObservedStore<Inner> implements MessageStore<Inner>, StoreLifecycle {
  readonly #processed: ObservedProcessed<Inner>;

  constructor(
    readonly inner: MessageStore<Inner>,
    readonly ledger: Ledger,
  ) {
    this.#processed = new ObservedProcessed(inner.processed, ledger);
  }

  get name(): string {
    return this.inner.name;
  }

  transaction<Result>(body: (tx: Tx<Inner>) => Promise<Result>): Promise<Result> {
    return this.inner.transaction(async (tx) => {
      const record: TxRecord = { markers: [], handled: new Map() };
      const result = await RECORD.run(record, () => body(tx));
      this.ledger.commit(record);
      return result;
    });
  }

  begin(): Promise<Tx<Inner>> {
    return this.inner.begin();
  }

  commit(tx: Tx<Inner>): Promise<void> {
    return this.inner.commit(tx);
  }

  rollback(tx: Tx<Inner>): Promise<void> {
    return this.inner.rollback(tx);
  }

  plain(): Tx<Inner> {
    return this.inner.plain();
  }

  get outbox(): OutboxStore {
    return this.inner.outbox;
  }

  get processed(): ProcessedStore {
    return this.#processed;
  }

  get deadLetters(): DeadLetterStore {
    return this.inner.deadLetters;
  }

  get control(): ProcessorControlStore {
    return this.inner.control;
  }

  get external(): ExternalCallStore {
    return this.inner.external;
  }

  get sagas(): SagaStores {
    return this.inner.sagas;
  }

  useClock(clock: () => number): void {
    if (isStoreLifecycle(this.inner)) {
      this.inner.useClock(clock);
    }
  }

  initSchema(): Promise<void> {
    return isStoreLifecycle(this.inner) ? this.inner.initSchema() : Promise.resolve();
  }

  checkSchema(): Promise<void> {
    return isStoreLifecycle(this.inner) ? this.inner.checkSchema() : Promise.resolve();
  }

  background(signal: AbortSignal): Promise<void> {
    if (isStoreLifecycle(this.inner)) {
      return this.inner.background(signal);
    }
    return new Promise((resolve) => {
      if (signal.aborted) {
        resolve();
        return;
      }
      signal.addEventListener('abort', () => resolve(), { once: true });
    });
  }
}

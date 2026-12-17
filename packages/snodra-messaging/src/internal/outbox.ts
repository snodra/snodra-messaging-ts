/**
 * The outbox relay: pending outbox entries to the event store, in order, at least once.
 *
 * Every instance runs one relay unless configured off. A poll claims the oldest pending entries
 * under a lease held by this relay, sends them one after the other, and marks each sent once the
 * event store accepted it:
 *
 * - **Order per key.** A retriable failure ends the batch, so the entry stays this relay's and the
 *   next claim retries it before the later ones. Two relays' batches are not ordered against each
 *   other, and a service that needs the order per key of what one instance publishes runs one relay.
 * - **Rejected against failed.** An event the event store rejects for good (`EventStoreRejectedError`
 *   or `EventStoreInvalidError`) is given up at once; any other failure counts an attempt and is
 *   tried again at the next poll, up to `maxAttempts`.
 * - **Lease.** A batch stops before its lease could run out under a send (`sendTimeoutMs` before its
 *   end): the next poll claims again, which renews the lease of what this relay still holds.
 * - **Crash-safe.** The relay publishes, then marks sent. A crash between the two leaves the entry
 *   pending; after the lease another instance claims it and publishes it again, and consumers skip
 *   the duplicate by its processed-event marker. Nothing is lost.
 * - **Woken or polling.** A committed append wakes the relay through `OutboxStore.onAppend`;
 *   otherwise it polls every `pollIntervalMs`. A full batch is followed by the next poll at once.
 * - **Metrics.** Every send attempt goes to the telemetry (`ok` or `failed`). When the telemetry
 *   asks for the outbox gauges (`countsOutbox`), the relay counts the outbox after a poll, at most
 *   every `countIntervalMs`: the pending entries, whichever instance holds them, and the oldest
 *   one's creation time. The gauges read that count, so an export never touches the store.
 *
 * `library-authors/writing-a-library.md`, "Level 2: Events" (Relay);
 * `library-authors/message-store-add-ons.md`, "The rule".
 */

import { randomUUID } from 'node:crypto';
import { ConfigurationError } from '../errors.js';
import {
  type EventStore,
  EventStoreFailedError,
  EventStoreInvalidError,
  EventStoreRejectedError,
  type OutgoingEvent,
} from '../eventstore.js';
import type { OutboxStore } from '../store.js';
import type { Telemetry } from '../telemetry.js';
import type { Clock, ClockTimer } from './clock.js';
import { durationText } from './duration.js';
import { outgoingEvent } from './event-build.js';

/** The most one publish to the event store takes; one still unanswered then counts as a failed attempt. */
export const OUTBOX_SEND_TIMEOUT_MS = 45_000;

/** The relay counts the outbox for its gauges at most this often (milliseconds). */
export const OUTBOX_COUNT_INTERVAL_MS = 5_000;

/** What a relay publishes, where and how. */
export interface OutboxRelaySettings {
  /** The event store's source the events go to. */
  readonly source: string;
  /** The publishing service's name: every event's `source` header. */
  readonly service: string;
  /** The longest wait between two claims. */
  readonly pollIntervalMs: number;
  /** The most entries one claim returns. */
  readonly batchSize: number;
  /** Sends of one entry in all before it is given up. */
  readonly maxAttempts: number;
  /** How long a claimed batch stays this relay's; longer than `sendTimeoutMs`. */
  readonly leaseMs: number;
}

/** The seams a relay takes. */
export interface OutboxRelayDeps {
  readonly clock: Clock;
  readonly telemetry: Telemetry;
  /** The longest one send may take; `OUTBOX_SEND_TIMEOUT_MS` by default. */
  readonly sendTimeoutMs?: number;
  /** How often the gauges are counted at most; `OUTBOX_COUNT_INTERVAL_MS` by default. */
  readonly countIntervalMs?: number;
  /** This relay's claim id; a fresh UUID by default. */
  readonly owner?: string;
  /**
   * Where a failing poll is reported; `process.emitWarning` with the `SNODRA_OUTBOX` code by
   * default. Every failing poll calls it once (the references warn on each), so a later failure is
   * never hidden by an earlier one.
   */
  readonly warn?: (message: string, error: unknown) => void;
}

/** The outbox as the relay last counted it, for the gauges. */
export interface OutboxCount {
  /** The entries neither sent nor given up, whichever instance holds them. */
  readonly pending: number;
  /** The `createdAtMs` of the oldest of them; undefined when none is pending. */
  readonly oldestMs: number | undefined;
}

/** The relay stopped while a send was in flight: nothing is marked, and the entry stays pending. */
class RelayStopped extends Error {
  constructor() {
    super('the outbox relay stopped before the event store answered');
    this.name = 'RelayStopped';
  }
}

/** The relay of one service's outbox to its event store. */
export class OutboxRelay {
  private readonly outbox: OutboxStore;
  private readonly events: EventStore;
  private readonly settings: OutboxRelaySettings;
  private readonly clock: Clock;
  private readonly telemetry: Telemetry;
  private readonly sendTimeoutMs: number;
  private readonly countIntervalMs: number;
  private readonly counts: boolean;
  private readonly ownerId: string;
  private readonly report: (message: string, error: unknown) => void;
  private readonly stopping = new AbortController();
  private wakeWaiter: (() => void) | undefined;
  private count: OutboxCount | undefined;
  private nextCount = 0;

  /**
   * @throws ConfigurationError for a batch size, attempts, poll interval, send timeout or count
   * interval below 1, and for a lease no longer than the send timeout.
   */
  constructor(outbox: OutboxStore, events: EventStore, settings: OutboxRelaySettings, deps: OutboxRelayDeps) {
    const sendTimeoutMs = deps.sendTimeoutMs ?? OUTBOX_SEND_TIMEOUT_MS;
    const countIntervalMs = deps.countIntervalMs ?? OUTBOX_COUNT_INTERVAL_MS;
    if (settings.batchSize < 1) {
      throw new ConfigurationError(`the outbox batch size must be at least 1, got ${settings.batchSize}`);
    }
    if (settings.maxAttempts < 1) {
      throw new ConfigurationError(`the outbox attempts must be at least 1, got ${settings.maxAttempts}`);
    }
    if (!(settings.pollIntervalMs > 0)) {
      throw new ConfigurationError(`the outbox poll interval must be positive, got ${settings.pollIntervalMs}`);
    }
    if (!(sendTimeoutMs > 0)) {
      throw new ConfigurationError(`the outbox send timeout must be positive, got ${sendTimeoutMs}`);
    }
    if (!(countIntervalMs > 0)) {
      throw new ConfigurationError(`the outbox count interval must be positive, got ${countIntervalMs}`);
    }
    if (settings.leaseMs <= sendTimeoutMs) {
      throw new ConfigurationError(
        `the outbox lease (${durationText(settings.leaseMs)}) must be longer than a send (${durationText(sendTimeoutMs)})`,
      );
    }
    this.outbox = outbox;
    this.events = events;
    this.settings = settings;
    this.clock = deps.clock;
    this.telemetry = deps.telemetry;
    this.sendTimeoutMs = sendTimeoutMs;
    this.countIntervalMs = countIntervalMs;
    this.counts = deps.telemetry.countsOutbox === true;
    this.ownerId = deps.owner ?? randomUUID();
    this.report =
      deps.warn ??
      ((message, error) => {
        const detail = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
        process.emitWarning(message, { code: 'SNODRA_OUTBOX', detail });
      });
  }

  /** This relay's claim id. */
  get owner(): string {
    return this.ownerId;
  }

  /**
   * The outbox as last counted for the gauges; undefined before the first count (and always when
   * the telemetry does not ask for it).
   */
  get outboxCount(): OutboxCount | undefined {
    return this.count;
  }

  /**
   * Polls until `signal` aborts; a committed append wakes it, and a full batch is followed by the
   * next poll at once. A poll that throws is reported (one warning per failing poll, as the
   * references warn on each) and retried at the next poll.
   */
  async run(signal: AbortSignal): Promise<void> {
    if (signal.aborted) {
      return;
    }
    let woken = false;
    let unsubscribe: () => void = () => {};
    this.nextCount = this.clock.now();
    try {
      try {
        unsubscribe = this.outbox.onAppend(() => {
          woken = true;
          this.wakeWaiter?.();
        });
      } catch {
        // A store that cannot tell: the relay polls.
        unsubscribe = () => {};
      }
      while (!signal.aborted) {
        woken = false;
        let sent = 0;
        try {
          const outcome = await this.step(signal);
          if (outcome === undefined) {
            break;
          }
          sent = outcome;
        } catch (error) {
          // Every failing poll is reported once, as the references warn on each: a later failure is
          // never hidden by an earlier one.
          this.report('an outbox relay poll failed; it is retried at the next poll', error);
          sent = 0;
        }
        if (this.counts && !signal.aborted && this.clock.now() >= this.nextCount) {
          this.nextCount = this.clock.now() + this.countIntervalMs;
          try {
            await this.countPending();
          } catch {
            // The references log a failed count at debug level and keep the last one; this library
            // has no debug channel, so it stays silent rather than warning every count interval.
          }
        }
        if (signal.aborted) {
          break;
        }
        if (sent >= this.settings.batchSize || woken) {
          continue;
        }
        await this.waitForWake(signal);
      }
    } finally {
      try {
        unsubscribe();
      } catch {
        // A third-party store whose unsubscribe throws must not fail the shutdown.
      }
      // A send still waiting on the event store is abandoned: it counts as one failed attempt, and
      // nothing is marked, so the entry stays pending and is published again.
      this.stopping.abort();
    }
  }

  /**
   * Claims one batch and sends it in order; how many were sent.
   *
   * A retriable failure counts the attempt and ends the batch; a rejected one gives the entry up
   * and moves on; an entry failing `maxAttempts` times is given up and skipped from then on. The
   * batch stops before its lease could run out under the next send.
   */
  async relayOnce(): Promise<number> {
    const claimedAt = this.clock.now();
    const batch = await this.outbox.claim(this.ownerId, this.settings.leaseMs, this.settings.batchSize);
    const stopAt = claimedAt + (this.settings.leaseMs - this.sendTimeoutMs);
    let sent = 0;
    for (const entry of batch) {
      if (this.clock.now() >= stopAt) {
        break;
      }
      const event = outgoingEvent(entry, this.settings.source, this.settings.service);
      let failure: unknown;
      try {
        await this.send(event);
      } catch (error) {
        if (error instanceof RelayStopped) {
          // The shutdown abandoned the attempt: it counts as one failed send, and nothing is marked.
          this.telemetry.outboxPublished('failed');
          return sent;
        }
        failure = error;
      }
      this.telemetry.outboxPublished(failure === undefined ? 'ok' : 'failed');
      if (failure === undefined) {
        await this.outbox.markSent([entry.id]);
        sent += 1;
        continue;
      }
      const attempt = entry.attempts + 1;
      if (
        failure instanceof EventStoreRejectedError ||
        failure instanceof EventStoreInvalidError ||
        attempt >= this.settings.maxAttempts
      ) {
        await this.outbox.markFailed(entry.id, describe(failure));
        continue;
      }
      await this.outbox.markAttemptFailed(entry.id, describe(failure));
      break;
    }
    return sent;
  }

  /** One event to the event store; no answer within `sendTimeoutMs` is a failed attempt. */
  private async send(event: OutgoingEvent): Promise<void> {
    let timer: ClockTimer | undefined;
    let onStop: (() => void) | undefined;
    const timeout = new Promise<never>((_resolve, reject) => {
      timer = this.clock.setTimeout(
        () =>
          reject(
            new EventStoreFailedError(`no answer from the event store within ${durationText(this.sendTimeoutMs)}`),
          ),
        this.sendTimeoutMs,
      );
    });
    const stopped = new Promise<never>((_resolve, reject) => {
      if (this.stopping.signal.aborted) {
        reject(new RelayStopped());
        return;
      }
      onStop = () => reject(new RelayStopped());
      this.stopping.signal.addEventListener('abort', onStop, { once: true });
    });
    const publish = this.events.publish(event);
    // The timeout or the stop may win: the publish's late failure is not the relay's to report.
    publish.catch(() => {});
    try {
      await Promise.race([publish, timeout, stopped]);
    } finally {
      if (timer !== undefined) {
        this.clock.clearTimeout(timer);
      }
      if (onStop !== undefined) {
        this.stopping.signal.removeEventListener('abort', onStop);
      }
    }
  }

  /** One poll that the shutdown can abandon: undefined when the signal aborted first. */
  private async step(signal: AbortSignal): Promise<number | undefined> {
    if (signal.aborted) {
      return undefined;
    }
    let onAbort: (() => void) | undefined;
    const aborted = new Promise<undefined>((resolve) => {
      onAbort = () => resolve(undefined);
      signal.addEventListener('abort', onAbort, { once: true });
    });
    const step = this.relayOnce();
    step.catch(() => {});
    try {
      return await Promise.race([step, aborted]);
    } finally {
      if (onAbort !== undefined) {
        signal.removeEventListener('abort', onAbort);
      }
    }
  }

  /** Waits for the poll interval, a committed append or the shutdown, whichever comes first. */
  private waitForWake(signal: AbortSignal): Promise<void> {
    return new Promise((resolve) => {
      let done = false;
      let timer: ClockTimer | undefined;
      const finish = (): void => {
        if (done) {
          return;
        }
        done = true;
        if (timer !== undefined) {
          this.clock.clearTimeout(timer);
        }
        if (this.wakeWaiter === finish) {
          this.wakeWaiter = undefined;
        }
        signal.removeEventListener('abort', finish);
        resolve();
      };
      this.wakeWaiter = finish;
      timer = this.clock.setTimeout(finish, this.settings.pollIntervalMs);
      signal.addEventListener('abort', finish, { once: true });
    });
  }

  /** Counts the pending entries and reads the oldest one's creation time, for the gauges. */
  private async countPending(): Promise<void> {
    const pending = await this.outbox.pending();
    const oldestMs = await this.outbox.oldestPending();
    this.count = { pending, oldestMs };
  }
}

/** A failure as the store records it for diagnosis. */
function describe(failure: unknown): string {
  return failure instanceof Error ? failure.message : String(failure);
}

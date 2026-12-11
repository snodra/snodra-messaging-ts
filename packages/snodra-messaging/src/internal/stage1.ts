/**
 * A processor's stage-1 transaction: the marker and the handlers' effects commit together, and so
 * does whatever a retry adds to it (a dead letter's deletion).
 *
 * The consumer runs it for every delivered record; a dead letter's retry runs it with the letter's
 * record material, so handling and deletion commit together or not at all. A duplicate marker
 * rolls the transaction back, as the port asks, and is reported rather than thrown.
 *
 * `library-authors/message-store-add-ons.md`, "stage-1 marker".
 */

import type { HandlerContext } from '../context.js';
import type { ProcessedMarker } from '../eventstore.js';
import type { MessageStore, Tx } from '../store.js';
import { untilAborted } from './abort.js';
import type { RegisteredEvent } from './event-registry.js';
import { runInEventHandler } from './scope.js';
import { withRevocableTransaction } from './transaction.js';

/** Raised inside the marker's transaction so a duplicate rolls it back (the port's contract). */
export class Duplicate {}

/** One stage-1 run: what the consumer (or a retry) hands the transaction. */
export interface StageOneInput {
  readonly store: MessageStore;
  readonly marker: ProcessedMarker;
  /** Every handler of the record's type, in registration order. */
  readonly handlers: readonly RegisteredEvent[];
  /** The handlers that run (a replay's `@DisallowReplay` ones are left out). */
  readonly running: readonly RegisteredEvent[];
  /** Each handler's payload, decoded before the transaction, in `handlers` order. */
  readonly payloads: readonly unknown[];
  readonly context: HandlerContext;
  /** The record's `userId` header, empty when it had none. */
  readonly userId: string;
  /** Some handlers are skipped as a replay: one warning, as the consumer logs it. */
  readonly skipping: boolean;
  /** Local delivery can abandon a hung handler and roll back its independent transaction. */
  readonly abortHandlers?: boolean;
  readonly checkDeadline?: (() => void) | undefined;
  /** Runs last inside the marker's transaction: a retry's letter deletion. */
  readonly inTransaction?: (tx: Tx) => Promise<void>;
}

/**
 * Records the marker and runs the handlers in one transaction, then `then` if given; whether the
 * marker was there already (a duplicate: its transaction rolled back, `then` did not run).
 */
export async function runStageOne(input: StageOneInput): Promise<boolean> {
  const store = input.store;
  const marker = input.marker;
  const check = () => {
    input.checkDeadline?.();
    if (input.abortHandlers) input.context.signal.throwIfAborted();
  };
  try {
    await store.transaction(async (tx) => {
      check();
      if (!(await store.processed.record(marker, tx))) {
        throw new Duplicate();
      }
      if (input.skipping) {
        warn(
          `the ${marker.type} event at ${marker.source}-${marker.segment}@${marker.position} is a replay in processor ${marker.processor}: ${input.handlers.length - input.running.length} of its handlers do not replay and are skipped`,
        );
      }
      for (const handler of input.running) {
        check();
        const run = () =>
          runInEventHandler(input.context, input.userId, () =>
            handler.handler(input.payloads[input.handlers.indexOf(handler)], input.context),
          );
        if (input.abortHandlers) {
          const signal = input.context.signal;
          await untilAborted(signal, () =>
            withRevocableTransaction(check, () => {
              check();
              return run();
            }),
          );
        } else await run();
      }
      check();
      if (input.inTransaction !== undefined) {
        await input.inTransaction(tx);
      }
      check();
    });
  } catch (error) {
    // The add-ons must rethrow the body's error unchanged: a SQL or MongoDB transaction wrapper
    // that wraps it in its own type turns every duplicate into retries and a `failed` count.
    if (error instanceof Duplicate) {
      return true;
    }
    throw error;
  }
  return false;
}

/** One warning of a stage-1 run, under the `SNODRA_EVENTS` code. */
function warn(message: string): void {
  process.emitWarning(message, { code: 'SNODRA_EVENTS' });
}

/**
 * The reset handlers by processor: one reset of a processor runs its handlers in registration
 * order, before any marker or position moves, so that what a replay rebuilds starts empty.
 *
 * A reset handler needs an event handler in its processor: it exists to clear what that processor's
 * replay rebuilds (Kotlin's rule). Registration closes when the app starts, as every registration
 * does. The app owns one registry; the control plane reads it when it executes a reset.
 *
 * `library-authors/writing-a-library.md`, "Level 2: Events"; the library-authors' reset contract.
 */

import { ConfigurationError, RegistrationClosedError } from '../errors.js';
import type { ResetContext } from '../events.js';
import { type EventRegistry, PROCESSOR_NAME } from './event-registry.js';

/** A reset handler: it clears the state a reset's replay rebuilds, and may fail (the reset then stops). */
export type ResetHandler = (reset: ResetContext) => unknown;

/** The reset handlers of an app's processors, in registration order per processor. */
export class ResetRegistry {
  private readonly byProcessor = new Map<string, ResetHandler[]>();
  private closed = false;

  /** `events` is the event registry: a reset handler exists only in a processor with an event handler. */
  constructor(private readonly events: EventRegistry) {}

  /** No reset handler is registered from now on. */
  close(): void {
    this.closed = true;
  }

  /**
   * Registers `handler` for the resets of `processor`, after the ones registered before it.
   *
   * @throws RegistrationClosedError once the app started, TypeError for a value that cannot be a
   * reset handler, ConfigurationError for a processor name outside `[a-z0-9][a-z0-9-]{0,47}` and
   * for a processor without an event handler.
   */
  add(processor: string, handler: ResetHandler): void {
    if (this.closed) {
      throw new RegistrationClosedError('reset handlers can no longer be registered: the app has started');
    }
    if (typeof handler !== 'function') {
      throw new TypeError(`the reset handler of processor ${JSON.stringify(processor)} must be a function`);
    }
    if (typeof processor !== 'string' || !PROCESSOR_NAME.test(processor)) {
      throw new ConfigurationError(
        `the reset handler names the processor ${JSON.stringify(processor)}: a processor name matches [a-z0-9][a-z0-9-]{0,47}`,
      );
    }
    const handlers = this.byProcessor.get(processor);
    if (handlers === undefined) {
      this.byProcessor.set(processor, [handler]);
    } else {
      handlers.push(handler);
    }
  }

  /**
   * Refuses a reset handler whose processor runs nothing: a reset handler exists to clear what a
   * replay rebuilds, so its processor needs a handler (for `default`, an event handler or a saga).
   */
  validate(hasHandlers: (processor: string) => boolean, hasSagas: boolean): void {
    for (const processor of this.byProcessor.keys()) {
      const runs = hasHandlers(processor) || (processor === 'default' && hasSagas);
      if (!runs) {
        throw new ConfigurationError(
          `the reset handler of processor '${processor}' needs an event handler in it: a reset handler clears what a replay rebuilds`,
        );
      }
    }
  }

  /** The processors with a reset handler, `default` first then the others by name. */
  processors(): string[] {
    let names = [...this.byProcessor.keys()].sort(compare);
    if (names.includes('default')) {
      names = ['default', ...names.filter((name) => name !== 'default')];
    }
    return names;
  }

  /** The reset handlers of `processor`, in registration order. */
  handlers(processor: string): readonly ResetHandler[] {
    return this.byProcessor.get(processor) ?? [];
  }
}

function compare(left: string, right: string): number {
  if (left === right) return 0;
  return left < right ? -1 : 1;
}

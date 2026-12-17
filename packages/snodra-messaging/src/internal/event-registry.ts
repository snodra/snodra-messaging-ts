/**
 * The event handlers by processor and event type, the names their subscriptions and markers carry,
 * and the rule that every handler of one event type declares the same version.
 *
 * Handlers of one type in one processor all run, in registration order; one event type may be
 * handled in several processors, and each processor gets every record. The registry closes when the
 * app starts.
 *
 * `library-authors/writing-a-library.md`, "Level 2: Events"; `library-authors/contracts.md`,
 * "Event contracts".
 */

import type { HandlerContext } from '../context.js';
import { ConfigurationError, InvalidContractError, RegistrationClosedError } from '../errors.js';
import type { EventHandlerOptions } from '../events.js';
import type { MessageDefinition } from '../message.js';
import { SAGA_COMMAND_FAILED_TYPE } from '../saga.js';
import type { SagaRegistry } from './saga-registry.js';

/** The processor of the event handlers registered without one. */
export const DEFAULT_PROCESSOR = 'default';

/** The processor name grammar every registration and control document shares. */
export const PROCESSOR_NAME = /^[a-z0-9][a-z0-9-]{0,47}$/;

/** One registered event handler, as the registry and the contract builder see it. */
export interface RegisteredEvent {
  readonly definition: MessageDefinition;
  readonly handler: (payload: unknown, context: HandlerContext) => unknown;
  readonly processor: string;
  /** The event's wire type name. */
  readonly type: string;
  /** The version of the event type the handler decodes. */
  readonly version: number;
  /** Whether the handler runs inside a replay range (default `true`). */
  readonly replay: boolean;
  /** Names the handler in the errors about its contract. */
  readonly label: string;
}

/**
 * The event handlers by processor and type. One version of an event type across every processor:
 * a processor consumes one version of its type, and two processors that disagree would catalogue
 * two versions of one type under one name.
 */
export class EventRegistry {
  private readonly byProcessor = new Map<string, Map<string, RegisteredEvent[]>>();
  private closed = false;

  constructor(private readonly sagas?: SagaRegistry) {}

  /** No handler is registered from now on. */
  close(): void {
    this.closed = true;
  }

  /**
   * Registers `handler` as a handler of the event type `definition` names, in `options.processingGroup`.
   *
   * @throws RegistrationClosedError once the app started, TypeError for a value that cannot be an
   * event handler or a definition, ConfigurationError for a processor name outside
   * `[a-z0-9][a-z0-9-]{0,47}`, and InvalidContractError when another handler of the type (in this
   * processor or another) declares another version.
   */
  add(
    definition: MessageDefinition,
    handler: (payload: unknown, context: HandlerContext) => unknown,
    options: EventHandlerOptions = {},
  ): RegisteredEvent {
    if (this.closed) {
      throw new RegistrationClosedError('event handlers can no longer be registered: the app has started');
    }
    if (typeof definition !== 'function' || typeof definition.type !== 'string' || definition.type === '') {
      throw new TypeError('an event handler needs the message definition of the event type it handles');
    }
    if (typeof handler !== 'function') {
      throw new TypeError(`the event handler for '${definition.type}' must be a function`);
    }
    const processor = options.processingGroup ?? DEFAULT_PROCESSOR;
    if (typeof processor !== 'string' || !PROCESSOR_NAME.test(processor)) {
      throw new ConfigurationError(
        `the event handler for '${definition.type}' names the processor ${JSON.stringify(processor)}: a processor name matches [a-z0-9][a-z0-9-]{0,47}`,
      );
    }
    const label = labelOf(handler, processor);
    // TODO(spec-gap): SG-21
    for (const types of this.byProcessor.values()) {
      for (const other of types.get(definition.type) ?? []) {
        if (other.version !== definition.version) {
          throw new InvalidContractError(
            `The event type '${definition.type}' is handled by ${other.label} (version ${other.version}) and ${label} (version ${definition.version}) with different versions: every handler of one event type must declare the same version and schema`,
          );
        }
      }
    }
    const registered: RegisteredEvent = {
      definition,
      handler,
      processor,
      type: definition.type,
      version: definition.version,
      replay: options.replay ?? true,
      label,
    };
    let types = this.byProcessor.get(processor);
    if (types === undefined) {
      types = new Map();
      this.byProcessor.set(processor, types);
    }
    let list = types.get(definition.type);
    if (list === undefined) {
      list = [];
      types.set(definition.type, list);
    }
    list.push(registered);
    return registered;
  }

  /** Every processor with a handler or saga interest, `default` first, then the others by name. */
  processors(): string[] {
    const names = [...this.byProcessor.keys()].sort(compare);
    if (names.includes(DEFAULT_PROCESSOR) || (this.sagas?.size ?? 0) > 0) {
      return [DEFAULT_PROCESSOR, ...names.filter((name) => name !== DEFAULT_PROCESSOR)];
    }
    return names;
  }

  /** The event types consumed in `processor`, sorted. */
  types(processor: string): string[] {
    const ordinary = this.byProcessor.get(processor)?.keys() ?? [];
    const saga = processor === DEFAULT_PROCESSOR ? (this.sagas?.eventTypes() ?? []) : [];
    return [...new Set([...ordinary, ...saga])].filter((type) => type !== SAGA_COMMAND_FAILED_TYPE).sort(compare);
  }

  /** The handlers of `type` in `processor`, in registration order. */
  handlers(processor: string, type: string): readonly RegisteredEvent[] {
    return this.byProcessor.get(processor)?.get(type) ?? [];
  }

  hasHandlers(processor: string): boolean {
    return [...(this.byProcessor.get(processor)?.keys() ?? [])].some((type) => type !== SAGA_COMMAND_FAILED_TYPE);
  }

  /** The version of `type` that the handlers of `processor` consume; undefined without a handler. */
  version(processor: string, type: string): number | undefined {
    return this.handlers(processor, type)[0]?.version;
  }

  /** Every registered handler, processors in `processors()` order and types in `types()` order. */
  consumers(): readonly RegisteredEvent[] {
    const consumers: RegisteredEvent[] = [];
    for (const processor of this.processors()) {
      for (const type of this.types(processor)) {
        consumers.push(...this.handlers(processor, type));
      }
    }
    return consumers;
  }
}

/** The name a processor's subscription has on the event store: `<prefix>.<processor>`. */
export function processorSubscription(prefix: string, processor: string): string {
  return `${prefix}.${processor}`;
}

/** The id of the stage-1 marker a processor records for the event `eventId`. */
export function processorMarker(processor: string, eventId: string): string {
  return `processor:${processor}:${eventId}`;
}

/** A handler's name in an error about its contract: its function name and its processor. */
function labelOf(handler: (payload: unknown, context: HandlerContext) => unknown, processor: string): string {
  const name = handler.name.trim();
  return `${name === '' ? '<anonymous>' : name} in processor '${processor}'`;
}

function compare(left: string, right: string): number {
  if (left === right) return 0;
  return left < right ? -1 : 1;
}

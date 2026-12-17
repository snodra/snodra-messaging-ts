import { ConfigurationError } from './errors.js';
import { decodeShapeValue, encodeShapeValue, type MessageDefinitionLike, message } from './message.js';
import { t } from './shape.js';
import type { FailureReason } from './store.js';

export interface SagaOptions<StateShape extends t.ObjectShape> {
  /** The state's field table; the stored document is its JSON encoding. */
  readonly state: StateShape;
}

/** The first step: the state type is fixed, the factory comes next. */
export interface SagaState<State> {
  /** A fresh state for a new instance; called once per started instance. */
  initial(factory: () => State): SagaDefinition<State>;
}

/** The payload type a message definition builds. */
export type Payload<Definition extends MessageDefinitionLike> = t.Infer<Definition>;

/** The string-valued fields of an event, the ones an association can read. */
export type StringField<Event> = {
  [Name in keyof Event]-?: Event[Name] extends string ? Name : never;
}[keyof Event] &
  string;

export type SagaRoute<Event> =
  /** Uses an event field; `key` defaults to the field's name. */
  | { readonly association: StringField<Event>; readonly key?: string }
  /** Uses a message header; `key` defaults to the header's name. */
  | { readonly header: string; readonly key?: string }
  /** Derives the value; `undefined` or a blank string means no association. */
  | {
      readonly key: string;
      readonly value: (event: Event, headers: Readonly<Record<string, string>>) => string | undefined;
    };

export type SagaEventOptions<Event> = SagaRoute<Event> & {
  /** The instance ends after this handler returns. */
  readonly end?: boolean;
};

export type SagaStartOptions<Event> = SagaEventOptions<Event> & {
  /** Always start a new instance, without a start key, even when instances match. */
  readonly forceNew?: boolean;
};

export type SagaHandler<State, Value> = (state: State, value: Value, context: SagaContext) => void | Promise<void>;

// The recursive builder carries the exact mutable state type through registration.
export interface SagaDefinition<in out State> {
  /** The saga type stored on instances and used in event markers and start keys. */
  readonly name: string;
  /**
   * Handles matching live instances and can create one. The first eligible normal route creates an
   * instance only when no route for this event matched a live instance. `forceNew` creates one independently.
   */
  start<Definition extends MessageDefinitionLike>(
    event: Definition,
    options: SagaStartOptions<Payload<Definition>>,
    handler: SagaHandler<State, Payload<Definition>>,
  ): SagaDefinition<State>;
  /** Handles a live instance associated with the event's value. */
  on<Definition extends MessageDefinitionLike>(
    event: Definition,
    options: SagaEventOptions<Payload<Definition>>,
    handler: SagaHandler<State, Payload<Definition>>,
  ): SagaDefinition<State>;
  /** Handles the deadlines named `name` this instance scheduled. */
  deadline<PayloadDefinition extends MessageDefinitionLike | undefined = undefined>(
    name: string,
    options: { readonly payload?: PayloadDefinition; readonly end?: boolean },
    handler: SagaHandler<
      State,
      PayloadDefinition extends MessageDefinitionLike ? Payload<PayloadDefinition> | undefined : undefined
    >,
  ): SagaDefinition<State>;
  /** Handles the local `snodra.SagaCommandFailed` notice, routed by saga id. */
  commandFailed(
    options: { readonly end?: boolean },
    handler: SagaHandler<State, SagaCommandFailedValue>,
  ): SagaDefinition<State>;
}

export interface SagaContext {
  /** The instance's id (a random UUID). */
  readonly sagaId: string;
  /** The correlation id of the handled message, or the message that scheduled this deadline. */
  readonly correlationId: string;
  /** The handled message's headers; empty for a deadline. */
  readonly headers: Readonly<Record<string, string>>;
  /** Aborted at shutdown. */
  readonly signal: AbortSignal;

  associateWith(key: string, value: string): void;
  removeAssociationWith(key: string, value: string): void;
  /** Ends the instance after the handler returns and cancels its scheduled deadlines. */
  end(): void;
  /** Records a command built by its definition, sent after the transaction commits. */
  send(command: unknown, options?: SagaSendOptions): void;
  /** Records an event built by its definition, appended to the outbox after the commit. */
  publish(event: unknown, options?: { readonly key?: string }): void;
  /** Schedules, cancels and cancels all the instance's deadlines. */
  readonly deadlines: SagaDeadlines;
}

/** The deadline operations of one saga instance. */
export interface SagaDeadlines {
  /** Records a deadline and returns its id. */
  schedule(name: string, when: { readonly afterMs: number } | { readonly at: Date }, payload?: unknown): string;
  /** Cancels one deadline by id. */
  cancel(deadlineId: string): void;
  /** Cancels every deadline named `name`. */
  cancelAll(name: string): void;
}

export interface SagaSendOptions {
  /** `Request.routing_key`. */
  readonly routingKey?: string;
  /** The reply's definition; otherwise the local handler's reply version, or 1. */
  readonly reply?: MessageDefinitionLike;
}

export type SagaCommandFailedReason = FailureReason;
export const SAGA_COMMAND_FAILED_TYPE = 'snodra.SagaCommandFailed';

/** The local failure notice, also received by ordinary event handlers. */
export const SagaCommandFailed = message(SAGA_COMMAND_FAILED_TYPE, {
  shape: t.object({
    sagaId: t.string(),
    commandType: t.string(),
    idempotencyKey: t.string(),
    reason: t.enum(['NO_HANDLER', 'DENIED', 'INVALID', 'FAILED', 'UNKNOWN_OUTCOME', 'EXHAUSTED']),
    message: t.string(),
  }),
});

export type SagaCommandFailedValue = t.Infer<typeof SagaCommandFailed>;

/** An invalid saga definition, registration, or use. */
export class SagaError extends ConfigurationError {}

type RouteValue<Event> = (event: Event, headers: Readonly<Record<string, string>>) => string | undefined;

interface EventHandler<State> {
  readonly event: MessageDefinitionLike;
  readonly start: boolean;
  readonly forceNew: boolean;
  readonly end: boolean;
  readonly key: string;
  readonly value: RouteValue<unknown>;
  readonly handler: SagaHandler<State, unknown>;
}

interface DeadlineHandler<State> {
  readonly name: string;
  readonly payload: MessageDefinitionLike | undefined;
  readonly end: boolean;
  readonly handler: SagaHandler<State, unknown>;
}

export interface DefinitionData<State> {
  readonly shape: t.ObjectShape;
  readonly initial: () => State;
  readonly events: readonly EventHandler<State>[];
  readonly deadlines: readonly DeadlineHandler<State>[];
  readonly failure?: { readonly end: boolean; readonly handler: SagaHandler<State, SagaCommandFailedValue> };
}

const definitions = new WeakMap<object, unknown>();

/** The immutable registration data, kept off the public builder. */
export function sagaDefinitionData<State>(definition: SagaDefinition<State>): DefinitionData<State> {
  const data = definitions.get(definition) as DefinitionData<State> | undefined;
  if (data === undefined) throw new SagaError('expected a definition built by saga()');
  return data;
}

/** Registration checks that may call user code. */
export function validateSagaDefinition<State>(definition: SagaDefinition<State>): DefinitionData<State> {
  const data = sagaDefinitionData<State>(definition);
  if (!data.events.some((event) => event.start)) {
    throw new SagaError(`saga ${definition.name} needs a start handler`);
  }
  try {
    const bytes = encodeShapeValue(data.shape, data.initial());
    const decoded = decodeShapeValue(data.shape, bytes);
    if (Buffer.from(bytes).equals(encodeShapeValue(data.shape, decoded))) return data;
  } catch (cause) {
    throw new SagaError(`saga ${definition.name} initial state does not round-trip`, { cause });
  }
  throw new SagaError(`saga ${definition.name} initial state does not round-trip`);
}

/** @internal An injective key over the saga type and association. */
export function sagaStartKey(type: string, key: string, value: string, forceNew = false): string | undefined {
  if (forceNew) return undefined;
  const escapePart = (part: string): string =>
    part.replaceAll('%', '%25').replaceAll('|', '%7C').replaceAll('=', '%3D');
  return `${escapePart(type)}|${escapePart(key)}=${escapePart(value)}`;
}

function nonBlank(value: unknown): value is string {
  return typeof value === 'string' && value.trim() !== '';
}

function ownValue(record: unknown, key: string): unknown {
  return record !== null && typeof record === 'object' && Object.hasOwn(record, key)
    ? (record as Record<string, unknown>)[key]
    : undefined;
}

type BuilderRoute = (
  | { readonly association: string; readonly key?: string }
  | { readonly header: string; readonly key?: string }
  | { readonly key: string; readonly value: RouteValue<never> }
) & { readonly end?: boolean; readonly forceNew?: boolean };

function routeFor(
  name: string,
  event: MessageDefinitionLike,
  options: BuilderRoute,
): { key: string; value: RouteValue<unknown> } {
  const invalid = () => new SagaError(`saga ${name} needs an association, header, or derived route for ${event.type}`);
  if (options === null || typeof options !== 'object') throw invalid();
  const { key } = options;
  if (key !== undefined && !nonBlank(key)) throw invalid();

  let routeKey: string;
  let read: (event: unknown, headers: Readonly<Record<string, string>>) => unknown;
  if ('association' in options && !('header' in options) && !('value' in options)) {
    const field = options.association;
    if (typeof field !== 'string') throw invalid();
    const shape = event.shape;
    const fieldKind =
      shape.kind === 'map'
        ? shape.value.kind
        : shape.kind === 'object' && Object.hasOwn(shape.fields, field)
          ? shape.fields[field]?.kind
          : undefined;
    if (fieldKind !== 'string' && fieldKind !== 'uuid' && fieldKind !== 'enum') {
      throw invalid();
    }
    routeKey = key ?? field;
    read = (event) => ownValue(event, field);
  } else if ('header' in options && !('association' in options) && !('value' in options) && nonBlank(options.header)) {
    const header = options.header;
    routeKey = key ?? header;
    read = (_event, headers) => ownValue(headers, header);
  } else if (
    'value' in options &&
    !('association' in options) &&
    !('header' in options) &&
    key !== undefined &&
    typeof options.value === 'function'
  ) {
    routeKey = key;
    read = options.value as RouteValue<unknown>;
  } else {
    throw invalid();
  }
  return {
    key: routeKey,
    value(event, headers) {
      const value = read(event, headers);
      return nonBlank(value) ? value : undefined;
    },
  };
}

function buildDefinition<State>(name: string, data: DefinitionData<State>): SagaDefinition<State> {
  const addEvent = (
    event: MessageDefinitionLike,
    options: BuilderRoute,
    handler: SagaHandler<State, never>,
    start: boolean,
  ): SagaDefinition<State> => {
    if (event?.type === SAGA_COMMAND_FAILED_TYPE) {
      throw new SagaError(`saga ${name} must use .commandFailed() to handle ${SAGA_COMMAND_FAILED_TYPE}`);
    }
    const route = routeFor(name, event, options);
    const entry = Object.freeze({
      ...route,
      event,
      start,
      forceNew: start && options.forceNew === true,
      end: options.end === true,
      handler: handler as SagaHandler<State, unknown>,
    });
    return buildDefinition<State>(name, { ...data, events: Object.freeze([...data.events, entry]) });
  };

  const definition: SagaDefinition<State> = {
    name,
    start: (event, options, handler) => addEvent(event, options, handler, true),
    on: (event, options, handler) => addEvent(event, options, handler, false),
    deadline(deadlineName, options, handler) {
      if (data.deadlines.some((deadline) => deadline.name === deadlineName)) {
        throw new SagaError(`saga ${name} already has a deadline named ${deadlineName}`);
      }
      const entry = Object.freeze({
        name: deadlineName,
        payload: options.payload,
        end: options.end === true,
        handler: handler as SagaHandler<State, unknown>,
      });
      return buildDefinition<State>(name, { ...data, deadlines: Object.freeze([...data.deadlines, entry]) });
    },
    commandFailed(options, handler) {
      if (data.failure !== undefined) throw new SagaError(`saga ${name} already has a commandFailed handler`);
      return buildDefinition<State>(name, { ...data, failure: Object.freeze({ end: options.end === true, handler }) });
    },
  };
  definitions.set(definition, Object.freeze(data));
  return Object.freeze(definition);
}

/** Copy the parts of a structural shape read by the codec, including inherited descriptor values. */
function snapshotShape(shape: t.Shape, copies: WeakMap<t.Shape, t.Shape>): t.Shape {
  if (shape === null || typeof shape !== 'object') return shape;
  const cached = copies.get(shape);
  if (cached !== undefined) return cached;

  // Memoize before descending: a shared descriptor stays shared, and the codec retains its own
  // validation of recursive shapes when they are used.
  const copy = { kind: shape.kind } as t.Shape;
  copies.set(shape, copy);
  switch (shape.kind) {
    case 'object': {
      const { fields } = shape;
      if (fields === null || typeof fields !== 'object') {
        Object.assign(copy, { fields });
        break;
      }
      const fieldCopy: Record<string, t.Shape> = Object.create(Object.getPrototypeOf(fields));
      for (const name of Object.getOwnPropertyNames(fields)) {
        Object.defineProperty(fieldCopy, name, {
          value: snapshotShape(fields[name] as t.Shape, copies),
          enumerable: Object.propertyIsEnumerable.call(fields, name),
        });
      }
      Object.assign(copy, { fields: Object.freeze(fieldCopy) });
      break;
    }
    case 'array':
    case 'set':
      Object.assign(copy, { item: snapshotShape(shape.item, copies) });
      break;
    case 'map':
      Object.assign(copy, { value: snapshotShape(shape.value, copies) });
      break;
    case 'optional':
    case 'nullable':
      Object.assign(copy, { inner: snapshotShape(shape.inner, copies) });
      break;
    case 'enum':
      Object.assign(copy, { values: Array.isArray(shape.values) ? Object.freeze([...shape.values]) : shape.values });
      break;
  }
  return Object.freeze(copy);
}

/** Declares a saga with the object shape used to store and restore its state. */
export function saga<StateShape extends t.ObjectShape>(
  name: string,
  options: SagaOptions<StateShape>,
): SagaState<t.InferShape<StateShape>> {
  if (!nonBlank(name) || name.trim() !== name || name.includes(':')) {
    throw new SagaError('saga name must be non-blank, without surrounding whitespace or a colon');
  }
  const shape = options?.state;
  if (
    shape?.kind !== 'object' ||
    shape.fields === null ||
    typeof shape.fields !== 'object' ||
    Array.isArray(shape.fields)
  ) {
    throw new SagaError(`saga ${name} state must be a t.object shape`);
  }
  const stateShape = snapshotShape(shape, new WeakMap()) as t.ObjectShape;
  const state: SagaState<t.InferShape<StateShape>> = {
    initial(factory) {
      if (typeof factory !== 'function') throw new SagaError(`saga ${name} initial state needs a factory function`);
      return buildDefinition<t.InferShape<StateShape>>(name, {
        shape: stateShape,
        initial: factory,
        events: Object.freeze([]),
        deadlines: Object.freeze([]),
      });
    },
  };
  return Object.freeze(state);
}

import type { DeclaredEvent } from '../contracts.js';
import { SAGA_COMMAND_FAILED_TYPE, type SagaDefinition, SagaError, validateSagaDefinition } from '../saga.js';

export interface RegisteredSaga {
  readonly name: string;
  readonly data: ReturnType<typeof validateSagaDefinition<unknown>>;
}

/** Definitions are validated at registration; the runtime only sees enabled definitions. */
export class SagaRegistry {
  private readonly names = new Set<string>();
  private readonly byName = new Map<string, RegisteredSaga>();
  private readonly byEvent = new Map<string, RegisteredSaga[]>();

  constructor(private readonly enabled = true) {}

  add(definition: unknown): void {
    const builder = definition as SagaDefinition<unknown>;
    const data = validateSagaDefinition<unknown>(builder);
    const { name } = builder;
    if (this.names.has(name)) throw new SagaError(`saga ${name} is already registered`);
    this.names.add(name);
    if (!this.enabled) return;

    const registered: RegisteredSaga = { name, data };
    this.byName.set(name, registered);
    for (const type of new Set(data.events.map(({ event }) => event.type))) {
      if (type === SAGA_COMMAND_FAILED_TYPE) continue;
      const interested = this.byEvent.get(type) ?? [];
      interested.push(registered);
      this.byEvent.set(type, interested);
    }
  }

  get(name: string): RegisteredSaga | undefined {
    return this.byName.get(name);
  }

  types(): string[] {
    return [...this.byName.keys()].sort();
  }

  get size(): number {
    return this.byName.size;
  }

  forEvent(type: string): readonly RegisteredSaga[] {
    return this.byEvent.get(type) ?? [];
  }

  hasNoticeHandler(): boolean {
    return [...this.byName.values()].some(({ data }) => data.failure !== undefined);
  }

  eventVersion(type: string): number | undefined {
    return this.byEvent.get(type)?.[0]?.data.events.find(({ event }) => event.type === type)?.event.version;
  }

  eventTypes(): Iterable<string> {
    return this.byEvent.keys();
  }

  consumers(): DeclaredEvent[] {
    return [...this.byName.values()].flatMap(({ name, data }) =>
      data.events
        .filter(({ event }) => event.type !== SAGA_COMMAND_FAILED_TYPE)
        .map(({ event, handler }) => ({
          definition: event,
          label: `${handler.name || '<anonymous>'} in saga '${name}'`,
        })),
    );
  }
}

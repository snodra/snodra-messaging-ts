import type { HandlerContext } from '../context.js';
import { InvalidRequestError } from '../errors.js';
import { EVENT_HEADERS } from '../eventstore.js';
import { decodeMessageValue } from '../message.js';
import { SAGA_COMMAND_FAILED_TYPE, SagaCommandFailed } from '../saga.js';
import { type MessageStore, NO_TRANSACTION, runInTransaction } from '../store.js';
import type { Clock } from './clock.js';
import { type EventRegistry, processorMarker } from './event-registry.js';
import type { SagaStage } from './saga-stage.js';
import { runStageOne } from './stage1.js';
import { runWithStoreWorkDrain, StoreWorkDrain } from './transaction.js';
import { headerVersion, malformed } from './versions.js';

export type LocalDispatchOutcome = 'handled' | 'duplicate' | 'no-interest' | 'unclaimed' | 'skipped';

interface LocalDispatcherDeps {
  readonly store: MessageStore;
  readonly registry: EventRegistry;
  readonly clock: Clock;
  readonly sagaStage?: SagaStage;
  readonly signal?: AbortSignal;
}

/** Local delivery has no event-store position. Every processor commits independently before stage 2. */
export class LocalDispatcher {
  private readonly signal;

  constructor(private readonly deps: LocalDispatcherDeps) {
    this.signal = deps.signal ?? new AbortController().signal;
  }

  /** Joins the independent store work its handlers handed off once every transaction has ended. */
  async dispatch(
    id: string,
    type: string,
    payload: Uint8Array,
    headers: Readonly<Record<string, string>> = {},
    signal: AbortSignal = this.signal,
    checkDeadline?: () => void,
  ): Promise<LocalDispatchOutcome> {
    const drain = new StoreWorkDrain();
    try {
      return await runWithStoreWorkDrain(drain, () =>
        this.dispatchStages(id, type, payload, headers, signal, checkDeadline),
      );
    } finally {
      await drain.drain();
    }
  }

  private async dispatchStages(
    id: string,
    type: string,
    payload: Uint8Array,
    headers: Readonly<Record<string, string>>,
    signal: AbortSignal,
    checkDeadline: (() => void) | undefined,
  ): Promise<LocalDispatchOutcome> {
    const version = headerVersion(headers);
    if (version === undefined) throw new InvalidRequestError(`the local event '${id}': ${malformed(headers)}`);
    const { registry, store, clock, sagaStage } = this.deps;
    const isNotice = type === SAGA_COMMAND_FAILED_TYPE;
    const sagaVersion = isNotice
      ? sagaStage?.interestedInNotice()
        ? SagaCommandFailed.version
        : undefined
      : sagaStage?.version(type);
    const groups = registry
      .processors()
      .map((processor) => ({ processor, handlers: registry.handlers(processor, type) }));
    const compatible = groups.filter(({ handlers }) => handlers[0]?.version === version);
    if (compatible.length === 0 && sagaVersion !== version) {
      return groups.some(({ handlers }) => handlers.length > 0) || sagaVersion !== undefined
        ? 'skipped'
        : 'no-interest';
    }
    const context: HandlerContext = {
      headers,
      signal,
      caller: undefined,
      correlationId: headers[EVENT_HEADERS.correlationId] || id,
    };
    let handled = false;
    const failures: unknown[] = [];
    for (const { processor, handlers } of compatible) {
      try {
        const payloads = handlers.map(({ definition }) => decodeMessageValue(definition, payload));
        const duplicate = await runInTransaction(NO_TRANSACTION, () =>
          runStageOne({
            store,
            marker: { id: processorMarker(processor, id), type, processedAtMs: clock.now() },
            handlers,
            running: handlers,
            payloads,
            context,
            userId: '',
            skipping: false,
            abortHandlers: true,
            checkDeadline,
          }),
        );
        handled ||= !duplicate;
      } catch (error) {
        failures.push(error);
      }
    }
    let applied = false;
    if (sagaStage !== undefined && sagaVersion === version) {
      try {
        const sagaContext = { ...context, eventId: id, checkDeadline, abortHandler: true };
        applied = isNotice
          ? await sagaStage.applyNotice(payload, sagaContext)
          : await sagaStage.apply(type, payload, sagaContext);
      } catch (error) {
        failures.push(error);
      }
    }
    if (failures.length > 1) {
      throw new AggregateError(failures, 'local event delivery failed in multiple stages', { cause: failures[0] });
    }
    if (failures.length === 1) throw failures[0];
    if (compatible.length === 0) return applied ? 'handled' : 'unclaimed';
    return handled || sagaVersion === version ? 'handled' : 'duplicate';
  }
}

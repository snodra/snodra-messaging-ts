/**
 * What registering an event handler and publishing an event take. The handler itself receives the
 * decoded event and the level-1 `HandlerContext`, filled from the delivered event: its correlation
 * id and headers, no caller, and a signal aborted at shutdown.
 *
 * `library-authors/writing-a-library.md`, "Level 2: Events".
 */

import type { ReplayRange, ResetTarget } from './eventstore.js';

/** Options an event-handler registration accepts. */
export interface EventHandlerOptions {
  /**
   * The processing group's name (`[a-z0-9][a-z0-9-]{0,47}`): its own subscription, its own processed-event
   * markers and its own read of the events, so one event type handled in two processors reaches
   * both. `default` when absent.
   */
  readonly processingGroup?: string;
  /**
   * Whether the handler runs inside a replay range (default `true`). `false` skips the handler's
   * effects on a replayed delivery while the stage-1 marker is still recorded and the record is
   * still acknowledged: it is for the handlers a reset's replay must not repeat (a notification,
   * an external call). Every handler of one type in one processor keeps its own flag.
   */
  readonly replay?: boolean;
}

/**
 * What a reset handler sees: the processor, the operation that runs the reset, the target it moves
 * the positions to, and the ranges that replay. A reset handler clears what the replay rebuilds; it
 * runs before any marker or position moves.
 */
export interface ResetContext {
  readonly processor: string;
  readonly operationId: string;
  readonly target: ResetTarget;
  readonly ranges: readonly ReplayRange[];
}

/** What a publish may choose. */
export interface PublishOptions {
  /**
   * The event's order key, typically the aggregate id: events with one key reach a processor in
   * publish order. An empty string is a key; absent spreads the event over the event store's
   * segments.
   */
  readonly key?: string;
  /** Aborts the publish before it appends; an aborted signal refuses at once, appending nothing. */
  readonly signal?: AbortSignal;
}

/**
 * What registering an event handler and publishing an event take. The handler itself receives the
 * decoded event and the level-1 `HandlerContext`, filled from the delivered event: its correlation
 * id and headers, no caller, and a signal aborted at shutdown.
 *
 * `library-authors/writing-a-library.md`, "Level 2: Events".
 */

/** Options an event-handler registration accepts. */
export interface EventHandlerOptions {
  /**
   * The processor's name (`[a-z0-9][a-z0-9-]{0,47}`): its own subscription, its own processed-event
   * markers and its own read of the events, so one event type handled in two processors reaches
   * both. `default` when absent.
   */
  readonly processor?: string;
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

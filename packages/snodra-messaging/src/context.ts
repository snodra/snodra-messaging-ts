/**
 * What a handler sees of the request it is serving.
 */

/** The verified caller of a request: the token's subject, roles and claims. */
export interface Caller {
  /** The token's subject (`sub`). */
  readonly subject: string;
  /** The roles read from the configured claim path. */
  readonly roles: readonly string[];
  /** Every claim of the token. */
  readonly claims: Readonly<Record<string, unknown>>;
}

/** The context a handler receives as its second argument. */
export interface HandlerContext {
  /** Aborted when the hub cancels the request or the app shuts down. */
  readonly signal: AbortSignal;
  /**
   * The request's `correlationId` header, or its id when the header is absent. A request sent
   * from inside the handler carries it on.
   */
  readonly correlationId: string;
  /** The verified caller, or undefined for an anonymous caller. Identity lands in a later slice. */
  readonly caller: Caller | undefined;
  /**
   * Every header of the request, the library's own included: `snodra-schema-version` and
   * `snodra-response-schema-version` name the payload and response versions this handler serves
   * (`library-authors/contracts.md`, Request headers).
   */
  readonly headers: Readonly<Record<string, string>>;
}

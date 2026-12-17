/**
 * The errors the library raises, each with a stable `code` a caller can match instead of the
 * message text.
 *
 * The protocol's codes are the values of `ErrorCode` (library-authors/messages, "Error codes").
 * A handler throws a `HandlerError`, which names the code to answer; a caller of `app.commands.send` /
 * `app.queries.send` receives the matching class, whose `code` is the code the hub or the handler answered
 * with. The narrower classes below are what a caller receives, and `HandlerError(msg, { code })` is
 * the one way a handler answers one of their codes.
 */

/** The protocol's failure codes, without the unspecified value. */
export type ErrorCode =
  | 'NO_HANDLER'
  | 'TIMEOUT'
  | 'HANDLER_DISCONNECTED'
  | 'HANDLER_ERROR'
  | 'UNAUTHENTICATED'
  | 'INVALID_REQUEST'
  | 'PERMISSION_DENIED'
  | 'RESOURCE_EXHAUSTED'
  | 'CANCELLED';

/** The stable codes the library itself reports beside the protocol's. */
export type StableCode =
  | ErrorCode
  | 'NEVER_SENT'
  | 'OUTCOME_UNKNOWN'
  | 'REJECTED'
  | 'CONTRACT_REJECTED'
  | 'REGISTRATION_CLOSED'
  | 'CONFIGURATION'
  | 'CONNECTION_FAILED'
  | 'INVALID_CONTRACT'
  | 'LOST_PARTS'
  | 'EVENT_STORE_REJECTED'
  | 'EVENT_STORE_FAILED'
  | 'EVENT_STORE_INVALID'
  | 'EVENT_STORE_UNSUPPORTED'
  | 'EVENT_STORE_SUBSCRIBERS_ACTIVE'
  | 'STORE_CONFLICT'
  | 'STORE_INVALID_MESSAGE'
  | 'STORE_FAILED'
  | 'STORE_UNSUPPORTED';

/** The base of every error the library raises. */
export class SnodraError extends Error {
  /** The stable code to match; never the message text. */
  readonly code: StableCode;
  /** Machine-readable details, when the class carries them. */
  readonly details?: unknown;

  constructor(message: string, options: { code: StableCode; details?: unknown; cause?: unknown }) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = new.target.name;
    this.code = options.code;
    if (options.details !== undefined) {
      this.details = options.details;
    }
  }
}

/** A setting the library refuses: a missing service name, a bad address, an unreadable variable. */
export class ConfigurationError extends SnodraError {
  override readonly code = 'CONFIGURATION' as const;
  constructor(message: string, options: { cause?: unknown } = {}) {
    super(message, { code: 'CONFIGURATION', cause: options.cause });
  }
}

/**
 * A message contract cannot be declared: a version below 1, a schema the library cannot describe
 * or one outside the hub's limits. Raised before anything connects, naming the type.
 */
export class InvalidContractError extends SnodraError {
  override readonly code = 'INVALID_CONTRACT' as const;
  constructor(message: string, options: { cause?: unknown } = {}) {
    super(message, { code: 'INVALID_CONTRACT', cause: options.cause });
  }
}

/** A handler was registered after `start()`, when the registration is fixed. */
export class RegistrationClosedError extends SnodraError {
  override readonly code = 'REGISTRATION_CLOSED' as const;
  constructor(message = 'handlers can no longer be registered: the app has started') {
    super(message, { code: 'REGISTRATION_CLOSED' });
  }
}

/** The request was not written to a hub, so sending it again is safe. */
export class NeverSentError extends SnodraError {
  override readonly code = 'NEVER_SENT' as const;
  constructor(message = 'the request was never sent') {
    super(message, { code: 'NEVER_SENT' });
  }
}

/** The request was written but no answer arrived: the handler may or may not have run. */
export class OutcomeUnknownError extends SnodraError {
  override readonly code = 'OUTCOME_UNKNOWN' as const;
  constructor(message = 'the outcome of the request is unknown') {
    super(message, { code: 'OUTCOME_UNKNOWN' });
  }
}

/** A hub refused the instance's `Register`. */
export interface Rejection {
  /** The hub's address, or its `hub_id` once an attempt was acknowledged. */
  readonly hub: string;
  /** The gRPC status in upper snake case, for example `ALREADY_EXISTS`. */
  readonly code: string;
  /** The hub's reason. */
  readonly message: string;
}

/**
 * The hub refused this instance's registration. Every refusal is retried at the backoff cap and the
 * registration attempt stays alive; `App.rejection()` keeps the latest view, and `App.ready()`
 * reports the refusal as this error (or `ContractRejected`) while it waits.
 */
export class Rejected extends SnodraError {
  /** `CONTRACT_REJECTED` on the `ContractRejected` subclass; `REJECTED` for every other refusal. */
  override readonly code: 'REJECTED' | 'CONTRACT_REJECTED' = 'REJECTED';
  readonly hub: string;
  readonly rejectionCode: string;

  constructor(rejection: Rejection) {
    super(`hub ${rejection.hub} rejected the registration: ${rejection.code} (${rejection.message})`, {
      code: 'REJECTED',
    });
    this.hub = rejection.hub;
    this.rejectionCode = rejection.code;
  }
}

/**
 * The hub refused the registration because a message contract is live with another schema
 * (`FAILED_PRECONDITION`): the version number is taken, and a changed schema needs a new version.
 * Reported like `Rejected` (the connection keeps retrying), and distinct so a caller can tell a
 * schema conflict from the other registration refusals.
 */
export class ContractRejected extends Rejected {
  override readonly code = 'CONTRACT_REJECTED' as const;

  constructor(rejection: Rejection) {
    super(rejection);
    this.message = `hub ${rejection.hub} refused the message contracts: ${rejection.code} (${rejection.message}); a changed schema needs a new version`;
  }
}

/** No connected instance serves the type. */
export class NoHandlerError extends SnodraError {
  override readonly code = 'NO_HANDLER' as const;
  readonly type: string;
  /** The hub's own text when it names the versions that are live. */
  readonly detail: string | undefined;

  constructor(type: string, detail?: string) {
    super(
      detail === undefined ? `No handler registered for '${type}'` : `No handler registered for '${type}': ${detail}`,
      { code: 'NO_HANDLER' },
    );
    this.type = type;
    this.detail = detail;
  }
}

/** No reply arrived within the request's timeout. */
export class MessageTimeoutError extends SnodraError {
  override readonly code = 'TIMEOUT' as const;
  readonly type: string;

  constructor(type: string) {
    super(`Timed out waiting for reply to '${type}'`, { code: 'TIMEOUT' });
    this.type = type;
  }
}

/** The instance the request was forwarded to closed its stream before replying. */
export class HandlerDisconnectedError extends SnodraError {
  override readonly code = 'HANDLER_DISCONNECTED' as const;
  readonly type: string;

  constructor(type: string) {
    super(`Handler for '${type}' disconnected`, { code: 'HANDLER_DISCONNECTED' });
    this.type = type;
  }
}

/** A handler failed; `details` is its machine-readable JSON when it supplied any. */
export class RemoteHandlerError extends SnodraError {
  override readonly code = 'HANDLER_ERROR' as const;
  constructor(message: string, details?: unknown) {
    super(message, { code: 'HANDLER_ERROR', details });
  }
}

/** The handling service required a verified caller and the request carried none. */
export class UnauthenticatedError extends SnodraError {
  override readonly code = 'UNAUTHENTICATED' as const;
  constructor(message = 'unauthenticated') {
    super(message, { code: 'UNAUTHENTICATED' });
  }
}

/** The payload does not match the declared shape, or a reply does not match its declared shape. */
export class InvalidRequestError extends SnodraError {
  override readonly code = 'INVALID_REQUEST' as const;
  /** The field path the refusal is about, empty for the payload itself. */
  readonly path: string;

  constructor(message: string, path = '') {
    super(message, { code: 'INVALID_REQUEST' });
    this.path = path;
  }
}

/**
 * A caller gave a request header the library sets itself (`authorization`, `traceparent`,
 * `tracestate`, `correlationId`, `correlation-id` or a schema version): the call is refused before
 * anything is sent, and it is safe to send again without the header. It is an
 * `InvalidRequestError` for a caller that matches the protocol code, and distinct for a caller that
 * must tell a local refusal from a hub's `INVALID_REQUEST` (the conformance service's outcome).
 */
export class ReservedHeaderError extends InvalidRequestError {
  constructor(message: string) {
    super(message);
  }
}

/** The caller is not allowed to run the handler. */
export class PermissionDeniedError extends SnodraError {
  override readonly code = 'PERMISSION_DENIED' as const;
  constructor(message = 'access denied') {
    super(message, { code: 'PERMISSION_DENIED' });
  }
}

/** The target instance cannot take the request now. */
export class HandlerBusyError extends SnodraError {
  override readonly code = 'RESOURCE_EXHAUSTED' as const;
  readonly type: string;
  /** The hub's reason, when it gave one. */
  readonly detail: string | undefined;

  constructor(type: string, detail?: string) {
    super(
      detail === undefined
        ? `Handler for '${type}' is busy: its hub queue or session buffer is full`
        : `Handler for '${type}' is busy: ${detail}`,
      { code: 'RESOURCE_EXHAUSTED' },
    );
    this.type = type;
    this.detail = detail;
  }
}

/**
 * The request or stream was cancelled: the hub ended it, or the caller aborted a call after it
 * was written.
 */
export class CancelledError extends SnodraError {
  override readonly code = 'CANCELLED' as const;
  constructor(message = 'cancelled by the hub') {
    super(message, { code: 'CANCELLED' });
  }
}

/**
 * The hub dropped parts of a stream or a subscription: a gap in `ReplyPart.seq`, or a clean
 * `ReplyEnd` that counts more parts than arrived. The stream is cancelled at the hub and the
 * parts already read stay read.
 */
export class LostPartsError extends SnodraError {
  override readonly code = 'LOST_PARTS' as const;
  constructor(message: string) {
    super(message, { code: 'LOST_PARTS' });
  }
}

/** The codes a handler may answer with. */
export type HandlerErrorCode = 'HANDLER_ERROR' | 'UNAUTHENTICATED' | 'PERMISSION_DENIED' | 'INVALID_REQUEST';

/** What `new HandlerError` takes. */
export interface HandlerErrorOptions {
  /** The code to answer with; `HANDLER_ERROR` by default. */
  readonly code?: HandlerErrorCode;
  /** Machine-readable details, sent only with `HANDLER_ERROR`. */
  readonly details?: unknown;
  readonly cause?: unknown;
}

/**
 * A handler's own failure: the library answers `HANDLER_ERROR` by default, or the narrower code
 * given, and sends `details` as JSON when the code is `HANDLER_ERROR`.
 */
export class HandlerError extends SnodraError {
  override readonly code: HandlerErrorCode;

  constructor(message: string, options: HandlerErrorOptions = {}) {
    super(message, { code: options.code ?? 'HANDLER_ERROR', details: options.details, cause: options.cause });
    this.code = options.code ?? 'HANDLER_ERROR';
  }
}

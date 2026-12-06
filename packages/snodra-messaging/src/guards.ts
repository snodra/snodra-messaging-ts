import type { Caller } from './context.js';

/**
 * Who may call a handler: a guard the app applies to a command or query before the handler runs.
 * A request without a verified caller is answered `UNAUTHENTICATED` before its payload is decoded;
 * a caller the guard refuses is answered `PERMISSION_DENIED` once the payload decoded (a
 * `messageMatches` rule reads that decoded message too). A guard needs a JWKS: a guarded handler in
 * a service without one is a `ConfigurationError` at startup, so no handler acts on claims nobody
 * verified.
 *
 * `library-authors/messages.md`, "Forwarded identity"; Kotlin `@RequiresAuthentication` +
 * `RequiresAuthenticationGuard.kt`, Rust `identity/guard.rs`, Go `identity.go`, Python
 * `_identity.py`.
 */

/** One guard: a rule over the verified caller, and for `messageMatches` the decoded message. */
export interface Guard {
  /** True when the rule reads the decoded message; a caller-only guard ignores it. */
  readonly readsMessage: boolean;
  /** A short description of the rule, for messages and logs. */
  readonly describe: string;
  /**
   * True only when the rule returns `true` itself: a truthy value of another type refuses, and a
   * rule that throws refuses the caller (the app catches it).
   */
  allows(caller: Caller, message?: unknown): boolean;
}

function guard(describe: string, rule: (caller: Caller, message: unknown) => unknown, readsMessage = false): Guard {
  return Object.freeze({
    readsMessage,
    describe,
    allows(caller: Caller, message?: unknown): boolean {
      return rule(caller, message) === true;
    },
  });
}

function described(name: string, rule: unknown): string {
  const called = typeof rule === 'function' ? (rule as { readonly name?: string }).name : undefined;
  return `${name}(${called === undefined || called === '' ? 'rule' : called})`;
}

/** Any caller with a verified token. */
export function authenticated(): Guard {
  return guard('authenticated()', () => true);
}

/** A caller with the role `name`, read from the configured roles claim (`SNODRA_SECURITY_ROLES_CLAIM`). */
export function role(name: string): Guard {
  if (typeof name !== 'string' || name.trim() === '') {
    throw new TypeError(`role needs a role name, got ${JSON.stringify(name)}`);
  }
  return guard(`role(${JSON.stringify(name)})`, (caller) => caller.roles.includes(name));
}

/**
 * A caller the rule accepts. The rule is a plain function of the caller; an async one returns a
 * promise, which is not `true`, so it refuses every caller rather than allowing them all.
 */
export function callerMatches(rule: (caller: Caller) => boolean): Guard {
  if (typeof rule !== 'function') {
    throw new TypeError('callerMatches needs a function of the caller');
  }
  return guard(described('callerMatches', rule), (caller) => rule(caller));
}

/**
 * A caller rule that reads the decoded message too: `rule(caller, message)` returns `true` for
 * the calls it allows. The app applies it after the payload decoded, so a caller it refuses is
 * answered `PERMISSION_DENIED` and the handler never runs.
 */
export function messageMatches<Message = unknown>(rule: (caller: Caller, message: Message) => boolean): Guard {
  if (typeof rule !== 'function') {
    throw new TypeError('messageMatches needs a function of the caller and the message');
  }
  return guard(described('messageMatches', rule), (caller, message) => rule(caller, message as Message), true);
}

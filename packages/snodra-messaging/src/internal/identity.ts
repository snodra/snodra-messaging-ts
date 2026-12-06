import type { Caller } from '../context.js';
import { UnauthenticatedError } from '../errors.js';

/**
 * The forwarded identity of a request: the `authorization` header (`Bearer <JWT>`) the hub passes
 * through untouched. A token is a caller's identity only once it is verified against the issuer's
 * JWKS; without one the caller is anonymous and the claims are never read into a caller (they are
 * checked for the JWS shape only), while the token still travels on with the requests the handler
 * sends.
 *
 * `library-authors/messages.md`, "Forwarded identity"; Kotlin `ForwardedIdentityResolver.kt` +
 * `CallerContext.kt`, Rust `identity/resolver.rs`, Go `identity.go`, Python `_identity.py`.
 */

/**
 * Verifies one forwarded token and returns its caller. The app installs the JWKS verifier when
 * `jwksUrl` and `issuer` are configured; without one the caller is anonymous, and a test may
 * supply its own verifier through the internal seam.
 */
export type CallerVerifier = (token: string) => Promise<Caller>;

/** Resolves the `authorization` header of one request into its caller. */
export interface IdentityResolver {
  /** The caller, or undefined for an anonymous one; `UnauthenticatedError` for a token that fails. */
  resolve(authorization: string | undefined): Promise<Caller | undefined>;
}

const BEARER = 'Bearer ';

/** The token of a `Bearer <token>` header, or undefined when the header is not one. */
function bearerToken(header: string): string | undefined {
  // The scheme is matched in any letter case at the very start; leading whitespace is malformed.
  if (header.slice(0, BEARER.length).toLowerCase() !== BEARER.toLowerCase()) {
    return undefined;
  }
  const token = header.slice(BEARER.length).trim();
  return token === '' ? undefined : token;
}

/** A base64url segment (padding tolerated) holding a JSON object, or undefined. */
function jsonObject(segment: string): Record<string, unknown> | undefined {
  try {
    const value: unknown = JSON.parse(Buffer.from(segment.replace(/=+$/, ''), 'base64url').toString('utf8'));
    return typeof value === 'object' && value !== null && !Array.isArray(value)
      ? (value as Record<string, unknown>)
      : undefined;
  } catch {
    return undefined;
  }
}

/**
 * What a service without a JWKS can judge of a token: its shape. A well-formed signed JWS has three
 * segments, a header and a claims segment that are base64url JSON objects, an `alg` other than
 * `none` and a signature; anything else (an encrypted, five-segment token included) is
 * `UNAUTHENTICATED`. The claims are parsed for their shape only, never used (Rust
 * `identity/resolver.rs` `check_shape`, which the four references share).
 */
function checkShape(token: string): void {
  const parts = token.split('.');
  if (parts.length === 5) {
    throw new UnauthenticatedError('unsupported token');
  }
  if (parts.length !== 3) {
    throw new UnauthenticatedError('unreadable token');
  }
  const header = jsonObject(parts[0] as string);
  if (header === undefined) {
    throw new UnauthenticatedError('unreadable token');
  }
  const alg = header.alg;
  if (alg !== undefined && typeof alg !== 'string') {
    throw new UnauthenticatedError('unreadable token');
  }
  if (typeof alg === 'string' && alg.toLowerCase() === 'none') {
    throw new UnauthenticatedError('unsigned token');
  }
  if ((parts[2] as string) === '') {
    throw new UnauthenticatedError('unsigned token');
  }
  if (jsonObject(parts[1] as string) === undefined) {
    throw new UnauthenticatedError('unreadable token');
  }
}

/**
 * The app's identity resolver: with a verifier, every token is verified and its caller returned;
 * without one, a token is checked for its shape, refused when malformed or unsigned, and otherwise
 * anonymous. An absent header is an anonymous caller either way.
 */
export function identityResolver(verifier: CallerVerifier | undefined): IdentityResolver {
  return {
    async resolve(authorization) {
      if (authorization === undefined || authorization.trim() === '') {
        return undefined;
      }
      const token = bearerToken(authorization);
      if (token === undefined) {
        throw new UnauthenticatedError('malformed authorization header');
      }
      if (verifier !== undefined) {
        return verifier(token);
      }
      checkShape(token);
      return undefined;
    },
  };
}

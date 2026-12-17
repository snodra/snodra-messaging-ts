import { createPublicKey, type KeyObject, verify as verifySignature } from 'node:crypto';
import type { Caller } from '../context.js';
import { UnauthenticatedError } from '../errors.js';
import type { CallerVerifier } from './identity.js';

/**
 * The issuer's signing keys: a forwarded token is a caller's identity only once its RS256
 * signature, `iss`, expiry and (when present) not-before hold. The keys are fetched at the first
 * token and cached. A fetch starts at most once per refresh interval (30 s): a token whose `kid`
 * the cache does not know fetches them again once that long passed since the last fetch (the
 * first one included). A failed first load is tried again on the reconnect backoff, 500 ms
 * doubling to 5 s. Any failure is `UNAUTHENTICATED` with a short reason that never carries the
 * token, also when the keys cannot be fetched.
 *
 * `library-authors/messages.md`, "Forwarded identity"; Kotlin `ForwardedIdentityResolver.kt` (a
 * `JwtDecoder` over the JWKS), Rust `identity/jwks.rs`, Go `internal/jwt/`, Python `_jwt.py`.
 */

/** The largest JWKS document read. */
const MAX_JWKS_BYTES = 1 << 20;

/** The bound of one JWKS fetch. */
const DEFAULT_FETCH_TIMEOUT_MS = 5000;

/** How often a fetch may start, an unknown key id included (the initial load counts too). */
const DEFAULT_MIN_REFRESH_MS = 30_000;

/** The reconnect backoff of a failed first load: 500 ms, doubling to 5 s. */
const DEFAULT_FIRST_RETRY_MS = 500;
const DEFAULT_FIRST_RETRY_MAX_MS = 5000;

/** The clock skew allowed on `exp` and `nbf`, as the references allow. */
const DEFAULT_LEEWAY_MS = 60_000;

/** The smallest RSA modulus accepted (the references' floor). */
const MIN_RSA_BITS = 2048;

/** The short reason a token is refused with when the keys cannot be fetched. */
const UNAVAILABLE = 'signing keys unavailable';

/** A JWKS answer, narrowed to what the verifier reads. */
export interface JwksResponse {
  readonly ok: boolean;
  readonly status: number;
  text(): Promise<string>;
}

/** The HTTP seam of the JWKS fetch; the production one uses the built-in `fetch`. */
export type JwksHttp = (url: string, init: { readonly signal: AbortSignal }) => Promise<JwksResponse>;

export interface JwksOptions {
  /** The JWKS endpoint (`SNODRA_JWKS_URL`). */
  readonly url: string;
  /** The `iss` every token must carry (`SNODRA_ISSUER`). */
  readonly issuer: string;
  /** Where a token's roles are (`SNODRA_SECURITY_ROLES_CLAIM`, `roles` by default). */
  readonly rolesClaim?: string;
  /** The wall clock, in epoch milliseconds; a test supplies its own. */
  readonly now?: () => number;
  /** The fetch seam; a test answers from a local fixture, never the network. */
  readonly http?: JwksHttp;
  /** The bound of one fetch (5 s by default). */
  readonly fetchTimeoutMs?: number;
  /** How often a fetch may start, an unknown key id included (30 s by default). */
  readonly minRefreshMs?: number;
  /** The wait after a failed first load, doubling (500 ms by default). */
  readonly firstRetryMs?: number;
  /** The cap of the failed first load backoff (5 s by default). */
  readonly firstRetryMaxMs?: number;
  /** The clock skew allowed on `exp` and `nbf` (60 s by default). */
  readonly leewayMs?: number;
}

/**
 * The verifier behind the `CallerVerifier` seam: a token's claims become the caller only after
 * the signature, the issuer and the expiry were checked. Without a JWKS the app installs none and
 * every caller stays anonymous.
 */
export function jwksVerifier(options: JwksOptions): CallerVerifier {
  const now = options.now ?? Date.now;
  const http = options.http ?? fetchJwks;
  const rolesClaim = options.rolesClaim?.trim() || 'roles';
  const fetchTimeoutMs = options.fetchTimeoutMs ?? DEFAULT_FETCH_TIMEOUT_MS;
  const minRefreshMs = options.minRefreshMs ?? DEFAULT_MIN_REFRESH_MS;
  const firstRetryMs = Math.min(
    options.firstRetryMs ?? DEFAULT_FIRST_RETRY_MS,
    options.firstRetryMaxMs ?? DEFAULT_FIRST_RETRY_MAX_MS,
  );
  const firstRetryMaxMs = options.firstRetryMaxMs ?? DEFAULT_FIRST_RETRY_MAX_MS;
  const leewayMs = options.leewayMs ?? DEFAULT_LEEWAY_MS;

  let keys: Map<string, KeyObject | undefined> | undefined;
  let lastFetchAt: number | undefined;
  let lastFailureAt: number | undefined;
  let failures = 0;
  let inflight: Promise<void> | undefined;

  /** The wait after a failed first load: 500 ms doubling to 5 s. */
  function retryWait(): number {
    return Math.min(firstRetryMs * 2 ** Math.max(0, failures - 1), firstRetryMaxMs);
  }

  /** Fetches the keys: a first load once its failure backoff passed, a refresh at most once per interval. */
  async function load(forced: boolean): Promise<void> {
    if (keys !== undefined && !forced) {
      return;
    }
    const at = now();
    if (keys === undefined) {
      if (lastFailureAt !== undefined && at - lastFailureAt < retryWait()) {
        throw new UnauthenticatedError(UNAVAILABLE);
      }
    } else if (lastFetchAt !== undefined && at - lastFetchAt < minRefreshMs) {
      return;
    }
    if (inflight === undefined) {
      lastFetchAt = at;
      inflight = fetchKeys()
        .then(
          (loaded) => {
            keys = loaded;
            failures = 0;
          },
          (error: unknown) => {
            failures += 1;
            lastFailureAt = now();
            throw error instanceof UnauthenticatedError ? error : new UnauthenticatedError(UNAVAILABLE);
          },
        )
        .finally(() => {
          inflight = undefined;
        });
    }
    await inflight;
  }

  async function fetchKeys(): Promise<Map<string, KeyObject | undefined>> {
    const signal = AbortSignal.timeout(fetchTimeoutMs);
    let response: JwksResponse;
    try {
      response = await http(options.url, { signal });
    } catch {
      throw new UnauthenticatedError(UNAVAILABLE);
    }
    if (!response.ok) {
      throw new UnauthenticatedError(UNAVAILABLE);
    }
    let text: string;
    try {
      text = await response.text();
    } catch {
      throw new UnauthenticatedError(UNAVAILABLE);
    }
    if (Buffer.byteLength(text, 'utf8') > MAX_JWKS_BYTES) {
      throw new UnauthenticatedError(UNAVAILABLE);
    }
    const parsed = parseJwks(text);
    if (parsed === undefined) {
      throw new UnauthenticatedError(UNAVAILABLE);
    }
    return parsed;
  }

  /** The key of `kid`: the cache first, then a refetch, then `unknown signing key`. */
  async function keyFor(kid: string): Promise<KeyObject> {
    await load(false);
    const first = keys;
    if (first === undefined) {
      throw new UnauthenticatedError(UNAVAILABLE);
    }
    if (!first.has(kid)) {
      await load(true);
    }
    const current = keys ?? first;
    if (!current.has(kid)) {
      throw new UnauthenticatedError('unknown signing key');
    }
    const key = current.get(kid);
    if (key === undefined) {
      throw new UnauthenticatedError('unusable signing key');
    }
    return key;
  }

  function checkClaims(claims: Record<string, unknown>): void {
    const at = now();
    const exp = claims.exp;
    if (typeof exp !== 'number' || !Number.isFinite(exp)) {
      throw new UnauthenticatedError('token has no expiry');
    }
    if (exp * 1000 + leewayMs < at) {
      throw new UnauthenticatedError('token expired');
    }
    if ('nbf' in claims) {
      const nbf = claims.nbf;
      if (typeof nbf !== 'number' || !Number.isFinite(nbf)) {
        throw new UnauthenticatedError('invalid token');
      }
      if (nbf * 1000 - leewayMs > at) {
        throw new UnauthenticatedError('token not valid yet');
      }
    }
    if (claims.iss !== options.issuer) {
      throw new UnauthenticatedError('token issuer not accepted');
    }
  }

  return async (token: string): Promise<Caller> => {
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
    if (header.alg !== 'RS256') {
      throw new UnauthenticatedError('unsupported token algorithm');
    }
    if ('crit' in header) {
      throw new UnauthenticatedError('unsupported critical header');
    }
    const kid = header.kid;
    if (typeof kid !== 'string' || kid === '') {
      throw new UnauthenticatedError('token has no kid');
    }
    const key = await keyFor(kid);
    const signature = base64url(parts[2] as string);
    if (signature === undefined) {
      throw new UnauthenticatedError('invalid token');
    }
    let valid = false;
    try {
      valid = verifySignature('RSA-SHA256', Buffer.from(`${parts[0]}.${parts[1]}`, 'ascii'), key, signature);
    } catch {
      valid = false;
    }
    if (!valid) {
      throw new UnauthenticatedError('invalid token');
    }
    // The claims are read only now: after the signature held, never before.
    const claims = jsonObject(parts[1] as string);
    if (claims === undefined) {
      throw new UnauthenticatedError('invalid token');
    }
    checkClaims(claims);
    return {
      subject: typeof claims.sub === 'string' ? claims.sub : '',
      roles: readRoles(claims, rolesClaim),
      claims: Object.freeze({ ...claims }),
    };
  };
}

/** The production fetch: the built-in `fetch`, bounded by the signal and a 1 MiB read. */
const fetchJwks: JwksHttp = async (url, init) => {
  const response = await fetch(url, {
    signal: init.signal,
    headers: { accept: 'application/json' },
    redirect: 'error',
  });
  return {
    ok: response.ok,
    status: response.status,
    async text(): Promise<string> {
      const body = response.body;
      if (body === null) {
        return '';
      }
      const reader = body.getReader();
      const chunks: Uint8Array[] = [];
      let total = 0;
      for (;;) {
        const { done, value } = await reader.read();
        if (done) {
          break;
        }
        total += value.byteLength;
        if (total > MAX_JWKS_BYTES) {
          await reader.cancel();
          throw new Error('the JWKS document is too large');
        }
        chunks.push(value);
      }
      return Buffer.concat(chunks).toString('utf8');
    },
  };
};

const BASE64URL = /^[A-Za-z0-9_-]+={0,2}$/;

/** A base64url segment's bytes (padding tolerated), or undefined when it is not base64url. */
function base64url(segment: string): Buffer | undefined {
  if (!BASE64URL.test(segment)) {
    return undefined;
  }
  return Buffer.from(segment.replace(/=+$/, ''), 'base64url');
}

/** A base64url segment holding a JSON object, or undefined. */
function jsonObject(segment: string): Record<string, unknown> | undefined {
  const bytes = base64url(segment);
  if (bytes === undefined) {
    return undefined;
  }
  try {
    const text = bytes.toString('utf8').trim();
    if (!text.startsWith('{')) {
      return undefined;
    }
    const value: unknown = JSON.parse(text);
    return typeof value === 'object' && value !== null && !Array.isArray(value)
      ? (value as Record<string, unknown>)
      : undefined;
  } catch {
    return undefined;
  }
}

/** The keys of a JWKS document by id (the first of a repeated id wins), or undefined when it is not one. */
function parseJwks(text: string): Map<string, KeyObject | undefined> | undefined {
  let document: unknown;
  try {
    document = JSON.parse(text);
  } catch {
    return undefined;
  }
  if (typeof document !== 'object' || document === null || Array.isArray(document)) {
    return undefined;
  }
  const list = (document as Record<string, unknown>).keys;
  if (!Array.isArray(list)) {
    return undefined;
  }
  const keys = new Map<string, KeyObject | undefined>();
  for (const entry of list) {
    if (typeof entry !== 'object' || entry === null || Array.isArray(entry)) {
      continue;
    }
    const jwk = entry as Record<string, unknown>;
    const kid = jwk.kid;
    if (typeof kid !== 'string' || keys.has(kid)) {
      continue;
    }
    keys.set(kid, rsaKey(jwk));
  }
  return keys;
}

/** The RSA public key a JWK describes, or undefined when it is not one this library verifies with. */
function rsaKey(jwk: Record<string, unknown>): KeyObject | undefined {
  if (jwk.kty !== 'RSA' || (jwk.use !== undefined && jwk.use !== 'sig')) {
    return undefined;
  }
  if (jwk.alg !== undefined && jwk.alg !== 'RS256') {
    return undefined;
  }
  const n = jwk.n;
  const e = jwk.e;
  if (typeof n !== 'string' || typeof e !== 'string') {
    return undefined;
  }
  const modulus = base64url(n);
  if (modulus === undefined || modulus.length * 8 < MIN_RSA_BITS) {
    return undefined;
  }
  try {
    return createPublicKey({
      key: { kty: 'RSA', n: n.replace(/=+$/, ''), e: e.replace(/=+$/, '') },
      format: 'jwk',
    });
  } catch {
    return undefined;
  }
}

/**
 * The roles a claim holds: `scope` (any letter case) splits the space-separated `scope` claim;
 * any other value is a dotted path to a list, whose texts are the roles. Empty when it is absent
 * or of another shape.
 */
function readRoles(claims: Record<string, unknown>, claim: string): string[] {
  if (claim.toLowerCase() === 'scope') {
    const scope = claims.scope;
    return typeof scope === 'string' ? distinct(scope.split(/\s+/)) : [];
  }
  let node: unknown = claims;
  for (const segment of claim.split('.')) {
    if (segment === '') {
      continue;
    }
    if (typeof node !== 'object' || node === null || Array.isArray(node)) {
      return [];
    }
    node = (node as Record<string, unknown>)[segment];
  }
  if (!Array.isArray(node)) {
    return [];
  }
  return distinct(node.filter((role): role is string => typeof role === 'string'));
}

/** The non-blank values, once each, in order. */
function distinct(values: readonly string[]): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const value of values) {
    if (value.trim() === '' || seen.has(value)) {
      continue;
    }
    seen.add(value);
    out.push(value);
  }
  return out;
}

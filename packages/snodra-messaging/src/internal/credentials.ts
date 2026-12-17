import { readFileSync } from 'node:fs';
import { request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { rootCertificates } from 'node:tls';
import { ConfigurationError } from '../errors.js';
import { Credentials } from '../hubpb/hub.js';
import type { OAuth2Settings, ResolvedSettings } from '../settings.js';
import type { TokenResult } from '../telemetry.js';
import { jitterMs } from './backoff.js';
import type { Clock, ClockTimer } from './clock.js';

/**
 * The instance's credential towards the hub, as the released libraries have it: a static token, a
 * token file re-read at every connection and refresh, or an OAuth2 client-credentials access token
 * renewed before it expires. A client certificate is the other kind and lives in the TLS transport;
 * an instance uses one kind. No credential is ever logged: an error names the file or the endpoint,
 * never the token or the secret.
 *
 * `library-authors/protocol.md`, "Credentials"; Kotlin `HubToken.kt`/`HubTokenProvider.kt`,
 * Go `credentials.go`, Rust `hub/connection.rs`, Python `_credentials.py`.
 */

/** How the app authenticates, as `authStatus()` names it (a certificate is the transport's). */
export type CredentialKind = 'none' | 'token' | 'jwt';

/** What `authStatus()` reports of the credential. */
export interface CredentialStatus {
  /** The end of the access token a stream registers with, epoch milliseconds; undefined for a static token. */
  readonly tokenExpiresAt: number | undefined;
  /** Why the latest fetch failed; undefined after one that gave a token, and before the first. */
  readonly lastTokenError: string | undefined;
  /** How many fetches ended, with a token or a failure. */
  readonly tokenFetches: number;
}

/**
 * The credential of every connection of an app: what a new stream's `Register` carries, and what a
 * registered stream is sent when it changed.
 */
export interface CredentialProvider {
  readonly kind: CredentialKind;
  /**
   * The credentials of the next `Register`. Awaits a fetch for a JWT, so a stream is never opened
   * without its credential (the reference libraries fetch first too). Throws `TokenError` when no
   * token can be had.
   */
  forRegister(): Promise<Credentials | undefined>;
  /** The newest credentials a registered stream should hold now; undefined for none. */
  latest(): Credentials | undefined;
  /** A hub closed a stream that presented these with `UNAUTHENTICATED`: do not hand them out again. */
  invalidate(presented: Credentials | undefined): void;
  /** Calls `listener` when a new access token is published; returns the unsubscribe. */
  follow(listener: () => void): () => void;
  status(): CredentialStatus;
  /** Ends the renewal; nothing is fetched any more. */
  close(): void;
}

/** The token the endpoint or the token file holds; its expiry is the source's business. */
interface IssuedToken {
  readonly value: string;
  /** Epoch milliseconds, from the injected clock. */
  readonly expiresAt: number;
  /** When a renewal is due (a fifth of the lifetime early, at least 5 s and at most half). */
  readonly refreshAt: number;
}

/** No access token could be had; the message is short and names no credential. */
export class TokenError extends Error {
  /** The fetch's result label (`Telemetry.tokenFetched`); `io_error` for an exchange that did not complete. */
  readonly result: TokenResult;

  constructor(message: string, result: TokenResult = 'io_error', options?: ErrorOptions) {
    super(message, options);
    this.name = 'TokenError';
    this.result = result;
  }
}

/** The most of a token response that is read, and the most of an error text that is kept. */
const MAX_TOKEN_RESPONSE = 1 << 20;
const MAX_ERROR_TEXT = 200;

/** The lifetime a token is assumed to have when the endpoint names no `expires_in` (the references: 60 s). */
const DEFAULT_TOKEN_LIFETIME_MS = 60_000;

/** The longest lifetime a token is given, whatever `expires_in` says (10 years). */
const MAX_TOKEN_LIFETIME_MS = 10 * 365 * 24 * 3600 * 1000;

/** The fetch bound of one token request, as the reference libraries use (10 s). */
const TOKEN_FETCH_TIMEOUT_MS = 10_000;

/** A renewal that fails is retried after 1 s, doubling to 30 s (the references). */
const TOKEN_RETRY_MIN_MS = 1000;
const TOKEN_RETRY_MAX_MS = 30_000;

/** The renewal looks at the clock at least this often: a suspended machine stops nothing here. */
const RENEWAL_SLICE_MS = 5000;

/** Reads a token file, trimmed; a blank file is an empty string. */
function readToken(path: string): string {
  try {
    return readFileSync(path, 'utf8').trim();
  } catch (error) {
    throw new ConfigurationError(
      `the token file (tokenFile, SNODRA_SERVER_TOKEN_FILE) ${path} cannot be read: ${(error as NodeJS.ErrnoException).code ?? 'error'}`,
      { cause: error },
    );
  }
}

/** The token file at startup: a file that cannot be read or is empty is a deployment error. */
function readTokenAtStartup(path: string): string {
  const token = readToken(path);
  if (token === '') {
    throw new ConfigurationError(
      `the token file (tokenFile, SNODRA_SERVER_TOKEN_FILE) ${path} is empty: it must hold the hub token`,
    );
  }
  return token;
}

/**
 * The token file later: the file's content, or the last good token when it cannot be read or is
 * empty (a rotation caught between the truncate and the write must not send a Register without a
 * token). The reference libraries keep the last token too.
 */
function readTokenOrKeep(path: string, lastGood: string | undefined): string | undefined {
  try {
    const token = readFileSync(path, 'utf8').trim();
    return token === '' ? lastGood : token;
  } catch {
    return lastGood;
  }
}

/** A static token or a token file, sent in `Register.credentials.token`. */
class StaticCredentials implements CredentialProvider {
  readonly kind = 'token' as const;
  private readonly inline: string | undefined;
  private readonly file: string | undefined;
  private lastGood: string | undefined;

  constructor(inline: string | undefined, file: string | undefined) {
    this.inline = inline;
    this.file = file;
    if (file !== undefined) {
      this.lastGood = readTokenAtStartup(file);
    }
  }

  forRegister(): Promise<Credentials | undefined> {
    return Promise.resolve(this.latest());
  }

  latest(): Credentials | undefined {
    const token = this.current();
    return token === undefined ? undefined : Credentials.create({ kind: { $case: 'token', token } });
  }

  invalidate(): void {
    // A static token is the operator's; a refusal is not fixed by re-reading it.
  }

  follow(): () => void {
    return () => {};
  }

  status(): CredentialStatus {
    return { tokenExpiresAt: undefined, lastTokenError: undefined, tokenFetches: 0 };
  }

  close(): void {}

  private current(): string | undefined {
    if (this.file === undefined) {
      return this.inline;
    }
    const read = readTokenOrKeep(this.file, this.lastGood);
    if (read !== undefined) {
      this.lastGood = read;
    }
    return this.lastGood;
  }
}

/** No credential: the hub asks for none, or a client certificate is the credential. */
class NoCredentials implements CredentialProvider {
  readonly kind = 'none' as const;

  forRegister(): Promise<Credentials | undefined> {
    return Promise.resolve(undefined);
  }

  latest(): undefined {
    return undefined;
  }

  invalidate(): void {}

  follow(): () => void {
    return () => {};
  }

  status(): CredentialStatus {
    return { tokenExpiresAt: undefined, lastTokenError: undefined, tokenFetches: 0 };
  }

  close(): void {}
}

/** A JWT from the token provider, sent in `Register.credentials.jwt` and refreshed as it changes. */
class JwtCredentials implements CredentialProvider {
  readonly kind = 'jwt' as const;
  private readonly provider: TokenProvider;

  constructor(provider: TokenProvider) {
    this.provider = provider;
  }

  async forRegister(): Promise<Credentials | undefined> {
    const token = await this.provider.token();
    return Credentials.create({ kind: { $case: 'jwt', jwt: token.value } });
  }

  latest(): Credentials | undefined {
    const token = this.provider.published;
    return token === undefined ? undefined : Credentials.create({ kind: { $case: 'jwt', jwt: token.value } });
  }

  invalidate(presented: Credentials | undefined): void {
    if (presented?.kind?.$case === 'jwt') {
      this.provider.invalidate(presented.kind.jwt);
    }
  }

  follow(listener: () => void): () => void {
    return this.provider.follow(listener);
  }

  status(): CredentialStatus {
    return this.provider.status();
  }

  close(): void {
    this.provider.close();
  }
}

/**
 * The instance's access token: the current one while it is fresh, one fetch shared by concurrent
 * callers, and a renewal on the injected clock when it stops being fresh. A renewal that fails
 * keeps the current token and is retried after 1 s, doubling to 30 s; a token a hub refused with
 * `UNAUTHENTICATED` is never handed out again.
 *
 * The renewal margin is a fifth of the lifetime, at least 5 s and at most half of it (so a 6 s
 * token is renewed after 3 s, not after 1 s): Kotlin `AccessToken.refreshMargin`,
 * Go `refreshMargin`, Python `refresh_at`. The renewal looks again at least every 5 s, as Kotlin's
 * `HubTokenProvider` does, so a clock that moves is noticed.
 */
class TokenProvider {
  private current: IssuedToken | undefined;
  private newest: IssuedToken | undefined;
  private generation = 0;
  private fetches = 0;
  private lastError: string | undefined;
  private inflight: Promise<IssuedToken> | undefined;
  private timer: ClockTimer | undefined;
  private retryMs = TOKEN_RETRY_MIN_MS;
  private closed = false;
  private readonly listeners = new Set<() => void>();
  private readonly source: TokenSource;
  private readonly clock: Clock;
  private readonly random: () => number;
  private readonly onFetched: ((result: TokenResult) => void) | undefined;

  constructor(source: TokenSource, clock: Clock, random: () => number, onFetched?: (result: TokenResult) => void) {
    this.source = source;
    this.clock = clock;
    this.random = random;
    this.onFetched = onFetched;
  }

  get published(): IssuedToken | undefined {
    return this.newest;
  }

  async token(): Promise<IssuedToken> {
    const current = this.current;
    if (current !== undefined && this.clock.now() < current.refreshAt) {
      return current;
    }
    return this.fetchShared();
  }

  invalidate(value: string): void {
    if (this.current?.value === value) {
      this.current = undefined;
    }
  }

  follow(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  status(): CredentialStatus {
    return {
      tokenExpiresAt: this.current?.expiresAt,
      lastTokenError: this.lastError,
      tokenFetches: this.fetches,
    };
  }

  close(): void {
    this.closed = true;
    this.clearTimer();
    this.listeners.clear();
  }

  private fetchShared(): Promise<IssuedToken> {
    this.inflight ??= this.fetchOnce().finally(() => {
      this.inflight = undefined;
    });
    return this.inflight;
  }

  private async fetchOnce(): Promise<IssuedToken> {
    if (this.closed) {
      throw new TokenError('the app is shutting down');
    }
    let result: TokenResult = 'io_error';
    try {
      const fetched = await this.source.fetch();
      this.fetches += 1;
      this.lastError = undefined;
      const token = this.publish(fetched);
      this.retryMs = TOKEN_RETRY_MIN_MS;
      this.schedule();
      result = 'ok';
      return token;
    } catch (error) {
      this.fetches += 1;
      this.lastError = error instanceof Error ? error.message : String(error);
      result = error instanceof TokenError ? error.result : 'io_error';
      throw error;
    } finally {
      // One result per fetch attempt, once: a hook that throws must not report a second time nor
      // fail a fetch that already published its token.
      this.reportFetch(result);
    }
  }

  /** Reports one fetch's result; a hook that throws is the app's telemetry's problem, not the fetch's. */
  private reportFetch(result: TokenResult): void {
    try {
      this.onFetched?.(result);
    } catch {
      // `guardedTelemetry` isolates the app's own hook; a raw one is never allowed to break a fetch.
    }
  }

  private publish(fetched: { value: string; expiresAt: number }): IssuedToken {
    const now = this.clock.now();
    const lifetime = Math.min(fetched.expiresAt - now, MAX_TOKEN_LIFETIME_MS);
    if (lifetime <= 0) {
      throw new TokenError('the access token from the token endpoint has already expired', 'bad_response');
    }
    const token: IssuedToken = {
      value: fetched.value,
      expiresAt: now + lifetime,
      refreshAt: now + lifetime - refreshMargin(lifetime),
    };
    const changed = this.newest === undefined || this.newest.value !== token.value;
    this.current = token;
    this.newest = token;
    if (changed) {
      this.generation += 1;
      for (const listener of [...this.listeners]) {
        try {
          listener();
        } catch {
          // A listener must not break the renewal.
        }
      }
    }
    return token;
  }

  private schedule(): void {
    this.clearTimer();
    if (this.closed || this.current === undefined) {
      return;
    }
    const wait = Math.max(1, Math.min(this.current.refreshAt - this.clock.now(), RENEWAL_SLICE_MS));
    this.timer = this.clock.setTimeout(() => {
      this.timer = undefined;
      this.renew();
    }, wait);
  }

  private renew(): void {
    if (this.closed) {
      return;
    }
    const current = this.current;
    if (current !== undefined && this.clock.now() < current.refreshAt) {
      this.schedule();
      return;
    }
    void this.fetchShared().then(
      () => {
        // A successful renewal already scheduled the next look.
      },
      () => {
        if (this.closed) {
          return;
        }
        const wait = jitterMs(this.retryMs, TOKEN_RETRY_MAX_MS, this.random());
        this.retryMs = Math.min(this.retryMs * 2, TOKEN_RETRY_MAX_MS);
        this.timer = this.clock.setTimeout(() => {
          this.timer = undefined;
          this.renew();
        }, wait);
      },
    );
  }

  private clearTimer(): void {
    if (this.timer !== undefined) {
      this.clock.clearTimeout(this.timer);
      this.timer = undefined;
    }
  }
}

/** When a token of `lifetime` ms is renewed: a fifth of it early, at least 5 s and at most half. */
export function refreshMargin(lifetimeMs: number): number {
  return Math.min(Math.max(lifetimeMs / 5, 5000), lifetimeMs / 2);
}

/** A token source: one exchange with the endpoint, at most once at a time. */
interface TokenSource {
  fetch(): Promise<{ value: string; expiresAt: number }>;
}

/** What one token endpoint exchange answered, as the transport saw it. */
export interface TokenHttpResponse {
  readonly status: number;
  readonly body: string;
}

/** The token endpoint answered more than the most that is read: a response, not a failed exchange. */
export class TokenAnswerTooLarge extends Error {}

/** One POST to the token endpoint; the seam a test replaces so no test uses the network. */
export type TokenHttp = (request: {
  readonly url: string;
  readonly body: string;
  readonly authorization: string;
  readonly timeoutMs: number;
  /** The system's roots plus the OAuth2 CA file, as PEM texts; undefined trusts the system's only. */
  readonly ca: readonly string[] | undefined;
}) => Promise<TokenHttpResponse>;

/**
 * The production token POST: no redirect, a 10 s bound (a hard `AbortSignal` over the whole
 * exchange, as Kotlin/Go/Python bound it, plus the socket-inactivity timeout), a 1 MiB answer, the
 * CA file added to the system's roots.
 */
const nodeTokenHttp: TokenHttp = (request) =>
  new Promise((resolve, reject) => {
    const url = new URL(request.url);
    const send = url.protocol === 'https:' ? httpsRequest : httpRequest;
    const body = Buffer.from(request.body, 'utf8');
    const call = send(
      url,
      {
        method: 'POST',
        timeout: request.timeoutMs,
        signal: AbortSignal.timeout(request.timeoutMs),
        headers: {
          'content-type': 'application/x-www-form-urlencoded',
          accept: 'application/json',
          authorization: request.authorization,
          'content-length': body.length,
        },
        // The CA file was added to the system's roots when the source was built.
        ...(request.ca === undefined ? {} : { ca: [...request.ca] }),
      },
      (response) => {
        const chunks: Buffer[] = [];
        let size = 0;
        response.on('data', (chunk: Buffer) => {
          size += chunk.length;
          if (size > MAX_TOKEN_RESPONSE) {
            call.destroy(new TokenAnswerTooLarge(`the answer is over ${MAX_TOKEN_RESPONSE} bytes`));
            return;
          }
          chunks.push(chunk);
        });
        response.on('end', () => {
          resolve({ status: response.statusCode ?? 0, body: Buffer.concat(chunks).toString('utf8') });
        });
      },
    );
    call.on('timeout', () => call.destroy(new Error('no answer in time')));
    call.on('error', reject);
    call.end(body);
  });

/** The OAuth2 client-credentials grant (RFC 6749 4.4), the client authenticated with HTTP Basic. */
class OAuth2Source implements TokenSource {
  private readonly grant: OAuth2Settings;
  private readonly clock: Clock;
  private readonly http: TokenHttp;
  private readonly ca: readonly string[] | undefined;
  private readonly secret: string | undefined;
  private warnedNoExpiry = false;

  constructor(
    grant: OAuth2Settings,
    clock: Clock,
    http: TokenHttp,
    ca: Buffer | undefined,
    secret: string | undefined,
  ) {
    this.grant = grant;
    this.clock = clock;
    this.http = http;
    // The CA file is added to the system's roots, as the references add it (Go `systemRootsWith`,
    // Kotlin `trust`): an endpoint signed by either is trusted.
    this.ca = ca === undefined ? undefined : [...rootCertificates, ca.toString('utf8')];
    this.secret = secret;
  }

  async fetch(): Promise<{ value: string; expiresAt: number }> {
    const secret = this.secretNow();
    const credentials = `${formEncode(this.grant.clientId)}:${formEncode(secret)}`;
    const basic = Buffer.from(credentials, 'utf8').toString('base64');
    const hidden = [basic, credentials, formEncode(secret), secret];
    let body = 'grant_type=client_credentials';
    if (this.grant.scope !== undefined) {
      body += `&scope=${formEncode(this.grant.scope)}`;
    }
    let response: TokenHttpResponse;
    try {
      response = await this.http({
        url: this.grant.tokenUrl,
        body,
        authorization: `Basic ${basic}`,
        timeoutMs: TOKEN_FETCH_TIMEOUT_MS,
        ca: this.ca,
      });
    } catch (error) {
      // An answer over the bound is a response, not a failed exchange.
      const result: TokenResult = error instanceof TokenAnswerTooLarge ? 'bad_response' : 'io_error';
      throw new TokenError(mask(`the token endpoint cannot be reached: ${describe(error)}`, hidden), result);
    }
    return this.read(response, hidden);
  }

  private secretNow(): string {
    if (this.grant.clientSecretFile !== undefined) {
      let secret: string;
      try {
        secret = readFileSync(this.grant.clientSecretFile, 'utf8').trim();
      } catch (error) {
        throw new TokenError(
          `the OAuth2 client secret file (SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE) cannot be read: ${(error as NodeJS.ErrnoException).code ?? 'error'}`,
        );
      }
      if (secret === '') {
        throw new TokenError('the OAuth2 client secret file (SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE) is empty');
      }
      return secret;
    }
    return this.secret as string;
  }

  private read(response: TokenHttpResponse, hidden: readonly string[]): { value: string; expiresAt: number } {
    let document: unknown;
    try {
      document = JSON.parse(response.body);
    } catch {
      document = undefined;
    }
    const object =
      typeof document === 'object' && document !== null ? (document as Record<string, unknown>) : undefined;
    if (response.status !== 200) {
      const code = typeof object?.error === 'string' ? object.error : '';
      const description = typeof object?.error_description === 'string' ? object.error_description : '';
      const text = code === '' ? `HTTP ${response.status}` : description === '' ? code : `${code}: ${description}`;
      // An OAuth2 error body is the endpoint refusing the client; another status is an HTTP failure.
      const result: TokenResult = code === '' ? 'http_error' : 'oauth_error';
      throw new TokenError(mask(`the token endpoint refused (HTTP ${response.status}): ${text}`, hidden), result);
    }
    if (object === undefined) {
      throw new TokenError('the token endpoint answered something that is not a JSON object', 'bad_response');
    }
    const value = object.access_token;
    if (typeof value !== 'string' || value.trim() === '') {
      throw new TokenError('the token endpoint answered without an access_token', 'bad_response');
    }
    const type = object.token_type;
    if (type !== undefined && type !== null && !(typeof type === 'string' && type.toLowerCase() === 'bearer')) {
      throw new TokenError('the token endpoint answered a token_type that is not Bearer', 'bad_response');
    }
    const expiresIn = object.expires_in;
    let lifetimeMs = DEFAULT_TOKEN_LIFETIME_MS;
    if (expiresIn !== undefined && expiresIn !== null) {
      if (typeof expiresIn !== 'number' || !Number.isFinite(expiresIn) || expiresIn <= 0) {
        throw new TokenError('the token endpoint answered an expires_in that is not a positive number', 'bad_response');
      }
      lifetimeMs = Math.min(expiresIn * 1000, MAX_TOKEN_LIFETIME_MS);
    } else if (!this.warnedNoExpiry) {
      this.warnedNoExpiry = true;
      process.emitWarning(
        'the token endpoint answered without an expires_in: assuming a 60s token lifetime',
        { code: 'SNODRA_CREDENTIALS' },
      );
    }
    return { value, expiresAt: this.clock.now() + lifetimeMs };
  }
}

/** `application/x-www-form-urlencoded` of one value (RFC 6749 2.3.1 for the client id and secret). */
function formEncode(value: string): string {
  return encodeURIComponent(value)
    .replace(/%20/g, '+')
    .replace(/[!'()*~]/g, (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`);
}

/** Hides the client's credentials in a text an endpoint sent back, then clips it. */
function mask(text: string, hidden: readonly string[]): string {
  let out = text;
  for (const needle of hidden) {
    if (needle.length >= 3) {
      out = out.split(needle).join('***');
    }
  }
  return clip(out);
}

/** Control characters become spaces and a text over 200 characters is cut with an ellipsis. */
function clip(text: string): string {
  const printable = [...text].map((character) => (character.charCodeAt(0) < 32 ? ' ' : character)).join('');
  return printable.length <= MAX_ERROR_TEXT ? printable : `${printable.slice(0, MAX_ERROR_TEXT - 1)}…`;
}

function describe(error: unknown): string {
  if (error instanceof Error) {
    const code = (error as NodeJS.ErrnoException).code;
    return code === undefined ? `${error.name}: ${error.message}` : `${error.name}: ${code}`;
  }
  return String(error);
}

/** Reads the OAuth2 CA file at startup; a file that holds no certificate is a configuration error. */
function readCa(path: string): Buffer {
  let pem: Buffer;
  try {
    pem = readFileSync(path);
  } catch (error) {
    throw new ConfigurationError(
      `the OAuth2 CA file (oauth2Ca, SNODRA_SERVER_OAUTH2_CA_FILE) ${path} cannot be read: ${(error as NodeJS.ErrnoException).code ?? 'error'}`,
      { cause: error },
    );
  }
  if (!pem.includes('-----BEGIN CERTIFICATE-----')) {
    throw new ConfigurationError(
      `the OAuth2 CA file (oauth2Ca, SNODRA_SERVER_OAUTH2_CA_FILE) ${path} holds no PEM certificate`,
    );
  }
  return pem;
}

/**
 * The credential of an app's connections, its files checked now (a configured secret that is not
 * there is a deployment error, better at startup than as a stream of failed fetches). A client
 * certificate means no credential is sent: the hub reads the identity from the certificate.
 * `onTokenFetched` hears the result of every access token fetch (`Telemetry.tokenFetched`).
 */
export function buildCredentials(
  settings: ResolvedSettings,
  clock: Clock,
  random: () => number,
  http: TokenHttp = nodeTokenHttp,
  onTokenFetched?: (result: TokenResult) => void,
): CredentialProvider {
  if (settings.clientCert !== undefined) {
    return new NoCredentials();
  }
  if (settings.oauth2 !== undefined) {
    const grant = settings.oauth2;
    let secret: string | undefined;
    if (grant.clientSecretFile !== undefined) {
      try {
        secret = readFileSync(grant.clientSecretFile, 'utf8').trim();
      } catch (error) {
        throw new ConfigurationError(
          `the OAuth2 client secret file (oauth2ClientSecretFile, SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE) ${grant.clientSecretFile} cannot be read: ${(error as NodeJS.ErrnoException).code ?? 'error'}`,
          { cause: error },
        );
      }
      if (secret === '') {
        throw new ConfigurationError(
          `the OAuth2 client secret file (oauth2ClientSecretFile, SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE) ${grant.clientSecretFile} is empty`,
        );
      }
    } else {
      secret = grant.clientSecret;
    }
    const ca = grant.caFile === undefined ? undefined : readCa(grant.caFile);
    const source = new OAuth2Source(grant, clock, http, ca, secret);
    return new JwtCredentials(new TokenProvider(source, clock, random, onTokenFetched));
  }
  if (settings.tokenFile !== undefined || settings.token !== undefined) {
    return new StaticCredentials(settings.token, settings.tokenFile);
  }
  return new NoCredentials();
}

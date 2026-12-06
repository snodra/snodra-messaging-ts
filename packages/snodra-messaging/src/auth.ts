/**
 * How the instance authenticates to the hub and the health of its credential, as `authStatus()`
 * reports it. It never holds a token, a secret or a key.
 */
export type AuthKind = 'none' | 'token' | 'jwt' | 'certificate';

export interface AuthStatus {
  /**
   * The credential presented to the hub: `token` (a static token or a token file), `jwt` (an
   * OAuth2 access token), `certificate` (a client certificate) or `none`.
   */
  readonly kind: AuthKind;
  /** The end of the access token the streams register with, epoch milliseconds; undefined otherwise. */
  readonly tokenExpiresAt: number | undefined;
  /** Why the latest access-token fetch failed; undefined after one that gave a token, and before the first. */
  readonly lastTokenError: string | undefined;
  /** How many access-token fetches ended, with a token or a failure. */
  readonly tokenFetches: number;
  /** How many credentials refreshes were written to a registered stream since the app was built. */
  readonly credentialsRefreshesSent: number;
  /** The first 8 hex characters of the SHA-256 of the client certificate (the hub shows the same). */
  readonly certificateFingerprint: string | undefined;
  /** The client certificate's notAfter, epoch milliseconds. */
  readonly certificateNotAfter: number | undefined;
  /** How many renewed client certificates were presented since the app was built. */
  readonly certificateRotations: number;
}

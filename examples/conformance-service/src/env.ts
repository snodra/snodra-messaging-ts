/**
 * The service's settings, from the `CONFORMANCE_*` variables the runner sets (the conformance
 * contract, "Starting the service"). A variable that is absent is not configured; a blank one is
 * absent.
 */

import { type AppSettings, ConfigurationError } from 'snodra-messaging';

/** The capacity the contract names when `CONFORMANCE_CAPACITY` is absent. */
const DEFAULT_CAPACITY = 64;

/** The runner's variables, mapped onto the library's settings and what the handlers report. */
export interface Env {
  readonly settings: AppSettings;
  readonly service: string;
  readonly instance: string;
  /** Whether a retry policy applies to the service's sends; this library has none yet. */
  readonly retry: boolean;
}

function get(environ: Readonly<Record<string, string | undefined>>, name: string): string | undefined {
  const value = environ[name]?.trim();
  return value === undefined || value === '' ? undefined : value;
}

function positive(name: string, value: string): number {
  if (!/^[0-9]+$/.test(value) || Number(value) < 1 || !Number.isSafeInteger(Number(value))) {
    throw new ConfigurationError(`${name} must be a positive integer, got ${JSON.stringify(value)}`);
  }
  return Number(value);
}

function nonNegative(name: string, value: string): number {
  if (!/^[0-9]+$/.test(value) || !Number.isSafeInteger(Number(value))) {
    throw new ConfigurationError(`${name} must be a non-negative integer, got ${JSON.stringify(value)}`);
  }
  return Number(value);
}

/**
 * The library's settings for the runner's variables. `alwaysRouteThroughHub` is on, as in the
 * reference services: a send to one of the service's own types must reach the hub, so the runner
 * sees the version headers and the routing it checks.
 */
export function envFrom(environ: Readonly<Record<string, string | undefined>> = process.env): Env {
  const service = get(environ, 'CONFORMANCE_SERVICE_NAME');
  if (service === undefined) {
    throw new ConfigurationError('CONFORMANCE_SERVICE_NAME is required');
  }
  const instance = get(environ, 'CONFORMANCE_INSTANCE_ID');
  if (instance === undefined) {
    throw new ConfigurationError('CONFORMANCE_INSTANCE_ID is required');
  }
  const hubs = get(environ, 'CONFORMANCE_HUBS');
  if (hubs === undefined) {
    throw new ConfigurationError('CONFORMANCE_HUBS is required');
  }

  const capacity = get(environ, 'CONFORMANCE_CAPACITY');
  const maxSubscriptions = get(environ, 'CONFORMANCE_MAX_SUBSCRIPTIONS');
  const creditTimeout = get(environ, 'CONFORMANCE_STREAM_CREDIT_TIMEOUT_MS');
  const token = get(environ, 'CONFORMANCE_HUB_TOKEN');
  const oauth2Url = get(environ, 'CONFORMANCE_OAUTH2_TOKEN_URL');
  const oauth2ClientId = get(environ, 'CONFORMANCE_OAUTH2_CLIENT_ID');
  const oauth2ClientSecret = get(environ, 'CONFORMANCE_OAUTH2_CLIENT_SECRET');
  const tlsCa = get(environ, 'CONFORMANCE_TLS_CA');
  const tlsServerName = get(environ, 'CONFORMANCE_TLS_SERVER_NAME');
  const clientCert = get(environ, 'CONFORMANCE_TLS_CLIENT_CERT');
  const clientKey = get(environ, 'CONFORMANCE_TLS_CLIENT_KEY');
  const jwksUrl = get(environ, 'CONFORMANCE_JWKS_URL');
  const issuer = get(environ, 'CONFORMANCE_ISSUER');

  // The retry variables are read for their shape only: this library has no retry policy yet, so
  // conformance.View says so and L1-RETRY is skipped rather than claimed.
  if (get(environ, 'CONFORMANCE_RETRY_MAX_ATTEMPTS') !== undefined) {
    positive('CONFORMANCE_RETRY_MAX_ATTEMPTS', get(environ, 'CONFORMANCE_RETRY_MAX_ATTEMPTS') as string);
    const backoff = get(environ, 'CONFORMANCE_RETRY_INITIAL_BACKOFF_MS');
    if (backoff !== undefined) {
      nonNegative('CONFORMANCE_RETRY_INITIAL_BACKOFF_MS', backoff);
    }
  }

  const tls = tlsCa !== undefined || tlsServerName !== undefined || clientCert !== undefined || clientKey !== undefined;

  const settings: AppSettings = {
    service,
    instance,
    address: hubs,
    maxConcurrentHandlers: capacity === undefined ? DEFAULT_CAPACITY : positive('CONFORMANCE_CAPACITY', capacity),
    alwaysRouteThroughHub: true,
    ...(maxSubscriptions === undefined
      ? {}
      : { maxSubscriptions: positive('CONFORMANCE_MAX_SUBSCRIPTIONS', maxSubscriptions) }),
    ...(creditTimeout === undefined
      ? {}
      : { streamCreditTimeoutMs: positive('CONFORMANCE_STREAM_CREDIT_TIMEOUT_MS', creditTimeout) }),
    ...(token === undefined ? {} : { token }),
    ...(oauth2Url === undefined
      ? {}
      : {
          oauth2TokenUrl: oauth2Url,
          ...(oauth2ClientId === undefined ? {} : { oauth2ClientId }),
          ...(oauth2ClientSecret === undefined ? {} : { oauth2ClientSecret }),
        }),
    ...(tls ? { tls: true } : {}),
    ...(tlsCa === undefined ? {} : { tlsCa }),
    ...(tlsServerName === undefined ? {} : { tlsServerName }),
    ...(clientCert === undefined ? {} : { clientCert }),
    ...(clientKey === undefined ? {} : { clientKey }),
    ...(jwksUrl === undefined ? {} : { jwksUrl }),
    ...(issuer === undefined ? {} : { issuer }),
  };
  return { settings, service, instance, retry: false };
}

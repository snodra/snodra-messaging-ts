/**
 * The service's settings, from the `CONFORMANCE_*` variables the runner sets (the conformance
 * contract, "Starting the service"). A variable that is absent is not configured; a blank one is
 * absent.
 */

import { type AppSettings, ConfigurationError, RetryPolicy } from 'snodra-messaging';

/** The capacity the contract names when `CONFORMANCE_CAPACITY` is absent. */
const DEFAULT_CAPACITY = 64;

/** The runner's variables, mapped onto the library's settings and what the handlers report. */
export interface Env {
  readonly settings: AppSettings;
  readonly service: string;
  readonly instance: string;
  /**
   * The retry policy of every send, from `CONFORMANCE_RETRY_MAX_ATTEMPTS` and
   * `CONFORMANCE_RETRY_INITIAL_BACKOFF_MS` (100 by default); undefined when the first is not set.
   */
  readonly retry: RetryPolicy | undefined;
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

  // The policy of every send, as the references read it: CONFORMANCE_RETRY_MAX_ATTEMPTS attempts,
  // the first backoff CONFORMANCE_RETRY_INITIAL_BACKOFF_MS (100 by default); no policy without it.
  const attempts = get(environ, 'CONFORMANCE_RETRY_MAX_ATTEMPTS');
  let retry: RetryPolicy | undefined;
  if (attempts !== undefined) {
    const maxAttempts = positive('CONFORMANCE_RETRY_MAX_ATTEMPTS', attempts);
    const backoff = get(environ, 'CONFORMANCE_RETRY_INITIAL_BACKOFF_MS');
    retry = new RetryPolicy({
      maxAttempts,
      ...(backoff === undefined
        ? {}
        : { initialBackoffMs: nonNegative('CONFORMANCE_RETRY_INITIAL_BACKOFF_MS', backoff) }),
    });
  }

  const tls = tlsCa !== undefined || tlsServerName !== undefined || clientCert !== undefined || clientKey !== undefined;

  const settings: AppSettings = {
    serviceName: service,
    instanceId: instance,
    hubAddress: hubs,
    maxConcurrentHandlers: capacity === undefined ? DEFAULT_CAPACITY : positive('CONFORMANCE_CAPACITY', capacity),
    alwaysRouteThroughHub: true,
    ...(retry === undefined ? {} : { retry }),
    ...(maxSubscriptions === undefined
      ? {}
      : { maxSubscriptions: positive('CONFORMANCE_MAX_SUBSCRIPTIONS', maxSubscriptions) }),
    ...(creditTimeout === undefined
      ? {}
      : { streamCreditTimeout: positive('CONFORMANCE_STREAM_CREDIT_TIMEOUT_MS', creditTimeout) }),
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
  return { settings, service, instance, retry };
}

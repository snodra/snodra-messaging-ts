import { randomUUID } from 'node:crypto';
import { ConfigurationError } from './errors.js';
import { OUTBOX_SEND_TIMEOUT_MS } from './internal/outbox.js';
import { RetryPolicy, type RetryPolicyOptions, retryPolicyOf } from './retry.js';

/** The hub a service dials when `SNODRA_SERVER_ADDRESS` is not set. */
export const DEFAULT_HUB_ADDRESS = 'static://snodra-server:7000';

/** `Register.initial_permits` when `SNODRA_MAX_CONCURRENT_HANDLERS` is not set. */
export const DEFAULT_MAX_CONCURRENT_HANDLERS = 256;

/** The reconnect floor, in milliseconds (protocol.md, "Reconnect and backoff"). */
export const DEFAULT_RECONNECT_BACKOFF_MIN_MS = 500;

/** The reconnect cap, in milliseconds (protocol.md, "Reconnect and backoff"). */
export const DEFAULT_RECONNECT_BACKOFF_MAX_MS = 5000;

/** `SNODRA_SERVER_STATUS_INTERVAL_MS` when it is not set. */
export const DEFAULT_STATUS_INTERVAL_MS = 5000;

/** How long a streaming handler waits for the caller's credit (`SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS`). */
export const DEFAULT_STREAM_CREDIT_TIMEOUT_MS = 600_000;

/** The subscriptions one instance serves at once (`SNODRA_SERVER_MAX_SUBSCRIPTIONS`). */
export const DEFAULT_MAX_SUBSCRIPTIONS = 1024;

/** The source a service's events go to unless `SNODRA_EVENTS_SOURCE` names another. */
export const DEFAULT_EVENTS_SOURCE = 'snodra.events';

// TODO(spec-gap): SG-20
/** The longest wait between two outbox claims unless `SNODRA_OUTBOX_POLL_INTERVAL_MS` says otherwise. */
export const DEFAULT_OUTBOX_POLL_INTERVAL_MS = 200;

/** The most outbox entries one claim returns unless `SNODRA_OUTBOX_BATCH_SIZE` says otherwise. */
export const DEFAULT_OUTBOX_BATCH_SIZE = 100;

/** The sends of one outbox entry in all unless `SNODRA_OUTBOX_MAX_ATTEMPTS` says otherwise. */
export const DEFAULT_OUTBOX_MAX_ATTEMPTS = 10;

/** How long a claimed outbox batch stays the relay's unless `SNODRA_OUTBOX_LEASE_MS` says otherwise. */
export const DEFAULT_OUTBOX_LEASE_MS = 120_000;

// TODO(spec-gap): SG-23
/** The attempts one record's event handlers get in all unless `SNODRA_CONSUMER_MAX_ATTEMPTS` says otherwise. */
export const DEFAULT_CONSUMER_MAX_ATTEMPTS = 5;

/** Where a record its processor cannot handle goes (`SNODRA_EVENTS_DEAD_LETTER_MODE`). */
export type DeadLetterMode = 'collection' | 'event-store' | 'log';

/** The dead-letter mode unless `SNODRA_EVENTS_DEAD_LETTER_MODE` names another. */
export const DEFAULT_DEAD_LETTER_MODE: DeadLetterMode = 'collection';

/** How long a parked letter is kept unless `SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS` says otherwise: 30 days. */
export const DEFAULT_DEAD_LETTER_RETENTION_MS = 2_592_000_000;

/** The shortest dead-letter retention, as the references require (`snodra-dlt-*` letters stay parked at least 1 s). */
export const MIN_DEAD_LETTER_RETENTION_MS = 1000;

const UINT32_MAX = 0xffffffff;
const TIMER_MAX = 0x7fffffff;

const sagaNumberSettings = {
  sagaMaxAttempts: ['SNODRA_SAGAS_MAX_ATTEMPTS', 5, 1, UINT32_MAX],
  sagaRelayPollIntervalMs: ['SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS', 500, 1, TIMER_MAX],
  sagaRelayLeaseMs: ['SNODRA_SAGAS_RELAY_LEASE_MS', 30_000, 1, Number.MAX_SAFE_INTEGER],
  sagaRelayMaxAttempts: ['SNODRA_SAGAS_RELAY_MAX_ATTEMPTS', 10, 1, UINT32_MAX],
  sagaRelayInitialBackoffMs: ['SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS', 1000, 0, Number.MAX_SAFE_INTEGER],
  sagaRelayMaxBackoffMs: ['SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS', 300_000, 0, Number.MAX_SAFE_INTEGER],
  sagaRelaySendTimeoutMs: ['SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS', 60_000, 1, TIMER_MAX],
  deadlinePollIntervalMs: ['SNODRA_DEADLINES_POLL_INTERVAL_MS', 1000, 1, TIMER_MAX],
  deadlineLeaseMs: ['SNODRA_DEADLINES_LEASE_MS', 30_000, 1, Number.MAX_SAFE_INTEGER],
  externalCallLeaseMs: ['SNODRA_EXTERNAL_CALLS_LEASE_MS', 300_000, 1, Number.MAX_SAFE_INTEGER],
} as const;

type SagaNumberField = keyof typeof sagaNumberSettings;
type SagaNumberSettings = Readonly<Record<SagaNumberField, number>>;
const sagaEnabledVariable = 'SNODRA_SAGAS_ENABLED';

function sagaNumbers(
  resolveNumber: (field: SagaNumberField, variable: string, fallback: number, min: number, max: number) => number,
): SagaNumberSettings {
  const values = {} as Record<SagaNumberField, number>;
  for (const field of Object.keys(sagaNumberSettings) as SagaNumberField[]) {
    const [variable, fallback, min, max] = sagaNumberSettings[field];
    values[field] = resolveNumber(field, variable, fallback, min, max);
  }
  return values;
}

/**
 * What an `App` registers as and where it connects. A field left out is its default; a field
 * passed to `new App` wins over the value `settingsFromEnv()` read.
 *
 * The field names are the library's; the `SNODRA_*` variables that feed them are the released
 * libraries' names, so one deployment configures a service of any language the same way.
 */
export interface AppSettings extends Partial<SagaNumberSettings> {
  /** `Register.service_name` (`SNODRA_SERVICE_NAME`); required. */
  readonly service: string;
  /** `Register.instance_id` (`SNODRA_INSTANCE_ID`); a fresh UUID by default. */
  readonly instance?: string;
  /**
   * The hubs (`SNODRA_SERVER_ADDRESS`): a comma-separated list of `host:port` targets (a
   * `static://` prefix optional), or one `dns:///name:port` resolved again every 30 s. Absent is
   * the default hub; an explicitly blank value means no hub at all.
   */
  readonly address?: string;
  /** Connect to the hubs (`SNODRA_SERVER_ENABLED`, true by default). Off opens no stream. */
  readonly hubEnabled?: boolean;
  /**
   * Send every command and query through a hub even when this instance handles its type
   * (`SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB`, false by default). It needs a hub: on together with
   * `hubEnabled: false` it is refused when the app is built.
   */
  readonly alwaysRouteThroughHub?: boolean;
  /** Handlers run at once (`SNODRA_MAX_CONCURRENT_HANDLERS`, 256 by default): `initial_permits`. */
  readonly maxConcurrentHandlers?: number;
  /** The first reconnect wait (`SNODRA_RECONNECT_BACKOFF_MIN_MS`, 500 by default). */
  readonly reconnectBackoffMinMs?: number;
  /** The longest reconnect wait (`SNODRA_RECONNECT_BACKOFF_MAX_MS`, 5000 by default). */
  readonly reconnectBackoffMaxMs?: number;
  /**
   * The timeout of a call that chose none (`SNODRA_SERVER_REQUEST_TIMEOUT_MS`); 0 or absent
   * leaves the hub's own default.
   */
  readonly requestTimeoutMs?: number;
  /**
   * The retry policy of every call that takes none (`SNODRA_SERVER_RETRY_*`): a `RetryPolicy` (or
   * its options), or `false` for no retry. Retries are opt-in, so the default is none; a call may
   * take its own policy or switch this one off with `SendOptions.retry`.
   */
  readonly retry?: RetryPolicy | RetryPolicyOptions | false;
  /**
   * How often every hub stream gets an `InstanceStatus` (`SNODRA_SERVER_STATUS_INTERVAL_MS`,
   * 5000 by default). Read and validated now; status reporting lands in a later slice.
   */
  readonly statusIntervalMs?: number;
  /**
   * How long a streaming handler waits for the caller's credit
   * (`SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS`, 600000 by default). After it the stream ends with
   * `TIMEOUT` `no credit within <ms> ms`, so a hub that forgot the stream cannot hold the handler.
   */
  readonly streamCreditTimeoutMs?: number;
  /**
   * How many subscriptions this instance serves at once (`SNODRA_SERVER_MAX_SUBSCRIPTIONS`, 1024 by
   * default): one more is answered `ReplyEnd{RESOURCE_EXHAUSTED "subscription limit (n) reached"}`.
   */
  readonly maxSubscriptions?: number;
  /**
   * A static pre-shared token (`SNODRA_SERVER_TOKEN`), sent in `Register.credentials.token` on
   * every stream. A blank value is no token.
   */
  readonly token?: string;
  /**
   * A file holding the static token (`SNODRA_SERVER_TOKEN_FILE`); it wins over `token` and is read
   * again at every connection and on every heartbeat of a registered stream.
   */
  readonly tokenFile?: string;
  /**
   * The OAuth2 client-credentials endpoint (`SNODRA_SERVER_OAUTH2_TOKEN_URI`): the access token it
   * gives is sent in `Register.credentials.jwt` and renewed before it expires. It is the other
   * credential kind: it cannot be combined with a token or a client certificate.
   */
  readonly oauth2TokenUrl?: string;
  /** The OAuth2 client (`SNODRA_SERVER_OAUTH2_CLIENT_ID`); the service name when absent. */
  readonly oauth2ClientId?: string;
  /** The OAuth2 client's secret (`SNODRA_SERVER_OAUTH2_CLIENT_SECRET`). */
  readonly oauth2ClientSecret?: string;
  /** A file holding the client secret (`SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE`), read at every fetch; wins over the secret. */
  readonly oauth2ClientSecretFile?: string;
  /** The scope sent with the grant (`SNODRA_SERVER_OAUTH2_SCOPE`), space-separated. */
  readonly oauth2Scope?: string;
  /** PEM CA certificates trusted for the token endpoint, beside the system's (`SNODRA_SERVER_OAUTH2_CA`). */
  readonly oauth2Ca?: string;
  /** TLS towards the hub (`SNODRA_SERVER_TLS`); false by default, and a client certificate implies it. */
  readonly tls?: boolean;
  /** PEM CA certificates that sign the hub's certificate (`SNODRA_SERVER_TLS_CA`); needs `tls`. */
  readonly tlsCa?: string;
  /** The name the hub's certificate must carry, also sent as SNI (`SNODRA_SERVER_TLS_SERVER_NAME`); needs `tls`. */
  readonly tlsServerName?: string;
  /** A client certificate (mutual TLS, `SNODRA_SERVER_TLS_CLIENT_CERT`): it is the credential, so no token is sent. */
  readonly clientCert?: string;
  /** The client certificate's private key (`SNODRA_SERVER_TLS_CLIENT_KEY`). */
  readonly clientKey?: string;
  /**
   * The issuer's signing keys (`SNODRA_JWKS_URL`): every forwarded token is verified against them
   * (RS256, the issuer and the expiry) before a handler runs. Without it no token is an identity.
   */
  readonly jwksUrl?: string;
  /** The `iss` a forwarded token must carry (`SNODRA_ISSUER`); required with `jwksUrl`. */
  readonly issuer?: string;
  /**
   * Where a forwarded token's roles are (`SNODRA_SECURITY_ROLES_CLAIM`): a dotted path to a list of
   * strings (`realm_access.roles`, `groups`) or `scope` for the space-separated scopes. `roles` by
   * default.
   */
  readonly rolesClaim?: string;
  /**
   * Whether a request sent while another is handled carries that request's `authorization` header
   * on (`SNODRA_FORWARD_JWT`, true by default), so a downstream handler acts for the same user.
   */
  readonly forwardJwt?: boolean;
  /** The event store's source a service's events go to (`SNODRA_EVENTS_SOURCE`, `snodra.events`). */
  readonly eventsSource?: string;
  /**
   * The prefix of every processor's subscription name, `<prefix>.<processor>`
   * (`SNODRA_EVENTS_SUBSCRIPTION_PREFIX`); the service name when absent.
   */
  readonly subscriptionPrefix?: string;
  /** Run this instance's outbox relay (`SNODRA_OUTBOX_ENABLED`, true by default). */
  readonly outboxEnabled?: boolean;
  /** The longest wait between two outbox claims (`SNODRA_OUTBOX_POLL_INTERVAL_MS`, 200). */
  readonly outboxPollIntervalMs?: number;
  /** The most outbox entries one claim returns (`SNODRA_OUTBOX_BATCH_SIZE`, 100). */
  readonly outboxBatchSize?: number;
  /** The sends of one outbox entry in all before it is given up (`SNODRA_OUTBOX_MAX_ATTEMPTS`, 10). */
  readonly outboxMaxAttempts?: number;
  /**
   * How long a claimed outbox batch stays this instance's (`SNODRA_OUTBOX_LEASE_MS`, 120000); it
   * must be longer than the 45 s send timeout.
   */
  readonly outboxLeaseMs?: number;
  /**
   * Prepare the message store's schema at start (`SNODRA_STORE_INIT_SCHEMA`, true by default); off
   * checks it instead.
   */
  readonly storeInitSchema?: boolean;
  /** Read this instance's event processors' subscriptions (`SNODRA_CONSUMER_ENABLED`, true by default). */
  readonly consumerEnabled?: boolean;
  /** The attempts one record's event handlers get in all (`SNODRA_CONSUMER_MAX_ATTEMPTS`, 5). */
  readonly consumerMaxAttempts?: number;
  /**
   * Where a record its processor cannot handle goes (`SNODRA_EVENTS_DEAD_LETTER_MODE`): its
   * message store's dead letters (`collection`, the default), the event store's dead-letter
   * source (`event-store`, which needs `native-dead-letter`), or the log (`log`).
   */
  readonly deadLetterMode?: DeadLetterMode;
  /**
   * How long a letter parked in the message store's dead letters is kept
   * (`SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS`, 30 days = 2592000000 ms); at least 1000 ms.
   */
  readonly deadLetterRetentionMs?: number;
  /** Enable registered sagas (`SNODRA_SAGAS_ENABLED`, true by default). */
  readonly sagasEnabled?: boolean;
}

/** The OAuth2 client-credentials grant after defaults and validation. */
export interface OAuth2Settings {
  readonly tokenUrl: string;
  readonly clientId: string;
  readonly clientSecret: string | undefined;
  readonly clientSecretFile: string | undefined;
  readonly scope: string | undefined;
  readonly caFile: string | undefined;
}

/** What `new App` accepts: every field optional except the service name, checked when built. */
export type AppSettingsInput = Partial<AppSettings>;

/** The settings after defaults and validation, with the gRPC targets the pool dials. */
export interface ResolvedSettings extends SagaNumberSettings {
  readonly service: string;
  readonly instance: string;
  readonly address: string;
  /** The fixed hub targets, as `host:port`; empty for a `dns:///` target or no hub. */
  readonly hubs: readonly string[];
  /** The one `dns:///name:port` target, resolved again every 30 s. */
  readonly dnsTarget: string | undefined;
  readonly hubEnabled: boolean;
  readonly alwaysRouteThroughHub: boolean;
  readonly maxConcurrentHandlers: number;
  readonly reconnectBackoffMinMs: number;
  readonly reconnectBackoffMaxMs: number;
  readonly requestTimeoutMs: number | undefined;
  readonly retry: RetryPolicy | undefined;
  readonly statusIntervalMs: number;
  readonly streamCreditTimeoutMs: number;
  readonly maxSubscriptions: number;
  readonly token: string | undefined;
  readonly tokenFile: string | undefined;
  readonly oauth2: OAuth2Settings | undefined;
  readonly tls: boolean;
  readonly tlsCa: string | undefined;
  readonly tlsServerName: string | undefined;
  readonly clientCert: string | undefined;
  readonly clientKey: string | undefined;
  readonly jwksUrl: string | undefined;
  readonly issuer: string | undefined;
  readonly rolesClaim: string;
  readonly forwardJwt: boolean;
  readonly eventsSource: string;
  readonly subscriptionPrefix: string | undefined;
  readonly outboxEnabled: boolean;
  readonly outboxPollIntervalMs: number;
  readonly outboxBatchSize: number;
  readonly outboxMaxAttempts: number;
  readonly outboxLeaseMs: number;
  readonly storeInitSchema: boolean;
  readonly consumerEnabled: boolean;
  readonly consumerMaxAttempts: number;
  readonly deadLetterMode: DeadLetterMode;
  readonly deadLetterRetentionMs: number;
  readonly sagasEnabled: boolean;
}

/**
 * A URL safe to name in an error: its userinfo, query and fragment are dropped, because any of
 * them may carry a password. An unparseable URL is redacted textually before it is echoed (N-5).
 */
function redactedUrl(value: string): string {
  return value.replace(/(\/\/)[^/?#]*@/, '$1').replace(/[?#].*$/, '');
}

function read(env: NodeJS.ProcessEnv, name: string): string | undefined {
  const value = env[name]?.trim();
  return value === undefined || value === '' ? undefined : value;
}

function envFlag(name: string, value: string): boolean {
  switch (value.toLowerCase()) {
    case 'true':
    case '1':
    case 'yes':
      return true;
    case 'false':
    case '0':
    case 'no':
      return false;
    default:
      throw new ConfigurationError(`${name} must be true or false, got ${JSON.stringify(value)}`);
  }
}

function envUint(name: string, value: string, min: number, max: number): number {
  if (!/^[0-9]+$/.test(value)) {
    throw new ConfigurationError(`${name} must be an integer from ${min} to ${max}, got ${JSON.stringify(value)}`);
  }
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < min || number > max) {
    throw new ConfigurationError(`${name} must be an integer from ${min} to ${max}, got ${JSON.stringify(value)}`);
  }
  return number;
}

/** A decimal number (a float for the retry multiplier), finite and at least `min`. */
function envNumber(name: string, value: string, min: number): number {
  const number = Number(value);
  if (!Number.isFinite(number) || number < min) {
    throw new ConfigurationError(`${name} must be a finite number of at least ${min}, got ${JSON.stringify(value)}`);
  }
  return number;
}

function checkedInt(name: string, value: number, min: number, max: number): number {
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new ConfigurationError(`${name} must be an integer from ${min} to ${max}, got ${String(value)}`);
  }
  return value;
}

/** The dead-letter mode one value names; any other value is refused. */
function deadLetterModeOf(name: string, value: string): DeadLetterMode {
  const mode = typeof value === 'string' ? value.trim().toLowerCase() : value;
  switch (mode) {
    case 'collection':
    case 'event-store':
    case 'log':
      return mode;
    default:
      throw new ConfigurationError(`${name} must be collection, event-store or log, got ${JSON.stringify(value)}`);
  }
}

/**
 * The hub addresses one `SNODRA_SERVER_ADDRESS` names: a comma-separated list of `host:port`
 * targets (a `static://` prefix optional), or one `dns:///name:port` that is resolved again every
 * 30 s. A `dns:///` target is exclusive: a name resolves to every hub behind it, so it cannot be
 * mixed with fixed targets (`protocol.md`, "Several hubs", Addresses).
 */
export interface HubAddresses {
  /** The fixed targets, as `host:port`, in configuration order. */
  readonly targets: readonly string[];
  /** The one `dns:///name:port` target, or undefined for a fixed list. */
  readonly dns: string | undefined;
}

/** One fixed target as `host:port`: `static://` is stripped, another scheme or a bad port refused. */
function fixedTarget(entry: string): string {
  let target = entry;
  if (target.startsWith('static://')) {
    target = target.slice('static://'.length);
  }
  if (target.includes('://')) {
    throw new ConfigurationError(
      `SNODRA_SERVER_ADDRESS ${JSON.stringify(entry)} must be host:port, static://host:port or dns:///name:port`,
    );
  }
  const match = /^(\[[0-9a-fA-F:.]+\]|[A-Za-z0-9._-]+):([0-9]{1,5})$/.exec(target);
  if (match === null) {
    throw new ConfigurationError(`SNODRA_SERVER_ADDRESS ${JSON.stringify(entry)} is not host:port`);
  }
  const port = Number(match[2]);
  if (port < 1 || port > 65535) {
    throw new ConfigurationError(`SNODRA_SERVER_ADDRESS ${JSON.stringify(entry)} has no valid port`);
  }
  return `${match[1]}:${port}`;
}

/** The hub addresses an address string names; a blank string is the default hub. */
export function hubAddresses(address: string): HubAddresses {
  const entries = address
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry !== '');
  if (entries.length === 0) {
    return hubAddresses(DEFAULT_HUB_ADDRESS);
  }
  const dns = entries.filter((entry) => entry.startsWith('dns:///'));
  if (dns.length > 0) {
    if (entries.length > 1) {
      throw new ConfigurationError(
        `SNODRA_SERVER_ADDRESS names a dns:/// target beside ${entries.length - 1} fixed hub address(es): give one dns:///name:port or a list of host:port targets`,
      );
    }
    const entry = dns[0] as string;
    const name = entry.slice('dns:///'.length);
    const match = /^(.+):([0-9]{1,5})$/.exec(name);
    if (match === null) {
      throw new ConfigurationError(`SNODRA_SERVER_ADDRESS ${JSON.stringify(entry)} is not dns:///name:port`);
    }
    const port = Number(match[2]);
    if (port < 1 || port > 65535) {
      throw new ConfigurationError(`SNODRA_SERVER_ADDRESS ${JSON.stringify(entry)} has no valid port`);
    }
    return { targets: [], dns: entry };
  }
  return { targets: entries.map(fixedTarget), dns: undefined };
}

/** Applies the defaults and validates every field; a bad value names the field and its variable. */
export function resolveSettings(input: AppSettingsInput): ResolvedSettings {
  const service = input.service?.trim();
  if (service === undefined || service === '') {
    throw new ConfigurationError('the service name (service, SNODRA_SERVICE_NAME) is required');
  }
  const instance = input.instance?.trim();
  if (input.instance !== undefined && (instance === undefined || instance === '')) {
    throw new ConfigurationError('the instance id (instance, SNODRA_INSTANCE_ID) must not be empty');
  }
  const address = input.address?.trim();
  // An absent address is the default hub; an explicitly blank one is a service with no hub.
  const hubless = input.address !== undefined && address === '';
  const resolvedAddress = hubless ? '' : address === undefined || address === '' ? DEFAULT_HUB_ADDRESS : address;
  const addresses = hubless ? { targets: [] as string[], dns: undefined } : hubAddresses(resolvedAddress);
  const hasHub = addresses.targets.length > 0 || addresses.dns !== undefined;

  const hubEnabled = input.hubEnabled ?? true;
  if (typeof hubEnabled !== 'boolean') {
    throw new ConfigurationError(
      `hubEnabled (SNODRA_SERVER_ENABLED) must be true or false, got ${String(input.hubEnabled)}`,
    );
  }
  const alwaysRouteThroughHub = input.alwaysRouteThroughHub ?? false;
  if (typeof alwaysRouteThroughHub !== 'boolean') {
    throw new ConfigurationError(
      `alwaysRouteThroughHub (SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB) must be true or false, got ${String(input.alwaysRouteThroughHub)}`,
    );
  }
  // The owner's D-29 rule: routing every request through a hub needs a hub, whatever named the
  // setting (the app's field or the environment).
  if (alwaysRouteThroughHub && (!hubEnabled || !hasHub)) {
    throw new ConfigurationError(
      'alwaysRouteThroughHub (SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB) sends every request through a hub, but this app connects to no hub (hubEnabled false, SNODRA_SERVER_ENABLED=false, or no SNODRA_SERVER_ADDRESS): turn one of them off',
    );
  }

  const maxConcurrentHandlers = checkedInt(
    'maxConcurrentHandlers (SNODRA_MAX_CONCURRENT_HANDLERS)',
    input.maxConcurrentHandlers ?? DEFAULT_MAX_CONCURRENT_HANDLERS,
    1,
    UINT32_MAX,
  );
  const reconnectBackoffMinMs = checkedInt(
    'reconnectBackoffMinMs (SNODRA_RECONNECT_BACKOFF_MIN_MS)',
    input.reconnectBackoffMinMs ?? DEFAULT_RECONNECT_BACKOFF_MIN_MS,
    1,
    TIMER_MAX,
  );
  const reconnectBackoffMaxMs = checkedInt(
    'reconnectBackoffMaxMs (SNODRA_RECONNECT_BACKOFF_MAX_MS)',
    input.reconnectBackoffMaxMs ?? DEFAULT_RECONNECT_BACKOFF_MAX_MS,
    1,
    TIMER_MAX,
  );
  if (reconnectBackoffMinMs > reconnectBackoffMaxMs) {
    throw new ConfigurationError(
      `reconnectBackoffMaxMs (SNODRA_RECONNECT_BACKOFF_MAX_MS) must not be below the minimum ${reconnectBackoffMinMs}`,
    );
  }

  const requestTimeoutMs =
    input.requestTimeoutMs === undefined || input.requestTimeoutMs === 0
      ? undefined
      : checkedInt('requestTimeoutMs (SNODRA_SERVER_REQUEST_TIMEOUT_MS)', input.requestTimeoutMs, 1, TIMER_MAX);
  const retry = retryPolicyOf(input.retry, undefined);
  const statusIntervalMs = checkedInt(
    'statusIntervalMs (SNODRA_SERVER_STATUS_INTERVAL_MS)',
    input.statusIntervalMs ?? DEFAULT_STATUS_INTERVAL_MS,
    1,
    TIMER_MAX,
  );
  const streamCreditTimeoutMs = checkedInt(
    'streamCreditTimeoutMs (SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS)',
    input.streamCreditTimeoutMs ?? DEFAULT_STREAM_CREDIT_TIMEOUT_MS,
    1,
    TIMER_MAX,
  );
  const maxSubscriptions = checkedInt(
    'maxSubscriptions (SNODRA_SERVER_MAX_SUBSCRIPTIONS)',
    input.maxSubscriptions ?? DEFAULT_MAX_SUBSCRIPTIONS,
    1,
    UINT32_MAX,
  );

  const token = input.token?.trim() || undefined;
  const tokenFile = input.tokenFile?.trim() || undefined;
  const oauth2 = resolveOAuth2(input, service);
  const clientCert = input.clientCert?.trim() || undefined;
  const clientKey = input.clientKey?.trim() || undefined;
  if ((clientCert === undefined) !== (clientKey === undefined)) {
    throw new ConfigurationError(
      'clientCert (SNODRA_SERVER_TLS_CLIENT_CERT) and clientKey (SNODRA_SERVER_TLS_CLIENT_KEY) go together',
    );
  }
  if (clientCert !== undefined && (token !== undefined || tokenFile !== undefined || oauth2 !== undefined)) {
    throw new ConfigurationError(
      'a client certificate (SNODRA_SERVER_TLS_CLIENT_CERT) is the credential: it cannot be combined with a token or an OAuth2 grant',
    );
  }
  if (oauth2 !== undefined && (token !== undefined || tokenFile !== undefined)) {
    throw new ConfigurationError(
      'an OAuth2 grant (SNODRA_SERVER_OAUTH2_TOKEN_URI) is the credential: it cannot be combined with SNODRA_SERVER_TOKEN or SNODRA_SERVER_TOKEN_FILE',
    );
  }
  let tls = input.tls ?? false;
  if (typeof tls !== 'boolean') {
    throw new ConfigurationError(`tls (SNODRA_SERVER_TLS) must be true or false, got ${String(input.tls)}`);
  }
  if (clientCert !== undefined) {
    if (input.tls === false) {
      throw new ConfigurationError(
        'clientCert (SNODRA_SERVER_TLS_CLIENT_CERT) needs TLS, but tls (SNODRA_SERVER_TLS) is false',
      );
    }
    tls = true;
  }
  const tlsCa = input.tlsCa?.trim() || undefined;
  const tlsServerName = input.tlsServerName?.trim() || undefined;
  if ((tlsCa !== undefined || tlsServerName !== undefined) && !tls) {
    throw new ConfigurationError(
      'tlsCa (SNODRA_SERVER_TLS_CA) and tlsServerName (SNODRA_SERVER_TLS_SERVER_NAME) need tls (SNODRA_SERVER_TLS=true)',
    );
  }

  const jwksUrl = input.jwksUrl?.trim() || undefined;
  const issuer = input.issuer?.trim() || undefined;
  if (jwksUrl !== undefined) {
    let url: URL;
    try {
      url = new URL(jwksUrl);
    } catch {
      throw new ConfigurationError(
        `jwksUrl (SNODRA_JWKS_URL) must be an http:// or https:// URL, got ${JSON.stringify(redactedUrl(jwksUrl))}`,
      );
    }
    if ((url.protocol !== 'http:' && url.protocol !== 'https:') || url.hostname === '') {
      throw new ConfigurationError(
        `jwksUrl (SNODRA_JWKS_URL) must be an http:// or https:// URL, got ${JSON.stringify(redactedUrl(jwksUrl))}`,
      );
    }
    if (url.username !== '' || url.password !== '') {
      throw new ConfigurationError(
        'jwksUrl (SNODRA_JWKS_URL) must carry no userinfo: the credentials of the issuer endpoint are not its URL',
      );
    }
    if (issuer === undefined) {
      throw new ConfigurationError(
        'the issuer (issuer, SNODRA_ISSUER) is required with jwksUrl (SNODRA_JWKS_URL): a token of another issuer is refused',
      );
    }
  }
  const rolesClaim = input.rolesClaim?.trim() || 'roles';
  const forwardJwt = input.forwardJwt ?? true;
  if (typeof forwardJwt !== 'boolean') {
    throw new ConfigurationError(
      `forwardJwt (SNODRA_FORWARD_JWT) must be true or false, got ${String(input.forwardJwt)}`,
    );
  }

  const eventsSource = input.eventsSource?.trim();
  if (input.eventsSource !== undefined && (eventsSource === undefined || eventsSource === '')) {
    throw new ConfigurationError('eventsSource (SNODRA_EVENTS_SOURCE) must not be empty');
  }
  const subscriptionPrefix = input.subscriptionPrefix?.trim();
  if (input.subscriptionPrefix !== undefined && (subscriptionPrefix === undefined || subscriptionPrefix === '')) {
    throw new ConfigurationError(
      'subscriptionPrefix (SNODRA_EVENTS_SUBSCRIPTION_PREFIX) must be a text that is not blank, or absent',
    );
  }
  const outboxEnabled = input.outboxEnabled ?? true;
  if (typeof outboxEnabled !== 'boolean') {
    throw new ConfigurationError(
      `outboxEnabled (SNODRA_OUTBOX_ENABLED) must be true or false, got ${String(input.outboxEnabled)}`,
    );
  }
  const outboxPollIntervalMs = checkedInt(
    'outboxPollIntervalMs (SNODRA_OUTBOX_POLL_INTERVAL_MS)',
    input.outboxPollIntervalMs ?? DEFAULT_OUTBOX_POLL_INTERVAL_MS,
    1,
    TIMER_MAX,
  );
  const outboxBatchSize = checkedInt(
    'outboxBatchSize (SNODRA_OUTBOX_BATCH_SIZE)',
    input.outboxBatchSize ?? DEFAULT_OUTBOX_BATCH_SIZE,
    1,
    UINT32_MAX,
  );
  const outboxMaxAttempts = checkedInt(
    'outboxMaxAttempts (SNODRA_OUTBOX_MAX_ATTEMPTS)',
    input.outboxMaxAttempts ?? DEFAULT_OUTBOX_MAX_ATTEMPTS,
    1,
    UINT32_MAX,
  );
  const outboxLeaseMs = checkedInt(
    'outboxLeaseMs (SNODRA_OUTBOX_LEASE_MS)',
    input.outboxLeaseMs ?? DEFAULT_OUTBOX_LEASE_MS,
    1,
    TIMER_MAX,
  );
  if (outboxLeaseMs <= OUTBOX_SEND_TIMEOUT_MS) {
    throw new ConfigurationError(
      `outboxLeaseMs (SNODRA_OUTBOX_LEASE_MS) must be longer than a send (${OUTBOX_SEND_TIMEOUT_MS / 1000} s), got ${outboxLeaseMs} ms`,
    );
  }
  const storeInitSchema = input.storeInitSchema ?? true;
  if (typeof storeInitSchema !== 'boolean') {
    throw new ConfigurationError(
      `storeInitSchema (SNODRA_STORE_INIT_SCHEMA) must be true or false, got ${String(input.storeInitSchema)}`,
    );
  }
  const consumerEnabled = input.consumerEnabled ?? true;
  if (typeof consumerEnabled !== 'boolean') {
    throw new ConfigurationError(
      `consumerEnabled (SNODRA_CONSUMER_ENABLED) must be true or false, got ${String(input.consumerEnabled)}`,
    );
  }
  const consumerMaxAttempts = checkedInt(
    'consumerMaxAttempts (SNODRA_CONSUMER_MAX_ATTEMPTS)',
    input.consumerMaxAttempts ?? DEFAULT_CONSUMER_MAX_ATTEMPTS,
    1,
    UINT32_MAX,
  );
  const deadLetterMode =
    input.deadLetterMode === undefined
      ? DEFAULT_DEAD_LETTER_MODE
      : deadLetterModeOf('deadLetterMode (SNODRA_EVENTS_DEAD_LETTER_MODE)', input.deadLetterMode);
  const sagasEnabled = input.sagasEnabled ?? true;
  if (typeof sagasEnabled !== 'boolean') {
    throw new ConfigurationError(
      `sagasEnabled (${sagaEnabledVariable}) must be true or false, got ${String(sagasEnabled)}`,
    );
  }
  const deadLetterRetentionMs = input.deadLetterRetentionMs ?? DEFAULT_DEAD_LETTER_RETENTION_MS;
  if (!Number.isSafeInteger(deadLetterRetentionMs) || deadLetterRetentionMs < MIN_DEAD_LETTER_RETENTION_MS) {
    throw new ConfigurationError(
      `deadLetterRetentionMs (SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS) must be a whole number of milliseconds of at least ${MIN_DEAD_LETTER_RETENTION_MS}, got ${String(input.deadLetterRetentionMs)}`,
    );
  }

  return {
    service,
    instance: instance === undefined ? randomUUID() : instance,
    address: resolvedAddress,
    hubs: addresses.targets,
    dnsTarget: addresses.dns,
    hubEnabled,
    alwaysRouteThroughHub,
    maxConcurrentHandlers,
    reconnectBackoffMinMs,
    reconnectBackoffMaxMs,
    requestTimeoutMs,
    retry,
    statusIntervalMs,
    streamCreditTimeoutMs,
    maxSubscriptions,
    token,
    tokenFile,
    oauth2,
    tls,
    tlsCa,
    tlsServerName,
    clientCert,
    clientKey,
    jwksUrl,
    issuer,
    rolesClaim,
    forwardJwt,
    eventsSource: eventsSource ?? DEFAULT_EVENTS_SOURCE,
    subscriptionPrefix,
    outboxEnabled,
    outboxPollIntervalMs,
    outboxBatchSize,
    outboxMaxAttempts,
    outboxLeaseMs,
    storeInitSchema,
    consumerEnabled,
    consumerMaxAttempts,
    deadLetterMode,
    deadLetterRetentionMs,
    sagasEnabled,
    ...sagaNumbers((field, variable, fallback, min, max) =>
      checkedInt(`${field} (${variable})`, input[field] ?? fallback, min, max),
    ),
  };
}

/** The OAuth2 grant, or undefined when no `SNODRA_SERVER_OAUTH2_*` field was given. */
function resolveOAuth2(input: AppSettingsInput, service: string): OAuth2Settings | undefined {
  const tokenUrl = input.oauth2TokenUrl?.trim() || undefined;
  const clientId = input.oauth2ClientId?.trim() || undefined;
  const clientSecret = input.oauth2ClientSecret?.trim() || undefined;
  const clientSecretFile = input.oauth2ClientSecretFile?.trim() || undefined;
  const scope = input.oauth2Scope?.trim() || undefined;
  const caFile = input.oauth2Ca?.trim() || undefined;
  if (
    tokenUrl === undefined &&
    clientId === undefined &&
    clientSecret === undefined &&
    clientSecretFile === undefined &&
    scope === undefined &&
    caFile === undefined
  ) {
    return undefined;
  }
  if (tokenUrl === undefined) {
    throw new ConfigurationError(
      'the SNODRA_SERVER_OAUTH2_* settings need the token endpoint (oauth2TokenUrl, SNODRA_SERVER_OAUTH2_TOKEN_URI)',
    );
  }
  let url: URL;
  try {
    url = new URL(tokenUrl);
  } catch {
    throw new ConfigurationError(
      `oauth2TokenUrl (SNODRA_SERVER_OAUTH2_TOKEN_URI) must be an http:// or https:// URL, got ${JSON.stringify(tokenUrl)}`,
    );
  }
  if ((url.protocol !== 'http:' && url.protocol !== 'https:') || url.hostname === '') {
    throw new ConfigurationError(
      `oauth2TokenUrl (SNODRA_SERVER_OAUTH2_TOKEN_URI) must be an http:// or https:// URL, got ${JSON.stringify(tokenUrl)}`,
    );
  }
  if (clientSecret === undefined && clientSecretFile === undefined) {
    throw new ConfigurationError(
      'the OAuth2 grant needs a client secret: oauth2ClientSecret (SNODRA_SERVER_OAUTH2_CLIENT_SECRET) or oauth2ClientSecretFile (SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE)',
    );
  }
  return {
    tokenUrl,
    clientId: clientId ?? service,
    clientSecret,
    clientSecretFile,
    scope,
    caFile,
  };
}

/**
 * Reads the `SNODRA_*` settings the released libraries read for one hub. A blank variable
 * changes nothing; the returned object has every default materialised, and a field passed to
 * `new App` wins over it. The materialised `instance` is one id, so two `new App(settingsFromEnv())`
 * calls from the same object register as one instance and the hub replaces the first session;
 * call it once per app, or give each app its own `instance`.
 */
export function settingsFromEnv(env: NodeJS.ProcessEnv = process.env): AppSettings {
  const service = read(env, 'SNODRA_SERVICE_NAME');
  const sagasEnabled = read(env, sagaEnabledVariable);
  if (service === undefined) {
    throw new ConfigurationError('the service name (service, SNODRA_SERVICE_NAME) is required');
  }
  const address = read(env, 'SNODRA_SERVER_ADDRESS');
  const enabled = read(env, 'SNODRA_SERVER_ENABLED');
  const alwaysRoute = read(env, 'SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB');
  const maxConcurrent = read(env, 'SNODRA_MAX_CONCURRENT_HANDLERS');
  const backoffMin = read(env, 'SNODRA_RECONNECT_BACKOFF_MIN_MS');
  const backoffMax = read(env, 'SNODRA_RECONNECT_BACKOFF_MAX_MS');
  const requestTimeout = read(env, 'SNODRA_SERVER_REQUEST_TIMEOUT_MS');
  const retryEnabled = read(env, 'SNODRA_SERVER_RETRY_ENABLED');
  const retryMaxAttempts = read(env, 'SNODRA_SERVER_RETRY_MAX_ATTEMPTS');
  const retryInitialBackoff = read(env, 'SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS');
  const retryMultiplier = read(env, 'SNODRA_SERVER_RETRY_MULTIPLIER');
  const retryMaxBackoff = read(env, 'SNODRA_SERVER_RETRY_MAX_BACKOFF_MS');
  const statusInterval = read(env, 'SNODRA_SERVER_STATUS_INTERVAL_MS');
  const streamCreditTimeout = read(env, 'SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS');
  const maxSubscriptions = read(env, 'SNODRA_SERVER_MAX_SUBSCRIPTIONS');
  const tls = read(env, 'SNODRA_SERVER_TLS');
  const forwardJwt = read(env, 'SNODRA_FORWARD_JWT');
  const eventsSource = read(env, 'SNODRA_EVENTS_SOURCE');
  const subscriptionPrefix = read(env, 'SNODRA_EVENTS_SUBSCRIPTION_PREFIX');
  const outboxEnabled = read(env, 'SNODRA_OUTBOX_ENABLED');
  const outboxPollInterval = read(env, 'SNODRA_OUTBOX_POLL_INTERVAL_MS');
  const outboxBatchSize = read(env, 'SNODRA_OUTBOX_BATCH_SIZE');
  const outboxMaxAttempts = read(env, 'SNODRA_OUTBOX_MAX_ATTEMPTS');
  const outboxLease = read(env, 'SNODRA_OUTBOX_LEASE_MS');
  const storeInitSchema = read(env, 'SNODRA_STORE_INIT_SCHEMA');
  const consumerEnabled = read(env, 'SNODRA_CONSUMER_ENABLED');
  const consumerMaxAttempts = read(env, 'SNODRA_CONSUMER_MAX_ATTEMPTS');
  const deadLetterMode = read(env, 'SNODRA_EVENTS_DEAD_LETTER_MODE');
  const deadLetterRetention = read(env, 'SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS');

  // The policy's variables are checked even while retry is off, as the references do; retry
  // itself is opt-in, so an absent or false SNODRA_SERVER_RETRY_ENABLED is no policy at all.
  const retryPolicy = new RetryPolicy({
    ...(retryMaxAttempts === undefined
      ? {}
      : { maxAttempts: envUint('SNODRA_SERVER_RETRY_MAX_ATTEMPTS', retryMaxAttempts, 1, UINT32_MAX) }),
    ...(retryInitialBackoff === undefined
      ? {}
      : {
          initialBackoffMs: envUint('SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS', retryInitialBackoff, 0, TIMER_MAX),
        }),
    ...(retryMultiplier === undefined
      ? {}
      : { multiplier: envNumber('SNODRA_SERVER_RETRY_MULTIPLIER', retryMultiplier, 1) }),
    ...(retryMaxBackoff === undefined
      ? {}
      : { maxBackoffMs: envUint('SNODRA_SERVER_RETRY_MAX_BACKOFF_MS', retryMaxBackoff, 0, TIMER_MAX) }),
  });
  const retryOn = retryEnabled === undefined ? false : envFlag('SNODRA_SERVER_RETRY_ENABLED', retryEnabled);

  const input: AppSettingsInput = {
    service,
    instance: read(env, 'SNODRA_INSTANCE_ID'),
    address: address ?? DEFAULT_HUB_ADDRESS,
    hubEnabled: enabled === undefined ? true : envFlag('SNODRA_SERVER_ENABLED', enabled),
    alwaysRouteThroughHub:
      alwaysRoute === undefined ? false : envFlag('SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB', alwaysRoute),
    maxConcurrentHandlers:
      maxConcurrent === undefined
        ? DEFAULT_MAX_CONCURRENT_HANDLERS
        : envUint('SNODRA_MAX_CONCURRENT_HANDLERS', maxConcurrent, 1, UINT32_MAX),
    reconnectBackoffMinMs:
      backoffMin === undefined
        ? DEFAULT_RECONNECT_BACKOFF_MIN_MS
        : envUint('SNODRA_RECONNECT_BACKOFF_MIN_MS', backoffMin, 1, TIMER_MAX),
    reconnectBackoffMaxMs:
      backoffMax === undefined
        ? DEFAULT_RECONNECT_BACKOFF_MAX_MS
        : envUint('SNODRA_RECONNECT_BACKOFF_MAX_MS', backoffMax, 1, TIMER_MAX),
    requestTimeoutMs:
      requestTimeout === undefined
        ? undefined
        : envUint('SNODRA_SERVER_REQUEST_TIMEOUT_MS', requestTimeout, 0, TIMER_MAX) || undefined,
    retry: retryOn ? retryPolicy : false,
    statusIntervalMs:
      statusInterval === undefined
        ? DEFAULT_STATUS_INTERVAL_MS
        : envUint('SNODRA_SERVER_STATUS_INTERVAL_MS', statusInterval, 1, TIMER_MAX),
    streamCreditTimeoutMs:
      streamCreditTimeout === undefined
        ? DEFAULT_STREAM_CREDIT_TIMEOUT_MS
        : envUint('SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS', streamCreditTimeout, 1, TIMER_MAX),
    maxSubscriptions:
      maxSubscriptions === undefined
        ? DEFAULT_MAX_SUBSCRIPTIONS
        : envUint('SNODRA_SERVER_MAX_SUBSCRIPTIONS', maxSubscriptions, 1, UINT32_MAX),
    token: read(env, 'SNODRA_SERVER_TOKEN'),
    tokenFile: read(env, 'SNODRA_SERVER_TOKEN_FILE'),
    oauth2TokenUrl: read(env, 'SNODRA_SERVER_OAUTH2_TOKEN_URI'),
    oauth2ClientId: read(env, 'SNODRA_SERVER_OAUTH2_CLIENT_ID'),
    oauth2ClientSecret: read(env, 'SNODRA_SERVER_OAUTH2_CLIENT_SECRET'),
    oauth2ClientSecretFile: read(env, 'SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE'),
    oauth2Scope: read(env, 'SNODRA_SERVER_OAUTH2_SCOPE'),
    oauth2Ca: read(env, 'SNODRA_SERVER_OAUTH2_CA'),
    tls: tls === undefined ? undefined : envFlag('SNODRA_SERVER_TLS', tls),
    tlsCa: read(env, 'SNODRA_SERVER_TLS_CA'),
    tlsServerName: read(env, 'SNODRA_SERVER_TLS_SERVER_NAME'),
    clientCert: read(env, 'SNODRA_SERVER_TLS_CLIENT_CERT'),
    clientKey: read(env, 'SNODRA_SERVER_TLS_CLIENT_KEY'),
    jwksUrl: read(env, 'SNODRA_JWKS_URL'),
    issuer: read(env, 'SNODRA_ISSUER'),
    rolesClaim: read(env, 'SNODRA_SECURITY_ROLES_CLAIM'),
    forwardJwt: forwardJwt === undefined ? true : envFlag('SNODRA_FORWARD_JWT', forwardJwt),
    eventsSource,
    subscriptionPrefix,
    outboxEnabled: outboxEnabled === undefined ? true : envFlag('SNODRA_OUTBOX_ENABLED', outboxEnabled),
    outboxPollIntervalMs:
      outboxPollInterval === undefined
        ? DEFAULT_OUTBOX_POLL_INTERVAL_MS
        : envUint('SNODRA_OUTBOX_POLL_INTERVAL_MS', outboxPollInterval, 1, TIMER_MAX),
    outboxBatchSize:
      outboxBatchSize === undefined
        ? DEFAULT_OUTBOX_BATCH_SIZE
        : envUint('SNODRA_OUTBOX_BATCH_SIZE', outboxBatchSize, 1, UINT32_MAX),
    outboxMaxAttempts:
      outboxMaxAttempts === undefined
        ? DEFAULT_OUTBOX_MAX_ATTEMPTS
        : envUint('SNODRA_OUTBOX_MAX_ATTEMPTS', outboxMaxAttempts, 1, UINT32_MAX),
    outboxLeaseMs:
      outboxLease === undefined
        ? DEFAULT_OUTBOX_LEASE_MS
        : envUint('SNODRA_OUTBOX_LEASE_MS', outboxLease, 1, TIMER_MAX),
    storeInitSchema: storeInitSchema === undefined ? true : envFlag('SNODRA_STORE_INIT_SCHEMA', storeInitSchema),
    consumerEnabled: consumerEnabled === undefined ? true : envFlag('SNODRA_CONSUMER_ENABLED', consumerEnabled),
    consumerMaxAttempts:
      consumerMaxAttempts === undefined
        ? DEFAULT_CONSUMER_MAX_ATTEMPTS
        : envUint('SNODRA_CONSUMER_MAX_ATTEMPTS', consumerMaxAttempts, 1, UINT32_MAX),
    deadLetterMode:
      deadLetterMode === undefined
        ? DEFAULT_DEAD_LETTER_MODE
        : deadLetterModeOf('SNODRA_EVENTS_DEAD_LETTER_MODE', deadLetterMode),
    deadLetterRetentionMs:
      deadLetterRetention === undefined
        ? DEFAULT_DEAD_LETTER_RETENTION_MS
        : envUint(
            'SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS',
            deadLetterRetention,
            MIN_DEAD_LETTER_RETENTION_MS,
            Number.MAX_SAFE_INTEGER,
          ),
    sagasEnabled: sagasEnabled === undefined ? true : envFlag(sagaEnabledVariable, sagasEnabled),
    ...sagaNumbers((_field, variable, fallback, min, max) => {
      const value = read(env, variable);
      return value === undefined ? fallback : envUint(variable, value, min, max);
    }),
  };

  const resolved = resolveSettings(input);
  return {
    service: resolved.service,
    instance: resolved.instance,
    address: resolved.address,
    hubEnabled: resolved.hubEnabled,
    alwaysRouteThroughHub: resolved.alwaysRouteThroughHub,
    maxConcurrentHandlers: resolved.maxConcurrentHandlers,
    reconnectBackoffMinMs: resolved.reconnectBackoffMinMs,
    reconnectBackoffMaxMs: resolved.reconnectBackoffMaxMs,
    requestTimeoutMs: resolved.requestTimeoutMs,
    retry: resolved.retry,
    statusIntervalMs: resolved.statusIntervalMs,
    streamCreditTimeoutMs: resolved.streamCreditTimeoutMs,
    maxSubscriptions: resolved.maxSubscriptions,
    token: resolved.token,
    tokenFile: resolved.tokenFile,
    oauth2TokenUrl: resolved.oauth2?.tokenUrl,
    oauth2ClientId: resolved.oauth2?.clientId,
    oauth2ClientSecret: resolved.oauth2?.clientSecret,
    oauth2ClientSecretFile: resolved.oauth2?.clientSecretFile,
    oauth2Scope: resolved.oauth2?.scope,
    oauth2Ca: resolved.oauth2?.caFile,
    tls: resolved.tls,
    tlsCa: resolved.tlsCa,
    tlsServerName: resolved.tlsServerName,
    clientCert: resolved.clientCert,
    clientKey: resolved.clientKey,
    jwksUrl: resolved.jwksUrl,
    issuer: resolved.issuer,
    rolesClaim: resolved.rolesClaim,
    forwardJwt: resolved.forwardJwt,
    eventsSource: resolved.eventsSource,
    subscriptionPrefix: resolved.subscriptionPrefix,
    outboxEnabled: resolved.outboxEnabled,
    outboxPollIntervalMs: resolved.outboxPollIntervalMs,
    outboxBatchSize: resolved.outboxBatchSize,
    outboxMaxAttempts: resolved.outboxMaxAttempts,
    outboxLeaseMs: resolved.outboxLeaseMs,
    storeInitSchema: resolved.storeInitSchema,
    consumerEnabled: resolved.consumerEnabled,
    consumerMaxAttempts: resolved.consumerMaxAttempts,
    deadLetterMode: resolved.deadLetterMode,
    deadLetterRetentionMs: resolved.deadLetterRetentionMs,
    sagasEnabled: resolved.sagasEnabled,
    ...sagaNumbers((field) => resolved[field]),
  };
}

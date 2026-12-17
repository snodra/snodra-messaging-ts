import { randomUUID } from 'node:crypto';
import {
  envDuration,
  envFlag,
  envInteger,
  envIntegerMap,
  envMap,
  envNumber,
  envValue,
  parseInteger,
  refuseOldNames,
} from './env.js';
import { ConfigurationError } from './errors.js';
import { durationText } from './internal/duration.js';
import { OUTBOX_SEND_TIMEOUT_MS } from './internal/outbox.js';
import { setOwn } from './internal/record.js';
import { RetryPolicy, type RetryPolicyOptions, retryPolicyOf } from './retry.js';

/** The hub a service dials when `SNODRA_SERVER_ADDRESS` is not set. */
export const DEFAULT_HUB_ADDRESS = 'static://snodra-server:7000';

/** `Register.initial_permits` when `SNODRA_SERVER_MAX_CONCURRENT_HANDLERS` is not set. */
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

/** The longest wait between two outbox claims unless `SNODRA_OUTBOX_POLL_INTERVAL_MS` says otherwise. */
export const DEFAULT_OUTBOX_POLL_INTERVAL_MS = 200;

/** The most outbox entries one claim returns unless `SNODRA_OUTBOX_BATCH_SIZE` says otherwise. */
export const DEFAULT_OUTBOX_BATCH_SIZE = 100;

/** The sends of one outbox entry in all unless `SNODRA_OUTBOX_MAX_ATTEMPTS` says otherwise. */
export const DEFAULT_OUTBOX_MAX_ATTEMPTS = 10;

/** How long a claimed outbox batch stays the relay's unless `SNODRA_OUTBOX_LEASE_MS` says otherwise. */
export const DEFAULT_OUTBOX_LEASE_MS = 120_000;

/** The attempts one record's event handlers get in all unless `SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS` says otherwise. */
export const DEFAULT_CONSUMER_MAX_ATTEMPTS = 5;

/** Where a record its processor cannot handle goes (`SNODRA_EVENTS_DEAD_LETTER_MODE`). */
export type DeadLetterMode = 'collection' | 'event-store' | 'log';

/** The dead-letter mode unless `SNODRA_EVENTS_DEAD_LETTER_MODE` names another. */
export const DEFAULT_DEAD_LETTER_MODE: DeadLetterMode = 'collection';

/** How long a parked letter is kept unless `SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS` says otherwise: 30 days. */
export const DEFAULT_DEAD_LETTER_RETENTION_MS = 2_592_000_000;

/** The shortest dead-letter retention, as the references require (`snodra-dlt-*` letters stay parked at least 1 s). */
export const MIN_DEAD_LETTER_RETENTION_MS = 1000;

/** `SNODRA_SERVER_LOAD_FACTOR` when it is not set. */
export const DEFAULT_LOAD_FACTOR = 100;

const INT32_MIN = -2_147_483_648;
const INT32_MAX = 2_147_483_647;
const UINT32_MAX = 0xffffffff;
const TIMER_MAX = 0x7fffffff;

/** The old names every library refuses, each with its replacement (`configuration.md`, Old names). */
export const OLD_NAMES: readonly (readonly [string, string])[] = Object.freeze([
  ['SNODRA_RECONNECT_BACKOFF_MIN_MS', 'SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS'],
  ['SNODRA_RECONNECT_BACKOFF_MAX_MS', 'SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS'],
  ['SNODRA_MAX_CONCURRENT_HANDLERS', 'SNODRA_SERVER_MAX_CONCURRENT_HANDLERS'],
  ['SNODRA_SERVER_TLS', 'SNODRA_SERVER_TLS_ENABLED'],
  ['SNODRA_SERVER_TLS_CA', 'SNODRA_SERVER_TLS_CA_FILE'],
  ['SNODRA_SERVER_TLS_CLIENT_CERT', 'SNODRA_SERVER_TLS_CLIENT_CERT_FILE'],
  ['SNODRA_SERVER_TLS_CLIENT_KEY', 'SNODRA_SERVER_TLS_CLIENT_KEY_FILE'],
  ['SNODRA_SERVER_OAUTH2_CA', 'SNODRA_SERVER_OAUTH2_CA_FILE'],
  ['SNODRA_CONSUMER_ENABLED', 'SNODRA_EVENTS_CONSUMER_ENABLED'],
  ['SNODRA_CONSUMER_MAX_ATTEMPTS', 'SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS'],
  ['SNODRA_FORWARD_JWT', 'SNODRA_SECURITY_FORWARD_JWT'],
  ['SNODRA_KAFKA_BOOTSTRAP', 'SNODRA_KAFKA_BOOTSTRAP_SERVERS'],
  ['SNODRA_STORE_SQL_DRIVER', 'SNODRA_STORE_SQL_DIALECT'],
  ['SNODRA_KAFKA_TOPIC', 'SNODRA_EVENTS_SOURCE'],
  ['SNODRA_KAFKA_DEAD_LETTER_MODE', 'SNODRA_EVENTS_DEAD_LETTER_MODE'],
  ['SNODRA_KAFKA_DEAD_LETTER_RETENTION_MS', 'SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS'],
]);

const sagaIntegerSettings = {
  sagasMaxAttempts: ['SNODRA_SAGAS_MAX_ATTEMPTS', 5, 1, UINT32_MAX],
  sagasRelayMaxAttempts: ['SNODRA_SAGAS_RELAY_MAX_ATTEMPTS', 10, 1, UINT32_MAX],
} as const;

const sagaDurationSettings = {
  sagasRelayPollInterval: ['SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS', 500, 1, TIMER_MAX],
  sagasRelayLease: ['SNODRA_SAGAS_RELAY_LEASE_MS', 30_000, 1, Number.MAX_SAFE_INTEGER],
  sagasRelayInitialBackoff: ['SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS', 1000, 0, Number.MAX_SAFE_INTEGER],
  sagasRelayMaxBackoff: ['SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS', 300_000, 0, Number.MAX_SAFE_INTEGER],
  sagasRelaySendTimeout: ['SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS', 60_000, 1, TIMER_MAX],
  deadlinesPollInterval: ['SNODRA_DEADLINES_POLL_INTERVAL_MS', 1000, 1, TIMER_MAX],
  deadlinesLease: ['SNODRA_DEADLINES_LEASE_MS', 30_000, 1, Number.MAX_SAFE_INTEGER],
  externalCallsLease: ['SNODRA_EXTERNAL_CALLS_LEASE_MS', 300_000, 1, Number.MAX_SAFE_INTEGER],
} as const;

type SagaIntegerField = keyof typeof sagaIntegerSettings;
type SagaDurationField = keyof typeof sagaDurationSettings;
type SagaSettings = Readonly<Record<SagaIntegerField, number>> & Readonly<Record<SagaDurationField, number>>;
const sagaEnabledVariable = 'SNODRA_SAGAS_ENABLED';

function sagaNumbers(input: AppSettingsInput, env?: NodeJS.ProcessEnv): SagaSettings {
  const values = {} as Record<SagaIntegerField | SagaDurationField, number>;
  for (const field of Object.keys(sagaIntegerSettings) as SagaIntegerField[]) {
    const [variable, fallback, min, max] = sagaIntegerSettings[field];
    const fromEnv = env === undefined ? undefined : envInteger(env, variable, min, max);
    values[field] = checkedInt(
      `${field} (${variable})`,
      env !== undefined ? (fromEnv ?? fallback) : (input[field] ?? fallback),
      min,
      max,
    );
  }
  for (const field of Object.keys(sagaDurationSettings) as SagaDurationField[]) {
    const [variable, fallback, min, max] = sagaDurationSettings[field];
    if (env !== undefined) {
      values[field] =
        envDuration(env, variable, {
          min,
          max,
          what: `${field} (${variable}) must be an integer from ${min} to ${max}`,
        }) ?? fallback;
    } else {
      values[field] = checkedInt(`${field} (${variable})`, input[field] ?? fallback, min, max);
    }
  }
  const relayLease = values.sagasRelayLease;
  if (relayLease <= 10) {
    throw new ConfigurationError(
      `sagasRelayLease (SNODRA_SAGAS_RELAY_LEASE_MS) must be longer than the heartbeat floor (10ms), was ${durationText(relayLease)}: the heartbeat renews it every max(lease / 3, 10ms), so a shorter lease would lapse before its first renewal`,
    );
  }
  return values;
}

/**
 * What an `App` registers as and where it connects. A field left out is its default; a field
 * passed to `new App` wins over the value `settingsFromEnv()` read.
 *
 * The field names follow Kotlin's camelCase property names; the `SNODRA_*` variables that feed
 * them are the names every official library reads.
 */
export interface AppSettings extends Partial<SagaSettings> {
  /** `Register.service_name` (`SNODRA_SERVICE_NAME`); required. */
  readonly serviceName: string;
  /** `Register.instance_id` (`SNODRA_INSTANCE_ID`); a fresh UUID by default. */
  readonly instanceId?: string;
  /**
   * The hubs (`SNODRA_SERVER_ADDRESS`): a comma-separated list of `host:port` targets (a
   * `static://` prefix optional), or one `dns:///name:port` resolved again every 30 s. Absent is
   * the default hub; an explicitly blank value means no hub at all.
   */
  readonly hubAddress?: string;
  /** Connect to the hubs (`SNODRA_SERVER_ENABLED`, true by default). Off opens no stream. */
  readonly hubEnabled?: boolean;
  /**
   * Send every command and query through a hub even when this instance handles its type
   * (`SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB`, false by default). It needs a hub: on together with
   * `hubEnabled: false` it is refused when the app is built.
   */
  readonly alwaysRouteThroughHub?: boolean;
  /** Handlers run at once (`SNODRA_SERVER_MAX_CONCURRENT_HANDLERS`, 256 by default): `initial_permits`. */
  readonly maxConcurrentHandlers?: number;
  /** `Register.load_factor` (`SNODRA_SERVER_LOAD_FACTOR`, 100 by default): not negative. */
  readonly loadFactor?: number;
  /** `Register.tags` (`SNODRA_SERVER_TAGS`, `key=value,key=value`). */
  readonly tags?: Readonly<Record<string, string>>;
  /**
   * Default `Request.priority` per message type (`SNODRA_SERVER_PRIORITIES`,
   * `type=n,type=n`); unlisted types send 0. A per-call `priority` wins.
   */
  readonly priorities?: Readonly<Record<string, number>>;
  /** The first reconnect wait (`SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS`, 500 by default). */
  readonly reconnectBackoffMin?: number;
  /** The longest reconnect wait (`SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS`, 5000 by default). */
  readonly reconnectBackoffMax?: number;
  /**
   * The timeout of a call that chose none (`SNODRA_SERVER_REQUEST_TIMEOUT_MS`); 0 or absent
   * leaves the hub's own default.
   */
  readonly requestTimeout?: number;
  /**
   * The retry policy of every call that takes none (`SNODRA_SERVER_RETRY_*`): a `RetryPolicy` (or
   * its options), or `false` for no retry. Retries are opt-in, so the default is none; a call may
   * take its own policy or switch this one off with `SendOptions.retry`.
   */
  readonly retry?: RetryPolicy | RetryPolicyOptions | false;
  /**
   * How often every hub stream gets an `InstanceStatus` (`SNODRA_SERVER_STATUS_INTERVAL_MS`,
   * 5000 by default).
   */
  readonly statusInterval?: number;
  /**
   * How long a streaming handler waits for the caller's credit
   * (`SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS`, 600000 by default). After it the stream ends with
   * `TIMEOUT` `no credit within <ms> ms`, so a hub that forgot the stream cannot hold the handler.
   */
  readonly streamCreditTimeout?: number;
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
  /** PEM CA certificates trusted for the token endpoint, beside the system's (`SNODRA_SERVER_OAUTH2_CA_FILE`). */
  readonly oauth2Ca?: string;
  /** TLS towards the hub (`SNODRA_SERVER_TLS_ENABLED`); false by default, and a client certificate implies it. */
  readonly tls?: boolean;
  /** PEM CA certificates that sign the hub's certificate (`SNODRA_SERVER_TLS_CA_FILE`); needs `tls`. */
  readonly tlsCa?: string;
  /** The name the hub's certificate must carry, also sent as SNI (`SNODRA_SERVER_TLS_SERVER_NAME`); needs `tls`. */
  readonly tlsServerName?: string;
  /** A client certificate (mutual TLS, `SNODRA_SERVER_TLS_CLIENT_CERT_FILE`): it is the credential, so no token is sent. */
  readonly clientCert?: string;
  /** The client certificate's private key (`SNODRA_SERVER_TLS_CLIENT_KEY_FILE`). */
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
   * on (`SNODRA_SECURITY_FORWARD_JWT`, true by default), so a downstream handler acts for the same user.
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
  readonly outboxPollInterval?: number;
  /** The most outbox entries one claim returns (`SNODRA_OUTBOX_BATCH_SIZE`, 100). */
  readonly outboxBatchSize?: number;
  /** The sends of one outbox entry in all before it is given up (`SNODRA_OUTBOX_MAX_ATTEMPTS`, 10). */
  readonly outboxMaxAttempts?: number;
  /**
   * How long a claimed outbox batch stays this instance's (`SNODRA_OUTBOX_LEASE_MS`, 120000); it
   * must be longer than the 45 s send timeout.
   */
  readonly outboxLease?: number;
  /**
   * Prepare the message store's schema at start (`SNODRA_STORE_INIT_SCHEMA`, true by default); off
   * checks it instead.
   */
  readonly storeInitSchema?: boolean;
  /** Read this instance's event processors' subscriptions (`SNODRA_EVENTS_CONSUMER_ENABLED`, true by default). */
  readonly consumerEnabled?: boolean;
  /** The attempts one record's event handlers get in all (`SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS`, 5). */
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
  readonly deadLetterRetention?: number;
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
export interface ResolvedSettings extends SagaSettings {
  readonly serviceName: string;
  readonly instanceId: string;
  readonly hubAddress: string;
  /** The fixed hub targets, as `host:port`; empty for a `dns:///` target or no hub. */
  readonly hubs: readonly string[];
  /** The one `dns:///name:port` target, resolved again every 30 s. */
  readonly dnsTarget: string | undefined;
  readonly hubEnabled: boolean;
  readonly alwaysRouteThroughHub: boolean;
  readonly maxConcurrentHandlers: number;
  readonly loadFactor: number;
  readonly tags: Readonly<Record<string, string>>;
  readonly priorities: Readonly<Record<string, number>>;
  readonly reconnectBackoffMin: number;
  readonly reconnectBackoffMax: number;
  readonly requestTimeout: number | undefined;
  readonly retry: RetryPolicy | undefined;
  readonly statusInterval: number;
  readonly streamCreditTimeout: number;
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
  readonly outboxPollInterval: number;
  readonly outboxBatchSize: number;
  readonly outboxMaxAttempts: number;
  readonly outboxLease: number;
  readonly storeInitSchema: boolean;
  readonly consumerEnabled: boolean;
  readonly consumerMaxAttempts: number;
  readonly deadLetterMode: DeadLetterMode;
  readonly deadLetterRetention: number;
  readonly sagasEnabled: boolean;
}

/**
 * A URL safe to name in an error: its userinfo, query and fragment are dropped, because any of
 * them may carry a password. An unparseable URL is redacted textually before it is echoed (N-5).
 */
function redactedUrl(value: string): string {
  return value.replace(/(\/\/)[^/?#]*@/, '$1').replace(/[?#].*$/, '');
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
    case 'topic':
      throw new ConfigurationError(
        `${name} is ${JSON.stringify(value)}: the old value topic is no longer read, use event-store`,
      );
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
  const targets: string[] = [];
  for (const entry of entries) {
    const target = fixedTarget(entry);
    if (!targets.includes(target)) {
      targets.push(target);
    }
  }
  return { targets, dns: undefined };
}

function tagsOf(name: string, value: unknown): Readonly<Record<string, string>> {
  if (value === undefined) return Object.freeze({});
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new ConfigurationError(`${name} must be a record of string values, got ${String(value)}`);
  }
  const entries: Record<string, string> = {};
  for (const [key, entry] of Object.entries(value as Record<string, unknown>)) {
    if (key.trim() === '') {
      throw new ConfigurationError(`${name} has an entry without a key`);
    }
    if (typeof entry !== 'string') {
      throw new ConfigurationError(`${name} entry ${JSON.stringify(key)} must be a string, got ${String(entry)}`);
    }
    setOwn(entries, key, entry);
  }
  return Object.freeze(entries);
}

function prioritiesOf(name: string, value: unknown): Readonly<Record<string, number>> {
  if (value === undefined) return Object.freeze({});
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new ConfigurationError(`${name} must be a record of integers, got ${String(value)}`);
  }
  const entries: Record<string, number> = {};
  for (const [key, entry] of Object.entries(value as Record<string, unknown>)) {
    if (key.trim() === '') {
      throw new ConfigurationError(`${name} has an entry without a key`);
    }
    if (typeof entry !== 'number' || !Number.isInteger(entry) || entry < INT32_MIN || entry > INT32_MAX) {
      throw new ConfigurationError(
        `${name} entry ${JSON.stringify(key)} must be an integer from ${INT32_MIN} to ${INT32_MAX}, got ${String(entry)}`,
      );
    }
    setOwn(entries, key, entry);
  }
  return Object.freeze(entries);
}

/** Applies the defaults and validates every field; a bad value names the field and its variable. */
export function resolveSettings(input: AppSettingsInput): ResolvedSettings {
  const serviceName = input.serviceName?.trim();
  if (serviceName === undefined || serviceName === '') {
    throw new ConfigurationError('the service name (serviceName, SNODRA_SERVICE_NAME) is required');
  }
  const instanceId = input.instanceId?.trim();
  if (input.instanceId !== undefined && (instanceId === undefined || instanceId === '')) {
    throw new ConfigurationError('the instance id (instanceId, SNODRA_INSTANCE_ID) must not be empty');
  }
  const hubAddress = input.hubAddress?.trim();
  // An absent address is the default hub; an explicitly blank one is a service with no hub.
  const hubless = input.hubAddress !== undefined && hubAddress === '';
  const resolvedAddress = hubless
    ? ''
    : hubAddress === undefined || hubAddress === ''
      ? DEFAULT_HUB_ADDRESS
      : hubAddress;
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
    'maxConcurrentHandlers (SNODRA_SERVER_MAX_CONCURRENT_HANDLERS)',
    input.maxConcurrentHandlers ?? DEFAULT_MAX_CONCURRENT_HANDLERS,
    1,
    UINT32_MAX,
  );
  const loadFactor = checkedInt(
    'loadFactor (SNODRA_SERVER_LOAD_FACTOR)',
    input.loadFactor ?? DEFAULT_LOAD_FACTOR,
    0,
    UINT32_MAX,
  );
  const tags = tagsOf('tags (SNODRA_SERVER_TAGS)', input.tags);
  const priorities = prioritiesOf('priorities (SNODRA_SERVER_PRIORITIES)', input.priorities);
  const reconnectBackoffMin = checkedInt(
    'reconnectBackoffMin (SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS)',
    input.reconnectBackoffMin ?? DEFAULT_RECONNECT_BACKOFF_MIN_MS,
    1,
    TIMER_MAX,
  );
  const reconnectBackoffMax = checkedInt(
    'reconnectBackoffMax (SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS)',
    input.reconnectBackoffMax ?? DEFAULT_RECONNECT_BACKOFF_MAX_MS,
    1,
    TIMER_MAX,
  );
  if (reconnectBackoffMin > reconnectBackoffMax) {
    throw new ConfigurationError(
      `reconnectBackoffMax (SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS) must not be below the minimum ${reconnectBackoffMin}`,
    );
  }

  const requestTimeout =
    input.requestTimeout === undefined || input.requestTimeout === 0
      ? undefined
      : checkedInt('requestTimeout (SNODRA_SERVER_REQUEST_TIMEOUT_MS)', input.requestTimeout, 1, TIMER_MAX);
  const retry = retryPolicyOf(input.retry, undefined);
  const statusInterval = checkedInt(
    'statusInterval (SNODRA_SERVER_STATUS_INTERVAL_MS)',
    input.statusInterval ?? DEFAULT_STATUS_INTERVAL_MS,
    1,
    TIMER_MAX,
  );
  const streamCreditTimeout = checkedInt(
    'streamCreditTimeout (SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS)',
    input.streamCreditTimeout ?? DEFAULT_STREAM_CREDIT_TIMEOUT_MS,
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
  const oauth2 = resolveOAuth2(input, serviceName);
  const clientCert = input.clientCert?.trim() || undefined;
  const clientKey = input.clientKey?.trim() || undefined;
  if ((clientCert === undefined) !== (clientKey === undefined)) {
    throw new ConfigurationError(
      'clientCert (SNODRA_SERVER_TLS_CLIENT_CERT_FILE) and clientKey (SNODRA_SERVER_TLS_CLIENT_KEY_FILE) go together',
    );
  }
  if (clientCert !== undefined && (token !== undefined || tokenFile !== undefined || oauth2 !== undefined)) {
    throw new ConfigurationError(
      'a client certificate (SNODRA_SERVER_TLS_CLIENT_CERT_FILE) is the credential: it cannot be combined with a token or an OAuth2 grant',
    );
  }
  if (oauth2 !== undefined && (token !== undefined || tokenFile !== undefined)) {
    throw new ConfigurationError(
      'an OAuth2 grant (SNODRA_SERVER_OAUTH2_TOKEN_URI) is the credential: it cannot be combined with SNODRA_SERVER_TOKEN or SNODRA_SERVER_TOKEN_FILE',
    );
  }
  let tls = input.tls ?? false;
  if (typeof tls !== 'boolean') {
    throw new ConfigurationError(`tls (SNODRA_SERVER_TLS_ENABLED) must be true or false, got ${String(input.tls)}`);
  }
  if (clientCert !== undefined) {
    if (input.tls === false) {
      throw new ConfigurationError(
        'clientCert (SNODRA_SERVER_TLS_CLIENT_CERT_FILE) needs TLS, but tls (SNODRA_SERVER_TLS_ENABLED) is false',
      );
    }
    tls = true;
  }
  const tlsCa = input.tlsCa?.trim() || undefined;
  const tlsServerName = input.tlsServerName?.trim() || undefined;
  if ((tlsCa !== undefined || tlsServerName !== undefined) && !tls) {
    throw new ConfigurationError(
      'tlsCa (SNODRA_SERVER_TLS_CA_FILE) and tlsServerName (SNODRA_SERVER_TLS_SERVER_NAME) need tls (SNODRA_SERVER_TLS_ENABLED=true)',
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
      `forwardJwt (SNODRA_SECURITY_FORWARD_JWT) must be true or false, got ${String(input.forwardJwt)}`,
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
  const outboxPollInterval = checkedInt(
    'outboxPollInterval (SNODRA_OUTBOX_POLL_INTERVAL_MS)',
    input.outboxPollInterval ?? DEFAULT_OUTBOX_POLL_INTERVAL_MS,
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
  const outboxLease = checkedInt(
    'outboxLease (SNODRA_OUTBOX_LEASE_MS)',
    input.outboxLease ?? DEFAULT_OUTBOX_LEASE_MS,
    1,
    TIMER_MAX,
  );
  if (outboxLease <= OUTBOX_SEND_TIMEOUT_MS) {
    throw new ConfigurationError(
      `outboxLease (SNODRA_OUTBOX_LEASE_MS) must be longer than a send (${durationText(OUTBOX_SEND_TIMEOUT_MS)}), got ${durationText(outboxLease)}`,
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
      `consumerEnabled (SNODRA_EVENTS_CONSUMER_ENABLED) must be true or false, got ${String(input.consumerEnabled)}`,
    );
  }
  const consumerMaxAttempts = checkedInt(
    'consumerMaxAttempts (SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS)',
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
  const deadLetterRetention = input.deadLetterRetention ?? DEFAULT_DEAD_LETTER_RETENTION_MS;
  if (!Number.isSafeInteger(deadLetterRetention) || deadLetterRetention < MIN_DEAD_LETTER_RETENTION_MS) {
    throw new ConfigurationError(
      `deadLetterRetention (SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS) must be a whole number of milliseconds of at least ${MIN_DEAD_LETTER_RETENTION_MS}, got ${String(input.deadLetterRetention)}`,
    );
  }

  return {
    serviceName,
    instanceId: instanceId === undefined ? randomUUID() : instanceId,
    hubAddress: resolvedAddress,
    hubs: addresses.targets,
    dnsTarget: addresses.dns,
    hubEnabled,
    alwaysRouteThroughHub,
    maxConcurrentHandlers,
    loadFactor,
    tags,
    priorities,
    reconnectBackoffMin,
    reconnectBackoffMax,
    requestTimeout,
    retry,
    statusInterval,
    streamCreditTimeout,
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
    outboxPollInterval,
    outboxBatchSize,
    outboxMaxAttempts,
    outboxLease,
    storeInitSchema,
    consumerEnabled,
    consumerMaxAttempts,
    deadLetterMode,
    deadLetterRetention,
    sagasEnabled,
    ...sagaNumbers(input),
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
 * `new App` wins over it. The materialised `instanceId` is one id, so two `new App(settingsFromEnv())`
 * calls from the same object register as one instance and the hub replaces the first session;
 * call it once per app, or give each app its own `instanceId`.
 */
export function settingsFromEnv(env: NodeJS.ProcessEnv = process.env): AppSettings {
  refuseOldNames(env, OLD_NAMES);
  const serviceName = envValue(env, 'SNODRA_SERVICE_NAME');
  if (serviceName === undefined) {
    throw new ConfigurationError('the service name (serviceName, SNODRA_SERVICE_NAME) is required');
  }
  const sagasEnabled = envFlag(env, sagaEnabledVariable);

  // The policy's variables are checked even while retry is off, as the references do; retry
  // itself is opt-in, so an absent or false SNODRA_SERVER_RETRY_ENABLED is no policy at all.
  const retryPolicy = new RetryPolicy({
    ...(envInteger(env, 'SNODRA_SERVER_RETRY_MAX_ATTEMPTS', 1, UINT32_MAX) === undefined
      ? {}
      : { maxAttempts: envInteger(env, 'SNODRA_SERVER_RETRY_MAX_ATTEMPTS', 1, UINT32_MAX) }),
    ...(envDuration(env, 'SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS', { min: 0, max: TIMER_MAX }) === undefined
      ? {}
      : { initialBackoffMs: envDuration(env, 'SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS', { min: 0, max: TIMER_MAX }) }),
    ...(envNumber(env, 'SNODRA_SERVER_RETRY_MULTIPLIER', 1) === undefined
      ? {}
      : { multiplier: envNumber(env, 'SNODRA_SERVER_RETRY_MULTIPLIER', 1) }),
    ...(envDuration(env, 'SNODRA_SERVER_RETRY_MAX_BACKOFF_MS', { min: 0, max: TIMER_MAX }) === undefined
      ? {}
      : { maxBackoffMs: envDuration(env, 'SNODRA_SERVER_RETRY_MAX_BACKOFF_MS', { min: 0, max: TIMER_MAX }) }),
  });
  const retryOn = envFlag(env, 'SNODRA_SERVER_RETRY_ENABLED') ?? false;

  const input: AppSettingsInput = {
    serviceName,
    instanceId: envValue(env, 'SNODRA_INSTANCE_ID'),
    hubAddress: envValue(env, 'SNODRA_SERVER_ADDRESS') ?? DEFAULT_HUB_ADDRESS,
    hubEnabled: envFlag(env, 'SNODRA_SERVER_ENABLED') ?? true,
    alwaysRouteThroughHub: envFlag(env, 'SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB') ?? false,
    maxConcurrentHandlers:
      envInteger(env, 'SNODRA_SERVER_MAX_CONCURRENT_HANDLERS', 1, UINT32_MAX) ?? DEFAULT_MAX_CONCURRENT_HANDLERS,
    loadFactor: envInteger(env, 'SNODRA_SERVER_LOAD_FACTOR', 0, UINT32_MAX) ?? DEFAULT_LOAD_FACTOR,
    tags: envMap(env, 'SNODRA_SERVER_TAGS') ?? {},
    priorities: envIntegerMap(env, 'SNODRA_SERVER_PRIORITIES', INT32_MIN, INT32_MAX) ?? {},
    reconnectBackoffMin:
      envDuration(env, 'SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS', { min: 1, max: TIMER_MAX }) ??
      DEFAULT_RECONNECT_BACKOFF_MIN_MS,
    reconnectBackoffMax:
      envDuration(env, 'SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS', { min: 1, max: TIMER_MAX }) ??
      DEFAULT_RECONNECT_BACKOFF_MAX_MS,
    requestTimeout: envDuration(env, 'SNODRA_SERVER_REQUEST_TIMEOUT_MS', { min: 0, max: TIMER_MAX }) || undefined,
    retry: retryOn ? retryPolicy : false,
    statusInterval:
      envDuration(env, 'SNODRA_SERVER_STATUS_INTERVAL_MS', { min: 1, max: TIMER_MAX }) ?? DEFAULT_STATUS_INTERVAL_MS,
    streamCreditTimeout:
      envDuration(env, 'SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS', { min: 1, max: TIMER_MAX }) ??
      DEFAULT_STREAM_CREDIT_TIMEOUT_MS,
    maxSubscriptions: envInteger(env, 'SNODRA_SERVER_MAX_SUBSCRIPTIONS', 1, UINT32_MAX) ?? DEFAULT_MAX_SUBSCRIPTIONS,
    token: envValue(env, 'SNODRA_SERVER_TOKEN'),
    tokenFile: envValue(env, 'SNODRA_SERVER_TOKEN_FILE'),
    oauth2TokenUrl: envValue(env, 'SNODRA_SERVER_OAUTH2_TOKEN_URI'),
    oauth2ClientId: envValue(env, 'SNODRA_SERVER_OAUTH2_CLIENT_ID'),
    oauth2ClientSecret: envValue(env, 'SNODRA_SERVER_OAUTH2_CLIENT_SECRET'),
    oauth2ClientSecretFile: envValue(env, 'SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE'),
    oauth2Scope: envValue(env, 'SNODRA_SERVER_OAUTH2_SCOPE'),
    oauth2Ca: envValue(env, 'SNODRA_SERVER_OAUTH2_CA_FILE'),
    tls: envFlag(env, 'SNODRA_SERVER_TLS_ENABLED'),
    tlsCa: envValue(env, 'SNODRA_SERVER_TLS_CA_FILE'),
    tlsServerName: envValue(env, 'SNODRA_SERVER_TLS_SERVER_NAME'),
    clientCert: envValue(env, 'SNODRA_SERVER_TLS_CLIENT_CERT_FILE'),
    clientKey: envValue(env, 'SNODRA_SERVER_TLS_CLIENT_KEY_FILE'),
    jwksUrl: envValue(env, 'SNODRA_JWKS_URL'),
    issuer: envValue(env, 'SNODRA_ISSUER'),
    rolesClaim: envValue(env, 'SNODRA_SECURITY_ROLES_CLAIM') ?? 'roles',
    forwardJwt: envFlag(env, 'SNODRA_SECURITY_FORWARD_JWT') ?? true,
    eventsSource: envValue(env, 'SNODRA_EVENTS_SOURCE'),
    subscriptionPrefix: envValue(env, 'SNODRA_EVENTS_SUBSCRIPTION_PREFIX'),
    outboxEnabled: envFlag(env, 'SNODRA_OUTBOX_ENABLED') ?? true,
    outboxPollInterval:
      envDuration(env, 'SNODRA_OUTBOX_POLL_INTERVAL_MS', { min: 1, max: TIMER_MAX }) ?? DEFAULT_OUTBOX_POLL_INTERVAL_MS,
    outboxBatchSize: envInteger(env, 'SNODRA_OUTBOX_BATCH_SIZE', 1, UINT32_MAX) ?? DEFAULT_OUTBOX_BATCH_SIZE,
    outboxMaxAttempts: envInteger(env, 'SNODRA_OUTBOX_MAX_ATTEMPTS', 1, UINT32_MAX) ?? DEFAULT_OUTBOX_MAX_ATTEMPTS,
    outboxLease: envDuration(env, 'SNODRA_OUTBOX_LEASE_MS', { min: 1, max: TIMER_MAX }) ?? DEFAULT_OUTBOX_LEASE_MS,
    storeInitSchema: envFlag(env, 'SNODRA_STORE_INIT_SCHEMA') ?? true,
    consumerEnabled: envFlag(env, 'SNODRA_EVENTS_CONSUMER_ENABLED') ?? true,
    consumerMaxAttempts:
      envInteger(env, 'SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS', 1, UINT32_MAX) ?? DEFAULT_CONSUMER_MAX_ATTEMPTS,
    deadLetterMode:
      envValue(env, 'SNODRA_EVENTS_DEAD_LETTER_MODE') === undefined
        ? DEFAULT_DEAD_LETTER_MODE
        : deadLetterModeOf('SNODRA_EVENTS_DEAD_LETTER_MODE', envValue(env, 'SNODRA_EVENTS_DEAD_LETTER_MODE') as string),
    deadLetterRetention:
      envDuration(env, 'SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS', {
        min: MIN_DEAD_LETTER_RETENTION_MS,
        max: Number.MAX_SAFE_INTEGER,
      }) ?? DEFAULT_DEAD_LETTER_RETENTION_MS,
    sagasEnabled: sagasEnabled ?? true,
  };

  // The saga settings are read from the environment here, not passed through resolveSettings.
  const sagaValues = sagaNumbers({}, env);
  const resolved = resolveSettings({ ...input, ...sagaValues });
  return {
    serviceName: resolved.serviceName,
    instanceId: resolved.instanceId,
    hubAddress: resolved.hubAddress,
    hubEnabled: resolved.hubEnabled,
    alwaysRouteThroughHub: resolved.alwaysRouteThroughHub,
    maxConcurrentHandlers: resolved.maxConcurrentHandlers,
    loadFactor: resolved.loadFactor,
    tags: resolved.tags,
    priorities: resolved.priorities,
    reconnectBackoffMin: resolved.reconnectBackoffMin,
    reconnectBackoffMax: resolved.reconnectBackoffMax,
    requestTimeout: resolved.requestTimeout,
    retry: resolved.retry,
    statusInterval: resolved.statusInterval,
    streamCreditTimeout: resolved.streamCreditTimeout,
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
    outboxPollInterval: resolved.outboxPollInterval,
    outboxBatchSize: resolved.outboxBatchSize,
    outboxMaxAttempts: resolved.outboxMaxAttempts,
    outboxLease: resolved.outboxLease,
    storeInitSchema: resolved.storeInitSchema,
    consumerEnabled: resolved.consumerEnabled,
    consumerMaxAttempts: resolved.consumerMaxAttempts,
    deadLetterMode: resolved.deadLetterMode,
    deadLetterRetention: resolved.deadLetterRetention,
    sagasEnabled: resolved.sagasEnabled,
    ...sagaValues,
  };
}

export { parseInteger };

/** Refuses a store retention that does not outlive the lease it guards (`writing-a-library.md`, Leases and retentions). */
export function checkStoreRetentions(
  settings: ResolvedSettings,
  store: { readonly name: string; retentions?(): import('./store.js').StoreRetentions },
): void {
  const retentions = store.retentions?.();
  if (retentions === undefined) {
    return;
  }
  for (const [retention, lease, retentionName, leaseName] of [
    [
      retentions.externalCalls,
      settings.externalCallsLease,
      'SNODRA_EXTERNAL_CALLS_RETENTION_MS',
      'SNODRA_EXTERNAL_CALLS_LEASE_MS',
    ],
    [
      retentions.sagasDispatch,
      settings.sagasRelayLease,
      'SNODRA_SAGAS_DISPATCH_RETENTION_MS',
      'SNODRA_SAGAS_RELAY_LEASE_MS',
    ],
  ] as const) {
    if (retention > 0 && retention <= lease) {
      throw new ConfigurationError(
        `${retentionName} must be longer than ${leaseName}: ${durationText(retention)} is not longer than ${durationText(lease)}`,
      );
    }
  }
}

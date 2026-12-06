import { randomUUID } from 'node:crypto';
import { ConfigurationError } from './errors.js';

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

const UINT32_MAX = 0xffffffff;
const TIMER_MAX = 0x7fffffff;

/**
 * What an `App` registers as and where it connects. A field left out is its default; a field
 * passed to `new App` wins over the value `settingsFromEnv()` read.
 *
 * The field names are the library's; the `SNODRA_*` variables that feed them are the released
 * libraries' names, so one deployment configures a service of any language the same way.
 */
export interface AppSettings {
  /** `Register.service_name` (`SNODRA_SERVICE_NAME`); required. */
  readonly service: string;
  /** `Register.instance_id` (`SNODRA_INSTANCE_ID`); a fresh UUID by default. */
  readonly instance?: string;
  /**
   * The hub address (`SNODRA_SERVER_ADDRESS`): one `host:port` (`static://` optional) or one
   * `dns:///name:port`. This slice serves one hub per app; several hubs land in a later slice.
   */
  readonly address?: string;
  /** Connect to the hub (`SNODRA_SERVER_ENABLED`, true by default). Off opens no stream. */
  readonly hubEnabled?: boolean;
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
   * How often every hub stream gets an `InstanceStatus` (`SNODRA_SERVER_STATUS_INTERVAL_MS`,
   * 5000 by default). Read and validated now; status reporting lands in a later slice.
   */
  readonly statusIntervalMs?: number;
  /**
   * A static pre-shared token (`SNODRA_SERVER_TOKEN`). Read and kept for the credentials slice;
   * this slice sends no credential.
   */
  readonly token?: string;
  /**
   * A file holding the static token (`SNODRA_SERVER_TOKEN_FILE`); it wins over `token` in the
   * credentials slice. Read and kept here; this slice sends no credential.
   */
  readonly tokenFile?: string;
}

/** What `new App` accepts: every field optional except the service name, checked when built. */
export type AppSettingsInput = Partial<AppSettings>;

/** The settings after defaults and validation, with the gRPC target the dial uses. */
export interface ResolvedSettings {
  readonly service: string;
  readonly instance: string;
  readonly address: string;
  readonly target: string;
  readonly hubEnabled: boolean;
  readonly maxConcurrentHandlers: number;
  readonly reconnectBackoffMinMs: number;
  readonly reconnectBackoffMaxMs: number;
  readonly requestTimeoutMs: number | undefined;
  readonly statusIntervalMs: number;
  readonly token: string | undefined;
  readonly tokenFile: string | undefined;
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

function checkedInt(name: string, value: number, min: number, max: number): number {
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new ConfigurationError(`${name} must be an integer from ${min} to ${max}, got ${String(value)}`);
  }
  return value;
}

/**
 * The gRPC target of one hub address: `host:port` with an optional `static://`, or one
 * `dns:///name:port`. A comma-separated list is refused because this slice serves one hub.
 */
export function hubTarget(address: string): string {
  const entries = address
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry !== '');
  if (entries.length === 0) {
    return hubTarget(DEFAULT_HUB_ADDRESS);
  }
  if (entries.length > 1) {
    throw new ConfigurationError(
      `SNODRA_SERVER_ADDRESS names ${entries.length} hubs: this app serves one hub; several hubs land in a later slice`,
    );
  }
  let entry = entries[0] as string;
  if (entry.startsWith('dns:///')) {
    const name = entry.slice('dns:///'.length);
    const match = /^(.+):([0-9]{1,5})$/.exec(name);
    if (match === null) {
      throw new ConfigurationError(`SNODRA_SERVER_ADDRESS ${JSON.stringify(entry)} is not dns:///name:port`);
    }
    const port = Number(match[2]);
    if (port < 1 || port > 65535) {
      throw new ConfigurationError(`SNODRA_SERVER_ADDRESS ${JSON.stringify(entry)} has no valid port`);
    }
    return entry;
  }
  if (entry.startsWith('static://')) {
    entry = entry.slice('static://'.length);
  }
  if (entry.includes('://')) {
    throw new ConfigurationError(
      `SNODRA_SERVER_ADDRESS ${JSON.stringify(entry)} must be host:port, static://host:port or dns:///name:port`,
    );
  }
  const match = /^(\[[0-9a-fA-F:.]+\]|[A-Za-z0-9._-]+):([0-9]{1,5})$/.exec(entry);
  if (match === null) {
    throw new ConfigurationError(`SNODRA_SERVER_ADDRESS ${JSON.stringify(entry)} is not host:port`);
  }
  const port = Number(match[2]);
  if (port < 1 || port > 65535) {
    throw new ConfigurationError(`SNODRA_SERVER_ADDRESS ${JSON.stringify(entry)} has no valid port`);
  }
  return `${match[1]}:${port}`;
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
  const resolvedAddress = address === undefined || address === '' ? DEFAULT_HUB_ADDRESS : address;
  const target = hubTarget(resolvedAddress);

  const hubEnabled = input.hubEnabled ?? true;
  if (typeof hubEnabled !== 'boolean') {
    throw new ConfigurationError(
      `hubEnabled (SNODRA_SERVER_ENABLED) must be true or false, got ${String(input.hubEnabled)}`,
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
  const statusIntervalMs = checkedInt(
    'statusIntervalMs (SNODRA_SERVER_STATUS_INTERVAL_MS)',
    input.statusIntervalMs ?? DEFAULT_STATUS_INTERVAL_MS,
    1,
    TIMER_MAX,
  );

  return {
    service,
    instance: instance === undefined ? randomUUID() : instance,
    address: resolvedAddress,
    target,
    hubEnabled,
    maxConcurrentHandlers,
    reconnectBackoffMinMs,
    reconnectBackoffMaxMs,
    requestTimeoutMs,
    statusIntervalMs,
    token: input.token?.trim() || undefined,
    tokenFile: input.tokenFile?.trim() || undefined,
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
  if (service === undefined) {
    throw new ConfigurationError('the service name (service, SNODRA_SERVICE_NAME) is required');
  }
  const address = read(env, 'SNODRA_SERVER_ADDRESS');
  const enabled = read(env, 'SNODRA_SERVER_ENABLED');
  const maxConcurrent = read(env, 'SNODRA_MAX_CONCURRENT_HANDLERS');
  const backoffMin = read(env, 'SNODRA_RECONNECT_BACKOFF_MIN_MS');
  const backoffMax = read(env, 'SNODRA_RECONNECT_BACKOFF_MAX_MS');
  const requestTimeout = read(env, 'SNODRA_SERVER_REQUEST_TIMEOUT_MS');
  const statusInterval = read(env, 'SNODRA_SERVER_STATUS_INTERVAL_MS');

  const input: AppSettingsInput = {
    service,
    instance: read(env, 'SNODRA_INSTANCE_ID'),
    address: address ?? DEFAULT_HUB_ADDRESS,
    hubEnabled: enabled === undefined ? true : envFlag('SNODRA_SERVER_ENABLED', enabled),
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
    statusIntervalMs:
      statusInterval === undefined
        ? DEFAULT_STATUS_INTERVAL_MS
        : envUint('SNODRA_SERVER_STATUS_INTERVAL_MS', statusInterval, 1, TIMER_MAX),
    token: read(env, 'SNODRA_SERVER_TOKEN'),
    tokenFile: read(env, 'SNODRA_SERVER_TOKEN_FILE'),
  };

  const resolved = resolveSettings(input);
  return {
    service: resolved.service,
    instance: resolved.instance,
    address: resolved.address,
    hubEnabled: resolved.hubEnabled,
    maxConcurrentHandlers: resolved.maxConcurrentHandlers,
    reconnectBackoffMinMs: resolved.reconnectBackoffMinMs,
    reconnectBackoffMaxMs: resolved.reconnectBackoffMaxMs,
    requestTimeoutMs: resolved.requestTimeoutMs,
    statusIntervalMs: resolved.statusIntervalMs,
    token: resolved.token,
    tokenFile: resolved.tokenFile,
  };
}

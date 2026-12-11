import assert from 'node:assert/strict';
import test from 'node:test';
import { ConfigurationError, settingsFromEnv } from '../dist/index.js';
import { resolveSettings } from '../dist/settings.js';

const sagaNumbers = [
  ['sagaMaxAttempts', 'SNODRA_SAGAS_MAX_ATTEMPTS', 5, 1, 0xffffffff],
  ['sagaRelayPollIntervalMs', 'SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS', 500, 1, 0x7fffffff],
  ['sagaRelayLeaseMs', 'SNODRA_SAGAS_RELAY_LEASE_MS', 30_000, 1, Number.MAX_SAFE_INTEGER],
  ['sagaRelayMaxAttempts', 'SNODRA_SAGAS_RELAY_MAX_ATTEMPTS', 10, 1, 0xffffffff],
  ['sagaRelayInitialBackoffMs', 'SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS', 1000, 0, Number.MAX_SAFE_INTEGER],
  ['sagaRelayMaxBackoffMs', 'SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS', 300_000, 0, Number.MAX_SAFE_INTEGER],
  ['sagaRelaySendTimeoutMs', 'SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS', 60_000, 1, 0x7fffffff],
  ['deadlinePollIntervalMs', 'SNODRA_DEADLINES_POLL_INTERVAL_MS', 1000, 1, 0x7fffffff],
  ['deadlineLeaseMs', 'SNODRA_DEADLINES_LEASE_MS', 30_000, 1, Number.MAX_SAFE_INTEGER],
  ['externalCallLeaseMs', 'SNODRA_EXTERNAL_CALLS_LEASE_MS', 300_000, 1, Number.MAX_SAFE_INTEGER],
];

for (const [field, variable, fallback, min, max] of sagaNumbers) {
  test(`${field} defaults and validates its setting and variable`, () => {
    const fromEnv = (value) => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', [variable]: value })[field];
    const fromInput = (value) => resolveSettings({ service: 'svc', [field]: value })[field];
    assert.equal(fromEnv(undefined), fallback);
    assert.equal(fromEnv('  '), fallback);
    assert.equal(fromInput(undefined), fallback);
    for (const bound of [min, max]) {
      assert.equal(fromEnv(String(bound)), bound);
      assert.equal(fromInput(bound), bound);
    }
    const namesVariable = (error) => error instanceof ConfigurationError && error.message.includes(variable);
    for (const bad of [min - 1, max + 1, 1.5, Infinity, NaN]) {
      assert.throws(() => fromEnv(String(bad)), namesVariable);
      assert.throws(() => fromInput(bad), namesVariable);
    }
  });
}

test('sagasEnabled defaults to true and accepts only a boolean or the usual flag values', () => {
  const flag = 'SNODRA_SAGAS_ENABLED';
  const fromEnv = (value) => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', [flag]: value }).sagasEnabled;
  const fromInput = (value) => resolveSettings({ service: 'svc', sagasEnabled: value }).sagasEnabled;
  assert.equal(fromEnv(undefined), true);
  assert.equal(fromEnv(' YES '), true);
  assert.equal(fromEnv('0'), false);
  assert.equal(fromInput(undefined), true);
  assert.equal(fromInput(false), false);
  const namesFlag = (error) => error instanceof ConfigurationError && error.message.includes(flag);
  assert.throws(() => fromEnv('maybe'), namesFlag);
  assert.throws(() => fromInput('false'), namesFlag);
});

test('reads the released libraries SNODRA_* names with their defaults', () => {
  const settings = settingsFromEnv({ SNODRA_SERVICE_NAME: 'orders-service' });
  assert.equal(settings.service, 'orders-service');
  assert.match(settings.instance ?? '', /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/);
  assert.equal(settings.address, 'static://snodra-server:7000');
  assert.equal(settings.hubEnabled, true);
  assert.equal(settings.maxConcurrentHandlers, 256);
  assert.equal(settings.reconnectBackoffMinMs, 500);
  assert.equal(settings.reconnectBackoffMaxMs, 5000);
  assert.equal(settings.requestTimeoutMs, undefined);
  assert.equal(settings.statusIntervalMs, 5000);
  assert.equal(settings.token, undefined);
  assert.equal(settings.tokenFile, undefined);
  assert.equal(settings.jwksUrl, undefined);
  assert.equal(settings.issuer, undefined);
  assert.equal(settings.rolesClaim, 'roles');
  assert.equal(settings.forwardJwt, true);
  assert.equal(settings.consumerEnabled, true);
  assert.equal(settings.consumerMaxAttempts, 5);
  assert.equal(settings.deadLetterMode, 'collection');
  assert.equal(settings.deadLetterRetentionMs, 2_592_000_000);
});

test('reads every variable this slice knows', () => {
  const settings = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'orders-service',
    SNODRA_INSTANCE_ID: 'instance-1',
    SNODRA_SERVER_ADDRESS: 'static://hub.example:7000',
    SNODRA_SERVER_ENABLED: 'false',
    SNODRA_MAX_CONCURRENT_HANDLERS: '8',
    SNODRA_RECONNECT_BACKOFF_MIN_MS: '100',
    SNODRA_RECONNECT_BACKOFF_MAX_MS: '2000',
    SNODRA_SERVER_REQUEST_TIMEOUT_MS: '1500',
    SNODRA_SERVER_STATUS_INTERVAL_MS: '2500',
    SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS: '9000',
    SNODRA_SERVER_MAX_SUBSCRIPTIONS: '16',
    SNODRA_SERVER_TOKEN: 'static-token',
    SNODRA_SERVER_TOKEN_FILE: '/run/secrets/snodra-token',
    SNODRA_JWKS_URL: 'https://issuer.example/keys',
    SNODRA_ISSUER: 'https://issuer.example/',
    SNODRA_SECURITY_ROLES_CLAIM: 'realm_access.roles',
    SNODRA_FORWARD_JWT: 'false',
    SNODRA_CONSUMER_ENABLED: 'false',
    SNODRA_CONSUMER_MAX_ATTEMPTS: '7',
    SNODRA_EVENTS_DEAD_LETTER_MODE: 'event-store',
    SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS: '3600000',
  });
  assert.deepEqual(
    { ...settings },
    {
      service: 'orders-service',
      instance: 'instance-1',
      address: 'static://hub.example:7000',
      hubEnabled: false,
      alwaysRouteThroughHub: false,
      maxConcurrentHandlers: 8,
      reconnectBackoffMinMs: 100,
      reconnectBackoffMaxMs: 2000,
      requestTimeoutMs: 1500,
      retry: undefined,
      statusIntervalMs: 2500,
      streamCreditTimeoutMs: 9000,
      maxSubscriptions: 16,
      token: 'static-token',
      tokenFile: '/run/secrets/snodra-token',
      oauth2TokenUrl: undefined,
      oauth2ClientId: undefined,
      oauth2ClientSecret: undefined,
      oauth2ClientSecretFile: undefined,
      oauth2Scope: undefined,
      oauth2Ca: undefined,
      tls: false,
      tlsCa: undefined,
      tlsServerName: undefined,
      clientCert: undefined,
      clientKey: undefined,
      jwksUrl: 'https://issuer.example/keys',
      issuer: 'https://issuer.example/',
      rolesClaim: 'realm_access.roles',
      forwardJwt: false,
      eventsSource: 'snodra.events',
      subscriptionPrefix: undefined,
      outboxEnabled: true,
      outboxPollIntervalMs: 200,
      outboxBatchSize: 100,
      outboxMaxAttempts: 10,
      outboxLeaseMs: 120_000,
      storeInitSchema: true,
      consumerEnabled: false,
      consumerMaxAttempts: 7,
      deadLetterMode: 'event-store',
      deadLetterRetentionMs: 3_600_000,
      sagasEnabled: true,
      sagaMaxAttempts: 5,
      sagaRelayPollIntervalMs: 500,
      sagaRelayLeaseMs: 30_000,
      sagaRelayMaxAttempts: 10,
      sagaRelayInitialBackoffMs: 1000,
      sagaRelayMaxBackoffMs: 300_000,
      sagaRelaySendTimeoutMs: 60_000,
      deadlinePollIntervalMs: 1000,
      deadlineLeaseMs: 30_000,
      externalCallLeaseMs: 300_000,
    },
  );
});

test('a blank variable changes nothing and a zero request timeout means none', () => {
  const settings = settingsFromEnv({
    SNODRA_SERVICE_NAME: ' orders-service ',
    SNODRA_INSTANCE_ID: '   ',
    SNODRA_SERVER_ADDRESS: '',
    SNODRA_SERVER_REQUEST_TIMEOUT_MS: '0',
    SNODRA_SERVER_ENABLED: 'YES',
  });
  assert.equal(settings.service, 'orders-service');
  assert.match(settings.instance ?? '', /^[0-9a-f]{8}-/);
  assert.equal(settings.address, 'static://snodra-server:7000');
  assert.equal(settings.requestTimeoutMs, undefined);
  assert.equal(settings.hubEnabled, true);
});

test('the dead-letter mode accepts collection, event-store and log only, and the retention has a floor', () => {
  const base = { SNODRA_SERVICE_NAME: 'svc' };
  for (const mode of ['collection', 'event-store', 'log']) {
    assert.equal(settingsFromEnv({ ...base, SNODRA_EVENTS_DEAD_LETTER_MODE: mode }).deadLetterMode, mode);
  }
  assert.equal(
    settingsFromEnv({ ...base, SNODRA_EVENTS_DEAD_LETTER_MODE: 'EVENT-STORE' }).deadLetterMode,
    'event-store',
  );
  assert.throws(
    () => settingsFromEnv({ ...base, SNODRA_EVENTS_DEAD_LETTER_MODE: 'parking-lot' }),
    (error) => error instanceof ConfigurationError && /SNODRA_EVENTS_DEAD_LETTER_MODE/.test(error.message),
  );
  // The retention is a whole number of milliseconds with a 1000 ms floor, the references' 1 s.
  assert.equal(
    settingsFromEnv({ ...base, SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS: '1000' }).deadLetterRetentionMs,
    1000,
  );
  assert.throws(
    () => settingsFromEnv({ ...base, SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS: '999' }),
    (error) => error instanceof ConfigurationError && /SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ ...base, SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS: 'soon' }),
    (error) => error instanceof ConfigurationError && /SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS/.test(error.message),
  );
});

test('retries are opt-in: SNODRA_SERVER_RETRY_ENABLED builds the policy of SNODRA_SERVER_RETRY_*', () => {
  // Off or absent is no policy at all; on is the reference default.
  assert.equal(settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc' }).retry, undefined);
  assert.equal(settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_RETRY_ENABLED: 'false' }).retry, undefined);
  const on = settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_RETRY_ENABLED: 'true' });
  assert.deepEqual({ ...on.retry }, { maxAttempts: 3, initialBackoffMs: 100, multiplier: 2, maxBackoffMs: 2000 });
  const tuned = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'svc',
    SNODRA_SERVER_RETRY_ENABLED: 'true',
    SNODRA_SERVER_RETRY_MAX_ATTEMPTS: '5',
    SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS: '50',
    SNODRA_SERVER_RETRY_MULTIPLIER: '1.5',
    SNODRA_SERVER_RETRY_MAX_BACKOFF_MS: '400',
  });
  assert.deepEqual({ ...tuned.retry }, { maxAttempts: 5, initialBackoffMs: 50, multiplier: 1.5, maxBackoffMs: 400 });
});

test('the retry variables are checked even while retry is off, naming the variable', () => {
  for (const [name, value] of [
    ['SNODRA_SERVER_RETRY_MAX_ATTEMPTS', '0'],
    ['SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS', 'soon'],
    ['SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS', '-1'],
    ['SNODRA_SERVER_RETRY_MULTIPLIER', '0.5'],
    ['SNODRA_SERVER_RETRY_MULTIPLIER', 'soon'],
    ['SNODRA_SERVER_RETRY_MAX_BACKOFF_MS', '-1'],
  ]) {
    assert.throws(
      () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', [name]: value }),
      (error) => error instanceof ConfigurationError && error.message.includes(name),
      `${name}=${value}`,
    );
  }
});

test('refuses a missing service name, a bad flag and a bad number, naming the variable', () => {
  assert.throws(
    () => settingsFromEnv({}),
    (error) => error instanceof ConfigurationError && /SNODRA_SERVICE_NAME/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_ENABLED: 'maybe' }),
    (error) => error instanceof ConfigurationError && /SNODRA_SERVER_ENABLED/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_MAX_CONCURRENT_HANDLERS: '0' }),
    (error) => error instanceof ConfigurationError && /SNODRA_MAX_CONCURRENT_HANDLERS/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_CONSUMER_ENABLED: 'maybe' }),
    (error) => error instanceof ConfigurationError && /SNODRA_CONSUMER_ENABLED/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_CONSUMER_MAX_ATTEMPTS: '0' }),
    (error) => error instanceof ConfigurationError && /SNODRA_CONSUMER_MAX_ATTEMPTS/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_STATUS_INTERVAL_MS: 'soon' }),
    (error) => error instanceof ConfigurationError && /SNODRA_SERVER_STATUS_INTERVAL_MS/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_EVENTS_DEAD_LETTER_MODE: 'parking-lot' }),
    (error) =>
      error instanceof ConfigurationError &&
      /SNODRA_EVENTS_DEAD_LETTER_MODE/.test(error.message) &&
      /collection, event-store or log/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS: '999' }),
    (error) => error instanceof ConfigurationError && /SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS/.test(error.message),
  );
  assert.throws(
    () =>
      settingsFromEnv({
        SNODRA_SERVICE_NAME: 'svc',
        SNODRA_RECONNECT_BACKOFF_MIN_MS: '2000',
        SNODRA_RECONNECT_BACKOFF_MAX_MS: '1000',
      }),
    (error) => error instanceof ConfigurationError && /SNODRA_RECONNECT_BACKOFF_MAX_MS/.test(error.message),
  );
});

test('accepts a list of hubs and one dns target, and refuses a bad address', () => {
  const listed = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'svc',
    SNODRA_SERVER_ADDRESS: 'one:7000, static://two:7001,[::1]:7002',
  });
  assert.equal(listed.address, 'one:7000, static://two:7001,[::1]:7002');
  assert.equal(listed.alwaysRouteThroughHub, false);
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_ADDRESS: 'dns:///hub:7000,other:7000' }),
    (error) => error instanceof ConfigurationError && /dns:\/\/\/ target beside/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_ADDRESS: 'hub-without-port' }),
    (error) => error instanceof ConfigurationError && /host:port/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_ADDRESS: 'ftp://hub:7000' }),
    (error) => error instanceof ConfigurationError && /host:port/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_ADDRESS: 'dns:///hub:99999' }),
    (error) => error instanceof ConfigurationError && /valid port/.test(error.message),
  );
  assert.equal(
    settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_ADDRESS: 'dns:///hub:7000' }).address,
    'dns:///hub:7000',
  );
});

test('reads the always-route-through-hub flag and refuses it without a hub', () => {
  const routed = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'svc',
    SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB: 'true',
  });
  assert.equal(routed.alwaysRouteThroughHub, true);
  assert.throws(
    () =>
      settingsFromEnv({
        SNODRA_SERVICE_NAME: 'svc',
        SNODRA_SERVER_ENABLED: 'false',
        SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB: 'true',
      }),
    (error) =>
      error instanceof ConfigurationError &&
      /SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB/.test(error.message) &&
      /SNODRA_SERVER_ENABLED/.test(error.message),
  );
  assert.throws(
    () =>
      settingsFromEnv({
        SNODRA_SERVICE_NAME: 'svc',
        SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB: 'sometimes',
      }),
    (error) => error instanceof ConfigurationError && /SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB/.test(error.message),
  );
});

test('reads the OAuth2, TLS and client-certificate settings', () => {
  const settings = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'orders-service',
    SNODRA_SERVER_OAUTH2_TOKEN_URI: 'https://idp.test/token',
    SNODRA_SERVER_OAUTH2_CLIENT_SECRET: 's3cret',
    SNODRA_SERVER_OAUTH2_SCOPE: 'hub',
    SNODRA_SERVER_TLS: 'true',
    SNODRA_SERVER_TLS_CA: '/run/ca.pem',
    SNODRA_SERVER_TLS_SERVER_NAME: 'hub.test',
  });
  assert.equal(settings.oauth2TokenUrl, 'https://idp.test/token');
  assert.equal(settings.oauth2ClientId, 'orders-service'); // the default
  assert.equal(settings.oauth2ClientSecret, 's3cret');
  assert.equal(settings.oauth2Scope, 'hub');
  assert.equal(settings.tls, true);
  assert.equal(settings.tlsCa, '/run/ca.pem');
  assert.equal(settings.tlsServerName, 'hub.test');

  const mutual = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'orders-service',
    SNODRA_SERVER_TLS_CLIENT_CERT: '/run/client.pem',
    SNODRA_SERVER_TLS_CLIENT_KEY: '/run/client.key',
  });
  assert.equal(mutual.tls, true); // a client certificate implies TLS
  assert.equal(mutual.clientCert, '/run/client.pem');
  assert.equal(mutual.clientKey, '/run/client.key');
});

test('refuses the credential and TLS combinations the references refuse', () => {
  const base = { SNODRA_SERVICE_NAME: 'svc' };
  const refused = (environment, pattern) =>
    assert.throws(
      () => settingsFromEnv({ ...base, ...environment }),
      (error) => error instanceof ConfigurationError && pattern.test(error.message),
    );

  refused({ SNODRA_SERVER_OAUTH2_CLIENT_ID: 'c' }, /SNODRA_SERVER_OAUTH2_TOKEN_URI/);
  refused(
    { SNODRA_SERVER_OAUTH2_TOKEN_URI: 'ftp://idp.test/token', SNODRA_SERVER_OAUTH2_CLIENT_SECRET: 's' },
    /http:\/\/ or https:\/\//,
  );
  refused({ SNODRA_SERVER_OAUTH2_TOKEN_URI: 'https://idp.test/token' }, /client secret/);
  refused(
    {
      SNODRA_SERVER_TOKEN: 't',
      SNODRA_SERVER_OAUTH2_TOKEN_URI: 'https://idp.test/token',
      SNODRA_SERVER_OAUTH2_CLIENT_SECRET: 's',
    },
    /cannot be combined/,
  );
  refused(
    { SNODRA_SERVER_TOKEN: 't', SNODRA_SERVER_TLS_CLIENT_CERT: 'c', SNODRA_SERVER_TLS_CLIENT_KEY: 'k' },
    /cannot be combined/,
  );
  refused({ SNODRA_SERVER_TLS_CLIENT_CERT: 'c' }, /go together/);
  refused({ SNODRA_SERVER_TLS_CLIENT_KEY: 'k' }, /go together/);
  refused(
    { SNODRA_SERVER_TLS: 'false', SNODRA_SERVER_TLS_CLIENT_CERT: 'c', SNODRA_SERVER_TLS_CLIENT_KEY: 'k' },
    /needs TLS/,
  );
  refused({ SNODRA_SERVER_TLS_CA: '/run/ca.pem' }, /SNODRA_SERVER_TLS=true/);
  refused({ SNODRA_SERVER_TLS_SERVER_NAME: 'hub' }, /SNODRA_SERVER_TLS=true/);
  refused({ SNODRA_SERVER_TLS: 'yes please' }, /SNODRA_SERVER_TLS/);
});

test('reads the identity settings and refuses a JWKS without an issuer or with a bad URL', () => {
  const base = { SNODRA_SERVICE_NAME: 'svc' };
  const refused = (environment, pattern) =>
    assert.throws(
      () => settingsFromEnv({ ...base, ...environment }),
      (error) => error instanceof ConfigurationError && pattern.test(error.message),
    );

  refused({ SNODRA_JWKS_URL: 'https://issuer.test/keys' }, /SNODRA_ISSUER/);
  refused({ SNODRA_JWKS_URL: 'issuer.test/keys', SNODRA_ISSUER: 'issuer.test' }, /SNODRA_JWKS_URL/);
  refused({ SNODRA_JWKS_URL: 'ftp://issuer.test/keys', SNODRA_ISSUER: 'issuer.test' }, /SNODRA_JWKS_URL/);
  refused({ SNODRA_JWKS_URL: 'https://user:secret@issuer.test/keys', SNODRA_ISSUER: 'issuer.test' }, /userinfo/);
  refused({ SNODRA_FORWARD_JWT: 'sometimes' }, /SNODRA_FORWARD_JWT/);

  // A blank roles claim is the default, and an issuer alone is harmless.
  const settings = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'svc',
    SNODRA_ISSUER: 'https://issuer.test/',
    SNODRA_SECURITY_ROLES_CLAIM: '   ',
  });
  assert.equal(settings.jwksUrl, undefined);
  assert.equal(settings.issuer, 'https://issuer.test/');
  assert.equal(settings.rolesClaim, 'roles');
  assert.equal(settings.forwardJwt, true);
});

test('a jwksUrl with credentials is never echoed into the error', () => {
  for (const jwksUrl of [
    'https://user:hunter2@host/jwks', // parses; the userinfo is refused
    'https://user:hunter2@', // does not parse; the message names the redacted URL
    'https://user:hunter2@host/jwks?client_secret=hunter2', // userinfo and query credentials
    'https://user:hunter2@?client_secret=hunter2', // neither parses nor has a host
  ]) {
    assert.throws(
      () =>
        settingsFromEnv({
          SNODRA_SERVICE_NAME: 'svc',
          SNODRA_JWKS_URL: jwksUrl,
          SNODRA_ISSUER: 'https://issuer.test/',
        }),
      (error) =>
        error instanceof ConfigurationError &&
        /SNODRA_JWKS_URL/.test(error.message) &&
        !error.message.includes('hunter2') &&
        !error.message.includes('user:'),
      jwksUrl,
    );
  }
});

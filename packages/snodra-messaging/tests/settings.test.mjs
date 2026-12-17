import assert from 'node:assert/strict';
import test from 'node:test';
import { ConfigurationError, parseNumber, settingsFromEnv } from '../dist/index.js';
import { OLD_NAMES, resolveSettings } from '../dist/settings.js';

const sagaNumbers = [
  ['sagasMaxAttempts', 'SNODRA_SAGAS_MAX_ATTEMPTS', 5, 1, 0xffffffff],
  ['sagasRelayPollInterval', 'SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS', 500, 1, 0x7fffffff],
  ['sagasRelayLease', 'SNODRA_SAGAS_RELAY_LEASE_MS', 30_000, 11, Number.MAX_SAFE_INTEGER],
  ['sagasRelayMaxAttempts', 'SNODRA_SAGAS_RELAY_MAX_ATTEMPTS', 10, 1, 0xffffffff],
  ['sagasRelayInitialBackoff', 'SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS', 1000, 0, Number.MAX_SAFE_INTEGER],
  ['sagasRelayMaxBackoff', 'SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS', 300_000, 0, Number.MAX_SAFE_INTEGER],
  ['sagasRelaySendTimeout', 'SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS', 60_000, 1, 0x7fffffff],
  ['deadlinesPollInterval', 'SNODRA_DEADLINES_POLL_INTERVAL_MS', 1000, 1, 0x7fffffff],
  ['deadlinesLease', 'SNODRA_DEADLINES_LEASE_MS', 30_000, 1, Number.MAX_SAFE_INTEGER],
  ['externalCallsLease', 'SNODRA_EXTERNAL_CALLS_LEASE_MS', 300_000, 1, Number.MAX_SAFE_INTEGER],
];

for (const [field, variable, fallback, min, max] of sagaNumbers) {
  test(`${field} defaults and validates its setting and variable`, () => {
    const fromEnv = (value) => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', [variable]: value })[field];
    const fromInput = (value) => resolveSettings({ serviceName: 'svc', [field]: value })[field];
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
  const fromInput = (value) => resolveSettings({ serviceName: 'svc', sagasEnabled: value }).sagasEnabled;
  assert.equal(fromEnv(undefined), true);
  assert.equal(fromEnv(' YES '), true);
  assert.equal(fromEnv('0'), false);
  assert.equal(fromInput(undefined), true);
  assert.equal(fromInput(false), false);
  const namesFlag = (error) => error instanceof ConfigurationError && error.message.includes(flag);
  assert.throws(() => fromEnv('maybe'), namesFlag);
  assert.throws(() => fromInput('false'), namesFlag);
});

test('reads the shared SNODRA_* names with their defaults', () => {
  const settings = settingsFromEnv({ SNODRA_SERVICE_NAME: 'orders-service' });
  assert.equal(settings.serviceName, 'orders-service');
  assert.match(settings.instanceId ?? '', /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/);
  assert.equal(settings.hubAddress, 'static://snodra-server:7000');
  assert.equal(settings.hubEnabled, true);
  assert.equal(settings.maxConcurrentHandlers, 256);
  assert.equal(settings.loadFactor, 100);
  assert.deepEqual(settings.tags, {});
  assert.deepEqual(settings.priorities, {});
  assert.equal(settings.reconnectBackoffMin, 500);
  assert.equal(settings.reconnectBackoffMax, 5000);
  assert.equal(settings.requestTimeout, undefined);
  assert.equal(settings.statusInterval, 5000);
  assert.equal(settings.streamCreditTimeout, 600_000);
  assert.equal(settings.token, undefined);
  assert.equal(settings.tokenFile, undefined);
  assert.equal(settings.jwksUrl, undefined);
  assert.equal(settings.issuer, undefined);
  assert.equal(settings.rolesClaim, 'roles');
  assert.equal(settings.forwardJwt, true);
  assert.equal(settings.consumerEnabled, true);
  assert.equal(settings.consumerMaxAttempts, 5);
  assert.equal(settings.deadLetterMode, 'collection');
  assert.equal(settings.deadLetterRetention, 2_592_000_000);
});

test('reads every shared variable with its new name', () => {
  const settings = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'orders-service',
    SNODRA_INSTANCE_ID: 'instance-1',
    SNODRA_SERVER_ADDRESS: 'static://hub.example:7000',
    SNODRA_SERVER_ENABLED: 'false',
    SNODRA_SERVER_MAX_CONCURRENT_HANDLERS: '8',
    SNODRA_SERVER_LOAD_FACTOR: '150',
    SNODRA_SERVER_TAGS: ' zone = eu-1 , tier=gold , ',
    SNODRA_SERVER_PRIORITIES: 'orders.PlaceOrder=5,orders.Cancel=1',
    SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS: '100',
    SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS: '2000',
    SNODRA_SERVER_REQUEST_TIMEOUT_MS: '1500',
    SNODRA_SERVER_STATUS_INTERVAL_MS: '2500',
    SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS: '9000',
    SNODRA_SERVER_MAX_SUBSCRIPTIONS: '16',
    SNODRA_SERVER_TOKEN: 'static-token',
    SNODRA_SERVER_TOKEN_FILE: '/run/secrets/snodra-token',
    SNODRA_JWKS_URL: 'https://issuer.example/keys',
    SNODRA_ISSUER: 'https://issuer.example/',
    SNODRA_SECURITY_ROLES_CLAIM: 'realm_access.roles',
    SNODRA_SECURITY_FORWARD_JWT: 'false',
    SNODRA_EVENTS_CONSUMER_ENABLED: 'false',
    SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS: '7',
    SNODRA_EVENTS_DEAD_LETTER_MODE: 'event-store',
    SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS: '3600000',
  });
  assert.deepEqual(
    { ...settings },
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'static://hub.example:7000',
      hubEnabled: false,
      alwaysRouteThroughHub: false,
      maxConcurrentHandlers: 8,
      loadFactor: 150,
      tags: { zone: 'eu-1', tier: 'gold' },
      priorities: { 'orders.PlaceOrder': 5, 'orders.Cancel': 1 },
      reconnectBackoffMin: 100,
      reconnectBackoffMax: 2000,
      requestTimeout: 1500,
      retry: undefined,
      statusInterval: 2500,
      streamCreditTimeout: 9000,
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
      outboxPollInterval: 200,
      outboxBatchSize: 100,
      outboxMaxAttempts: 10,
      outboxLease: 120_000,
      storeInitSchema: true,
      consumerEnabled: false,
      consumerMaxAttempts: 7,
      deadLetterMode: 'event-store',
      deadLetterRetention: 3_600_000,
      sagasEnabled: true,
      sagasMaxAttempts: 5,
      sagasRelayPollInterval: 500,
      sagasRelayLease: 30_000,
      sagasRelayMaxAttempts: 10,
      sagasRelayInitialBackoff: 1000,
      sagasRelayMaxBackoff: 300_000,
      sagasRelaySendTimeout: 60_000,
      deadlinesPollInterval: 1000,
      deadlinesLease: 30_000,
      externalCallsLease: 300_000,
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
    SNODRA_SERVER_TAGS: '  ',
    SNODRA_SERVER_PRIORITIES: ' ',
  });
  assert.equal(settings.serviceName, 'orders-service');
  assert.match(settings.instanceId ?? '', /^[0-9a-f]{8}-/);
  assert.equal(settings.hubAddress, 'static://snodra-server:7000');
  assert.equal(settings.requestTimeout, undefined);
  assert.equal(settings.hubEnabled, true);
  assert.deepEqual(settings.tags, {});
  assert.deepEqual(settings.priorities, {});
});

test('every old name is refused alone and beside its new name, naming the replacement', () => {
  for (const [oldName, replacement] of OLD_NAMES) {
    for (const environment of [{ [oldName]: 'x' }, { [oldName]: 'x', [replacement]: 'y' }]) {
      assert.throws(
        () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', ...environment }),
        (error) =>
          error instanceof ConfigurationError && error.message.includes(oldName) && error.message.includes(replacement),
        oldName,
      );
    }
  }
  assert.ok(OLD_NAMES.length >= 16);
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_EVENTS_DEAD_LETTER_MODE: 'topic' }),
    (error) =>
      error instanceof ConfigurationError &&
      /SNODRA_EVENTS_DEAD_LETTER_MODE/.test(error.message) &&
      /event-store/.test(error.message),
  );
});

test('a duration takes its _MS form or its unit form, never both even when they agree', () => {
  const base = { SNODRA_SERVICE_NAME: 'svc' };
  for (const [unitName, value, ms] of [
    ['SNODRA_OUTBOX_POLL_INTERVAL', '200ms', 200],
    ['SNODRA_OUTBOX_POLL_INTERVAL', '2s', 2000],
    ['SNODRA_OUTBOX_POLL_INTERVAL', '2m', 120_000],
    ['SNODRA_OUTBOX_POLL_INTERVAL', '2h', 7_200_000],
    ['SNODRA_OUTBOX_POLL_INTERVAL', '2d', 172_800_000],
    ['SNODRA_OUTBOX_POLL_INTERVAL', '250', 250],
    ['SNODRA_SERVER_STATUS_INTERVAL', '5s', 5000],
    ['SNODRA_OUTBOX_LEASE', '2m', 120_000],
    ['SNODRA_EVENTS_DEAD_LETTER_RETENTION', '30d', 2_592_000_000],
    ['SNODRA_SAGAS_RELAY_INITIAL_BACKOFF', '0', 0],
  ]) {
    const parsed = settingsFromEnv({ ...base, [unitName]: value });
    const field = {
      SNODRA_OUTBOX_POLL_INTERVAL: 'outboxPollInterval',
      SNODRA_SERVER_STATUS_INTERVAL: 'statusInterval',
      SNODRA_OUTBOX_LEASE: 'outboxLease',
      SNODRA_EVENTS_DEAD_LETTER_RETENTION: 'deadLetterRetention',
      SNODRA_SAGAS_RELAY_INITIAL_BACKOFF: 'sagasRelayInitialBackoff',
    }[unitName];
    assert.equal(parsed[field], ms, `${unitName}=${value}`);
    assert.equal(settingsFromEnv({ ...base, [`${unitName}_MS`]: String(ms) })[field], ms, `${unitName}_MS=${ms}`);
  }
  for (const [msName, unitName] of [
    ['SNODRA_OUTBOX_POLL_INTERVAL_MS', 'SNODRA_OUTBOX_POLL_INTERVAL'],
    ['SNODRA_OUTBOX_LEASE_MS', 'SNODRA_OUTBOX_LEASE'],
    ['SNODRA_SERVER_REQUEST_TIMEOUT_MS', 'SNODRA_SERVER_REQUEST_TIMEOUT'],
    ['SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS', 'SNODRA_EVENTS_DEAD_LETTER_RETENTION'],
    ['SNODRA_SAGAS_RELAY_LEASE_MS', 'SNODRA_SAGAS_RELAY_LEASE'],
  ]) {
    assert.throws(
      () => settingsFromEnv({ ...base, [msName]: '1000', [unitName]: '1s' }),
      (error) =>
        error instanceof ConfigurationError && error.message.includes(msName) && error.message.includes(unitName),
      `${msName} and ${unitName}`,
    );
  }
  for (const [name, value] of [
    ['SNODRA_OUTBOX_POLL_INTERVAL_MS', '200ms'],
    ['SNODRA_OUTBOX_POLL_INTERVAL', '1.5s'],
    ['SNODRA_OUTBOX_POLL_INTERVAL', 'PT5S'],
    ['SNODRA_OUTBOX_POLL_INTERVAL', '5 s'],
    ['SNODRA_OUTBOX_POLL_INTERVAL', 'soon'],
    ['SNODRA_OUTBOX_POLL_INTERVAL', '99999999999999999999d'],
  ]) {
    assert.throws(
      () => settingsFromEnv({ ...base, [name]: value }),
      (error) =>
        error instanceof ConfigurationError &&
        error.message.includes(name) &&
        error.message.includes(value.replaceAll('"', '')),
      `${name}=${value}`,
    );
  }
});

test('booleans take every shared form in any case, and blank is unset', () => {
  const base = { SNODRA_SERVICE_NAME: 'svc' };
  for (const value of ['true', 'TRUE', 'on', 'ON', 'yes', 'Yes', '1']) {
    assert.equal(settingsFromEnv({ ...base, SNODRA_OUTBOX_ENABLED: value }).outboxEnabled, true, value);
  }
  for (const value of ['false', 'FALSE', 'off', 'OFF', 'no', 'No', '0']) {
    assert.equal(settingsFromEnv({ ...base, SNODRA_OUTBOX_ENABLED: value }).outboxEnabled, false, value);
  }
  assert.equal(settingsFromEnv({ ...base, SNODRA_OUTBOX_ENABLED: '' }).outboxEnabled, true);
  assert.equal(settingsFromEnv({ ...base, SNODRA_SERVER_TLS_ENABLED: '   ' }).tls, false);
  for (const value of ['maybe', '2', 'sure']) {
    assert.throws(
      () => settingsFromEnv({ ...base, SNODRA_OUTBOX_ENABLED: value }),
      (error) =>
        error instanceof ConfigurationError &&
        error.message.includes('SNODRA_OUTBOX_ENABLED') &&
        error.message.includes(value),
    );
  }
});

test('maps keep key case, skip empty entries and refuse bad entries naming the variable', () => {
  const base = { SNODRA_SERVICE_NAME: 'svc' };
  const settings = settingsFromEnv({
    ...base,
    SNODRA_SERVER_TAGS: 'Zone=eu-1,Tier=gold,',
    SNODRA_SERVER_PRIORITIES: 'orders.PlaceOrder=5,orders.Cancel=-1,orders.Pay=0',
  });
  assert.deepEqual(settings.tags, { Zone: 'eu-1', Tier: 'gold' });
  assert.deepEqual(settings.priorities, { 'orders.PlaceOrder': 5, 'orders.Cancel': -1, 'orders.Pay': 0 });
  for (const tags of ['zone', 'zone=a,=b', '=a']) {
    assert.throws(
      () => settingsFromEnv({ ...base, SNODRA_SERVER_TAGS: tags }),
      (error) => error instanceof ConfigurationError && error.message.includes('SNODRA_SERVER_TAGS'),
      tags,
    );
  }
  for (const priorities of ['orders.PlaceOrder=x', 'orders.PlaceOrder=1.5', 'orders.PlaceOrder=2147483648']) {
    assert.throws(
      () => settingsFromEnv({ ...base, SNODRA_SERVER_PRIORITIES: priorities }),
      (error) => error instanceof ConfigurationError && error.message.includes('SNODRA_SERVER_PRIORITIES'),
      priorities,
    );
  }
});

test('loadFactor is not negative and tags and priorities validate in code', () => {
  assert.equal(settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_LOAD_FACTOR: '0' }).loadFactor, 0);
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_LOAD_FACTOR: '-1' }),
    (error) => error instanceof ConfigurationError && error.message.includes('SNODRA_SERVER_LOAD_FACTOR'),
  );
  assert.throws(
    () => resolveSettings({ serviceName: 'svc', loadFactor: -1 }),
    (error) => error instanceof ConfigurationError && error.message.includes('loadFactor'),
  );
  assert.throws(
    () => resolveSettings({ serviceName: 'svc', priorities: { 'orders.PlaceOrder': 1.5 } }),
    (error) => error instanceof ConfigurationError && error.message.includes('priorities'),
  );
  assert.throws(
    () => resolveSettings({ serviceName: 'svc', tags: { '': 'x' } }),
    (error) => error instanceof ConfigurationError && error.message.includes('tags'),
  );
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
  assert.equal(settingsFromEnv({ ...base, SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS: '1000' }).deadLetterRetention, 1000);
  assert.throws(
    () => settingsFromEnv({ ...base, SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS: '999' }),
    (error) =>
      error instanceof ConfigurationError &&
      /SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS/.test(error.message) &&
      /999/.test(error.message),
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
  const unit = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'svc',
    SNODRA_SERVER_RETRY_ENABLED: 'on',
    SNODRA_SERVER_RETRY_INITIAL_BACKOFF: '50ms',
    SNODRA_SERVER_RETRY_MAX_BACKOFF: '2s',
  });
  assert.deepEqual({ ...unit.retry }, { maxAttempts: 3, initialBackoffMs: 50, multiplier: 2, maxBackoffMs: 2000 });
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

test('the retry multiplier takes a decimal number, not a JavaScript numeric literal', () => {
  for (const value of ['0x2', '0b11', '0o7', '2_0', '.5', 'Infinity', 'NaN', '1e']) {
    assert.throws(
      () =>
        settingsFromEnv({
          SNODRA_SERVICE_NAME: 'svc',
          SNODRA_SERVER_RETRY_ENABLED: 'true',
          SNODRA_SERVER_RETRY_MULTIPLIER: value,
        }),
      (error) =>
        error instanceof ConfigurationError &&
        error.message.includes('SNODRA_SERVER_RETRY_MULTIPLIER') &&
        error.message.includes(JSON.stringify(value)),
      value,
    );
  }
  for (const [value, expected] of [
    ['2.0', 2],
    ['+2', 2],
    ['2.', 2],
    ['1e3', 1000],
  ]) {
    assert.equal(
      settingsFromEnv({
        SNODRA_SERVICE_NAME: 'svc',
        SNODRA_SERVER_RETRY_ENABLED: 'true',
        SNODRA_SERVER_RETRY_MULTIPLIER: value,
      }).retry.multiplier,
      expected,
      value,
    );
  }
  assert.equal(
    settingsFromEnv({
      SNODRA_SERVICE_NAME: 'svc',
      SNODRA_SERVER_RETRY_ENABLED: 'true',
      SNODRA_SERVER_RETRY_MULTIPLIER: '   ',
    }).retry.multiplier,
    2,
  );
  for (const value of ['', '0x2', '1e']) {
    assert.throws(
      () => parseNumber('SNODRA_SERVER_RETRY_MULTIPLIER', value, 1),
      (error) => error instanceof ConfigurationError && error.message.includes('SNODRA_SERVER_RETRY_MULTIPLIER'),
      value,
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
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_MAX_CONCURRENT_HANDLERS: '0' }),
    (error) => error instanceof ConfigurationError && /SNODRA_SERVER_MAX_CONCURRENT_HANDLERS/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_EVENTS_CONSUMER_ENABLED: 'maybe' }),
    (error) => error instanceof ConfigurationError && /SNODRA_EVENTS_CONSUMER_ENABLED/.test(error.message),
  );
  assert.throws(
    () => settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS: '0' }),
    (error) => error instanceof ConfigurationError && /SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS/.test(error.message),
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
    () =>
      settingsFromEnv({
        SNODRA_SERVICE_NAME: 'svc',
        SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS: '2000',
        SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS: '1000',
      }),
    (error) => error instanceof ConfigurationError && /SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS/.test(error.message),
  );
});

test('accepts a list of hubs and one dns target, and refuses a bad address', () => {
  const listed = settingsFromEnv({
    SNODRA_SERVICE_NAME: 'svc',
    SNODRA_SERVER_ADDRESS: 'one:7000, static://two:7001,[::1]:7002',
  });
  assert.equal(listed.hubAddress, 'one:7000, static://two:7001,[::1]:7002');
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
    settingsFromEnv({ SNODRA_SERVICE_NAME: 'svc', SNODRA_SERVER_ADDRESS: 'dns:///hub:7000' }).hubAddress,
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
    SNODRA_SERVER_TLS_ENABLED: 'true',
    SNODRA_SERVER_TLS_CA_FILE: '/run/ca.pem',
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
    SNODRA_SERVER_TLS_CLIENT_CERT_FILE: '/run/client.pem',
    SNODRA_SERVER_TLS_CLIENT_KEY_FILE: '/run/client.key',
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
    {
      SNODRA_SERVER_TOKEN: 't',
      SNODRA_SERVER_TLS_CLIENT_CERT_FILE: 'c',
      SNODRA_SERVER_TLS_CLIENT_KEY_FILE: 'k',
    },
    /cannot be combined/,
  );
  refused({ SNODRA_SERVER_TLS_CLIENT_CERT_FILE: 'c' }, /go together/);
  refused({ SNODRA_SERVER_TLS_CLIENT_KEY_FILE: 'k' }, /go together/);
  refused(
    {
      SNODRA_SERVER_TLS_ENABLED: 'false',
      SNODRA_SERVER_TLS_CLIENT_CERT_FILE: 'c',
      SNODRA_SERVER_TLS_CLIENT_KEY_FILE: 'k',
    },
    /needs TLS/,
  );
  refused({ SNODRA_SERVER_TLS_CA_FILE: '/run/ca.pem' }, /SNODRA_SERVER_TLS_ENABLED=true/);
  refused({ SNODRA_SERVER_TLS_SERVER_NAME: 'hub' }, /SNODRA_SERVER_TLS_ENABLED=true/);
  refused({ SNODRA_SERVER_TLS_ENABLED: 'yes please' }, /SNODRA_SERVER_TLS_ENABLED/);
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
  refused({ SNODRA_SECURITY_FORWARD_JWT: 'sometimes' }, /SNODRA_SECURITY_FORWARD_JWT/);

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

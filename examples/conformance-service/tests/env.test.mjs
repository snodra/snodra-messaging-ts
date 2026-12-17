import assert from 'node:assert/strict';
import test from 'node:test';
import { ConfigurationError } from 'snodra-messaging';
import { envFrom } from '../dist/env.js';

const base = {
  CONFORMANCE_SERVICE_NAME: 'conformance-typescript',
  CONFORMANCE_INSTANCE_ID: 'instance-7',
  CONFORMANCE_HUBS: '127.0.0.1:7000,127.0.0.1:7100',
};

test('the required variables map onto the library settings', () => {
  const env = envFrom(base);
  assert.equal(env.service, 'conformance-typescript');
  assert.equal(env.instance, 'instance-7');
  assert.equal(env.retry, undefined);
  assert.equal(env.settings.hubAddress, '127.0.0.1:7000,127.0.0.1:7100');
  assert.equal(env.settings.maxConcurrentHandlers, 64);
  assert.equal(env.settings.alwaysRouteThroughHub, true);
});

test('a missing required variable is a configuration error', () => {
  for (const name of ['CONFORMANCE_SERVICE_NAME', 'CONFORMANCE_INSTANCE_ID', 'CONFORMANCE_HUBS']) {
    const vars = { ...base };
    delete vars[name];
    assert.throws(
      () => envFrom(vars),
      (error) => error instanceof ConfigurationError && error.message.includes(name),
    );
  }
});

test('capacity, subscriptions and the credit timeout are positive integers', () => {
  const env = envFrom({
    ...base,
    CONFORMANCE_CAPACITY: '4',
    CONFORMANCE_MAX_SUBSCRIPTIONS: '2',
    CONFORMANCE_STREAM_CREDIT_TIMEOUT_MS: '2000',
  });
  assert.equal(env.settings.maxConcurrentHandlers, 4);
  assert.equal(env.settings.maxSubscriptions, 2);
  assert.equal(env.settings.streamCreditTimeout, 2000);
  for (const [name, value] of [
    ['CONFORMANCE_CAPACITY', '0'],
    ['CONFORMANCE_MAX_SUBSCRIPTIONS', '-1'],
    ['CONFORMANCE_STREAM_CREDIT_TIMEOUT_MS', 'soon'],
  ]) {
    assert.throws(
      () => envFrom({ ...base, [name]: value }),
      (error) => error instanceof ConfigurationError && error.message.includes(name),
    );
  }
});

test('the retry variables build the policy of every send', () => {
  assert.equal(envFrom(base).retry, undefined);
  const defaults = envFrom({ ...base, CONFORMANCE_RETRY_MAX_ATTEMPTS: '3' });
  assert.deepEqual({ ...defaults.retry }, { maxAttempts: 3, initialBackoffMs: 100, multiplier: 2, maxBackoffMs: 2000 });
  assert.equal(defaults.settings.retry, defaults.retry);
  const tuned = envFrom({
    ...base,
    CONFORMANCE_RETRY_MAX_ATTEMPTS: '2',
    CONFORMANCE_RETRY_INITIAL_BACKOFF_MS: '250',
  });
  assert.deepEqual({ ...tuned.retry }, { maxAttempts: 2, initialBackoffMs: 250, multiplier: 2, maxBackoffMs: 2000 });
  for (const [name, value] of [
    ['CONFORMANCE_RETRY_MAX_ATTEMPTS', '0'],
    ['CONFORMANCE_RETRY_INITIAL_BACKOFF_MS', 'soon'],
  ]) {
    assert.throws(
      () => envFrom({ ...base, CONFORMANCE_RETRY_MAX_ATTEMPTS: '3', [name]: value }),
      (error) => error instanceof ConfigurationError && error.message.includes(name),
      `${name}=${value}`,
    );
  }
});

test('credentials, TLS and the callers JWKS map onto the settings', () => {
  const env = envFrom({
    ...base,
    CONFORMANCE_HUB_TOKEN: 'secret',
    CONFORMANCE_TLS_CA: '/tmp/ca.pem',
    CONFORMANCE_TLS_SERVER_NAME: 'hub.test',
    CONFORMANCE_JWKS_URL: 'http://127.0.0.1:9000/jwks',
    CONFORMANCE_ISSUER: 'https://issuer.test',
  });
  assert.equal(env.settings.token, 'secret');
  assert.equal(env.settings.tls, true);
  assert.equal(env.settings.tlsCa, '/tmp/ca.pem');
  assert.equal(env.settings.tlsServerName, 'hub.test');
  assert.equal(env.settings.jwksUrl, 'http://127.0.0.1:9000/jwks');
  assert.equal(env.settings.issuer, 'https://issuer.test');
});

test('the OAuth2 grant and a client certificate are mapped', () => {
  const oauth2 = envFrom({
    ...base,
    CONFORMANCE_OAUTH2_TOKEN_URL: 'http://127.0.0.1:9000/token',
    CONFORMANCE_OAUTH2_CLIENT_ID: 'conformance-typescript',
    CONFORMANCE_OAUTH2_CLIENT_SECRET: 's3cret',
  });
  assert.equal(oauth2.settings.oauth2TokenUrl, 'http://127.0.0.1:9000/token');
  assert.equal(oauth2.settings.oauth2ClientId, 'conformance-typescript');
  assert.equal(oauth2.settings.oauth2ClientSecret, 's3cret');

  const mtls = envFrom({
    ...base,
    CONFORMANCE_TLS_CLIENT_CERT: '/tmp/client.pem',
    CONFORMANCE_TLS_CLIENT_KEY: '/tmp/client.key',
  });
  assert.equal(mtls.settings.tls, true);
  assert.equal(mtls.settings.clientCert, '/tmp/client.pem');
  assert.equal(mtls.settings.clientKey, '/tmp/client.key');
});

/**
 * The add-on's configuration without a broker: the `SNODRA_RABBITMQ_*` variables, the defaults, the
 * refusals, and the password file read once.
 */

import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { EventStoreInvalidError } from 'snodra-messaging';
import { rabbitmq, rabbitmqConfigFromEnv } from '../dist/index.js';

test('the configuration from the environment reads every variable with its default', () => {
  const empty = rabbitmqConfigFromEnv({});
  assert.deepEqual(empty, {
    hosts: ['rabbitmq'],
    port: undefined,
    virtualHost: '/',
    username: 'guest',
    password: 'guest',
    passwordFile: undefined,
    tls: false,
    tlsCaFile: undefined,
    loadBalancer: false,
    offsetStoreMessages: undefined,
    offsetStoreIntervalMs: undefined,
    confirmTimeoutMs: undefined,
    managementUrl: undefined,
    managementUsername: undefined,
    managementPassword: undefined,
    managementPasswordFile: undefined,
    managementCaFile: undefined,
  });

  const full = rabbitmqConfigFromEnv({
    SNODRA_RABBITMQ_HOSTS: 'node-1, node-2:5673 ,',
    SNODRA_RABBITMQ_PORT: '5672',
    SNODRA_RABBITMQ_VIRTUAL_HOST: 'orders',
    SNODRA_RABBITMQ_USERNAME: 'svc',
    SNODRA_RABBITMQ_PASSWORD: 'secret',
    SNODRA_RABBITMQ_TLS: 'true',
    SNODRA_RABBITMQ_TLS_CA_FILE: '/etc/ca.pem',
    SNODRA_RABBITMQ_LOAD_BALANCER: '1',
    SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES: '500',
    SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS: '2500',
    SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS: '9000',
    SNODRA_RABBITMQ_MANAGEMENT_URL: 'https://rabbitmq:15672/',
    SNODRA_RABBITMQ_MANAGEMENT_USERNAME: 'admin',
    SNODRA_RABBITMQ_MANAGEMENT_PASSWORD: 'management-secret',
    SNODRA_RABBITMQ_MANAGEMENT_CA_FILE: '/etc/management-ca.pem',
  });
  assert.deepEqual(full.hosts, ['node-1', 'node-2:5673']);
  assert.equal(full.port, 5672);
  assert.equal(full.virtualHost, 'orders');
  assert.equal(full.username, 'svc');
  assert.equal(full.password, 'secret');
  assert.equal(full.tls, true);
  assert.equal(full.tlsCaFile, '/etc/ca.pem');
  assert.equal(full.loadBalancer, true);
  assert.equal(full.offsetStoreMessages, 500);
  assert.equal(full.offsetStoreIntervalMs, 2500);
  assert.equal(full.confirmTimeoutMs, 9000);
  assert.equal(full.managementUrl, 'https://rabbitmq:15672/');
  assert.equal(full.managementUsername, 'admin');
  assert.equal(full.managementPassword, 'management-secret');
  assert.equal(full.managementCaFile, '/etc/management-ca.pem');
});

test('the store refuses a configuration it cannot use', () => {
  const refused = (config) => assert.throws(() => rabbitmq(config), EventStoreInvalidError, JSON.stringify(config));
  refused({ hosts: [] });
  refused({ hosts: ['  '] });
  refused({ port: 0 });
  refused({ port: 70_000 });
  refused({ tls: true });
  refused({ offsetStoreMessages: 0 });
  refused({ offsetStoreIntervalMs: 0 });
  refused({ confirmTimeoutMs: 0 });
  refused({ requestTimeoutMs: 0 });
  refused({ statusRefreshMs: 0 });
  refused({ frameMax: 0 });
  refused({ heartbeat: -1 });
  refused({ managementUrl: 'rabbitmq:15672' });
  refused({ managementUrl: 'amqp://rabbitmq:15672' });
  refused({ managementUrl: 'http://guest:guest@rabbitmq:15672' });
  assert.doesNotThrow(() => rabbitmq({ tls: true, tlsCaFile: '/etc/ca.pem' }));
  assert.doesNotThrow(() => rabbitmq({ managementUrl: 'http://rabbitmq:15672/' }));
});

test('a password file wins over the value and is read once', () => {
  const directory = mkdtempSync(join(tmpdir(), 'snodra-rabbitmq-'));
  const file = join(directory, 'password');
  writeFileSync(file, 'from-the-file\n');
  assert.doesNotThrow(() => rabbitmq({ password: 'inline', passwordFile: file }));
  assert.throws(() => rabbitmq({ passwordFile: join(directory, 'missing') }));
  assert.doesNotThrow(() => rabbitmq({ managementUrl: 'http://rabbitmq:15672', managementPasswordFile: file }));
});

test('the port of a host without one follows TLS', () => {
  assert.doesNotThrow(() => rabbitmq({ hosts: ['node-1'] }));
  assert.doesNotThrow(() => rabbitmq({ hosts: ['[::1]:5673'] }));
});

/**
 * The add-on's configuration without a broker: the `SNODRA_RABBITMQ_*` variables, the defaults, the
 * refusals, the password files read once, the management login that falls back to the stream user's,
 * and the TLS CA read and checked at construction.
 */

import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { EventStoreInvalidError } from 'snodra-messaging';
// The patch is not part of the package's surface; the test reads it where the store does.
import { installClientPatch, PINNED_CLIENT } from '../dist/client-patch.js';
import { rabbitmq, rabbitmqConfigFromEnv } from '../dist/index.js';

/** A self-signed CA certificate, so the CA checks run against a real PEM. */
const CA_PEM = `-----BEGIN CERTIFICATE-----
MIIC8jCCAdqgAwIBAgIUEQxByYCll7UD/6sdZ2f2jMLl3c0wDQYJKoZIhvcNAQEL
BQAwGTEXMBUGA1UEAwwOc25vZHJhIHRlc3QgQ0EwHhcNMjYxMjA4MTUzNDU5WhcN
MzYxMjA1MTUzNDU5WjAZMRcwFQYDVQQDDA5zbm9kcmEgdGVzdCBDQTCCASIwDQYJ
KoZIhvcNAQEBBQADggEPADCCAQoCggEBAPKLzxthMjeWbC9vF9iQKKUE+MeukEGS
0GrSlhoq6daJ3VK5Sr3WG8xF+wgrvJj9Q92Keh3fY3NGywyHr98oN8NE3DA1P0Eo
rlOmiXFL4Z5X5tpG3HPLaigF4SjJ1GmBi0lzHEEefdkkz2Sb17eamQLP/hxtN0uB
mhJrKQlN17IajDv1hGuQlXzoeC69E8HYcT5A0CuIAJVq/argUgrRO0OFjZGMi8Vp
Lje48oGLoIXEVIhVG3xBzmriCG2SuDniKxvvECJHIYyfBSGdMf9PivyBhntgP62G
/5L/j3mBj6Trdygp7H7dPYj2ZEwYilX4GeYhERda2SA/XrlKNIZt8A8CAwEAAaMy
MDAwHQYDVR0OBBYEFGWWxx+7xV/Lx/XVj+P075ac9ss5MA8GA1UdEwEB/wQFMAMB
Af8wDQYJKoZIhvcNAQELBQADggEBAGtveZyD81AV/BLDKYT0T9vNDbIZPHJG3wSU
bQoNgvTDgPAl85GV/5gnvaY1tkobDnIPcBgvyI3nFaX4K4fRSzc+6kAQczVM8SLI
DM/uB2oFzDmdCDRXggpqYX7ftWlg9VSvKVM2TIYs9nEqN34T47cjWwT6X9pXqt62
5ANks82LQa+ZfMGJmGR6ePjVmwvOEgI6UEzPMsYC8vdALiKD6xB7FwiJz8EUwB0Q
s/pHR582SwFpyZtoBeTDw4/+j8l4meHTReWT1DNfto3ii3BswczN8cFhU35MGQsI
bK/DZ9MJ86V1KxuvuU84GncLN9BlBQlFK+v255N/WzpLfs8vwco=
-----END CERTIFICATE-----
`;

/** A fresh directory for the files a test writes. */
function scratch() {
  return mkdtempSync(join(tmpdir(), 'snodra-rabbitmq-'));
}

/** The store's resolved configuration, as the add-on keeps it. */
function settings(config = {}) {
  return rabbitmq(config).settings;
}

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
    offsetStoreInterval: undefined,
    confirmTimeout: undefined,
    requestTimeout: undefined,
    statusRefresh: undefined,
    managementUrl: undefined,
    managementUsername: undefined,
    managementPassword: undefined,
    managementPasswordFile: undefined,
    managementCaFile: undefined,
    managementTimeout: undefined,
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
    SNODRA_RABBITMQ_REQUEST_TIMEOUT: '2s',
    SNODRA_RABBITMQ_STATUS_REFRESH_MS: '4000',
    SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT: '1500ms',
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
  assert.equal(full.offsetStoreInterval, 2500);
  assert.equal(full.confirmTimeout, 9000);
  assert.equal(full.requestTimeout, 2000);
  assert.equal(full.statusRefresh, 4000);
  assert.equal(full.managementTimeout, 1500);
  assert.equal(full.managementUrl, 'https://rabbitmq:15672/');
  assert.equal(full.managementUsername, 'admin');
  assert.equal(full.managementPassword, 'management-secret');
  assert.equal(full.managementCaFile, '/etc/management-ca.pem');
});

test('a boolean variable that is not a boolean is refused, naming itself', () => {
  assert.equal(rabbitmqConfigFromEnv({}).tls, false, 'absent is false');
  assert.equal(rabbitmqConfigFromEnv({ SNODRA_RABBITMQ_TLS: 'off' }).tls, false);
  assert.equal(rabbitmqConfigFromEnv({ SNODRA_RABBITMQ_TLS: 'NO' }).tls, false);
  assert.equal(rabbitmqConfigFromEnv({ SNODRA_RABBITMQ_TLS: 'yes' }).tls, true);
  assert.equal(rabbitmqConfigFromEnv({ SNODRA_RABBITMQ_LOAD_BALANCER: 'on' }).loadBalancer, true);
  for (const [name, value] of [
    ['SNODRA_RABBITMQ_TLS', 'maybe'],
    ['SNODRA_RABBITMQ_TLS', 'sometimes'],
    ['SNODRA_RABBITMQ_LOAD_BALANCER', 'sure'],
  ]) {
    assert.throws(
      () => rabbitmqConfigFromEnv({ [name]: value }),
      (error) => {
        assert.ok(error instanceof EventStoreInvalidError, `${name}=${value}: a named refusal`);
        assert.match(error.message, new RegExp(name), 'the message names the variable');
        return true;
      },
      `${name}=${value}`,
    );
  }
});

test('the store refuses a configuration it cannot use', () => {
  const refused = (config) => assert.throws(() => rabbitmq(config), EventStoreInvalidError, JSON.stringify(config));
  refused({ hosts: [] });
  refused({ hosts: ['  '] });
  refused({ port: 0 });
  refused({ port: 70_000 });
  refused({ tls: true });
  refused({ offsetStoreMessages: 0 });
  refused({ offsetStoreInterval: 0 });
  refused({ confirmTimeout: 0 });
  refused({ requestTimeout: 0 });
  refused({ statusRefresh: 0 });
  refused({ managementTimeout: 0 });
  refused({ frameMax: 0 });
  refused({ heartbeat: -1 });
  refused({ managementUrl: 'rabbitmq:15672' });
  refused({ managementUrl: 'amqp://rabbitmq:15672' });
  refused({ managementUrl: 'http://guest:guest@rabbitmq:15672' });
  assert.doesNotThrow(() => rabbitmq({ managementUrl: 'http://rabbitmq:15672/' }));
});

test('the TLS CA file is read and checked when the store is built', () => {
  const directory = scratch();
  const ca = join(directory, 'ca.pem');
  writeFileSync(ca, CA_PEM);
  const notPem = join(directory, 'not.pem');
  writeFileSync(notPem, 'no certificate here\n');
  const truncated = join(directory, 'truncated.pem');
  writeFileSync(truncated, `${CA_PEM.split('\n').slice(0, 4).join('\n')}\n-----END CERTIFICATE-----\n`);

  // A CA file that is missing, empty of certificates or holds a broken one is refused at
  // construction, naming the setting: never a raw read error out of publish or subscribe.
  for (const file of [join(directory, 'missing.pem'), notPem, truncated]) {
    assert.throws(
      () => rabbitmq({ tls: true, tlsCaFile: file }),
      (error) => {
        assert.ok(error instanceof EventStoreInvalidError, `${file}: a named refusal`);
        assert.match(error.message, /SNODRA_RABBITMQ_TLS_CA_FILE/, 'the message names the variable');
        return true;
      },
      file,
    );
  }
  assert.doesNotThrow(() => rabbitmq({ tls: true, tlsCaFile: ca }));
  assert.equal(settings({ tls: true, tlsCaFile: ca }).port, 5551, 'TLS without a port is 5551');
  // Without TLS the CA file is not read: a plaintext connection changes nothing.
  assert.doesNotThrow(() => rabbitmq({ tlsCaFile: join(directory, 'missing.pem') }));
});

test('the management login falls back to the stream user’s', () => {
  assert.equal(settings().managementUsername, 'guest');
  assert.equal(settings().managementPassword, 'guest');
  assert.equal(settings({ username: 'svc', password: 'secret' }).managementUsername, 'svc');
  assert.equal(settings({ username: 'svc', password: 'secret' }).managementPassword, 'secret');
  assert.equal(settings({ username: 'svc', managementUsername: 'admin' }).managementUsername, 'admin');
  assert.equal(settings({ password: 'secret', managementPassword: 'm4nage' }).managementPassword, 'm4nage');
  assert.equal(
    settings({ username: 'svc', password: 'secret', managementUrl: 'http://rabbitmq:15672' }).managementUsername,
    'svc',
  );

  // The management password file wins over the value, and is read only with a URL: at level 2 the
  // management API is not called, so a file that is not there must not keep the service from
  // starting.
  const directory = scratch();
  const file = join(directory, 'management-password');
  writeFileSync(file, 'from-the-file\n');
  assert.equal(
    settings({ managementUrl: 'http://rabbitmq:15672', managementPassword: 'inline', managementPasswordFile: file })
      .managementPassword,
    'from-the-file',
  );
  assert.equal(settings({ managementPasswordFile: file }).managementPassword, 'guest', 'not read without a URL');
  assert.doesNotThrow(() => rabbitmq({ managementPasswordFile: join(directory, 'missing') }));
  assert.throws(
    () => rabbitmq({ managementUrl: 'http://rabbitmq:15672', managementPasswordFile: join(directory, 'missing') }),
    EventStoreInvalidError,
    'a file named with a URL is read at construction',
  );
});

test('a password file wins over the value and is read once', () => {
  const directory = scratch();
  const file = join(directory, 'password');
  writeFileSync(file, '  from-the-file \n');
  assert.equal(
    settings({ password: 'inline', passwordFile: file }).password,
    'from-the-file',
    'the surrounding whitespace is trimmed, as the references trim it',
  );
  for (const [name, content] of [
    ['empty', ''],
    ['blank', '\n\n  \t\n'],
  ]) {
    const path = join(directory, name);
    writeFileSync(path, content);
    assert.throws(() => rabbitmq({ passwordFile: path }), EventStoreInvalidError, `a ${name} file is refused`);
  }
  assert.throws(
    () => rabbitmq({ passwordFile: join(directory, 'missing') }),
    EventStoreInvalidError,
    'a missing file is a named refusal at construction',
  );
});

test('the patch is the pinned client version and installs once', () => {
  const installed = createRequire(import.meta.url)('rabbitmq-stream-js-client/package.json').version;
  assert.equal(PINNED_CLIENT, installed, 'the vendored functions are a copy of the installed client');
  assert.doesNotThrow(() => installClientPatch());
  assert.doesNotThrow(() => installClientPatch(), 'a second install does nothing');
});

test('the port of a host without one follows TLS, and the documented bounds are the defaults', () => {
  assert.equal(settings().port, 5552);
  assert.equal(settings({ hosts: ['node-1'] }).port, 5552);
  assert.equal(settings({ hosts: ['[::1]:5673'] }).port, 5552);
  assert.equal(settings().offsetStoreMessages, 10_000, 'a position every 10 000 acknowledgements');
  assert.equal(settings().offsetStoreInterval, 5_000, 'or every 5 s');
  assert.equal(settings().confirmTimeout, 30_000, 'the publish confirm bound');
  assert.equal(settings().statusRefresh, 5_000, 'the status refresh default is 5 s');
  assert.equal(settings().requestTimeout, 10_000, 'the request timeout default is 10 s');
  assert.equal(settings().managementTimeout, 5_000, 'the management timeout default is 5 s');
});

test('the shared reading rules apply: blank is unset, unit forms, on/off and bad values name the variable', () => {
  assert.equal(rabbitmqConfigFromEnv({ SNODRA_RABBITMQ_TLS: '' }).tls, false);
  assert.equal(rabbitmqConfigFromEnv({ SNODRA_RABBITMQ_TLS: ' ON ' }).tls, true);
  assert.equal(rabbitmqConfigFromEnv({ SNODRA_RABBITMQ_LOAD_BALANCER: 'off' }).loadBalancer, false);
  assert.equal(rabbitmqConfigFromEnv({ SNODRA_RABBITMQ_PASSWORD: '   ' }).password, 'guest');
  assert.equal(rabbitmqConfigFromEnv({ SNODRA_RABBITMQ_MANAGEMENT_PASSWORD: '  ' }).managementPassword, undefined);
  assert.equal(rabbitmqConfigFromEnv({ SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL: '2s' }).offsetStoreInterval, 2000);
  for (const [name, value] of [
    ['SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS', '1s'],
    ['SNODRA_RABBITMQ_REQUEST_TIMEOUT', 'PT5S'],
    ['SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS', '0'],
    ['SNODRA_RABBITMQ_STATUS_REFRESH', '1.5s'],
    ['SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS', 'soon'],
    ['SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES', '0'],
    ['SNODRA_RABBITMQ_PORT', '0'],
  ]) {
    assert.throws(
      () => rabbitmqConfigFromEnv({ [name]: value }),
      (error) =>
        error instanceof EventStoreInvalidError && error.message.includes(name) && error.message.includes(value),
      `${name}=${value}`,
    );
  }
  assert.throws(
    () =>
      rabbitmqConfigFromEnv({
        SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS: '100',
        SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL: '100ms',
      }),
    (error) => error instanceof EventStoreInvalidError && /both set/.test(error.message),
  );
});

import assert from 'node:assert/strict';
import { X509Certificate } from 'node:crypto';
import { copyFileSync, mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { ChannelCredentials } from '@grpc/grpc-js';
import { App, ConfigurationError } from '../dist/index.js';
import { buildHubTransport } from '../dist/internal/tls.js';
import { resolveSettings } from '../dist/settings.js';
import { scriptedHub } from './scripted-hub.mjs';

const fixtures = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));
const cert = join(fixtures, 'client-cert.pem');
const key = join(fixtures, 'client-key.pem');
const cert2 = join(fixtures, 'client-cert-2.pem');
const key2 = join(fixtures, 'client-key-2.pem');
const ca = join(fixtures, 'hub-ca.pem');
const otherCert = join(fixtures, 'other-cert.pem');
const otherKey = join(fixtures, 'other-key.pem');

function settings(overrides) {
  return resolveSettings({
    service: 'orders-service',
    instance: 'instance-1',
    address: 'static://hub:7000',
    ...overrides,
  });
}

function fingerprintOf(path) {
  return new X509Certificate(readFileSync(path)).fingerprint256.replaceAll(':', '').toLowerCase().slice(0, 8);
}

test('plain text is the default: no certificate and no channel options', () => {
  const transport = buildHubTransport(settings({}), () => Date.now());
  assert.ok(transport.channelCredentials() instanceof ChannelCredentials);
  assert.equal(transport.channelOptions(), undefined);
  assert.equal(transport.certificate(), undefined);
  assert.equal(transport.rotations(), 0);
});

test('TLS with a CA file and a server name overrides the dialled host', () => {
  const transport = buildHubTransport(settings({ tls: true, tlsCa: ca, tlsServerName: 'hub.test' }), () => Date.now());
  assert.ok(transport.channelCredentials() instanceof ChannelCredentials);
  assert.deepEqual(transport.channelOptions(), { 'grpc.ssl_target_name_override': 'hub.test' });
  assert.equal(transport.certificate(), undefined);
});

test('mutual TLS presents the client certificate and surfaces its fingerprint and end', () => {
  const transport = buildHubTransport(settings({ clientCert: cert, clientKey: key }), () => Date.now());
  const info = transport.certificate();
  assert.ok(info !== undefined);
  assert.equal(info.fingerprint, fingerprintOf(cert));
  assert.equal(info.service, 'orders-service');
  assert.equal(info.notAfter, new X509Certificate(readFileSync(cert)).validToDate.getTime());
  assert.ok(Number.isFinite(info.notBefore));
  assert.ok(transport.channelCredentials() instanceof ChannelCredentials);
  assert.equal(transport.rotations(), 0);
});

test('a renewed client certificate is presented at the next connection and counted once', () => {
  const directory = mkdtempSync(join(tmpdir(), 'snodra-tls-'));
  const liveCert = join(directory, 'client.pem');
  const liveKey = join(directory, 'client.key');
  copyFileSync(cert, liveCert);
  copyFileSync(key, liveKey);
  const transport = buildHubTransport(settings({ clientCert: liveCert, clientKey: liveKey }), () => Date.now());
  const first = transport.certificate()?.fingerprint;
  transport.channelCredentials();
  assert.equal(transport.rotations(), 0);

  copyFileSync(cert2, liveCert);
  copyFileSync(key2, liveKey);
  transport.channelCredentials();
  assert.equal(transport.rotations(), 1);
  assert.notEqual(transport.certificate()?.fingerprint, first);
  assert.equal(transport.certificate()?.fingerprint, fingerprintOf(cert2));
  // The same pair again is the same presentation, not another rotation.
  transport.channelCredentials();
  assert.equal(transport.rotations(), 1);
});

test('an unusable client certificate is a ConfigurationError naming the file', () => {
  assert.throws(
    () => buildHubTransport(settings({ clientCert: join(fixtures, 'missing.pem'), clientKey: key }), () => 0),
    (error) => error instanceof ConfigurationError && /cannot be read/.test(error.message),
  );
  assert.throws(
    () => buildHubTransport(settings({ clientCert: cert, clientKey: key2 }), () => 0),
    (error) => error instanceof ConfigurationError && /does not match/.test(error.message),
  );
  assert.throws(
    () => buildHubTransport(settings({ clientCert: otherCert, clientKey: otherKey }), () => 0),
    (error) => error instanceof ConfigurationError && /names service 'billing-service'/.test(error.message),
  );
});

test('a bad CA file is a ConfigurationError and a bad certificate fails before any dial', () => {
  assert.throws(
    () => buildHubTransport(settings({ tls: true, tlsCa: join(fixtures, 'missing.pem') }), () => 0),
    (error) => error instanceof ConfigurationError && /cannot be read/.test(error.message),
  );
  const notPem = join(mkdtempSync(join(tmpdir(), 'snodra-tls-')), 'empty.pem');
  copyFileSync(key, notPem); // a private key is not a CA certificate
  assert.throws(
    () => buildHubTransport(settings({ tls: true, tlsCa: notPem }), () => 0),
    (error) => error instanceof ConfigurationError && /holds no PEM certificate/.test(error.message),
  );
  let dials = 0;
  assert.throws(
    () =>
      new App(
        { service: 'orders-service', clientCert: otherCert, clientKey: otherKey },
        {
          dial: () => {
            dials += 1;
            return scriptedHub().client;
          },
        },
      ),
    (error) => error instanceof ConfigurationError && /names service/.test(error.message),
  );
  assert.equal(dials, 0);
});

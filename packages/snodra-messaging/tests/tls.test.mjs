import assert from 'node:assert/strict';
import { X509Certificate } from 'node:crypto';
import { copyFileSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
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
    serviceName: 'orders-service',
    instanceId: 'instance-1',
    hubAddress: 'static://hub:7000',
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

test('renewed() reports a changed pair once, before the next connection reads it', () => {
  const directory = mkdtempSync(join(tmpdir(), 'snodra-tls-renewed-'));
  const liveCert = join(directory, 'client.pem');
  const liveKey = join(directory, 'client.key');
  copyFileSync(cert, liveCert);
  copyFileSync(key, liveKey);
  const transport = buildHubTransport(settings({ clientCert: liveCert, clientKey: liveKey }), () => Date.now());
  transport.channelCredentials();
  assert.equal(transport.renewed(), false);

  copyFileSync(cert2, liveCert);
  copyFileSync(key2, liveKey);
  assert.equal(transport.renewed(), true);
  assert.equal(transport.rotations(), 1);
  assert.equal(transport.certificate()?.fingerprint, fingerprintOf(cert2));
  // The connection that follows presents the pair renewed() already read: no second rotation.
  transport.channelCredentials();
  assert.equal(transport.rotations(), 1);
  assert.equal(transport.renewed(), false);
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
        { serviceName: 'orders-service', clientCert: otherCert, clientKey: otherKey },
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

// ---- what the channel credentials are built from ---------------------------------------------

/** A spy on the two gRPC credential constructors; the sentinel is what `channelCredentials()` returns. */
function spySeams() {
  const calls = { ssl: [], insecure: 0 };
  const sentinel = { sentinel: true };
  return {
    calls,
    sentinel,
    seams: {
      createSsl: (ca, key, cert) => {
        calls.ssl.push({ ca, key, cert });
        return sentinel;
      },
      createInsecure: () => {
        calls.insecure += 1;
        return sentinel;
      },
    },
  };
}

test('plain text builds the insecure credentials and never createSsl', () => {
  const { calls, sentinel, seams } = spySeams();
  const transport = buildHubTransport(settings({}), () => Date.now(), seams);
  assert.equal(transport.channelCredentials(), sentinel);
  assert.equal(calls.insecure, 1);
  assert.equal(calls.ssl.length, 0);
});

test('TLS passes the CA file to createSsl and no client pair', () => {
  const { calls, sentinel, seams } = spySeams();
  const transport = buildHubTransport(settings({ tls: true, tlsCa: ca }), () => Date.now(), seams);
  assert.equal(transport.channelCredentials(), sentinel);
  assert.equal(calls.insecure, 0);
  assert.equal(calls.ssl.length, 1);
  assert.deepEqual(calls.ssl[0].ca, readFileSync(ca));
  assert.equal(calls.ssl[0].key, null);
  assert.equal(calls.ssl[0].cert, null);
});

test('mutual TLS passes the CA, the key and the certificate to createSsl', () => {
  const withCa = spySeams();
  const transport = buildHubTransport(
    settings({ clientCert: cert, clientKey: key, tlsCa: ca }),
    () => Date.now(),
    withCa.seams,
  );
  assert.equal(transport.channelCredentials(), withCa.sentinel);
  assert.equal(withCa.calls.insecure, 0);
  assert.deepEqual(withCa.calls.ssl[0], {
    ca: readFileSync(ca),
    key: readFileSync(key),
    cert: readFileSync(cert),
  });

  const withoutCa = spySeams();
  const noCa = buildHubTransport(settings({ clientCert: cert, clientKey: key }), () => Date.now(), withoutCa.seams);
  noCa.channelCredentials();
  assert.equal(withoutCa.calls.ssl[0].ca, null);
  assert.deepEqual(withoutCa.calls.ssl[0].key, readFileSync(key));
  assert.deepEqual(withoutCa.calls.ssl[0].cert, readFileSync(cert));
});

test('the CA is read again at every connection, keeping the last good one on a broken file', () => {
  const directory = mkdtempSync(join(tmpdir(), 'snodra-ca-'));
  const liveCa = join(directory, 'ca.pem');
  copyFileSync(ca, liveCa);
  const { calls, seams } = spySeams();
  const transport = buildHubTransport(settings({ tls: true, tlsCa: liveCa }), () => Date.now(), seams);

  transport.channelCredentials();
  assert.deepEqual(calls.ssl[0].ca, readFileSync(ca));

  // A renewed CA applies at the next connection.
  copyFileSync(cert, liveCa);
  transport.channelCredentials();
  assert.deepEqual(calls.ssl[1].ca, readFileSync(cert));

  // A file caught half way keeps the last good CA.
  writeFileSync(liveCa, 'not a certificate');
  transport.channelCredentials();
  assert.deepEqual(calls.ssl[2].ca, readFileSync(cert));
});


test('an invalid replacement keeps the last good pair and logs one error per distinct problem', () => {
  const directory = mkdtempSync(join(tmpdir(), 'snodra-tls-bad-'));
  const liveCert = join(directory, 'client.pem');
  const liveKey = join(directory, 'client.key');
  copyFileSync(cert, liveCert);
  copyFileSync(key, liveKey);
  const transport = buildHubTransport(settings({ clientCert: liveCert, clientKey: liveKey }), () => Date.now());
  const errors = [];
  const original = console.error;
  console.error = (message) => errors.push(String(message));
  try {
    writeFileSync(liveCert, 'garbage');
    transport.channelCredentials();
    transport.channelCredentials();
    assert.equal(errors.length, 1, errors.join('\n'));
    assert.match(errors[0], /cannot be used|holds no PEM|cannot be parsed/);
    assert.equal(transport.certificate()?.fingerprint, fingerprintOf(cert), 'the last good pair keeps presenting');
    assert.equal(transport.generation(), 0);

    copyFileSync(cert2, liveCert);
    copyFileSync(key2, liveKey);
    transport.channelCredentials();
    assert.equal(transport.certificate()?.fingerprint, fingerprintOf(cert2), 'the fixed pair is adopted');
    assert.equal(transport.generation(), 1);

    copyFileSync(cert2, liveCert);
    copyFileSync(key, liveKey);
    transport.channelCredentials();
    transport.channelCredentials();
    assert.equal(errors.length, 2, 'a distinct problem is logged once again');
    assert.equal(transport.certificate()?.fingerprint, fingerprintOf(cert2));
  } finally {
    console.error = original;
  }
});

test('a certificate near its end warns once per certificate when no renewed pair appeared', () => {
  const certificate = new X509Certificate(readFileSync(cert));
  const notAfter = certificate.validToDate.getTime();
  let now = notAfter - 24 * 60 * 60 * 1000; // exactly a day left: not less than the cap
  const transport = buildHubTransport(settings({ clientCert: cert, clientKey: key }), () => now);
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, options) => warnings.push({ warning: String(warning), code: options?.code });
  try {
    transport.refresh();
    assert.equal(warnings.length, 0);
    now = notAfter - 23 * 60 * 60 * 1000;
    transport.refresh();
    transport.refresh();
    const near = warnings.filter((entry) => entry.code === 'SNODRA_TLS');
    assert.equal(near.length, 1, near.map((entry) => entry.warning).join('\n'));
    assert.match(near[0].warning, /no renewed pair/);
    assert.ok(near[0].warning.includes(fingerprintOf(cert)));
  } finally {
    process.emitWarning = original;
  }
});

test('a pair that has expired is never presented and channel creation refuses it', () => {
  const certificate = new X509Certificate(readFileSync(cert));
  let now = certificate.validToDate.getTime() - 1;
  const { calls, seams } = spySeams();
  const transport = buildHubTransport(settings({ clientCert: cert, clientKey: key }), () => now, seams);
  transport.channelCredentials();
  assert.equal(calls.ssl.length, 1);
  assert.equal(transport.expired(), false);
  now = certificate.validToDate.getTime();
  assert.equal(transport.expired(), true);
  assert.throws(() => transport.channelCredentials(), /expired/);
  assert.equal(calls.ssl.length, 1, 'no credentials are created with an expired pair');
});

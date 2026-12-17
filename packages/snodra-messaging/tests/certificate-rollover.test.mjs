import assert from 'node:assert/strict';
import { X509Certificate } from 'node:crypto';
import { copyFileSync, mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { credentials as grpcCredentials } from '@grpc/grpc-js';
import { App, message, t } from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const appTest = (name, fn) => test(name, { timeout: 5000 }, fn);
const fixtures = fileURLToPath(new URL('./fixtures/tls/', import.meta.url));
const VALID_AT = Date.parse('2026-12-17T00:00:00Z');
const Watch = message('orders.Watch', { shape: t.object({ id: t.string() }) });
const Initial = message('orders.Initial', { shape: t.object({ ok: t.boolean() }) });
const Update = message('orders.Update', { shape: t.object({ id: t.string() }) });

async function flush() {
  for (let i = 0; i < 10; i += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

async function waitFor(done, what) {
  const deadline = Date.now() + 3000;
  while (!(await done())) {
    if (Date.now() > deadline) {
      assert.fail(`timed out waiting for ${what}`);
    }
    await new Promise((resolve) => setImmediate(resolve));
  }
}

function livePair() {
  const directory = mkdtempSync(join(tmpdir(), 'snodra-roll-'));
  const cert = join(directory, 'client.pem');
  const key = join(directory, 'client.key');
  copyFileSync(join(fixtures, 'client-cert.pem'), cert);
  copyFileSync(join(fixtures, 'client-key.pem'), key);
  return { cert, key };
}

function fingerprintOf(path) {
  return new X509Certificate(readFileSync(path)).fingerprint256.replaceAll(':', '').toLowerCase().slice(0, 8);
}

function farm() {
  const hubs = new Map();
  const dialled = [];
  const dial = (target) => {
    const hub = scriptedHub({
      hubId: target,
      heartbeatIntervalMs: 600_000,
      heartbeatTimeoutMs: 1_800_000,
    });
    const list = hubs.get(target) ?? [];
    list.push(hub);
    hubs.set(target, list);
    dialled.push({ target, hub });
    void hub.halfClosed.then(() => hub.end());
    if (target === 'hub-a:7000' && list.length === 2) {
      hub.holdRegisters();
    }
    return hub.client;
  };
  return {
    dial,
    dialled,
    hubs: (target) => hubs.get(target) ?? [],
    all: () => [...hubs.values()].flat(),
  };
}

function newCertApp(hubFarm, certPath, keyPath, clock, extra = {}) {
  return new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'hub-a:7000,hub-b:7000',
      tls: true,
      clientCert: certPath,
      clientKey: keyPath,
      maxConcurrentHandlers: 4,
      statusInterval: 600_000,
      ...extra,
    },
    {
      dial: hubFarm.dial,
      clock,
      random: () => 0.5,
      tlsSeams: {
        createSsl: () => grpcCredentials.createInsecure(),
        createInsecure: () => grpcCredentials.createInsecure(),
      },
    },
  );
}

async function stop(app, hubFarm, clock) {
  const stopping = app.shutdown();
  for (const hub of hubFarm.all()) {
    void hub.halfClosed.then(() => hub.end());
  }
  clock.advance(60_000);
  await flush();
  await stopping;
}

appTest('a renewed pair waits a random delay, then rolls the hubs one at a time, topping up the others', async () => {
  const clock = fakeClock(VALID_AT);
  const { cert, key } = livePair();
  const hubFarm = farm();
  const app = newCertApp(hubFarm, cert, key, clock);
  try {
    await app.start();
    await flush();
    assert.equal(hubFarm.dialled.length, 2);
    const a1 = hubFarm.hubs('hub-a:7000')[0];
    const b1 = hubFarm.hubs('hub-b:7000')[0];
    assert.equal(app.authStatus().certificateRotations, 0);
    assert.deepEqual(app.hubIds().sort(), ['hub-a:7000', 'hub-b:7000']);

    copyFileSync(join(fixtures, 'client-cert-2.pem'), cert);
    copyFileSync(join(fixtures, 'client-key-2.pem'), key);
    clock.advance(3_000); // the check adopts the pair and starts the random delay (30 s * 0.5)
    await flush();
    assert.equal(app.authStatus().certificateRotations, 1);
    assert.equal(app.authStatus().certificateFingerprint, fingerprintOf(cert));
    clock.advance(14_999);
    await flush();
    assert.equal(hubFarm.dialled.length, 2, 'the roll waits its random delay');
    clock.advance(1);

    // Hub A is rolled first and held at its new Register: hub B is not touched yet.
    await waitFor(() => hubFarm.hubs('hub-a:7000').length === 2, 'hub A to open its renewed stream');
    assert.equal(hubFarm.hubs('hub-b:7000').length, 1, 'hubs roll one at a time');
    assert.equal(b1.registers.length, 1, 'hub B has not been told to stop');
    assert.deepEqual(a1.registers[1].commandTypes, [], 'the emptied Register leaves the routing');
    assert.ok(
      b1.received.some((entry) => entry.message?.$case === 'permits'),
      'the other live hub is topped up when the roll begins',
    );
    assert.equal(app.hubIds().includes('hub-b:7000'), true);
    assert.equal(app.hubIds().includes('hub-a:7000'), false);

    const a2 = hubFarm.hubs('hub-a:7000')[1];
    a2.releaseRegisters();
    await waitFor(() => hubFarm.hubs('hub-b:7000').length === 2, 'hub B to roll after hub A registered');
    await waitFor(() => app.hubIds().length === 2, 'both renewed streams to register');
    assert.equal(a2.registers.length, 1);
    assert.ok(a2.registers[0].commandTypes.length === 0);
    assert.equal(b1.registers.length, 2);
    assert.deepEqual(b1.registers[1].commandTypes, []);
    assert.equal(app.authStatus().certificateRotations, 1);
    assert.equal(app.authStatus().certificateFingerprint, fingerprintOf(cert));
  } finally {
    const a2 = hubFarm.hubs('hub-a:7000')[1];
    a2?.releaseRegisters();
    await stop(app, hubFarm, clock);
    assert.equal(clock.pendingTimers(), 0);
  }
});

appTest('a rollover does not wait for a subscription this instance itself consumes', async () => {
  const clock = fakeClock(VALID_AT);
  const { cert, key } = livePair();
  const hubFarm = farm();
  const app = newCertApp(hubFarm, cert, key, clock, { hubAddress: 'hub-a:7000' });
  try {
    await app.start();
    await flush();
    const opening = app.queries.subscribe(Watch({ id: 'w-1' }), Initial, Update);
    opening.catch(() => {});
    await waitFor(
      () => hubFarm.hubs('hub-a:7000')[0].received.some((entry) => entry.message?.$case === 'request'),
      'the subscription request to be written',
    );
    copyFileSync(join(fixtures, 'client-cert-2.pem'), cert);
    copyFileSync(join(fixtures, 'client-key-2.pem'), key);
    clock.advance(3_000);
    await flush();
    clock.advance(15_000);
    await waitFor(() => hubFarm.hubs('hub-a:7000').length === 2, 'the hub stream to roll without waiting 10 s');
  } finally {
    await stop(app, hubFarm, clock);
  }
});

appTest('a connection never dials with a certificate that has expired, and reports it locally', async () => {
  const clock = fakeClock(VALID_AT);
  const { cert, key } = livePair();
  const hubFarm = farm();
  const app = newCertApp(hubFarm, cert, key, clock, { hubAddress: 'hub-a:7000' });
  try {
    await app.start();
    await flush();
    assert.equal(hubFarm.dialled.length, 1);
    const expiry = new X509Certificate(readFileSync(cert)).validToDate.getTime();
    clock.jump(expiry - VALID_AT + 1000);
    const hub = hubFarm.hubs('hub-a:7000')[0];
    hub.drop(14, 'gone');
    await flush();
    clock.advance(2_000);
    await flush();
    assert.equal(hubFarm.dialled.length, 1, 'an expired pair is not presented');
    const rejection = app.rejection();
    assert.equal(rejection?.code, 'UNAUTHENTICATED');
    assert.match(rejection?.message ?? '', /expired/);
  } finally {
    await stop(app, hubFarm, clock);
  }
});

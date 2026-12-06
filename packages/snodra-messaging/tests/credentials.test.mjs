import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { status } from '@grpc/grpc-js';
import { App, ConfigurationError, message, t } from '../dist/index.js';
import { fakeClock } from './fake-clock.mjs';
import { scriptedHub } from './scripted-hub.mjs';

const appTest = (name, fn) => test(name, { timeout: 5000 }, fn);

async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

const PlaceOrder = message('orders.PlaceOrder', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});
const OrderReceipt = message('orders.OrderReceipt', {
  shape: t.object({ orderId: t.string(), total: t.integer() }),
});

/** One fresh scripted hub, and therefore one fresh stream, per dial: a reconnect dials again. */
function hubFarm() {
  const hubs = [];
  const dial = () => {
    const hub = scriptedHub();
    hubs.push(hub);
    return hub.client;
  };
  return { hubs, dial };
}

function newApp(settings, farm, clock, extra = {}) {
  const app = new App(
    { service: 'orders-service', instance: 'instance-1', address: 'static://hub:7000', ...settings },
    { dial: farm.dial, clock, random: () => 0.5, ...extra },
  );
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));
  return app;
}

async function stopApp(app, hub) {
  const stopping = app.stop();
  await hub.halfClosed;
  hub.end();
  await stopping;
}

function tokenOf(register) {
  return register.credentials?.kind?.$case === 'token' ? register.credentials.kind.token : undefined;
}

function tokenFile(content) {
  const directory = mkdtempSync(join(tmpdir(), 'snodra-token-'));
  const path = join(directory, 'token');
  writeFileSync(path, content);
  return path;
}

appTest('the Register carries the configured token', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const app = newApp({ token: '  secret-1  ' }, farm, clock);

  await app.start();
  await flush();
  assert.equal(farm.hubs.length, 1);
  assert.equal(tokenOf(farm.hubs[0].registers[0]), 'secret-1');

  await stopApp(app, farm.hubs[0]);
  // The empty Register of the shutdown carries the same credential (the hub reads it from the
  // first Register only, but every Register of the stream names it, as the references send it).
  assert.equal(farm.hubs[0].registers.length, 2);
  assert.equal(tokenOf(farm.hubs[0].registers[1]), 'secret-1');
});

appTest('the token file wins over the token and is re-read at every connection', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const path = tokenFile('file-1\n');
  const app = newApp({ token: 'inline', tokenFile: path }, farm, clock);

  await app.start();
  await flush();
  assert.equal(tokenOf(farm.hubs[0].registers[0]), 'file-1');

  // A rotated secret applies at the next connection, without a restart.
  writeFileSync(path, 'file-2\n');
  farm.hubs[0].drop(status.UNAVAILABLE, 'the hub went away');
  await flush();
  clock.advance(500);
  await flush();
  assert.equal(farm.hubs.length, 2);
  assert.equal(tokenOf(farm.hubs[1].registers[0]), 'file-2');

  await stopApp(app, farm.hubs[1]);
});

appTest('a later empty token file keeps the last token', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const path = tokenFile('file-1\n');
  const app = newApp({ tokenFile: path }, farm, clock);

  await app.start();
  await flush();
  // A non-atomic rotation caught between the truncate and the write.
  writeFileSync(path, '');
  farm.hubs[0].drop(status.UNAVAILABLE, 'the hub went away');
  await flush();
  clock.advance(500);
  await flush();
  assert.equal(farm.hubs.length, 2);
  assert.equal(tokenOf(farm.hubs[1].registers[0]), 'file-1');

  await stopApp(app, farm.hubs[1]);
});

appTest('an unreadable or empty token file is a ConfigurationError before anything dials', () => {
  let dials = 0;
  const dial = () => {
    dials += 1;
    return scriptedHub().client;
  };
  const settings = { service: 'orders-service', address: 'static://hub:7000' };

  assert.throws(
    () => new App({ ...settings, tokenFile: join(tmpdir(), 'snodra-missing-token-file') }, { dial }),
    (error) => error instanceof ConfigurationError && /cannot be read/.test(error.message),
  );
  assert.throws(
    () => new App({ ...settings, tokenFile: tokenFile('   \n') }, { dial }),
    (error) => error instanceof ConfigurationError && /is empty/.test(error.message),
  );
  assert.equal(dials, 0);
});

appTest('no configured token sends no credentials', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const app = newApp({}, farm, clock);

  await app.start();
  await flush();
  assert.equal(farm.hubs[0].registers[0].credentials, undefined);

  await stopApp(app, farm.hubs[0]);
});

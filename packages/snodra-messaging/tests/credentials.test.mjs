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
function hubFarm(options = {}, prepare) {
  const hubs = [];
  const dial = () => {
    const hub = scriptedHub(options);
    prepare?.(hub, hubs.length);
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

// ---- OAuth2 client credentials and refreshes ------------------------------------------------

/** A token endpoint seam: answers the queued responses in order and records every request. */
function tokenHttp(script) {
  const calls = [];
  const http = async (request) => {
    calls.push(request);
    const next = script.shift();
    if (next instanceof Error) {
      throw next;
    }
    if (next === undefined) {
      throw new Error('the script has no answer left');
    }
    return next;
  };
  return { http, calls };
}

function tokenResponse(value, expiresIn = 100) {
  return { status: 200, body: JSON.stringify({ access_token: value, token_type: 'Bearer', expires_in: expiresIn }) };
}

function jwtOf(register) {
  return register.credentials?.kind?.$case === 'jwt' ? register.credentials.kind.jwt : undefined;
}

function credentialsSent(hub) {
  return hub.received
    .filter((message) => message.message?.$case === 'credentials')
    .map((message) => message.message.credentials);
}

appTest('an OAuth2 token is fetched before the first dial and sent as a jwt', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const { http, calls } = tokenHttp([tokenResponse('jwt-1')]);
  const app = newApp(
    {
      oauth2TokenUrl: 'https://idp.test/token',
      oauth2ClientSecret: 's3cret',
      oauth2Scope: 'hub orders',
    },
    farm,
    clock,
    { tokenHttp: http },
  );

  await app.start();
  await flush();
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, 'https://idp.test/token');
  assert.equal(calls[0].body, 'grant_type=client_credentials&scope=hub+orders');
  // The client id defaults to the service name; RFC 6749 2.3.1 form-encodes both before Basic.
  assert.equal(calls[0].authorization, `Basic ${Buffer.from('orders-service:s3cret').toString('base64')}`);
  assert.equal(jwtOf(farm.hubs[0].registers[0]), 'jwt-1');

  await stopApp(app, farm.hubs[0]);
});

appTest('an access token is renewed before it expires and sent as a credentials refresh', async () => {
  const clock = fakeClock(0);
  // A slow heartbeat keeps the silence watch out of a clock jump that runs no microtasks.
  const farm = hubFarm({ heartbeatIntervalMs: 1_000_000 });
  const { http, calls } = tokenHttp([tokenResponse('jwt-1', 100), tokenResponse('jwt-2', 100)]);
  const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
    tokenHttp: http,
  });

  await app.start();
  await flush();
  // A fifth of a 100 s lifetime is the 20 s margin: the renewal is due at 80 s, not before.
  clock.advance(79_999);
  await flush();
  assert.equal(calls.length, 1);
  assert.deepEqual(credentialsSent(farm.hubs[0]), []);

  clock.advance(1);
  await flush();
  assert.equal(calls.length, 2);
  const refreshed = credentialsSent(farm.hubs[0]);
  assert.equal(refreshed.length, 1);
  assert.equal(refreshed[0].kind?.$case, 'jwt');
  assert.equal(refreshed[0].kind.jwt, 'jwt-2');

  await stopApp(app, farm.hubs[0]);
});

appTest('a failed renewal keeps the token and is retried after a second', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm({ heartbeatIntervalMs: 1_000_000 });
  const { http, calls } = tokenHttp([
    tokenResponse('jwt-1', 100),
    new Error('the endpoint is down'),
    tokenResponse('jwt-2', 100),
  ]);
  const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
    tokenHttp: http,
  });

  await app.start();
  await flush();
  clock.advance(80_000);
  await flush();
  assert.equal(calls.length, 2);
  assert.deepEqual(credentialsSent(farm.hubs[0]), []); // the current token is kept

  clock.advance(1000);
  await flush();
  assert.equal(calls.length, 3);
  assert.equal(credentialsSent(farm.hubs[0])[0].kind.jwt, 'jwt-2');

  await stopApp(app, farm.hubs[0]);
});

appTest('a rotated token file is sent as a credentials refresh on the live stream', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const path = tokenFile('file-1\n');
  const app = newApp({ tokenFile: path }, farm, clock);

  await app.start();
  await flush();
  writeFileSync(path, 'file-2\n');
  // The ack announces a 3 s heartbeat: the tick re-reads the file, as the references do.
  clock.advance(3000);
  await flush();
  const refreshed = credentialsSent(farm.hubs[0]);
  assert.equal(refreshed.length, 1);
  assert.equal(refreshed[0].kind?.$case, 'token');
  assert.equal(refreshed[0].kind.token, 'file-2');

  await stopApp(app, farm.hubs[0]);
});

appTest('a token endpoint that refuses opens no stream and is retried at the backoff', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const { http, calls } = tokenHttp([
    { status: 401, body: JSON.stringify({ error: 'invalid_client', error_description: 'bad secret' }) },
    tokenResponse('jwt-1'),
  ]);
  const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
    tokenHttp: http,
  });

  await app.start();
  await flush();
  assert.equal(calls.length, 1);
  assert.equal(farm.hubs.length, 0); // no stream without a credential
  clock.advance(500);
  await flush();
  assert.equal(calls.length, 2);
  assert.equal(farm.hubs.length, 1);
  assert.equal(jwtOf(farm.hubs[0].registers[0]), 'jwt-1');

  await stopApp(app, farm.hubs[0]);
});

// ---- access refusals -------------------------------------------------------------------------

appTest('an UNAUTHENTICATED refusal is retried at the cap with a new token', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm({}, (hub, index) => {
    if (index === 0) {
      hub.refuseNextRegister(status.UNAUTHENTICATED, 'the token expired');
    }
  });
  const { http, calls } = tokenHttp([tokenResponse('jwt-1'), tokenResponse('jwt-2')]);
  const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
    tokenHttp: http,
  });

  await app.start();
  await flush();
  assert.equal(farm.hubs.length, 1);
  assert.equal(app.rejection()?.code, 'UNAUTHENTICATED');
  assert.equal(app.rejection()?.hub, 'static://hub:7000'); // no ack, so the configured address

  // 80-100 % of the 5 s cap: with 0.5 the wait is 90 % of it.
  clock.advance(4499);
  await flush();
  assert.equal(farm.hubs.length, 1);
  clock.advance(1);
  await flush();
  assert.equal(farm.hubs.length, 2);
  assert.equal(calls.length, 2); // the refused token was not presented again
  assert.equal(jwtOf(farm.hubs[1].registers[0]), 'jwt-2');
  assert.equal(app.rejection()?.code, 'UNAUTHENTICATED'); // kept, not cleared

  await stopApp(app, farm.hubs[1]);
});

appTest('a PERMISSION_DENIED refusal is retried with the same token', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm({}, (hub, index) => {
    if (index === 0) {
      hub.refuseNextRegister(status.PERMISSION_DENIED, 'the service has no ACL entry');
    }
  });
  const { http, calls } = tokenHttp([tokenResponse('jwt-1')]);
  const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
    tokenHttp: http,
  });

  await app.start();
  await flush();
  assert.equal(farm.hubs.length, 1);
  clock.advance(4500);
  await flush();
  assert.equal(farm.hubs.length, 2);
  assert.equal(calls.length, 1); // a new token would not help: none is fetched
  assert.equal(jwtOf(farm.hubs[1].registers[0]), 'jwt-1');

  await stopApp(app, farm.hubs[1]);
});

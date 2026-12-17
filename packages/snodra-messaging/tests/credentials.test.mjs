import assert from 'node:assert/strict';
import { X509Certificate } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { rootCertificates } from 'node:tls';
import { status } from '@grpc/grpc-js';
import {
  App,
  ConfigurationError,
  message,
  NeverSentError,
  RegistrationClosedError,
  Rejected,
  t,
} from '../dist/index.js';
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
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000', ...settings },
    { dial: farm.dial, clock, random: () => 0.5, ...extra },
  );
  app.commandHandler(PlaceOrder, OrderReceipt, () => ({ orderId: 'o-1', total: 1 }));
  return app;
}

async function stopApp(app, hub) {
  const stopping = app.shutdown();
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
  const settings = { serviceName: 'orders-service', hubAddress: 'static://hub:7000' };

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

appTest('an UNAUTHENTICATED close after a live renewal fetches a token after the close', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm({ heartbeatIntervalMs: 1_000_000 });
  const { http, calls } = tokenHttp([
    tokenResponse('jwt-1', 100),
    tokenResponse('jwt-2', 100),
    tokenResponse('jwt-3', 100),
  ]);
  const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
    tokenHttp: http,
  });

  await app.start();
  await flush();
  assert.equal(jwtOf(farm.hubs[0].registers[0]), 'jwt-1');

  // The token in force is renewed on the live stream: the Register's jwt-1 is replaced by jwt-2.
  clock.advance(80_000);
  await flush();
  assert.equal(calls.length, 2);
  assert.equal(credentialsSent(farm.hubs[0])[0].kind.jwt, 'jwt-2');

  // The hub refuses the session. The token to retire is the one it was told last (jwt-2), not the
  // Register's (jwt-1): the next Register must carry a token fetched after the close.
  farm.hubs[0].drop(status.UNAUTHENTICATED, 'credentials expired');
  await flush();
  clock.advance(4500);
  await flush();
  assert.equal(farm.hubs.length, 2);
  assert.equal(calls.length, 3);
  assert.equal(jwtOf(farm.hubs[1].registers[0]), 'jwt-3');

  await stopApp(app, farm.hubs[1]);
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
  // protocol.md, Credentials: the token failure is the connection's last rejection.
  assert.equal(app.rejection()?.code, 'UNAUTHENTICATED');
  assert.match(app.rejection()?.message ?? '', /invalid_client: bad secret/);
  await assert.rejects(
    app.ready(1000),
    (error) => error instanceof Rejected && error.rejectionCode === 'UNAUTHENTICATED',
  );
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

// ---- authStatus() ----------------------------------------------------------------------------

appTest('authStatus reports the jwt kind, its expiry, the fetches and the refreshes', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm({ heartbeatIntervalMs: 1_000_000 });
  const { http } = tokenHttp([tokenResponse('jwt-1', 100), tokenResponse('jwt-2', 100)]);
  const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
    tokenHttp: http,
  });

  await app.start();
  await flush();
  assert.deepEqual(app.authStatus(), {
    kind: 'jwt',
    tokenExpiresAt: 100_000,
    lastTokenError: undefined,
    tokenFetches: 1,
    credentialsRefreshesSent: 0,
    certificateFingerprint: undefined,
    certificateNotAfter: undefined,
    certificateRotations: 0,
  });

  clock.advance(80_000);
  await flush();
  const renewed = app.authStatus();
  assert.equal(renewed.tokenExpiresAt, 180_000);
  assert.equal(renewed.tokenFetches, 2);
  assert.equal(renewed.credentialsRefreshesSent, 1);

  await stopApp(app, farm.hubs[0]);
});

appTest('authStatus reports a static token and no credential', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const tokenApp = newApp({ token: 'secret-1' }, farm, clock);
  assert.equal(tokenApp.authStatus().kind, 'token');
  assert.equal(tokenApp.authStatus().tokenExpiresAt, undefined);
  assert.equal(tokenApp.authStatus().tokenFetches, 0);

  const noneFarm = hubFarm();
  const noneApp = newApp({}, noneFarm, clock);
  assert.equal(noneApp.authStatus().kind, 'none');
});

appTest('authStatus reports the last token fetch failure', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const { http } = tokenHttp([new Error('the endpoint is down')]);
  const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
    tokenHttp: http,
  });

  await app.start();
  await flush();
  const status = app.authStatus();
  assert.equal(status.kind, 'jwt');
  assert.equal(status.tokenFetches, 1);
  assert.match(status.lastTokenError ?? '', /the endpoint is down/);
  assert.match(
    app.rejection()?.message ?? '',
    /no access token: the token endpoint cannot be reached: Error: the endpoint is down/,
  );
  assert.equal(farm.hubs.length, 0); // no stream without a credential
});

appTest('authStatus reports the client certificate it presents', async () => {
  const fixtures = new URL('./fixtures/tls/', import.meta.url);
  const cert = new URL('client-cert.pem', fixtures);
  const key = new URL('client-key.pem', fixtures);
  const hub = scriptedHub();
  const app = new App(
    {
      serviceName: 'orders-service',
      instanceId: 'instance-1',
      hubAddress: 'static://hub:7000',
      clientCert: cert.pathname,
      clientKey: key.pathname,
    },
    { dial: () => hub.client },
  );

  const status = app.authStatus();
  assert.equal(status.kind, 'certificate');
  assert.equal(
    status.certificateFingerprint,
    new X509Certificate(readFileSync(cert.pathname)).fingerprint256.replaceAll(':', '').toLowerCase().slice(0, 8),
  );
  assert.ok((status.certificateNotAfter ?? 0) > Date.now());
  assert.equal(status.certificateRotations, 0);

  await app.start();
  await flush();
  await stopApp(app, hub);
});

appTest('a certificate-expired close stays out of the rejection surface', async () => {
  const clock = fakeClock(Date.now()); // the fixture certificate is valid now, not at epoch 0
  const farm = hubFarm({ heartbeatIntervalMs: 1000 });
  const fixtures = new URL('./fixtures/tls/', import.meta.url);
  const app = newApp(
    {
      clientCert: new URL('client-cert.pem', fixtures).pathname,
      clientKey: new URL('client-key.pem', fixtures).pathname,
    },
    farm,
    clock,
  );

  await app.start();
  await flush();
  farm.hubs[0].drop(status.UNAUTHENTICATED, 'certificate expired');
  await flush();
  assert.equal(app.rejection(), undefined);
  clock.advance(500);
  await flush();
  assert.equal(farm.hubs.length, 2);
  assert.equal(app.rejection(), undefined);
  await stopApp(app, farm.hubs[1]);
});

// ---- ready() ---------------------------------------------------------------------------------

appTest('ready resolves once the hub acknowledged the registration', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const app = newApp({}, farm, clock);
  await app.start();
  await flush();
  await app.ready(1000);
  assert.equal(farm.hubs.length, 1);
  await stopApp(app, farm.hubs[0]);
});

appTest('ready waits to its timeout and reports false before start, after stop and without a hub', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const app = newApp({}, farm, clock);
  const before = app.ready(1000);
  clock.advance(1000);
  assert.equal(await before, false);

  await app.start();
  await flush();
  await stopApp(app, farm.hubs[0]);
  const after = app.ready(1000);
  clock.advance(1000);
  assert.equal(await after, false);

  const hubless = new App(
    { serviceName: 'orders-service', hubEnabled: false },
    { dial: () => scriptedHub().client, clock },
  );
  await hubless.start();
  const noHub = hubless.ready(1000);
  clock.advance(1000);
  assert.equal(await noHub, false);
  await hubless.shutdown();

  await assert.rejects(app.ready(0), (error) => error instanceof ConfigurationError);
});

appTest('ready times out while no ack arrives', async () => {
  const clock = fakeClock(0);
  const hubs = [];
  const holding = new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000' },
    {
      dial: () => {
        const hub = scriptedHub();
        hub.holdRegisters();
        hubs.push(hub);
        return hub.client;
      },
      clock,
    },
  );
  await holding.start();
  await flush();
  const waiting = holding.ready(100);
  clock.advance(100);
  assert.equal(await waiting, false);
  assert.equal(hubs.length, 1);
  await holding.shutdown();
});

appTest('ready rejects at once on a refusal while the loop keeps retrying it', async () => {
  const clock = fakeClock(0);
  const refused = hubFarm({}, (hub) => hub.refuseNextRegister(status.ALREADY_EXISTS, 'type is owned'));
  const refusedApp = newApp({}, refused, clock);
  await refusedApp.start();
  await flush();
  await assert.rejects(
    refusedApp.ready(5000),
    (error) => error instanceof Rejected && error.rejectionCode === 'ALREADY_EXISTS',
  );
  await refusedApp.shutdown();

  // The access refusal is reported the same way; the retry goes on and a later ready() resolves.
  const retried = hubFarm({}, (hub, index) => {
    if (index === 0) {
      hub.refuseNextRegister(status.UNAUTHENTICATED, 'the token expired');
    }
  });
  const { http } = tokenHttp([tokenResponse('jwt-1'), tokenResponse('jwt-2')]);
  const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, retried, clock, {
    tokenHttp: http,
  });
  await app.start();
  await flush();
  await assert.rejects(
    app.ready(10_000),
    (error) => error instanceof Rejected && error.rejectionCode === 'UNAUTHENTICATED',
  );
  clock.advance(4500);
  await flush();
  await app.ready(10_000); // the retried attempt registered
  assert.equal(retried.hubs.length, 2);
  await stopApp(app, retried.hubs[1]);
});

// ---- OAuth2 request and response rules -------------------------------------------------------

const tlsFixtures = new URL('./fixtures/tls/', import.meta.url);

appTest('the OAuth2 CA file is added to the system roots of the token fetch', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const caPath = new URL('hub-ca.pem', tlsFixtures).pathname;
  const { http, calls } = tokenHttp([tokenResponse('jwt-1')]);
  const app = newApp(
    { oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret', oauth2Ca: caPath },
    farm,
    clock,
    { tokenHttp: http },
  );

  await app.start();
  await flush();
  assert.equal(calls.length, 1);
  assert.ok(Array.isArray(calls[0].ca));
  assert.equal(calls[0].ca.length, rootCertificates.length + 1);
  assert.equal(calls[0].ca.at(-1), readFileSync(caPath, 'utf8'));
  await stopApp(app, farm.hubs[0]);
});

appTest('an OAuth2 CA file with no certificate is refused before any fetch', () => {
  const notPem = new URL('client-key.pem', tlsFixtures).pathname;
  assert.throws(
    () =>
      new App(
        {
          serviceName: 'orders-service',
          oauth2TokenUrl: 'https://idp.test/token',
          oauth2ClientSecret: 's',
          oauth2Ca: notPem,
        },
        { dial: () => scriptedHub().client },
      ),
    (error) => error instanceof ConfigurationError && /holds no PEM certificate/.test(error.message),
  );
});

appTest('the OAuth2 client id and secret are form-encoded before Basic', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const { http, calls } = tokenHttp([tokenResponse('jwt-1')]);
  const app = newApp(
    {
      oauth2TokenUrl: 'https://idp.test/token',
      oauth2ClientId: "a b!c'd(e)f*g~h@i:j/k",
      oauth2ClientSecret: "s p!q'r(s)t*u~v@w:x/y",
    },
    farm,
    clock,
    { tokenHttp: http },
  );

  await app.start();
  await flush();
  const id = 'a+b%21c%27d%28e%29f%2Ag%7Eh%40i%3Aj%2Fk';
  const secret = 's+p%21q%27r%28s%29t%2Au%7Ev%40w%3Ax%2Fy';
  assert.equal(calls[0].authorization, `Basic ${Buffer.from(`${id}:${secret}`).toString('base64')}`);
  await stopApp(app, farm.hubs[0]);
});

appTest('an expires_in that is missing reads as 60 s, warns once, and one past the cap as 10 years', async () => {
  const warnings = [];
  const original = process.emitWarning;
  process.emitWarning = (warning, options) => {
    warnings.push({ message: String(warning), code: typeof options === 'object' ? options.code : undefined });
  };
  try {
    const clock = fakeClock(0);
    const farm = hubFarm({ heartbeatIntervalMs: 1_000_000 });
    const { http, calls } = tokenHttp([
      { status: 200, body: JSON.stringify({ access_token: 'jwt-1' }) },
      { status: 200, body: JSON.stringify({ access_token: 'jwt-2', expires_in: null }) },
    ]);
    const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
      tokenHttp: http,
    });
    await app.start();
    await flush();
    assert.equal(app.authStatus().tokenExpiresAt, 60_000);
    const noExpiry = warnings.filter((entry) => entry.code === 'SNODRA_CREDENTIALS');
    assert.equal(noExpiry.length, 1, 'a missing expires_in is warned once');
    assert.match(noExpiry[0].message, /without an expires_in/);
    // The 60 s token is renewed with 12 s left; the second answer with a null expires_in does not warn again.
    clock.advance(48_000);
    await flush();
    assert.equal(calls.length, 2);
    assert.equal(app.authStatus().tokenExpiresAt, 108_000);
    assert.equal(warnings.filter((entry) => entry.code === 'SNODRA_CREDENTIALS').length, 1);
    await stopApp(app, farm.hubs[0]);

    const clock2 = fakeClock(0);
    const farm2 = hubFarm({ heartbeatIntervalMs: 1_000_000 });
    const second = tokenHttp([
      {
        status: 200,
        body: JSON.stringify({ access_token: 'jwt-1', expires_in: 999_999_999 }),
      },
    ]);
    const capped = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm2, clock2, {
      tokenHttp: second.http,
    });
    await capped.start();
    await flush();
    assert.equal(capped.authStatus().tokenExpiresAt, 10 * 365 * 24 * 3600 * 1000);
    await stopApp(capped, farm2.hubs[0]);
  } finally {
    process.emitWarning = original;
  }
});

appTest('only HTTP 200 is a token endpoint success', async () => {
  for (const statusCode of [201, 204, 299, 302, 400, 500]) {
    const clock = fakeClock(0);
    const farm = hubFarm();
    const { http, calls } = tokenHttp([
      { status: statusCode, body: JSON.stringify({ access_token: 'jwt-1', token_type: 'Bearer', expires_in: 100 }) },
    ]);
    const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
      tokenHttp: http,
    });
    await app.start();
    await flush();
    assert.equal(calls.length, 1);
    assert.equal(farm.hubs.length, 0, `HTTP ${statusCode} opens no stream`);
    assert.match(app.authStatus().lastTokenError ?? '', new RegExp(`HTTP ${statusCode}`));
    assert.equal(app.rejection()?.code, 'UNAUTHENTICATED');
    await app.shutdown();
  }
});

appTest('expires_in must be a positive JSON number, never a numeric string', async () => {
  for (const expiresIn of ['60', ' 60 ', true, false, 0, -5, [], {}]) {
    const clock = fakeClock(0);
    const farm = hubFarm();
    const { http } = tokenHttp([
      { status: 200, body: JSON.stringify({ access_token: 'jwt-1', token_type: 'Bearer', expires_in: expiresIn }) },
    ]);
    const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
      tokenHttp: http,
    });
    await app.start();
    await flush();
    assert.equal(farm.hubs.length, 0, `expires_in ${JSON.stringify(expiresIn)} opens no stream`);
    assert.match(app.authStatus().lastTokenError ?? '', /expires_in that is not a positive number/);
    assert.equal(app.rejection()?.code, 'UNAUTHENTICATED');
    await app.shutdown();
  }
});

appTest('a token_type that is not Bearer is refused and opens no stream', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const { http } = tokenHttp([{ status: 200, body: JSON.stringify({ access_token: 'jwt-1', token_type: 'mac' }) }]);
  const app = newApp({ oauth2TokenUrl: 'https://idp.test/token', oauth2ClientSecret: 's3cret' }, farm, clock, {
    tokenHttp: http,
  });

  await app.start();
  await flush();
  assert.equal(farm.hubs.length, 0);
  assert.match(app.authStatus().lastTokenError ?? '', /token_type that is not Bearer/);
  assert.equal(app.rejection()?.code, 'UNAUTHENTICATED');
});

appTest('a deleted token file keeps the last token read', async () => {
  const clock = fakeClock(0);
  const farm = hubFarm();
  const path = tokenFile('file-1\n');
  const app = newApp({ tokenFile: path }, farm, clock);

  await app.start();
  await flush();
  rmSync(path);
  farm.hubs[0].drop(status.UNAVAILABLE, 'the hub went away');
  await flush();
  clock.advance(500);
  await flush();
  assert.equal(farm.hubs.length, 2);
  assert.equal(tokenOf(farm.hubs[1].registers[0]), 'file-1');
  await stopApp(app, farm.hubs[1]);
});

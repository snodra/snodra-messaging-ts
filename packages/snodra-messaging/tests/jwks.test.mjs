import assert from 'node:assert/strict';
import test from 'node:test';
import { UnauthenticatedError } from '../dist/index.js';
import { jwksVerifier } from '../dist/internal/jwks.js';
import { claimsAt, jwksDocument, jwksEndpoint, signToken, signWithOtherKey } from './jwks-fixture.mjs';

const NOW = 1_700_000_000_000;
const ISSUER = 'https://issuer.test/';

function verifier(endpoint, overrides = {}) {
  return jwksVerifier({
    url: 'https://issuer.test/keys',
    issuer: ISSUER,
    now: () => NOW,
    http: endpoint.http,
    ...overrides,
  });
}

async function refused(promise, pattern) {
  await assert.rejects(promise, (error) => error instanceof UnauthenticatedError && pattern.test(error.message));
}

test('a valid token becomes the caller only after its signature and claims', async () => {
  const endpoint = jwksEndpoint();
  const verify = verifier(endpoint);
  const caller = await verify(signToken(claimsAt(NOW)));
  assert.equal(caller.subject, 'u-1');
  assert.deepEqual(caller.roles, []);
  assert.equal(caller.claims.iss, ISSUER);
  assert.equal(endpoint.fetches, 1);

  // The keys are cached: a second token reads no endpoint.
  await verify(signToken(claimsAt(NOW, ISSUER, { sub: 'u-2' })));
  assert.equal(endpoint.fetches, 1);
});

test('reads the roles from the configured claim path or from scope', async () => {
  const nestedEndpoint = jwksEndpoint();
  const nested = signToken(claimsAt(NOW, ISSUER, { realm_access: { roles: ['admin', 'reader', 'admin', '  '] } }));
  const caller = await verifier(nestedEndpoint, { rolesClaim: 'realm_access.roles' })(nested);
  assert.deepEqual(caller.roles, ['admin', 'reader']);
  assert.equal(nestedEndpoint.fetches, 1);

  const scoped = signToken(claimsAt(NOW, ISSUER, { scope: 'orders.read  orders.write' }));
  const byScope = await verifier(jwksEndpoint(), { rolesClaim: 'scope' })(scoped);
  assert.deepEqual(byScope.roles, ['orders.read', 'orders.write']);

  // An absent or malformed claim is no role, never an error.
  const missing = await verifier(jwksEndpoint(), { rolesClaim: 'groups' })(signToken(claimsAt(NOW)));
  assert.deepEqual(missing.roles, []);
});

test('refuses a token another key signed', async () => {
  const endpoint = jwksEndpoint();
  await refused(verifier(endpoint)(signWithOtherKey(claimsAt(NOW))), /invalid token/);
});

test('refuses a token of another issuer', async () => {
  const endpoint = jwksEndpoint();
  await refused(verifier(endpoint)(signToken(claimsAt(NOW, 'https://other.test/'))), /issuer/);
});

test('refuses an expired token, allowing the references clock skew', async () => {
  const endpoint = jwksEndpoint();
  const seconds = Math.floor(NOW / 1000);
  await refused(verifier(endpoint)(signToken(claimsAt(NOW, ISSUER, { exp: seconds - 120 }))), /expired/);
  // Inside the 60 s skew it is still accepted, as the released libraries accept it.
  const skewed = await verifier(endpoint)(signToken(claimsAt(NOW, ISSUER, { exp: seconds - 30 })));
  assert.equal(skewed.subject, 'u-1');
});

test('refuses a token that is not valid yet and one without an expiry', async () => {
  const endpoint = jwksEndpoint();
  const seconds = Math.floor(NOW / 1000);
  await refused(verifier(endpoint)(signToken(claimsAt(NOW, ISSUER, { nbf: seconds + 120 }))), /not valid yet/);
  const { exp: _exp, ...noExpiry } = claimsAt(NOW);
  await refused(verifier(endpoint)(signToken(noExpiry)), /expiry/);
});

test('an unknown key id refreshes the keys, at most once per 30 s since the last fetch', async () => {
  let clock = NOW;
  const endpoint = jwksEndpoint(jwksDocument(['key-1']));
  const verify = verifier(endpoint, { now: () => clock });
  await verify(signToken(claimsAt(NOW)));
  assert.equal(endpoint.fetches, 1);

  // The issuer rotated its keys: within 30 s of the last fetch the unknown kid fails without a fetch.
  endpoint.document = jwksDocument(['key-1', 'key-2']);
  await refused(verify(signToken(claimsAt(NOW), { kid: 'key-2' })), /unknown signing key/);
  assert.equal(endpoint.fetches, 1);
  clock += 29_999;
  await refused(verify(signToken(claimsAt(NOW), { kid: 'key-2' })), /unknown signing key/);
  assert.equal(endpoint.fetches, 1);

  // Once 30 s passed since that fetch, the next unknown kid fetches once and finds the new key.
  clock += 1;
  const rotated = await verify(signToken(claimsAt(NOW), { kid: 'key-2' }));
  assert.equal(rotated.subject, 'u-1');
  assert.equal(endpoint.fetches, 2);

  // A second unknown kid within the interval does not fetch again.
  await refused(verify(signToken(claimsAt(NOW), { kid: 'key-3' })), /unknown signing key/);
  assert.equal(endpoint.fetches, 2);
});

test('a key that is published but unusable is refused as such', async () => {
  const document = jwksDocument(['key-1']);
  document.keys.push({ kty: 'EC', kid: 'ec-1', crv: 'P-256', x: 'AA', y: 'AA' });
  const endpoint = jwksEndpoint(document);
  await refused(verifier(endpoint)(signToken(claimsAt(NOW), { kid: 'ec-1' })), /unusable signing key/);
});

test('a JWKS that cannot be fetched refuses the token as UNAUTHENTICATED', async () => {
  const token = signToken(claimsAt(NOW));
  const cases = [
    { what: 'a transport failure', http: async () => Promise.reject(new Error('connection refused')) },
    { what: 'a non-2xx answer', http: async () => ({ ok: false, status: 503, text: async () => 'down' }) },
    { what: 'a body that is not JSON', http: async () => ({ ok: true, status: 200, text: async () => 'not json' }) },
    { what: 'a document without keys', http: async () => ({ ok: true, status: 200, text: async () => '{}' }) },
    {
      what: 'a body over the limit',
      http: async () => ({ ok: true, status: 200, text: async () => 'x'.repeat(1 << 21) }),
    },
  ];
  for (const { what, http } of cases) {
    await refused(verifier({ http })(token), /signing keys unavailable/);
    assert.ok(what);
  }
});

test('a failed first load is tried again after 500 ms, not at the next token sooner', async () => {
  let clock = NOW;
  let attempts = 0;
  const http = async () => {
    attempts += 1;
    if (attempts === 1) {
      throw new Error('the endpoint is down');
    }
    return { ok: true, status: 200, text: async () => JSON.stringify(jwksDocument()) };
  };
  const verify = verifier({ http }, { now: () => clock });
  await refused(verify(signToken(claimsAt(NOW))), /signing keys unavailable/);
  await refused(verify(signToken(claimsAt(NOW))), /signing keys unavailable/);
  assert.equal(attempts, 1, 'within the backoff the token fails without fetching');
  clock += 499;
  await refused(verify(signToken(claimsAt(NOW))), /signing keys unavailable/);
  assert.equal(attempts, 1);
  clock += 1;
  const caller = await verify(signToken(claimsAt(NOW)));
  assert.equal(caller.subject, 'u-1');
  assert.equal(attempts, 2);
});

test('a failed first load backs off 500 ms doubling to a 5 s cap', async () => {
  let clock = NOW;
  let attempts = 0;
  const http = async () => {
    attempts += 1;
    throw new Error('the endpoint is down');
  };
  const verify = verifier({ http }, { now: () => clock });
  const refusesAt = async (ms, expectedAttempts) => {
    clock += ms;
    await refused(verify(signToken(claimsAt(NOW))), /signing keys unavailable/);
    assert.equal(attempts, expectedAttempts, `after ${ms} ms at ${clock}`);
  };
  await refused(verify(signToken(claimsAt(NOW))), /signing keys unavailable/);
  assert.equal(attempts, 1);
  // Each failure waits 500, 1000, 2000, 4000, then never more than 5000 ms.
  await refusesAt(0, 1);
  await refusesAt(499, 1);
  await refusesAt(1, 2);
  await refusesAt(999, 2);
  await refusesAt(1, 3);
  await refusesAt(1999, 3);
  await refusesAt(1, 4);
  await refusesAt(3999, 4);
  await refusesAt(1, 5);
  await refusesAt(4999, 5);
  await refusesAt(1, 6);
  await refusesAt(4999, 6);
  await refusesAt(1, 7);
  await refusesAt(4999, 7);
  await refusesAt(1, 8);
});

test('concurrent tokens share one fetch', async () => {
  let fetches = 0;
  let release;
  const gate = new Promise((resolve) => {
    release = resolve;
  });
  const http = async () => {
    fetches += 1;
    await gate;
    return { ok: true, status: 200, text: async () => JSON.stringify(jwksDocument()) };
  };
  const verify = verifier({ http });
  const both = Promise.all([verify(signToken(claimsAt(NOW))), verify(signToken(claimsAt(NOW)))]);
  release();
  const callers = await both;
  assert.equal(callers.length, 2);
  assert.equal(fetches, 1);
});

test('the fetch is bounded and asks the configured URL', async () => {
  let seen;
  const http = async (url, init) => {
    seen = { url, signal: init.signal };
    return { ok: true, status: 200, text: async () => JSON.stringify(jwksDocument()) };
  };
  await jwksVerifier({
    url: 'https://issuer.test/keys',
    issuer: ISSUER,
    now: () => NOW,
    http,
  })(signToken(claimsAt(NOW)));
  assert.equal(seen.url, 'https://issuer.test/keys');
  assert.equal(seen.signal instanceof AbortSignal, true);
  assert.equal(seen.signal.aborted, false);
});

test('refuses a token that is not a signed RS256 JWS, naming why', async () => {
  const endpoint = jwksEndpoint();
  const verify = verifier(endpoint);
  const claims = claimsAt(NOW);
  const cases = [
    { what: 'an encrypted token', token: 'a.b.c.d.e', reason: /unsupported token/ },
    { what: 'two segments', token: 'a.b', reason: /unreadable token/ },
    { what: 'a header that is not JSON', token: 'not-json.e30.c2ln', reason: /unreadable token/ },
    {
      what: 'another algorithm',
      token: signToken(claims, { header: { alg: 'HS256', kid: 'key-1' } }),
      reason: /unsupported token algorithm/,
    },
    {
      what: 'no kid',
      token: signToken(claims, { header: { alg: 'RS256' } }),
      reason: /no kid/,
    },
    {
      what: 'a critical header',
      token: signToken(claims, { header: { alg: 'RS256', kid: 'key-1', crit: ['exp'] } }),
      reason: /critical header/,
    },
  ];
  for (const { what, token, reason } of cases) {
    await refused(verify(token), reason);
    assert.ok(what);
  }
  // None of them reached the endpoint: the shape is judged before the keys are needed.
  assert.equal(endpoint.fetches, 0);
});

import assert from 'node:assert/strict';
import test from 'node:test';
import { UnauthenticatedError } from '../dist/index.js';
import { jwksVerifier } from '../dist/internal/jwks.js';
import { claimsAt, jwksDocument, signToken } from './jwks-fixture.mjs';

/**
 * The production JWKS fetch (`fetchJwks` in `src/internal/jwks.ts`) is exercised through the
 * verifier's default HTTP seam with a stubbed `globalThis.fetch`: no socket is opened, and the
 * request rules, the streamed 1 MiB cap and the abort bound are what is pinned here.
 */

const NOW = 1_700_000_000_000;
const ISSUER = 'https://issuer.test/';
const originalFetch = globalThis.fetch;

test.afterEach(() => {
  globalThis.fetch = originalFetch;
});

function stubFetch(handler) {
  const calls = [];
  globalThis.fetch = async (url, init) => {
    calls.push({ url, init });
    return handler(url, init);
  };
  return calls;
}

function bodyOf(text) {
  const bytes = new TextEncoder().encode(text);
  return new ReadableStream({
    start(controller) {
      controller.enqueue(bytes);
      controller.close();
    },
  });
}

function verifier(overrides = {}) {
  return jwksVerifier({
    url: 'https://issuer.test/keys',
    issuer: ISSUER,
    now: () => NOW,
    ...overrides,
  });
}

function token() {
  return signToken(claimsAt(NOW));
}

async function unavailable(promise) {
  await assert.rejects(
    promise,
    (error) => error instanceof UnauthenticatedError && /signing keys unavailable/.test(error.message),
  );
}

test('the production fetch asks for JSON, refuses redirects and reads the JWKS', async () => {
  const calls = stubFetch(() => ({
    ok: true,
    status: 200,
    body: bodyOf(JSON.stringify(jwksDocument())),
  }));

  const caller = await verifier()(token());
  assert.equal(caller.subject, 'u-1');
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, 'https://issuer.test/keys');
  assert.equal(calls[0].init.redirect, 'error');
  assert.deepEqual(calls[0].init.headers, { accept: 'application/json' });
  assert.equal(calls[0].init.signal instanceof AbortSignal, true);
  assert.equal(calls[0].init.signal.aborted, false);
});

test('a fetch that refuses a redirect or fails is UNAUTHENTICATED', async () => {
  // `fetch` rejects when `redirect: 'error'` meets a redirect, and on a transport failure; both
  // reach the caller as the short reason, never an internal error.
  stubFetch(() => Promise.reject(new TypeError('unexpected redirect')));
  await unavailable(verifier()(token()));
});

test('the production fetch cancels a body over the 1 MiB cap', { timeout: 2000 }, async () => {
  let cancelled = false;
  let chunks = 0;
  const stream = new ReadableStream({
    pull(controller) {
      if (chunks === 20) {
        controller.close();
        return;
      }
      chunks += 1;
      controller.enqueue(new Uint8Array(64 * 1024));
    },
    cancel() {
      cancelled = true;
    },
  });
  stubFetch(() => ({ ok: true, status: 200, body: stream }));

  await unavailable(verifier()(token()));
  // 1 MiB is 16 chunks of 64 KiB; the next one trips the cap and cancels the read.
  assert.ok(chunks >= 17);
  assert.equal(cancelled, true);
});

test('the production fetch is bounded by its abort signal', async () => {
  let signal;
  stubFetch((_url, init) => {
    signal = init.signal;
    return new Promise((_resolve, reject) => {
      init.signal.addEventListener('abort', () => reject(init.signal.reason), { once: true });
    });
  });

  const started = Date.now();
  await unavailable(verifier({ fetchTimeoutMs: 10 })(token()));
  assert.equal(signal.aborted, true);
  // The bound is the verifier's, not the test runner's: a 10 ms signal ends the wait promptly.
  assert.ok(Date.now() - started < 2000);
});

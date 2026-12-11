import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { syncBuiltinESMExports } from 'node:module';
import test from 'node:test';
import * as snodra from '../dist/index.js';

const { verifyWebhook, webhookHmacHex, WEBHOOK_SECRET_HEADER, WEBHOOK_SIGNATURE_HEADER } = snodra;
const body = new TextEncoder().encode('The quick brown fox jumps over the lazy dog');
const signature = 'f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8';

test('webhook HMAC matches the raw-body SHA-256 vector', () => {
  assert.equal(webhookHmacHex('key', body), signature);
  assert.throws(() => webhookHmacHex('', body), /secret.*empty/);
});

test('webhook shared secret supports case-insensitive Headers and the first value of a record array', () => {
  assert.equal(WEBHOOK_SECRET_HEADER, 'X-Snodra-Webhook-Secret');
  assert.equal(WEBHOOK_SIGNATURE_HEADER, 'X-Snodra-Signature');
  assert.equal(verifyWebhook('key', undefined, new Headers({ 'x-snodra-webhook-secret': 'key' }), body), true);
  assert.equal(verifyWebhook('rotated', 'key', { 'X-SNODRA-WEBHOOK-SECRET': ['key', 'other'] }, body), true);
  assert.equal(verifyWebhook('rotated', 'key', { 'X-SNODRA-WEBHOOK-SECRET': ['other', 'key'] }, body), false);
  assert.equal(verifyWebhook('key', undefined, { 'x-snodra-webhook-secret': 'Key' }, body), false);
});

test('webhook signature supports rotation, optional prefix, and case-insensitive hex', () => {
  assert.equal(verifyWebhook('key', undefined, new Headers({ 'X-Snodra-Signature': signature }), body), true);
  const headers = { 'X-snodra-SIGNATURE': [`SHA256=${signature.toUpperCase()}`, 'ignored'] };
  assert.equal(verifyWebhook('rotated', 'key', headers, body), true);
  assert.equal(verifyWebhook('', 'key', headers, body), true);
  assert.equal(verifyWebhook('key', undefined, { ...headers, 'X-Snodra-Webhook-Secret': 'wrong' }, body), true);
  assert.equal(verifyWebhook('key', undefined, headers, body.subarray(0, body.length - 1)), false);
  assert.equal(verifyWebhook('key', undefined, { 'X-snodra-SIGNATURE': ['bad', signature] }, body), false);
});

test('webhook rejects missing, empty, malformed and unequal-length credentials', () => {
  assert.equal(verifyWebhook('', '', { 'X-Snodra-Webhook-Secret': '' }, body), false);
  const emptyKeyHmac = crypto.createHmac('sha256', '').update(body).digest('hex');
  assert.equal(verifyWebhook('', undefined, { 'X-Snodra-Signature': emptyKeyHmac }, body), false);
  for (const headers of [
    {},
    { 'X-Snodra-Webhook-Secret': ['longer'] },
    { 'X-Snodra-Signature': undefined },
    { 'X-Snodra-Signature': [] },
    { 'X-Snodra-Signature': 'sha256=' },
    { 'X-Snodra-Signature': signature.slice(1) },
    { 'X-Snodra-Signature': `${signature}g` },
    { 'X-Snodra-Signature': `${signature.slice(0, -1)}g` },
  ]) {
    assert.equal(verifyWebhook('key', '', headers, body), false);
  }
});

test('webhook compares equal-length credentials using the timing-safe primitive for both secrets', (tc) => {
  const compare = tc.mock.method(crypto, 'timingSafeEqual');
  syncBuiltinESMExports();
  try {
    const headers = { 'X-Snodra-Webhook-Secret': 'key', 'X-Snodra-Signature': signature };
    assert.equal(verifyWebhook('key', 'old', headers, body), true);
    assert.deepEqual(
      compare.mock.calls
        .map(({ arguments: [expected, given] }) => [expected.length, given.length])
        .sort(([left], [right]) => left - right),
      [
        [3, 3],
        [3, 3],
        [64, 64],
        [64, 64],
      ],
    );
  } finally {
    compare.mock.restore();
    syncBuiltinESMExports();
  }
});

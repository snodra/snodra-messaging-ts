import assert from 'node:assert/strict';
import test from 'node:test';
import { message, t } from 'snodra-messaging';

test('the package entry point exposes message and t', () => {
  assert.equal(typeof message, 'function');
  assert.equal(typeof t.object, 'function');
  const Ping = message('pkg.Ping', { shape: t.object({ id: t.string() }) });
  assert.deepEqual(Ping({ id: 'x' }), { id: 'x' });
  assert.equal(Ping.type, 'pkg.Ping');
});

test('the package does not expose an internal subpath', async () => {
  await assert.rejects(import('snodra-messaging/dist/message.js'), { code: 'ERR_PACKAGE_PATH_NOT_EXPORTED' });
  await assert.rejects(import('snodra-messaging/dist/internal/payload.js'), { code: 'ERR_PACKAGE_PATH_NOT_EXPORTED' });
});

import assert from 'node:assert/strict';
import test from 'node:test';
import { getContainerRuntimeClient } from 'testcontainers';
import { freePort, skipOrFail, startContainer } from './containers.mjs';

const ALPINE = 'alpine@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f';

test('skipOrFail lets a test run when Docker is available', () => {
  const t = {
    skip() {
      throw new Error('must not skip');
    },
  };
  assert.equal(skipOrFail(t, true), true);
});

test('skipOrFail skips a test locally when Docker is unavailable', () => {
  let message = '';
  const t = {
    skip(m) {
      message = m;
    },
  };
  const saved = process.env.CI;
  delete process.env.CI;
  try {
    assert.equal(skipOrFail(t, false), false);
  } finally {
    if (saved === undefined) delete process.env.CI;
    else process.env.CI = saved;
  }
  assert.match(message, /Docker/);
});

test('skipOrFail fails a test when Docker is unavailable in CI', () => {
  const t = { skip() {} };
  const saved = process.env.CI;
  process.env.CI = '1';
  try {
    assert.throws(() => skipOrFail(t, false), /Docker/);
  } finally {
    if (saved === undefined) delete process.env.CI;
    else process.env.CI = saved;
  }
});

test('freePort hands out a port nothing listens on', async () => {
  const first = await freePort();
  const second = await freePort();
  assert.ok(Number.isInteger(first) && first > 1024);
  assert.notEqual(first, second);
});

test('startContainer refuses an image without a digest', async () => {
  await assert.rejects(startContainer({ image: 'alpine:3.22', ports: {}, waitFor: { log: 'listening' } }), /digest/);
});

test('startContainer starts, waits for a log line, maps a port and stops', async (t) => {
  if (!skipOrFail(t)) return;
  const container = await startContainer({
    image: ALPINE,
    ports: { shell: 80 },
    waitFor: { log: 'listening' },
    command: ['sh', '-c', 'echo listening && sleep 60'],
  });
  try {
    // The daemon's host: `localhost` for a local daemon, the remote one behind DOCKER_HOST=tcp://.
    assert.ok(container.host.length > 0);
    assert.match(container.name, /^snodra-ts-/);
    assert.ok(container.port('shell') > 1024);
    assert.equal(typeof container.id, 'string');
  } finally {
    await container.stop();
  }
  await container.stop();
});

test('startContainer binds a port to the exact host port asked for', async (t) => {
  if (!skipOrFail(t)) return;
  const hostPort = await freePort();
  const container = await startContainer({
    image: ALPINE,
    // A broker that advertises a listener has to know its port before it starts, so the helper can
    // bind a container port to one exact host port instead of a random one.
    ports: { shell: { container: 80, host: hostPort } },
    waitFor: { log: 'listening' },
    command: ['sh', '-c', 'echo listening && sleep 60'],
  });
  try {
    assert.equal(container.port('shell'), hostPort);
  } finally {
    await container.stop();
  }
});

test('startContainer removes its own container when the wait fails', async (t) => {
  if (!skipOrFail(t)) return;
  const error = await startContainer({
    image: ALPINE,
    ports: { shell: 80 },
    waitFor: { log: 'never-printed' },
    command: ['sh', '-c', 'sleep 60'],
    startupTimeoutMs: 2_000,
  }).then(
    () => assert.fail('the start should have failed'),
    (failure) => failure,
  );
  const name = /snodra-ts-[0-9a-f-]{36}/.exec(error.message)?.[0];
  assert.ok(name, `the error names the container: ${error.message}`);
  const runtime = await getContainerRuntimeClient();
  const left = (await runtime.container.list()).filter((info) => (info.Names ?? []).includes(`/${name}`));
  assert.deepEqual(left, []);
});

import assert from 'node:assert/strict';
import test from 'node:test';
import { App } from 'snodra-messaging';
import { NoticeKind, Request, RequestKind, ServerMessage } from '../../../packages/snodra-messaging/dist/hubpb/hub.js';
import { scriptedHub } from '../../../packages/snodra-messaging/tests/scripted-hub.mjs';
import { envFrom } from '../dist/env.js';
import { registerHandlers } from '../dist/handlers.js';
import { Notices } from '../dist/notices.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

async function waitFor(done, what, ms = 5000) {
  const deadline = Date.now() + ms;
  while (!(await done())) {
    if (Date.now() > deadline) {
      assert.fail(`timed out waiting for ${what}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

let next = 0;

/** Asks `conformance.View` on the hub's stream and returns the decoded answer. */
async function view(hub) {
  next += 1;
  const id = `view-${next}`;
  hub.send(
    ServerMessage.create({
      message: {
        $case: 'request',
        request: Request.create({
          id,
          kind: RequestKind.QUERY,
          type: 'conformance.View',
          payload: encoder.encode('{}'),
          headers: {},
        }),
      },
    }),
  );
  let reply;
  await waitFor(() => {
    reply = hub.received.find((m) => m.message?.$case === 'reply' && m.message.reply.requestId === id);
    return reply !== undefined;
  }, `the answer to ${id}`);
  assert.equal(reply.message.reply.result.$case, 'payload');
  return JSON.parse(decoder.decode(reply.message.reply.result.payload));
}

test('view lists notices', { timeout: 15_000 }, async () => {
  const env = envFrom({
    CONFORMANCE_SERVICE_NAME: 'conformance-typescript',
    CONFORMANCE_INSTANCE_ID: 'instance-1',
    CONFORMANCE_HUBS: '127.0.0.1:7000',
  });
  const hub = scriptedHub();
  const notices = new Notices();
  const app = new App(env.settings, { onNotice: notices.keep, dial: () => hub.client });
  const sends = registerHandlers(app, env, notices);
  const warning = process.emitWarning;
  process.emitWarning = () => {};
  try {
    await app.start();
    await waitFor(() => hub.acks.length === 1, 'the RegisterAck');
    assert.deepEqual((await view(hub)).notices, []);

    const kinds = [NoticeKind.NOTICE_KIND_DEPRECATED, NoticeKind.NOTICE_KIND_INCOMPATIBLE, 9];
    for (let n = 1; n <= 18; n += 1) {
      hub.notify({
        kind: kinds[n % 3],
        type: `conformance.T${n}`,
        payloadVersion: n,
        responseVersion: n % 2,
        event: n % 2 === 0,
        message: `notice ${n}`,
        retireAtMs: BigInt(n),
      });
    }
    let listed;
    await waitFor(async () => {
      listed = (await view(hub)).notices;
      return listed.length === 16 && listed[15].type === 'conformance.T18';
    }, 'the 16 newest notices');
    assert.deepEqual(listed.slice(0, 3), [
      {
        kind: 'deprecated',
        type: 'conformance.T3',
        payloadVersion: 3,
        responseVersion: 1,
        event: false,
        message: 'notice 3',
      },
      {
        kind: 'incompatible',
        type: 'conformance.T4',
        payloadVersion: 4,
        responseVersion: 0,
        event: true,
        message: 'notice 4',
      },
      {
        kind: 'unknown',
        type: 'conformance.T5',
        payloadVersion: 5,
        responseVersion: 1,
        event: false,
        message: 'notice 5',
      },
    ]);
  } finally {
    process.emitWarning = warning;
    const stopping = app.shutdown();
    void hub.halfClosed.then(() => hub.end());
    await stopping;
    await sends.close();
  }
});

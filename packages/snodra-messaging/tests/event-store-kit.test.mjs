import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { EVENT_HEADERS, EventStoreUnsupportedError, MemoryEventStore, MemoryStore } from '../dist/index.js';
import { EVENT_STORE_CHECKS, EVENT_STORE_L3_CHECKS, runEventStoreConformance } from '../dist/testing/index.js';

// The event-store conformance kit: its nine ids, its run against the in-memory event store, its
// six level-3 ids and the capability forms a store's declarations pick, and its failure naming a
// broken store and the check that caught it.

// The specification's nine level-2 event-store check ids (`L2-EVENT-STORE-KIT`), in its order. A
// missing, renamed or reordered check fails this test.
const REFERENCE_CHECKS = [
  'headers_round_trip',
  'same_key_arrives_in_publish_order',
  'every_processor_gets_every_event',
  'instances_share_a_processor',
  'a_joining_instance_announces_its_first_assignment',
  'an_instance_left_without_segments_closes_its_change',
  'unacked_delivery_is_redelivered',
  'redelivered_after_commit_is_skipped',
  'paused_subscription_receives_nothing_and_resumes_in_place',
];

// The specification's six level-3 event-store check ids, in the Rust kit's order; a run picks one
// form of each capability pair.
const REFERENCE_CHECKS_L3 = [
  'replay_from_earliest_redelivers_history',
  'admin_without_replay_is_unsupported',
  'lag_counts_unacked',
  'lag_unknown_without_capability',
  'dead_letter_source_receives',
  'no_browser_without_capability',
];

/** The kit of the in-memory event store, one instance per call, as its own tests hand it. */
function memoryKit() {
  const events = new MemoryEventStore();
  return {
    source: 'conformance.events',
    open: () => events,
    markers: new MemoryStore().processed,
  };
}

/** The in-memory event store with one standard header dropped, for the kit's own failure test. */
class HeaderDroppingStore extends MemoryEventStore {
  name = 'header-dropping';

  async publish(event) {
    const headers = { ...event.headers };
    delete headers[EVENT_HEADERS.correlationId];
    return super.publish({ ...event, headers });
  }
}

test('the nine check ids are the specification list, in order, and checks.txt holds them', () => {
  const ids = EVENT_STORE_CHECKS.map((check) => check.id);
  assert.deepEqual(ids, REFERENCE_CHECKS);
  assert.equal(new Set(ids).size, ids.length, 'each id once');
  const listed = readFileSync(new URL('../src/testing/checks.txt', import.meta.url), 'utf8')
    .trimEnd()
    .split('\n');
  assert.deepEqual(listed, REFERENCE_CHECKS, 'checks.txt is the same list');
  for (const check of EVENT_STORE_CHECKS) {
    assert.equal(typeof check.run, 'function', `${check.id} runs`);
  }
});

test('the kit runs every check against the in-memory event store', async () => {
  await runEventStoreConformance(memoryKit());
});

test('a check can be run by itself on a kit', async () => {
  const check = EVENT_STORE_CHECKS.find((one) => one.id === 'headers_round_trip');
  assert.ok(check, 'the kit exposes headers_round_trip');
  await check.run(memoryKit());
});

test('a broken store fails the check that caught it, naming the check and the store', async () => {
  const events = new HeaderDroppingStore();
  const kit = { source: 'conformance.events', open: () => events, markers: new MemoryStore().processed };
  await assert.rejects(
    runEventStoreConformance(kit),
    (error) =>
      /event store conformance check `headers_round_trip` failed on event store `header-dropping`/.test(
        error.message,
      ) && /header correlationId delivered/.test(error.message),
  );
  const check = EVENT_STORE_CHECKS.find((one) => one.id === 'headers_round_trip');
  assert.ok(check, 'the kit exposes headers_round_trip');
  await assert.rejects(check.run(kit), /header correlationId delivered/, 'the check alone fails the same way');
});

test('the kit refuses a level it does not run', async () => {
  await assert.rejects(
    runEventStoreConformance(memoryKit(), { level: 4 }),
    /the event-store kit runs level 2 or 3, not 4/,
  );
});

test('the six level-3 check ids are the specification list, in order, and checks-l3.txt holds them', () => {
  const ids = EVENT_STORE_L3_CHECKS.map((check) => check.id);
  assert.deepEqual(ids, REFERENCE_CHECKS_L3);
  assert.equal(new Set(ids).size, ids.length, 'each id once');
  const listed = readFileSync(new URL('../src/testing/checks-l3.txt', import.meta.url), 'utf8')
    .trimEnd()
    .split('\n');
  assert.deepEqual(listed, REFERENCE_CHECKS_L3, 'checks-l3.txt is the same list');
  for (const check of EVENT_STORE_L3_CHECKS) {
    assert.equal(typeof check.run, 'function', `${check.id} runs`);
  }
});

test('the level-3 run passes the nine and the capability checks on the in-memory store', async () => {
  await runEventStoreConformance(memoryKit(), { level: 3 });
});

// A store that declares neither `replay` nor `lag` (nor `native-dead-letter`): the level-3 run
// still picks exactly one of each pair and always the no-browser one. Its `admin` refuses as a
// store without `replay` does and its `segments()` reports no lag, as one without `lag` does.
class NoCapStore extends MemoryEventStore {
  name = 'no-cap';
  capabilities = new Set();
  supports() {
    return false;
  }
  admin() {
    throw new EventStoreUnsupportedError('replay');
  }
  subscribe(spec) {
    return super.subscribe(spec).then((subscription) => {
      const segments = subscription.segments.bind(subscription);
      subscription.segments = () => segments().map((status) => ({ ...status, lag: undefined }));
      return subscription;
    });
  }
}

// A store that declares `browse`: this kit has no event browser, so the no-browser check cannot
// verify it and says so on stderr rather than passing silently (Go's kit skips it).
class BrowsingStore extends MemoryEventStore {
  name = 'browsing';
  capabilities = new Set(['browse']);
  supports(capability) {
    return capability === 'browse';
  }
}

test('a store without replay and lag runs the unsupported and unknown forms of each pair', async () => {
  const events = new NoCapStore();
  const kit = { source: 'conformance.events', open: () => events, markers: new MemoryStore().processed };
  // The nine still pass on the store's plain event-store side.
  await runEventStoreConformance(kit, { level: 3 });
});

test('a store that declares browse makes the no-browser check say the kit cannot verify it', async () => {
  const events = new BrowsingStore();
  const kit = { source: 'conformance.events', open: () => events, markers: new MemoryStore().processed };
  // `write` on the check's own stderr writes, read back once the check ran.
  const written = [];
  const target = process.stderr;
  const write = target.write.bind(target);
  target.write = (chunk) => {
    written.push(typeof chunk === 'string' ? chunk : chunk.toString());
    return write(chunk);
  };
  try {
    const check = EVENT_STORE_L3_CHECKS.find((one) => one.id === 'no_browser_without_capability');
    assert.ok(check, 'the kit exposes no_browser_without_capability');
    await check.run(kit);
  } finally {
    target.write = write;
  }
  assert.match(
    written.join(''),
    /the store declares browse; this kit has no event browser, so the check cannot be verified/,
    'the check reports the kit difference',
  );
});

test('the package subpath exports the kit, and the core entry point does not', async () => {
  const testing = await import('snodra-messaging/testing');
  assert.equal(typeof testing.runEventStoreConformance, 'function');
  assert.deepEqual(
    testing.EVENT_STORE_CHECKS.map((check) => check.id),
    REFERENCE_CHECKS,
  );
  assert.deepEqual(
    testing.EVENT_STORE_L3_CHECKS.map((check) => check.id),
    REFERENCE_CHECKS_L3,
  );
  // The kit stays off the core entry point: it imports `node:assert/strict`, which a service does not.
  const core = await import('snodra-messaging');
  assert.equal('EVENT_STORE_CHECKS' in core, false);
  assert.equal('EVENT_STORE_L3_CHECKS' in core, false);
  assert.equal('runEventStoreConformance' in core, false);
});

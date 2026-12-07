import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { EVENT_HEADERS, MemoryEventStore, MemoryStore } from '../dist/index.js';
import { EVENT_STORE_CHECKS, runEventStoreConformance } from '../dist/testing/index.js';

// The event-store conformance kit: its nine ids, its run against the in-memory event store, and its
// failure naming a broken store and the check that caught it.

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
  await assert.rejects(runEventStoreConformance(memoryKit(), { level: 3 }), /the event-store kit runs level 2, not 3/);
});

test('the package subpath exports the kit, and the core entry point does not', async () => {
  const testing = await import('snodra-messaging/testing');
  assert.equal(typeof testing.runEventStoreConformance, 'function');
  assert.deepEqual(
    testing.EVENT_STORE_CHECKS.map((check) => check.id),
    REFERENCE_CHECKS,
  );
  // The kit stays off the core entry point: it imports `node:assert/strict`, which a service does not.
  const core = await import('snodra-messaging');
  assert.equal('EVENT_STORE_CHECKS' in core, false);
  assert.equal('runEventStoreConformance' in core, false);
});

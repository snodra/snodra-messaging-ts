/**
 * The conformance kits (`snodra-messaging/testing`): what a third-party add-on runs to prove it
 * implements a port, and what this library's own add-ons run in their tests. Each kit is its own
 * module; this one re-exports what is there now.
 */

export {
  EVENT_STORE_CHECKS,
  type EventStoreCheck,
  type EventStoreKit,
  runEventStoreConformance,
} from './eventstore.js';
export { EVENT_STORE_L3_CHECKS } from './eventstore-l3.js';
export { SAGA_FIXTURE_DEFAULT_TIME, type SagaFixture, sagaFixture } from './saga-fixture.js';
export { MESSAGE_STORE_CHECKS, runStoreConformance, type StoreCheck } from './store.js';
export { MESSAGE_STORE_L3_CHECKS } from './store-l3.js';
export { MESSAGE_STORE_L4_CHECKS } from './store-l4.js';

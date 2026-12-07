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

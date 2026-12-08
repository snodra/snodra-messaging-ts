/**
 * The RabbitMQ Streams event store for Snodra Messaging for TypeScript: the core's `EventStore` on
 * RabbitMQ 3.13 or later with the stream plugin, on `rabbitmq-stream-js-client` 1.1.0.
 *
 * ```ts
 * import { rabbitmq, rabbitmqConfigFromEnv } from 'snodra-messaging-rabbitmq';
 *
 * const events = rabbitmq(rabbitmqConfigFromEnv());
 * ```
 *
 * The wire layout — a super stream, murmur3 partitioning, the consumer name
 * `<service>.<processor>` with the four subscribe properties, the stored offset as the next one to
 * read — is the one every official Snodra library writes. See `src/rabbitmq.ts` and the public page
 * <https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules>.
 *
 * The client has no parameter for the `snodra-member` subscribe property, so the package carries the
 * one-line patch of `src/client-patch.ts` in its own `dist`; nothing rewrites `node_modules`.
 */

export { type RabbitMQConfig, RabbitMQEventStore, rabbitmq, rabbitmqConfigFromEnv } from './rabbitmq.js';
export {
  committedOffset,
  comparePositions,
  HASH_SEED,
  MAX_OFFSET,
  murmur3,
  parsePosition,
  partitionFor,
  positionOf,
  routingKey,
  SINGLE_SEGMENT,
  segmentOf,
} from './routing.js';

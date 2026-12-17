/**
 * The Kafka event store for Snodra Messaging for TypeScript: the core's `EventStore` on Apache
 * Kafka, on `@confluentinc/kafka-javascript` (a native module, librdkafka) with prebuilt binaries
 * for Node 24 and 26.
 *
 * ```ts
 * import { kafka, kafkaConfigFromEnv } from 'snodra-messaging-kafka';
 *
 * const events = kafka(kafkaConfigFromEnv());
 * ```
 *
 * The wire layout — `snodra.events`, murmur2 partitioning, the consumer group
 * `<prefix>.<processor>`, the committed offset as the next one to read — is the one every
 * official Snodra library writes. See `src/kafka.ts` and the public page
 * <https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules>.
 */

export { type KafkaExternalSourceConfig, kafkaExternalSource } from './external-source.js';
export {
  FIXED_OPTIONS,
  type KafkaConfig,
  KafkaEventStore,
  type KafkaSaslMechanism,
  type KafkaSecurityProtocol,
  kafka,
  kafkaConfigFromEnv,
  SASL_MECHANISMS,
  SECURITY_PROTOCOLS,
} from './kafka.js';
export { murmur2, partitionFor } from './offsets.js';

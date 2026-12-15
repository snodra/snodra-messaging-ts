// A block of this add-on's README: the snippet region is the block (readme.test.mjs checks that), and
// `npm run typecheck` compiles this file (tsconfig.readme.json), so the README shows only code that compiles.
import { kafkaExternalSource } from 'snodra-messaging-kafka';

export const source =
  // snippet:begin partner-options
  kafkaExternalSource('partner', 'orders-service', {
    topic: 'partner.orders',
    bootstrapServers: 'partner-kafka:9093',
    options: {
      'security.protocol': 'SASL_SSL',
      'sasl.mechanism': 'PLAIN',
      'sasl.username': 'orders-service',
      'sasl.password': process.env.PARTNER_KAFKA_PASSWORD ?? '',
    },
  });
// snippet:end

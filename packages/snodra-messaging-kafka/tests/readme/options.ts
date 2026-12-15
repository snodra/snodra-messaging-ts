// A block of this add-on's README: the snippet region is the block (readme.test.mjs checks that), and
// `npm run typecheck` compiles this file (tsconfig.readme.json), so the README shows only code that compiles.
// snippet:begin options
import { readFileSync } from 'node:fs';
import { kafka, kafkaConfigFromEnv } from 'snodra-messaging-kafka';

const events = kafka({
  ...kafkaConfigFromEnv(),
  options: {
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'SCRAM-SHA-512',
    'sasl.username': 'orders-service',
    'sasl.password': readFileSync('/run/secrets/kafka-password', 'utf8').trim(),
    'ssl.ca.location': '/etc/kafka/ca.pem',
  },
});
// snippet:end
void events;

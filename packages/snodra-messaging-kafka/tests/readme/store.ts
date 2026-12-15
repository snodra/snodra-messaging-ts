// A block of this add-on's README: the snippet region is the block (readme.test.mjs checks that), and
// `npm run typecheck` compiles this file (tsconfig.readme.json), so the README shows only code that compiles.
import type { MessageStore } from 'snodra-messaging';

declare const yourMessageStore: MessageStore;

// snippet:begin store
import { App, settingsFromEnv } from 'snodra-messaging';
import { kafka, kafkaConfigFromEnv } from 'snodra-messaging-kafka';

const app = new App(settingsFromEnv(), {
  store: yourMessageStore, // the outbox the relay publishes from
  eventStore: kafka(kafkaConfigFromEnv()),
});
// snippet:end
void app;

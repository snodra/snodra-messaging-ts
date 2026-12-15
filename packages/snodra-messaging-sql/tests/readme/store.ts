// A block of this add-on's README: the snippet region is the block (readme.test.mjs checks that), and
// `npm run typecheck` compiles this file (tsconfig.readme.json), so the README shows only code that compiles.
import type { EventStore } from 'snodra-messaging';

declare const yourEventStore: EventStore;

// snippet:begin store
import { App, settingsFromEnv } from 'snodra-messaging';
import { sql, sqlConfigFromEnv } from 'snodra-messaging-sql';

const app = new App(settingsFromEnv(), {
  store: sql(sqlConfigFromEnv()), // the service's own database
  eventStore: yourEventStore,
});
// snippet:end
void app;

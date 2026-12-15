// A block of this add-on's README: the snippet region is the block (readme.test.mjs checks that), and
// `npm run typecheck` compiles this file (tsconfig.readme.json), so the README shows only code that compiles.
import { type MessageStore, message, t } from 'snodra-messaging';

declare const yourMessageStore: MessageStore;
const OrderPlaced = message('orders.OrderPlaced', { shape: t.object({ orderId: t.string() }) });

// snippet:begin partner-source
import { App, settingsFromEnv } from 'snodra-messaging';
import { kafkaExternalSource } from 'snodra-messaging-kafka';

const app = new App(settingsFromEnv(), { store: yourMessageStore });
app.externalSource(
  'partner',
  kafkaExternalSource('partner', 'orders-service', { topic: 'partner.orders' }),
  (record) => ({ event: OrderPlaced(JSON.parse(new TextDecoder().decode(record.payload))) }),
);
// snippet:end

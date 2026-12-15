// A block of this add-on's README: the snippet region is the block (readme.test.mjs checks that), and
// `npm run typecheck` compiles this file (tsconfig.readme.json), so the README shows only code that compiles.
// snippet:begin telemetry
import { context } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { App, settingsFromEnv } from 'snodra-messaging';
import { observability } from 'snodra-messaging-observability';

// The API's own context manager is a no-op: without this one a handler's span is not current
// across its `await`s and the requests it sends carry no trace context.
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

const app = new App(settingsFromEnv(), { telemetry: observability() });
// snippet:end
void app;

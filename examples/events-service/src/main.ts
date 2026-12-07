/**
 * Runs the events example: the service starts on the in-memory stores, serves until SIGTERM or
 * SIGINT, and shuts down in the library's order.
 *
 * `SNODRA_SERVICE_NAME`, `SNODRA_SERVER_ADDRESS` and the other `SNODRA_*` variables configure it;
 * with `SNODRA_SERVER_ENABLED=false` it serves without a hub, answering its own commands and
 * queries in-process.
 */

import { build, settingsFromEnvironment } from './service.js';

async function main(): Promise<void> {
  const settings = settingsFromEnvironment();
  const { app } = build(settings);
  await app.start();
  console.log(`${settings.service}: serving${settings.hubEnabled ? '' : ' without a hub'}; stop with SIGTERM`);
  await app.run();
}

main().catch((error: unknown) => {
  console.error('events-service:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});

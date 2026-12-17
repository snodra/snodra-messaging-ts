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
  // The handlers are installed before the start, so a signal that arrives while the service is
  // starting still stops it; the app is started once (`run()` would start it a second time).
  let stop!: () => void;
  const stopped = new Promise<void>((resolve) => {
    stop = resolve;
  });
  const onSignal = () => stop();
  process.once('SIGTERM', onSignal);
  process.once('SIGINT', onSignal);
  let started = false;
  try {
    await app.start();
    started = true;
    console.log(`${settings.serviceName}: serving${settings.hubEnabled ? '' : ' without a hub'}; stop with SIGTERM`);
    await stopped;
  } finally {
    process.off('SIGTERM', onSignal);
    process.off('SIGINT', onSignal);
    if (started) {
      await app.shutdown();
    }
  }
}

main().catch((error: unknown) => {
  console.error('events-service:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});

/**
 * Runs the conformance service: registers on every hub the runner names, serves the contract's
 * types and stops on SIGTERM or SIGINT within the runner's 5 s.
 */

import { App } from 'snodra-messaging';
import { envFrom } from './env.js';
import { registerHandlers } from './handlers.js';
import { Notices } from './notices.js';

async function main(): Promise<void> {
  const env = envFrom();
  const notices = new Notices();
  const app = new App(env.settings, { onNotice: notices.keep });
  const sends = registerHandlers(app, env, notices);
  try {
    await app.run();
  } finally {
    await sends.close();
  }
}

main().catch((error: unknown) => {
  console.error('conformance-service:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});

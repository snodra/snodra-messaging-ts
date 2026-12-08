/**
 * Runs the store-interop probe: one `App` per store family, serving until SIGTERM or SIGINT and
 * then shutting down in the library's order.
 *
 * `INTEROP_RUN`, `INTEROP_LANGUAGE`, `INTEROP_FAMILIES` and the family endpoints configure it.
 * With `INTEROP_TOPOLOGY=1` the process is the profile's one-shot RabbitMQ init container instead:
 * it creates the run's super streams through the stream client the RabbitMQ add-on uses (a library
 * never creates streams) and exits.
 */

import { connect } from 'rabbitmq-stream-js-client';

import { buildProbes, type Probe, settingsFromEnvironment, sourceName } from './service.js';

async function main(): Promise<void> {
  if ((process.env.INTEROP_TOPOLOGY ?? '').trim() === '1') {
    await createTopology();
    return;
  }
  const settings = settingsFromEnvironment();
  const probes = buildProbes(settings);
  const started: Probe[] = [];
  try {
    for (const probe of probes) {
      await probe.start();
      started.push(probe);
      console.log(`the ${probe.family.name} probe (instance ${probe.instance}) started`);
    }
    console.log(`${settings.language}: serving ${probes.length} store families; stop with SIGTERM`);
    await stopped();
  } finally {
    for (const probe of started.reverse()) {
      await probe.stop().catch((error: unknown) => {
        console.error(`${probe.instance}: stopping failed: ${describe(error)}`);
      });
    }
  }
}

/** Resolves on the first SIGTERM or SIGINT, and ignores later ones while the shutdown runs. */
function stopped(): Promise<void> {
  return new Promise((resolve) => {
    const finish = (): void => {
      process.off('SIGTERM', finish);
      process.off('SIGINT', finish);
      resolve();
    };
    process.once('SIGTERM', finish);
    process.once('SIGINT', finish);
  });
}

/**
 * Creates the run's RabbitMQ super stream and its dead-letter stream with `INTEROP_PARTITIONS`
 * partitions, one per language: the harness's init container, never the probe. It reads only the
 * run token and the broker's endpoint, so it needs no family's database URL.
 */
async function createTopology(): Promise<void> {
  const read = (name: string, fallback = ''): string => {
    const value = (process.env[name] ?? '').trim();
    return value === '' ? fallback : value;
  };
  const run = read('INTEROP_RUN');
  if (!/^[a-z0-9]+$/.test(run)) {
    throw new Error(`INTEROP_RUN ${JSON.stringify(run)} must be lowercase letters and digits only`);
  }
  const port = Number(read('INTEROP_RABBITMQ_PORT', '5552'));
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`INTEROP_RABBITMQ_PORT ${JSON.stringify(read('INTEROP_RABBITMQ_PORT'))} is not a port`);
  }
  const partitions = Number(read('INTEROP_PARTITIONS', '2'));
  if (!Number.isInteger(partitions) || partitions < 1) {
    throw new Error(`INTEROP_PARTITIONS ${JSON.stringify(read('INTEROP_PARTITIONS'))} is not a positive integer`);
  }
  const client = await connect({
    hostname: read('INTEROP_RABBITMQ_HOST', 'rabbitmq'),
    port,
    username: read('INTEROP_RABBITMQ_USERNAME', 'guest'),
    password: read('INTEROP_RABBITMQ_PASSWORD', 'guest'),
    vhost: '/',
  });
  try {
    for (const source of [sourceName(run, 'rabbitmq'), `${sourceName(run, 'rabbitmq')}.dlt`]) {
      let existing: string[] = [];
      try {
        existing = await client.queryPartitions({ superStream: source });
      } catch {
        existing = [];
      }
      if (existing.length === partitions) {
        console.log(`the super stream ${source} is there with ${partitions} partitions`);
        continue;
      }
      if (existing.length > 0) {
        console.warn(`the super stream ${source} has ${existing.length} partitions; recreating it`);
        await client.deleteSuperStream({ streamName: source }).catch(() => undefined);
      }
      const bindingKeys = Array.from({ length: partitions }, (_, index) => `${index}`);
      await client.createSuperStream({ streamName: source }, bindingKeys, partitions);
      console.log(`created the super stream ${source} with ${partitions} partitions`);
    }
  } finally {
    await client.close();
  }
}

/** An error's message, for a log line. */
function describe(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

main().catch((error: unknown) => {
  console.error('store-interop:', describe(error));
  process.exitCode = 1;
});

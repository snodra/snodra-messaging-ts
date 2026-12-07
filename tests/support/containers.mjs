import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { createServer } from 'node:net';
import { GenericContainer, getContainerRuntimeClient, Wait } from 'testcontainers';

const DIGEST = /@sha256:[0-9a-f]{64}$/;
const STARTUP_TIMEOUT_MS = 180_000;

/**
 * Whether a Docker daemon is reachable, judged from the socket it would use. No call is made: a
 * remote daemon behind `DOCKER_HOST=tcp://` is taken as reachable, and an unreachable one surfaces
 * as a failed start (never as a skip).
 */
export function hasDocker() {
  const host = process.env.DOCKER_HOST;
  if (!host) return existsSync('/var/run/docker.sock');
  if (host.startsWith('unix://')) return existsSync(host.slice('unix://'.length));
  if (host.startsWith('tcp://') || host.startsWith('http://') || host.startsWith('https://')) return true;
  return false;
}

/**
 * Skips a test without Docker locally and fails it in CI, where Docker is required. Returns true
 * when the test should go on: `if (!skipOrFail(t)) return;`.
 */
export function skipOrFail(t, dockerAvailable = hasDocker()) {
  if (dockerAvailable) return true;
  if (process.env.CI) throw new Error('Docker is required in CI and is not available');
  t.skip('Docker is not available');
  return false;
}

/** A port nothing listens on, taken from the operating system. */
export function freePort() {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.on('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      server.close(() =>
        address && typeof address === 'object' ? resolve(address.port) : reject(new Error('no port')),
      );
    });
  });
}

/**
 * Starts one container and waits for it. `ports` names the container ports (`{ postgres: 5432 }`);
 * `waitFor` is `{ log, times }`, `{ healthcheck: true }`, `{ http: path, port }` or absent (every
 * exposed port listens); `env`, `command` and `startupTimeoutMs` are passed to the container. The
 * image must carry a digest. The container gets a unique name of this helper's own, and a start that
 * fails removes that exact name before the error is rethrown. `stop()` is idempotent.
 *
 * A port value may be `{ container, host }` to bind the container's port to that exact host port: a
 * broker that advertises a listener has to know the port before it starts, so Kafka needs this.
 */
export async function startContainer({ image, ports = {}, waitFor, env = {}, command, startupTimeoutMs } = {}) {
  if (typeof image !== 'string' || !DIGEST.test(image)) {
    throw new Error(`an image with a digest is required, got ${image}`);
  }
  const named = Array.isArray(ports) ? Object.fromEntries(ports.map((port) => [String(port), port])) : ports;
  const containerPorts = Object.values(named);
  if (containerPorts.length === 0) throw new Error('at least one port is required');
  const containerPort = (port) => (typeof port === 'object' ? port.container : port);

  const name = `snodra-ts-${randomUUID()}`;
  let container = new GenericContainer(image)
    .withName(name)
    .withExposedPorts(...containerPorts)
    .withStartupTimeout(startupTimeoutMs ?? STARTUP_TIMEOUT_MS);
  if (Object.keys(env).length > 0) container = container.withEnvironment(env);
  if (command) container = container.withCommand(command);
  container = container.withWaitStrategy(waitStrategy(waitFor, containerPorts));

  let started;
  try {
    started = await container.start();
  } catch (error) {
    await removeByName(name);
    throw new Error(`container ${name} did not start: ${error.message}`, { cause: error });
  }
  let stopped = false;
  return {
    id: started.getId(),
    name,
    host: started.getHost(),
    port(portName) {
      const port = named[portName];
      if (port === undefined) throw new Error(`no port named ${portName}`);
      return started.getMappedPort(containerPort(port));
    },
    async stop() {
      if (stopped) return;
      stopped = true;
      await started.stop();
    },
  };
}

/**
 * Removes the container of exactly this name, never another run's. A daemon that is gone leaves
 * nothing to remove; the reaper collects whatever a dead process left behind.
 */
async function removeByName(name) {
  try {
    const client = await getContainerRuntimeClient();
    await client.container.dockerode.getContainer(name).remove({ force: true, v: true });
  } catch {
    // Already removed, or no daemon to ask: nothing this helper can do.
  }
}

function waitStrategy(waitFor, containerPorts) {
  if (!waitFor) return Wait.forListeningPorts();
  if (waitFor.log !== undefined) return Wait.forLogMessage(waitFor.log, waitFor.times ?? 1);
  if (waitFor.http !== undefined) {
    const first = containerPorts[0];
    return Wait.forHttp(waitFor.http, waitFor.port ?? (typeof first === 'object' ? first.container : first));
  }
  if (waitFor.healthcheck) return Wait.forHealthCheck();
  return Wait.forListeningPorts();
}

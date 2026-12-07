import { existsSync } from 'node:fs';
import { createServer } from 'node:net';
import { GenericContainer, Wait } from 'testcontainers';

const DIGEST = /@sha256:[0-9a-f]{64}$/;

/**
 * Whether a Docker daemon is reachable, judged from the socket it would use. No call is made: a
 * daemon that is down is reported as unavailable by the first container start.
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
 * exposed port listens); `env` and `command` are passed to the container. The image must carry a
 * digest. `stop()` is idempotent and removes only this container.
 */
export async function startContainer({ image, ports = {}, waitFor, env = {}, command } = {}) {
  if (typeof image !== 'string' || !DIGEST.test(image)) {
    throw new Error(`an image with a digest is required, got ${image}`);
  }
  const named = Array.isArray(ports) ? Object.fromEntries(ports.map((port) => [String(port), port])) : ports;
  const containerPorts = Object.values(named);
  if (containerPorts.length === 0) throw new Error('at least one port is required');

  let container = new GenericContainer(image).withExposedPorts(...containerPorts).withStartupTimeout(180_000);
  if (Object.keys(env).length > 0) container = container.withEnvironment(env);
  if (command) container = container.withCommand(command);
  container = container.withWaitStrategy(waitStrategy(waitFor, containerPorts));

  const started = await container.start();
  let stopped = false;
  return {
    id: started.getId(),
    host: started.getHost(),
    port(name) {
      const port = named[name];
      if (port === undefined) throw new Error(`no port named ${name}`);
      return started.getMappedPort(port);
    },
    async stop() {
      if (stopped) return;
      stopped = true;
      await started.stop();
    },
  };
}

function waitStrategy(waitFor, containerPorts) {
  if (!waitFor) return Wait.forListeningPorts();
  if (waitFor.log !== undefined) return Wait.forLogMessage(waitFor.log, waitFor.times ?? 1);
  if (waitFor.http !== undefined) return Wait.forHttp(waitFor.http, waitFor.port ?? containerPorts[0]);
  if (waitFor.healthcheck) return Wait.forHealthCheck();
  return Wait.forListeningPorts();
}

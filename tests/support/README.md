# Test containers

One helper for every test that needs a broker or a database: `containers.mjs`.

| | |
|---|---|
| Package | `testcontainers` 12.2.2 (MIT), a dev dependency of the workspace root |
| Node | 24 and 26, pure JavaScript; it drives the Docker daemon over the socket |
| API used | `GenericContainer`, `withExposedPorts`, `withEnvironment`, `withCommand`, `withWaitStrategy`, `withStartupTimeout`, `start`, `stop`, `getId`, `getHost`, `getMappedPort`, and `Wait.forLogMessage`, `Wait.forListeningPorts`, `Wait.forHttp`, `Wait.forHealthCheck` |
| Verified on | Docker Desktop on macOS (start, log wait, mapped port, two containers at once, stop); the same helper is expected to work on the CI runner's Docker, where a missing Docker fails the test instead of skipping it |

## The contract

```js
import { freePort, skipOrFail, startContainer } from './containers.mjs';

test('the store passes the kit', async (t) => {
  if (!skipOrFail(t)) return;
  const postgres = await startContainer({
    image: 'postgres:17.7@sha256:2006493727bd5277eece187319af1ef82b4cf82cf4fc1ed00da0775b646ac2a4',
    ports: { postgres: 5432 },
    waitFor: { log: /database system is ready to accept connections/, times: 2 },
    env: { POSTGRES_PASSWORD: 'snodra' },
  });
  try {
    const url = `postgresql://snodra:snodra@${postgres.host}:${postgres.port('postgres')}/snodra`;
    // ...
  } finally {
    await postgres.stop();
  }
});
```

- `startContainer({ image, ports, waitFor, env, command })` returns `{ id, host, port(name), stop() }`.
  The image must carry a digest (`repo@sha256:…`), as the other libraries pin theirs. `ports` names
  the container ports, `port(name)` gives the host port the daemon mapped. `stop()` is idempotent.
- `waitFor` is `{ log, times }`, `{ healthcheck: true }`, `{ http: path, port }`, or absent, which
  waits for every exposed port to listen.
- `freePort()` gives a port nothing listens on, for the one case a container cannot map itself.
- `skipOrFail(t)` skips the test when no Docker daemon is reachable and throws when `CI` is set, so a
  missing Docker on the runner is a failure, never a silent skip. It returns `true` when the test
  should go on; call it as `if (!skipOrFail(t)) return;`.

## What a run may remove

A run owns only what it started. Testcontainers names its containers itself and `stop()` removes
that one container; the helper never filters by name, never calls `docker rm` and never stops a
container it did not start. Testcontainers also starts one reaper container per session
(`testcontainers-ryuk-<session>`), which exits by itself when the session ends. Resources inside a
container (topics, super streams, databases, consumer groups, subscriptions) carry a random suffix
per run and are deleted when the test ends.

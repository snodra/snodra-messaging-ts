# Testcontainers spike

Every add-on test starts a real broker or database. This note records the Node module that does it
and the helper the repository keeps, `tests/support/containers.mjs`, with its test and README. Run on
2026-12-07 on macOS x86_64 (Docker Desktop 29.10.1).

| | |
|---|---|
| Package | `testcontainers` 12.2.2 |
| Licence | MIT |
| Node 24 | Pure JavaScript, exercised on 24.21.0 |
| Node 26 | Pure JavaScript, exercised on 26.14.0 |
| Install size | 828 KB for the package, 46 MB with its dependencies (the Docker client and its SSH pieces) |
| Verdict | **Go** |

## What was proved

- A `GenericContainer` starts from a digest-pinned image, in about 1.3 s for an image already on the
  machine.
- A log wait strategy (`Wait.forLogMessage(/…/, times)`) resolves only once the line appears the given
  number of times, which is what PostgreSQL and RabbitMQ need.
- `getMappedPort` gives a host port for an exposed container port; in a scratch run two containers of
  the same image got different host ports, so two runs coexist. The committed test covers one container
  at a time.
- `stop()` removes the container and its volumes; nothing of the test's own is left behind. The one
  container that stays is Testcontainers' reaper (`testcontainers-ryuk-<session>`), which exits by
  itself when the session ends.
- A start whose wait fails leaves the container running: 12.2.2's `GenericContainer.start` has no
  cleanup path and returns no handle. The helper closes that gap by naming its container
  `snodra-ts-<uuid>` and removing that exact name when the start throws (pinned by a test with a log
  line that never appears).
- Docker Desktop on this machine needs no `DOCKER_HOST`; the default socket is used.

## What the helper adds

`tests/support/containers.mjs` exports:

- `startContainer({ image, ports, waitFor, env, command, startupTimeoutMs })` →
  `{ id, name, host, port(name), stop() }`. The image must carry a digest, as the other libraries pin
  theirs; `ports` names the container ports; `waitFor` is `{ log, times }`, `{ healthcheck: true }`,
  `{ http: path, port }` or absent (every exposed port listens); `startupTimeoutMs` is 180 000 by
  default; `stop()` is idempotent.
- `freePort()`, a port nothing listens on, for the rare case a container cannot map itself.
- `skipOrFail(t)`, which skips the test when no Docker daemon is reachable and throws when `CI` is set,
  so a runner without Docker fails instead of silently skipping. It returns `true` when the test should
  go on.

`tests/support/containers.test.mjs` pins the single-container path (start, log wait, mapped port,
stop), the removal of a container whose wait fails, the digest refusal, and both paths of `skipOrFail`
through an injected "Docker available" flag, so the decision is tested without Docker; the two
container tests skip locally and fail in CI. `tests/support/README.md` records the package, the API
used and the rule that a run removes only what it started.

## What could not be done

- **No internal-port wait in 12.2.2.** `Wait` offers `forLogMessage`, `forListeningPorts`,
  `forHealthCheck`, `forOneShotStartup`, `forHttp` and `forSuccessfulCommand`; there is no
  `forInternalPorts`, so the helper waits on a log line, a health check, an HTTP path, or every exposed
  port.
- **The CI runner was not exercised from here.** The helper's behaviour on `ubuntu-latest` is the same
  Docker API; the skip-or-fail rule is what makes a missing daemon there a failure, and that rule is
  tested locally.

## Verdict

**Go.** The module does everything the add-on tests need on Docker Desktop and on both Node versions,
and the repository's helper keeps every test's containers inside one small contract.

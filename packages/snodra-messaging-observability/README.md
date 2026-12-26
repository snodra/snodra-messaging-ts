<p align="center">
  <img alt="Snodra Messaging for TypeScript mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-ts/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-observability</h1>

<p align="center">
  OpenTelemetry metrics and tracing for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/snodra-messaging-observability"><img alt="npm" src="https://img.shields.io/npm/v/snodra-messaging-observability"></a>
  <a href="https://snodra.damoreira.com/docs/messaging/typescript/api/#telemetry"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

OpenTelemetry instrumentation for `snodra-messaging`: the core's telemetry interface implemented on
`@opentelemetry/api`, recording the library's metrics and the traces of the requests its handlers serve, with the
instrument names every official Snodra library uses. The application installs the SDK and its exporters; this package
creates no provider, reads no configuration and opens no socket. It records every instrument the library's runtime
emits, the saga, deadline and external-call ones since 0.4.0 included, and
its API is not fixed before v1.

## Install

```sh
npm install snodra-messaging@0.6.1 snodra-messaging-observability@0.6.1
```

It needs Node.js 24 or later and depends on `snodra-messaging` of the same version and on `@opentelemetry/api` (1.9),
and nothing else.

## Usage

Install the SDK and its exporters, and its context manager, before the app — with `service.name` set to the Snodra
service name:

```ts
import { context } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { App, settingsFromEnv } from 'snodra-messaging';
import { observability } from 'snodra-messaging-observability';

// The API's own context manager is a no-op: without this one a handler's span is not current
// across its `await`s and the requests it sends carry no trace context.
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

const app = new App(settingsFromEnv(), { telemetry: observability() });
```

`observability()` uses the global meter and tracer providers, as they are when the app is built, and the trace
context of the propagator installed globally — the W3C trace context this package writes itself on the API alone when
none is. Pass `meterProvider`, `tracerProvider` or `propagator` to `observability({...})` to choose them; a
`propagator` given there wins over the global one. The global propagator is looked up at the first handled or sent
request: one installed after that is not seen, while one *replaced* later is (the API's facade delegates to the
current global).

### What it records

Twenty-four instruments on the meter scope `snodra`, the same names as every official library, so a dashboard works across
services. The seven hub-client ones:

| Instrument | Type | Attributes |
|---|---|---|
| `snodra.hub.client.request.duration` | histogram, s | `kind`, `type`, `outcome` |
| `snodra.hub.client.handlers.in.flight` | gauge | — |
| `snodra.hub.client.connected.hubs` | gauge | — |
| `snodra.hub.client.token.fetches` | counter | `result` |
| `snodra.hub.client.certificate.rotations` | counter | — |
| `snodra.hub.client.credentials.refreshes.sent` | counter | — |
| `snodra.hub.client.notices` | counter | `kind` (`deprecated`, `incompatible`, `unknown`), `type` (since 0.6.0) |

and the five outbox and event ones:

| Instrument | Type | Attributes |
|---|---|---|
| `snodra.outbox.published` | counter | `outcome` (`ok`, `failed`) |
| `snodra.events.consumed` | counter | `processor`, `type`, `outcome` (`handled`, `duplicate`, `skipped`, `failed`, `parked`) |
| `snodra.event.handler.duration` | histogram, s | `processor`, `type` |
| `snodra.outbox.pending` | gauge | — |
| `snodra.outbox.oldest.age` | gauge, s | — |

and the three processor ones:

| Instrument | Type | Attributes |
|---|---|---|
| `snodra.processor.state` | gauge | `processor`, `state` (`starting`, `running`, `paused`, `failing`, `stopped`) |
| `snodra.processor.lag` | gauge | `processor`, `segment` |
| `snodra.dead.letters` | gauge | `processor` |

and, since 0.4.0, the nine saga, deadline and external-call ones. They record only what an app's sagas and
idempotent handlers do:

| Instrument | Type | Attributes |
|---|---|---|
| `snodra.sagas.started` | counter | `type` |
| `snodra.sagas.ended` | counter | `type` |
| `snodra.saga.events` | counter | `type`, `outcome` (`handled`, `no_match`, `conflict`, `parked`) |
| `snodra.saga.command.failures` | counter | `type`, `reason` (`NO_HANDLER`, `DENIED`, `INVALID`, `FAILED`, `UNKNOWN_OUTCOME`, `EXHAUSTED`) |
| `snodra.deadlines.fired` | counter | `name` |
| `snodra.external.calls` | counter | `handler`, `outcome` (`succeeded`, `replayed`, `failed`, `retryable`, `unknown`) |
| `snodra.sagas.active` | gauge | `type` |
| `snodra.saga.dispatch.pending` | gauge | — |
| `snodra.deadlines.due` | gauge | `name` |

Every hub-client counter series exists at 0 from the start, but `snodra.hub.client.notices`: its series start with the
first notice a hub sends about a contract this instance uses (see the core README's "Hub notices"). `snodra.outbox.published` and the two outbox gauges exist
from the relay's first count, and every send outcome is there at 0 then: a service that never counted its outbox has
no series, so an uncounted outbox never reads as an empty one. `snodra.events.consumed` and
`snodra.event.handler.duration` exist once the first record of a processor is consumed; `event.handler.duration` gets
one sample per stage-1 attempt, and one for a record whose payload its handler's message cannot hold (the decode
attempt that fails, which is counted `failed` and not retried). The three processor instruments exist once a processor
starts: `snodra.processor.state` reports every state at 0 or 1 per processor, `snodra.processor.lag` one series per
assigned segment (a segment whose lag is unknown has none, and one this instance stopped holding reports 0 once, then
its series ends), and `snodra.dead.letters` the sampled letter count — 0 outside the dead-letter mode `collection`.
The six saga counters exist from their first count: `conflict` once per lost attempt, `parked` once per parked event,
nothing for a duplicate; `snodra.saga.command.failures` also counts an event a saga handler published that the outbox
refused (`INVALID`, under the event's type), and `snodra.external.calls`' `handler` is the handled message type. The
package asks the app for the saga gauges (`countsSagas`): an app with enabled sagas then counts its live instances
and pending dispatch entries in the store every 15 s, and its overdue deadlines after each deadline scheduler poll.
`snodra.sagas.active` (every registered type, 0 when none is live) and `snodra.saga.dispatch.pending` exist from the
app's first successful sample, and `snodra.deadlines.due` per name from its first count (a name once counted stays,
at 0); an app that never sampled has no saga gauge series. The package starts no timer of its own. A saga hook that
fails inside the meter is dropped, never thrown into the app. The gauges are read at each collection from what the
app samples in memory, so an export never waits for a connection.

A request a handler serves gets a server span named after the message type, a child of the request's valid
`traceparent` header (with its `tracestate`). The requests the handler sends carry the span's trace context as their
`traceparent` and `tracestate`.

### Limits

- One `Observability` serves one app: the gauges it observes are that app's. Nothing unregisters them when the app is
  shut down; from then on the callback observes the hub-client gauges at zero and no outbox, processor or saga series
  (each segment `snodra.processor.lag` reported reads 0 once, as a departed segment does, then its series ends). With a
  cumulative metric reader (the usual OTLP and Prometheus setup) the SDK may keep exporting a gauge's last observed
  value after its callback stops observing it, so a dashboard should rely on the service's liveness, not on the gauge
  alone, to tell a stopped service from one with that count.
- An in-process call gets its own handling span, a child of the request being handled (the released libraries do not
  open one); it is recorded as a call outcome nowhere, as they do.
- No metric export is started, no provider and no propagator is installed globally, and no span is created for the
  connection itself. A propagator installed globally after the first handled or sent request is not picked up.
- The package writes the W3C `traceparent`/`tracestate` itself when no propagator is installed (the API carries the
  primitives, the propagator lives in `@opentelemetry/core`, which is not a dependency here). It accepts version `00`
  only, as the core does.

## Documentation

The telemetry interface and the instruments: <https://snodra.damoreira.com/docs/messaging/typescript/api/#telemetry>;
trace assertions in tests: <https://snodra.damoreira.com/docs/messaging/typescript/testing/#trace-assertions>; the
library's pages: <https://snodra.damoreira.com/docs/messaging/typescript/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The package's tests use the OpenTelemetry SDK's in-memory span and metric exporters, with no collector and no network.
From the workspace root:

```sh
npm ci --offline
npm run test:core    # builds every package, then the core's, this package's and the examples' tests
npm run check        # Biome: format, lint and imports
```

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-ts#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-ts/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.

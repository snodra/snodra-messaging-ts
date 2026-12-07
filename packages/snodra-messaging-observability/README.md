# snodra-messaging-observability

> Work in progress. This package is not published, and its API is not fixed.

OpenTelemetry instrumentation for [Snodra](https://snodra.damoreira.com/) Messaging for TypeScript: the telemetry
interface of `snodra-messaging` implemented on `@opentelemetry/api`. The application installs the SDK and its
exporters; this package creates no provider, reads no configuration and opens no socket.

## Use

```ts
import { App, settingsFromEnv } from 'snodra-messaging';
import { observability } from 'snodra-messaging-observability';

const app = new App(settingsFromEnv(), { telemetry: observability() });
```

`observability()` uses the global meter and tracer providers, as they are when the app is built, and the W3C trace
context (the API alone, no other runtime dependency). Pass `meterProvider`, `tracerProvider` or `propagator` to
`observability({...})` to choose them. Install the SDK before the app, with `service.name` set to the Snodra service
name.

## What it records

Six instruments on the meter scope `snodra`, the same names as every official library, so a dashboard works across
services:

| Instrument | Type | Attributes |
|---|---|---|
| `snodra.hub.client.request.duration` | histogram, s | `kind`, `type`, `outcome` |
| `snodra.hub.client.handlers.in.flight` | gauge | — |
| `snodra.hub.client.connected.hubs` | gauge | — |
| `snodra.hub.client.token.fetches` | counter | `result` |
| `snodra.hub.client.certificate.rotations` | counter | — |
| `snodra.hub.client.credentials.refreshes.sent` | counter | — |

Every counter series exists at 0 from the start. The gauges are read at each collection from what the app samples in
memory, so an export never waits for a connection. The event, processor, dead-letter and saga instruments arrive with
levels 2 to 4.

A request a handler serves gets a server span named after the message type, a child of the request's valid
`traceparent` header (with its `tracestate`). The requests the handler sends carry the span's trace context as their
`traceparent` and `tracestate`.

## Limits

- The telemetry interface, the outcome names and the instrument names are not specified by the library-author
  specification yet; the library follows the released libraries and records the gap as `SPEC-GAPS.md` SG-17.
- One `Observability` serves one app: the gauges it observes are that app's. Nothing unregisters them when the app is
  shut down; the callback reads zeros from then on.
- An in-process call gets its own handling span, a child of the request being handled (the released libraries do not
  open one); it is recorded as a call outcome nowhere, as they do.
- No metric export is started, no propagator is installed globally, and no span is created for the connection itself.

## Commands

From the workspace root:

```sh
npm ci --offline
npm run build        # both packages
npm test             # both packages' tests
npm run check        # Biome: format, lint and imports
```

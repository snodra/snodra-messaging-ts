# snodra-messaging

> Published on npm as `snodra-messaging`. It is pre-1.0, so its public API is not fixed. It claims feature
> level 3 (processors) of the [Snodra library specification](https://snodra.damoreira.com/docs/library-authors/feature-levels/),
> proved by the add-on kits, the stores interop run and the library's own tests; the conformance runner proves level 1
> and does not check level 2 yet. Level 3 (processors) is claimed and proved by the add-ons' level-3 kits and the
> level-3 stores interop run. The library does not claim level 4.

The Snodra messaging library for services that talk to a Snodra hub, for TypeScript on Node.js: commands, queries
(point, scatter-gather, streaming and subscriptions), handlers with guards and a verified caller, several hubs with
rendezvous routing and failover, message contracts, credentials, TLS, in-process answers, an opt-in send retry
policy, and a telemetry interface with a no-op default. Level 2 adds events: `eventHandler` in named processors,
`publish` through the outbox, the relay, the consumer, the event-store and message-store ports with their in-memory
implementations, and the conformance kits under the `snodra-messaging/testing` subpath. Level 3 adds the processors'
control: the consumer's dead letters (`SNODRA_EVENTS_DEAD_LETTER_MODE`: `collection`, `event-store` or `log`; the
retention `SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS`, 30 days by default and at least 1000 ms), its pause, replay ranges
and processor status, the leased reset the hub drives, `app.pauseProcessor`, `app.resumeProcessor` and
`app.resetHandler`, `EventHandlerOptions.replay: false` for a handler a replay must not repeat, and the three
processor instruments (`snodra.processor.state`, `snodra.processor.lag`, `snodra.dead.letters`).

## In-memory message store

`MemoryStore` implements the external-call records and the saga ports (instances, dispatch, deadlines, failures and
markers) in addition to the outbox, processed events, dead letters and processor control. Saga work joins the caller's
transaction; external-call writes, dispatch relay bookkeeping and deadline claims commit independently. It is an
in-process store for tests and local runs; it does not persist data when the process exits.

`runStoreConformance(() => new MemoryStore(), { level: 4 })` from `snodra-messaging/testing` passes all 28 message-store
checks. `MESSAGE_STORE_L4_CHECKS` exposes the eleven level-4 checks individually.

## Install

```sh
npm install snodra-messaging@latest
```

The store add-ons (`snodra-messaging-kafka`, `-rabbitmq`, `-sql`, `-mongo`) are on npm and depend on this
package.

## Links

- Documentation: <https://snodra.damoreira.com/>
- Repository: <https://github.com/snodra/snodra-messaging-ts>
- OpenTelemetry instrumentation: `snodra-messaging-observability`

# snodra-messaging

> Published on npm as `snodra-messaging`. It is pre-1.0, so its public API is not fixed. It claims feature
> level 3 (processors) of the [Snodra library specification](https://snodra.damoreira.com/docs/library-authors/feature-levels/),
> proved by the add-on kits, the stores interop run and the library's own tests; the conformance runner proves level 1
> and does not check level 2 yet. Level 3 (processors) is claimed and proved by the add-ons' level-3 kits and the
> level-3 stores interop run; level 4 is not implemented.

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

The level-4 message-store conformance kit is available; stores are still in progress. For a store implementing
the external-call and saga ports, `runStoreConformance(open, { level: 4 })` from `snodra-messaging/testing` runs
all 28 checks. `MESSAGE_STORE_L4_CHECKS` exposes the eleven new checks individually. Use level 2 (default) or 3 for
the in-memory message store.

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

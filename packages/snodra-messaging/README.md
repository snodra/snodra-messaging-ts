# snodra-messaging

> Published on npm as `snodra-messaging@0.1.1`. It is pre-1.0, so its public API is not fixed. It claims feature
> level 1 (core) of the [Snodra library specification](https://snodra.damoreira.com/docs/library-authors/feature-levels/);
> levels 2–4 are not implemented.

The Snodra messaging library for services that talk to a Snodra hub, for TypeScript on Node.js: commands, queries
(point, scatter-gather, streaming and subscriptions), handlers with guards and a verified caller, several hubs with
rendezvous routing and failover, message contracts, credentials, TLS, in-process answers, an opt-in send retry
policy, and a telemetry interface with a no-op default.

## Install

```sh
npm install snodra-messaging@0.1.1
```

## Links

- Documentation: <https://snodra.damoreira.com/>
- Repository: <https://github.com/snodra/snodra-messaging-ts>
- OpenTelemetry instrumentation: `snodra-messaging-observability`

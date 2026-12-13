# snodra-messaging

> Published on npm as `snodra-messaging`. It is pre-1.0, so its public API is not fixed. As of 0.4.0 it claims feature
> level 4 (sagas) of the [Snodra library specification](https://snodra.damoreira.com/docs/library-authors/feature-levels/)
> (level 3 was first claimed in 0.3.1): the conformance runner proves level 1 (it does not check levels 2 to 4 yet), and
> levels 2, 3 and 4 are proved by the add-on kits, the stores interop run and the library's own tests.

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
processor instruments (`snodra.processor.state`, `snodra.processor.lag`, `snodra.dead.letters`). Level 4 adds sagas,
deadlines, idempotent adapters, webhook ingress, partner sources and the saga fixture.

## Feature level 4

The level-4 claim rests on three kinds of evidence, all in the
[repository](https://github.com/snodra/snodra-messaging-ts):

- **The kit:** `runStoreConformance(open, { level: 4 })` runs 28 checks, which pass on `MemoryStore`, PostgreSQL 17.7,
  MySQL 8.4.7 and MongoDB 8.0.15.
- **The interop run:** the level-4 `stores` profile passes with Go, Python and TypeScript, 39 scenarios, run in CI.
- **The library's own tests** for the ten rules the runner does not check yet: `L4-SAGA-DISPATCH` and
  `L4-COMMAND-FAILED` (`tests/saga-dispatch.test.mjs`), `L4-SAGA-ONCE` and `L4-SAGA-RETRIES`
  (`tests/saga-stage.test.mjs`), `L4-DEADLINES` (`tests/saga-deadline.test.mjs`), `L4-ADAPTER-MARKERS`
  (`tests/idempotent.test.mjs` and `tests/saga-dispatch.test.mjs`), `L4-INGRESS` (`tests/ingress.test.mjs`),
  `L4-WEBHOOK` (`tests/webhook.test.mjs`), `L4-SOURCES` (`tests/external-source.test.mjs`, and the Kafka add-on's
  `tests/external-source.test.mjs`) and `L4-SAGA-FIXTURE` (`tests/saga-fixture.test.mjs`).

The workspace README's [feature level](https://github.com/snodra/snodra-messaging-ts#level-4-sagas) section maps each
rule to what its test asserts, and `SPEC-GAPS.md` records the level-4 deviations: SG-17 for the telemetry names, SG-39
to SG-42 for the saga leases, the external calls, the source names and the MongoDB commit.

## In-memory message store

`MemoryStore` implements the external-call records and the saga ports (instances, dispatch, deadlines, failures and
markers) in addition to the outbox, processed events, dead letters and processor control. Direct calls to the
transactional saga ports may join the caller's transaction. External-call writes, dispatch relay bookkeeping and
deadline claims commit independently. It is an
in-process store for tests and local runs; it does not persist data when the process exits.

`runStoreConformance(() => new MemoryStore(), { level: 4 })` from `snodra-messaging/testing` passes all 28 message-store
checks. `MESSAGE_STORE_L4_CHECKS` exposes the eleven level-4 checks individually.

## Sagas

`saga(...).initial(...)` defines a saga and `app.saga(definition)` registers it in the default
event processor. Stage 2 opens its own transaction to apply an event to a saga type and record dispatch entries
and deadlines. As in Kotlin, a normal start is eligible only when none of that saga type's routes matched a live
instance, and the first eligible normal route wins; eligible `forceNew` starts run independently. The dispatch
relay sends committed commands and appends committed events to the outbox. A command given up produces a local
`SagaCommandFailed` notice for ordinary event handlers and the originating live saga. A notice retries independently
of the command. The handler wait is bounded by the first half of the effective reservation. Ordinary and saga
notice transactions check this absolute deadline before returning for commit. A timeout counts as a failed
delivery. If a stall carries delivery past expiry, the relay leaves it pending for a later poll or another
relay without counting the stale attempt. Deliveries may overlap after expiry; transactional markers deduplicate
committed effects, and the store cannot fence bookkeeping writes already issued. During shutdown, five seconds
bounds handler waits; outstanding store operations are
awaited. An abandoned ordinary notice handler cannot reuse its rolled-back ambient transaction in the bundled stores.
Explicit plain writes and external side effects are outside that protection. The deadline scheduler claims at most
100 due deadlines per poll. It fires each in its own saga transaction or cancels it if its saga is missing or ended,
or has no handler for that name. Failed firings can be retried after the claim expires. The scheduler skips known
stale claims; a commit already in progress is still awaited. Shutdown awaits an already issued claim or firing,
and starts no further deadline work. A deadline or retry handler that ignores its signal gets five seconds, then is
abandoned and rolls back; an abandoned deadline fires again once its claim expires. Neither handler can stop its own
app: `stop()` rejects with `SagaError`.

Use `app.sagaFailures` on a started app to list, retry or discard parked saga events. A compatible retry deletes
the parked row in the same transaction that applies the event; an incompatible row stays available to inspect or
discard. Retry and discard keep the saga's processed-event marker. With `countsSagas`, telemetry reads cached live
saga and pending dispatch counts sampled at startup and every 15 seconds, plus the deadline scheduler's snapshot.

See the [workspace README](../../README.md#sagas).

## Testing sagas

`sagaFixture(definition, { now? })` from `snodra-messaging/testing` drives one saga step by step, in memory, with no
hub, timer or background loop. It runs the production saga stage and deadline firing over a `MemoryStore`, with one
attempt per step. The clock starts at `SAGA_FIXTURE_DEFAULT_TIME` (2026-01-01T00:00:00.000Z) unless `now` is given.

```ts
import { sagaFixture } from 'snodra-messaging/testing';

const fixture = sagaFixture(orderPayment, { now: new Date('2026-11-03T10:00:00Z') });
await fixture.whenEvent(OrderPlaced({ orderId: 'o-1', amount: 42 }));
await fixture.expectDispatchedCommands(ChargeCard({ orderId: 'o-1', paymentRef: 'pay-o-1', amount: 42 }));
await fixture.expectScheduledDeadline('charge-timeout', new Date('2026-11-03T10:15:00Z'));
await fixture.whenTimeElapses(15 * 60_000);
await fixture.expectSagaEnded();
```

Every step returns a promise and must be awaited. A step called before the previous one settled is refused, so a
missing `await` fails the next step. A missing `await` on the last step is therefore not detected. The steps are
`givenEvents`, `givenCurrentTime`, `whenEvent`, `whenCommandFailed`, `whenTimeElapses` and the `expect…` checks:

- A step fails with an `Error` naming the saga and the event when a handler throws or the state does not round-trip
  through its shape. The step's saga state, dispatch entries and deadlines are rolled back and the parked event is
  removed, but the processed-event marker that parking wrote stays. Each `whenEvent` uses a fresh event id, so this
  does not affect it. A `whenCommandFailed` notice always has the id `failed:<entryId>`, so calling it again for the
  same command (after fixing the handler, say) is a duplicate: it resolves without running the handler. Kotlin's
  fixture behaves the same.
- `whenCommandFailed(command, reason, message?)` delivers the `snodra.SagaCommandFailed` notice `failed:<entryId>` for
  the last recorded command of that type and payload. It refuses a command no saga sent.
- `whenTimeElapses(ms)` fires each due deadline at its own due time, in due order. In the fixture, deadlines due at the
  same instant fire in the order they were scheduled, as in the Kotlin and Go fixtures; production promises no order
  for them (the in-memory store claims ties by deadline id, which is random). It fails after 10 000 deadlines in one step.
- `expectDispatchedCommands` and `expectPublishedEvents` compare type and canonical JSON, in order, with what the
  `when…` steps recorded since the last `given…` step. Expectations fail with an `AssertionError` saying what was
  expected and found.

## Idempotent adapters

Use `app.idempotentCommandHandler` or `app.idempotentEventHandler` with a message store that implements
external calls, such as `MemoryStore` for local runs. They use the `idempotency-key` header or the `key`
function from `IdempotencyOptions`. The key is shared across handlers, and a successful command replays
its recorded reply. Command guards still run before lookup; event handlers keep their `processor` and
`replay` options. External-call records survive stage-1 rollbacks even though the event body runs inside
the processor transaction. See the [workspace README](../../README.md#idempotent-adapters) for the lease
and failure rules.

## Webhook ingress

Verify a partner's request with `verifyWebhook` against the raw body, then use
`app.acceptExternal(source, deliveryId, event, options?)` to apply the translated event locally. On a started
app with a message store, ingress waits for ordinary processors and sagas, deduplicates successful deliveries
by source and delivery ID, and leaves committed processor and saga effects in place if a later stage fails.
An active delivery cannot reenter with the same key or stop its own app. Saga handlers cannot call ingress.
On cancellation, issued work on the handler's transaction settles before it rolls back; handles the handler began
roll back at once, and independent store work is joined afterwards, so a row lock between them cannot hold
shutdown open. The SQL add-on releases revoked pool checkouts without running the queued work, including those
made inside a custom idempotency port, and refuses statements on a session whose transaction has ended. Completed
idempotent effects can still settle within the adapter's bounds while it admits work.
See the [workspace README](../../README.md#webhook-ingress) for the header, retry and version rules.

## Partner sources

`app.externalSource(name, provider, translator)` reads a partner's event stream from `start()` to `stop()`, whatever
`consumerEnabled` says, and dispatches each translated record locally as ingress does, under the dedupe id
`<name>:<dedupeKey>` or `<name>:<segment>:<position>`. Failures retry up to `consumerMaxAttempts`, then the record is
skipped (the warning carries the error's message, never the payload itself, though that message can quote part of it);
nothing is dead-lettered. `app.stoppedSources()` lists the readers an error outside the translator and the handlers
ended. The Kafka add-on provides `kafkaExternalSource`. See the [workspace README](../../README.md#partner-sources) for
the full rules.

## Level 4 settings

These settings are parsed and validated, and used by the level-4 runtime. The
saga event stage uses `sagasEnabled` and `sagaMaxAttempts`; the relay uses `sagaRelay*`, and the deadline scheduler uses
`deadlinePollIntervalMs` and `deadlineLeaseMs`. The idempotent adapters use `externalCallLeaseMs`. A configured relay
lease under 30 ms uses an effective lease of 30 ms, allowing renewals before expiry on Node's millisecond clock.

| `AppSettings` field | Environment variable | Default | Minimum |
| --- | --- | --- | --- |
| `sagasEnabled` | `SNODRA_SAGAS_ENABLED` | `true` | Boolean |
| `sagaMaxAttempts` | `SNODRA_SAGAS_MAX_ATTEMPTS` | `5` | `1` |
| `sagaRelayPollIntervalMs` | `SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS` | `500` ms | `1` ms |
| `sagaRelayLeaseMs` | `SNODRA_SAGAS_RELAY_LEASE_MS` | `30000` ms | `1` ms |
| `sagaRelayMaxAttempts` | `SNODRA_SAGAS_RELAY_MAX_ATTEMPTS` | `10` | `1` |
| `sagaRelayInitialBackoffMs` | `SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS` | `1000` ms | `0` ms |
| `sagaRelayMaxBackoffMs` | `SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS` | `300000` ms | `0` ms |
| `sagaRelaySendTimeoutMs` | `SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS` | `60000` ms | `1` ms |
| `deadlinePollIntervalMs` | `SNODRA_DEADLINES_POLL_INTERVAL_MS` | `1000` ms | `1` ms |
| `deadlineLeaseMs` | `SNODRA_DEADLINES_LEASE_MS` | `30000` ms | `1` ms |
| `externalCallLeaseMs` | `SNODRA_EXTERNAL_CALLS_LEASE_MS` | `300000` ms | `1` ms |

## Install

```sh
npm install snodra-messaging@0.4.0
```

The store add-ons (`snodra-messaging-kafka`, `-rabbitmq`, `-sql`, `-mongo`) and `snodra-messaging-observability` are
on npm at the same version and depend on this package pinned to it: their 0.4.0 depends on `snodra-messaging` 0.4.0.

## Links

- Documentation: <https://snodra.damoreira.com/>
- Repository: <https://github.com/snodra/snodra-messaging-ts>
- OpenTelemetry instrumentation: `snodra-messaging-observability`

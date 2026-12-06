# Snodra Messaging for TypeScript

> Work in progress. This repository is not published, it claims no feature level, and its public API is not fixed.

The TypeScript package for [Snodra](https://snodra.damoreira.com/), the messaging library for services that talk to a
Snodra hub. The repository is a strict TypeScript workspace with an internal JSON payload codec and internal building
blocks for the hub's duplex stream. Its public surface today is the message shape builder and definition (`message()`,
`t` and their types), the `App` with command and query handlers over one hub (including the message contracts it
declares and their version headers), `settingsFromEnv()`, and the stable error classes. Everything else is internal.

## What is in this repository

- An npm workspace rooted at `packages/*`, with the library package under `packages/snodra-messaging`.
- A public shape builder (`packages/snodra-messaging/src/shape.ts`) with exactly the field table of the library-author
  specification: string, integer, number, boolean, timestamp, UUID, bytes, array, set, string-keyed map, string enum,
  nested object, any-JSON, nullable and optional. Shapes are values, frozen when built; `t.Infer<typeof M>` is the
  TypeScript type of the message a shape describes.
- A public message definition (`packages/snodra-messaging/src/message.ts`): `message(name, { version?, shape, schema? })`
  returns a callable that builds and validates a value, carries the wire name and version, and holds the generated
  JSON Schema (or a checked-in override kept byte for byte). A value a definition built is linked to it internally, so
  `app.send(PlaceOrder({...}), OrderReceipt)` finds the request's wire type without a second argument.
- A public `App` (`packages/snodra-messaging/src/app.ts`) over one hub: `commandHandler` and `queryHandler` register a
  request definition, a reply definition and a handler; `send` and `query` carry a call through the hub with both
  schema-version headers; `contracts()` returns what the app declares and `rejection()` the latest hub refusal;
  `start`, `stop` and `run` drive the lifecycle. Handlers receive the decoded payload and a `HandlerContext` with
  `signal`, the correlation id, the caller and the request headers. A request sent inside a handler carries the handled
  request's correlation id through `AsyncLocalStorage` (`packages/snodra-messaging/src/internal/scope.ts`). Unknown
  types answer `NO_HANDLER`; a handler throw answers its stable code. It offers `SNODRA_MAX_CONCURRENT_HANDLERS` as
  `Register.initial_permits` and returns one flow-control permit to the hub for every request it finishes.
- A public settings reader (`packages/snodra-messaging/src/settings.ts`): `settingsFromEnv()` reads the released
  libraries' `SNODRA_*` names for one hub, materialises every default and validates every value; a field passed to
  `new App` wins over what the environment gave.
- A public error surface (`packages/snodra-messaging/src/errors.ts`): `SnodraError` and one class per protocol code
  (`NoHandlerError`, `MessageTimeoutError`, `HandlerDisconnectedError`, `RemoteHandlerError`,
  `UnauthenticatedError`, `InvalidRequestError`, `PermissionDeniedError`, `HandlerBusyError`, `CancelledError`), plus
  `HandlerError`, `Rejected` and its `ContractRejected` subclass, `NeverSentError`, `OutcomeUnknownError`,
  `RegistrationClosedError`, `InvalidContractError` and `ConfigurationError`.
- A public contract builder (`packages/snodra-messaging/src/contracts.ts`): the `Contracts` view `app.contracts()`
  returns and the `Register.contracts` entries the app sends, one per handled command or query type, sorted by type,
  with the kind, the shared flag, both versions and the schema bytes as the definitions hold them (generated canonical
  text, or an override byte for byte). `Register.event_contracts` stays empty until events land.
- A public entry point (`packages/snodra-messaging/src/index.ts`) that exports `message`, `t`, `App`,
  `settingsFromEnv`, the contracts types, the stable errors and the types their signatures need; `package.json` maps
  the package's `exports` to the built ESM with its declarations.
- An internal codec (`packages/snodra-messaging/src/internal/payload.ts`) that reads and writes a JSON object as UTF-8
  bytes and treats named top-level fields as integers without losing precision.
- An internal stream wrapper (`packages/snodra-messaging/src/internal/transport.ts`) that opens one `Hub.Connect`
  stream through an injected dial, writes `ClientMessage` values, iterates `ServerMessage` values, half-closes cleanly
  and reports a typed end reason. It adds no retries, heartbeat loop or registration logic.
- An internal heartbeat loop (`packages/snodra-messaging/src/internal/heartbeat.ts`) that starts at a `RegisterAck`,
  writes a `Heartbeat` every announced interval from the injected clock, treats only heartbeat echoes as liveness and
  closes a stream that stays silent for three unanswered intervals. It adds no reconnect or registration logic.
- An internal stream reader (`packages/snodra-messaging/src/internal/reader.ts`) that is the one consumer of an
  acknowledged stream: it drains the messages received before the ack first, then reads the live stream in order, feeds
  every message to the heartbeat loop and hands each one to a consumer callback. It ends once on a clean end, a drop or
  an abort, lets a caller await the next `RegisterAck` (the shutdown uses that), and refuses a second reader over the
  same stream.
- An internal connect handshake (`packages/snodra-messaging/src/internal/connection.ts`) that opens one stream through
  the injected dial, sends the app's `Register` fields unchanged (its contracts included) followed immediately by the
  protocol's first `Heartbeat`, waits at most 10 s (`L1-HANDSHAKE-ACK`) for the first
  `RegisterAck`, retains every message that arrives before the ack (a routed request may) for the reader to deliver
  first, and starts the heartbeat loop on the ack's cadence. A hub refusal (`INVALID_ARGUMENT`, `FAILED_PRECONDITION`,
  `ALREADY_EXISTS`, `UNAUTHENTICATED`, `PERMISSION_DENIED`) becomes a structured terminal rejection; `UNAVAILABLE` and
  `DEADLINE_EXCEEDED` stay ordinary closures. The result offers a `send()` for one `ClientMessage`, the two halves of
  the ordered shutdown (`deregister()`: the empty `Register`, its `Heartbeat`, at most 1 s for its `RegisterAck`, with
  the stream left open for a drain; `close()`: stop the heartbeat, half-close, at most 2 s more for the hub),
  `shutdown()` for both, and an abrupt `abort()`. It adds no reconnect, retry policy, request serving or handlers.
- An internal permit ledger (`packages/snodra-messaging/src/internal/permits.ts`): one stream's flow control
  (`L1-PERMITS`, the protocol's "Flow control"). The hub holds `initial - received + returned` of the stream's permits;
  a finished request gives its permit back on the stream it arrived on, at once when the hub is down to
  `min(16, initial_permits / 2)` (with one permit: every completion) or 16 grants are pending, otherwise 50 ms after the
  first grant not sent yet. A subscription request takes no permit.
- An internal reconnect loop (`packages/snodra-messaging/src/internal/reconnect.ts`) that keeps one stream registered
  to the configured hub. A clean end, a non-refusal transport error, a handshake timeout or the heartbeat loop's
  silent-hub close re-dials after the reference jittered exponential backoff (500 ms doubling to 5 s, ±20 %, at the cap
  downward only over 80–100 %), scheduled on the injected clock. Every attempt is a fresh stream with a fresh
  `Register`, reader and heartbeat loop; a stream that reached the ack resets the wait to 500 ms; a hub refusal is
  terminal, kept in `lastRejection` and never retried. Its `shutdown()` cancels a backoff or a handshake in flight, or
  shuts a live stream down in order. It adds no request serving, routing, subscriptions or public API.
- The vendored `proto/hub.proto` and generated TypeScript bindings under
  `packages/snodra-messaging/src/hubpb/`, regenerated by `scripts/gen-proto.sh`.
- A deterministic in-memory duplex pair (`packages/snodra-messaging/tests/memory-duplex.mjs`), a fake clock
  (`packages/snodra-messaging/tests/fake-clock.mjs`) and a scripted in-process hub on top of the pair
  (`packages/snodra-messaging/tests/scripted-hub.mjs`): tests script a `RegisterAck`, heartbeat echoes, registration
  refusals, silence and a message before the ack, advance time without real timers, and observe the `ClientMessage`
  values the library wrote.
- Standalone tests run by Node.js's built-in test runner. They exercise the real codec, the generated bindings, the
  stream wrapper, the heartbeat loop, the stream reader, the connect handshake, the reconnect loop, the shape builder,
  the message definitions, the golden schema documents, the payload refusals, the settings reader, the stable errors,
  the message contracts and the `App`; the stream, hub and app tests use the in-memory pair and the scripted hub rather
  than a real hub.
  `packages/snodra-messaging/tests/types.test.ts` checks `t.Infer` and the handler/send types at the type level.
- `SPEC-GAPS.md`, which records the specification questions these slices leave open.

## Public API

```ts
import { message, t } from 'snodra-messaging';

export const PlaceOrder = message('orders.PlaceOrder', {
  version: 2,
  shape: t.object({
    orderId: t.string(),
    quantity: t.integer(),
    note: t.nullable(t.string()),
    placedAt: t.timestamp(),
  }),
});
export type PlaceOrder = t.Infer<typeof PlaceOrder>;
```

`t` offers exactly the specification's field table: `string`, `integer`, `number`, `boolean`, `timestamp`, `uuid`,
`bytes`, `array`, `set`, `map`, `enum`, `object`, `anyJson`, `nullable` and `optional`. A shape is a frozen value;
`t.Infer<typeof M>` gives the message's TypeScript type, with nullable and optional fields marked optional.

`message(name, { version?, shape, schema? })` returns a callable definition. Calling it builds and validates a value
and returns it in its native form: a `Date` for a timestamp, a `Uint8Array` for bytes, a `Set` for a set and a plain
object for a map. A value that does not match the shape is refused with `InvalidRequestError`, whose `code` is
`INVALID_REQUEST` and whose `path` names the field. Integers are safe integers only; `-0` reads as
`0`, and a bigint is refused. The internal encoder writes a timestamp as an ISO 8601 string in UTC, bytes as base64, a
set as an array and a map as an object; the message tests pin the wire form.

The definition carries the wire name (`type`), the `version` (1 by default), the `shape`, the generated `schema` as
canonical JSON text, the same document as `schemaBytes`, and `schemaOverride`. The generated document follows the
published rules: the `{"$schema":…,"title":…}` envelope merged with the body, `required` sorted by code point and
omitted when empty, a nullable field also optional, a nested object without `$schema` or `title`, and the field
schemas of the specification (timestamp `date-time`, UUID `uuid`, bytes `contentEncoding: base64`, a set with
`uniqueItems`, a map with `additionalProperties`, any-JSON `{}`). A checked-in `schema` (a string, a `Uint8Array` or a
file `URL`) replaces generation and is kept byte for byte; the hub's local limits (UTF-8 without a BOM, at most
64 KiB, a JSON object, at most 100 levels, no repeated key in an object) are checked without reformatting it. A
recursive shape without an override is refused.

The package exposes `message`, `t`, `App`, `settingsFromEnv`, the contracts types, the stable errors and the types
their signatures need. The codec, the stream wrapper, the heartbeat loop, the stream reader, the connect handshake,
the reconnect loop, the handler context storage and the test fixtures are internal.

### Message contracts

`app.contracts()` returns what the app declares to a hub, before or after `start()`: one `MessageContract` per handled
command or query type, sorted by type, with the wire type, the kind, the shared flag, both versions and the payload
and response schemas as they are sent (generated canonical text, or a checked-in override byte for byte). Every
`Register` carries the same entries in `Register.contracts`; `Register.event_contracts` is empty until events land. A
version below 1 or a schema outside the hub's limits raises `InvalidContractError` naming the type, before anything
connects: `message()` itself already refuses a version below 1 with a `RangeError` and such a schema with a
`TypeError`, so the contract error is what a definition that bypassed `message()` gets.

Every request carries `snodra-schema-version` (the request type's version) and `snodra-response-schema-version` (the
reply type's version), always explicit also for version 1; the handler sees both in `ctx.headers`. A hub that refuses
a `Register` because a contract is live with another schema answers `FAILED_PRECONDITION`: reconnection stops,
`app.rejection()` keeps the refusal, and the next call fails with `ContractRejected` (`CONTRACT_REJECTED`), distinct
from the other `Rejected` refusals.

### An app, a command handler and a query handler

```ts
import { App, HandlerError, settingsFromEnv } from 'snodra-messaging';

const app = new App(settingsFromEnv());        // the SNODRA_* variables; fields passed here win

app.commandHandler(PlaceOrder, OrderReceipt, async (cmd, ctx) => {
  // A request sent while a request is handled carries its correlation id.
  const stock = await app.query(CheckStock({ quantity: cmd.quantity }), Stock);
  if (!stock.available) throw new HandlerError('out of stock', { details: { orderId: cmd.orderId } });
  return OrderReceipt({ orderId: cmd.orderId, total: 42 });
});

app.queryHandler(GetOrder, Order, async (q) => orders.get(q.orderId));

await app.start();   // opens the stream, registers and serves; returns at once
// ...
await app.stop();    // the empty Register and its ack, the handler drain, the half-close

// or, inside another program's lifecycle:
await app.run();     // start, serve until SIGTERM/SIGINT, stop
```

`commandHandler(request, reply, handler, options?)` and `queryHandler(...)` register one type each; the handler receives
the decoded payload and a `HandlerContext`:

- `signal` aborts when the hub cancels the request or the app stops;
- `correlationId` is the request's `correlationId` header, or its id when the header is absent;
- `caller` is the verified caller, or `undefined` while identity is not configured (a later slice);
- `headers` holds every header of the request, the two schema-version headers included.

A handler throw becomes the protocol's failure: `HandlerError(msg, { code })` answers that code (`HANDLER_ERROR` by
default, with its JSON `details`; `UNAUTHENTICATED`, `PERMISSION_DENIED` or `INVALID_REQUEST` when it names one), and
any other error — a received error that escaped the handler included — is `HANDLER_ERROR` with its message on one line.
A request for a type the instance does not handle answers `NO_HANDLER`. The request's kind and mode are checked too: a
query sent to a command handler (or a command sent to a query handler) answers `NO_HANDLER`; a streaming or subscription
request sent to a unary query handler answers `INVALID_REQUEST`; a subscription request for a type the instance does not
serve answers `INVALID_REQUEST` with `no subscription handler for <type> on this instance`; an unknown kind answers
`INVALID_REQUEST` naming it, while a mode value hub.proto does not define is served as unary.

The handler's return is not inferred against the reply definition (a compiler instantiation-depth limit), so write
`return OrderReceipt({ ... })`: the definition's own call is compiler-checked, and the library re-encodes the same
value. A hand-built return that does not match answers `HANDLER_ERROR` at run time.

`app.send(PlaceOrder({...}), OrderReceipt, options?)` sends a command and resolves with the decoded reply;
`app.query(...)` does the same for a point query. The request's wire type and shape are the definition that built the
value, so pass `PlaceOrder({...})`, not a hand-built object. `options` carries `routingKey`, `timeoutMs` and `signal`.
A timeout or an abort after the request was written sends the hub a `Cancel`; a call that never reached the wire (the
5 s wait for an acknowledged stream, or an abort before the write) fails `NEVER_SENT`, so it is safe to retry. Every
call is also guarded locally: the hub's own bound for the request plus 1 s, whether or not the call chose a timeout.
`start()` and `stop()` are idempotent.

### Settings

`settingsFromEnv()` reads the released libraries' names for one hub, materialises every default and validates every
value. A blank variable changes nothing; a field passed to `new App` wins over the environment. The materialised
`instance` is one id, so two apps built from the same settings object register as one instance and the hub replaces the
first session: call `settingsFromEnv()` once per app, or give each app its own `instance`.

| Field | Variable | Default |
|---|---|---|
| `service` | `SNODRA_SERVICE_NAME` | required |
| `instance` | `SNODRA_INSTANCE_ID` | a fresh UUID |
| `address` | `SNODRA_SERVER_ADDRESS` | `static://snodra-server:7000` |
| `hubEnabled` | `SNODRA_SERVER_ENABLED` | `true` |
| `maxConcurrentHandlers` | `SNODRA_MAX_CONCURRENT_HANDLERS` | `256` |
| `reconnectBackoffMinMs` | `SNODRA_RECONNECT_BACKOFF_MIN_MS` | `500` |
| `reconnectBackoffMaxMs` | `SNODRA_RECONNECT_BACKOFF_MAX_MS` | `5000` |
| `requestTimeoutMs` | `SNODRA_SERVER_REQUEST_TIMEOUT_MS` | none (`0`) |
| `statusIntervalMs` | `SNODRA_SERVER_STATUS_INTERVAL_MS` | `5000` (read now; status reporting is a later slice) |
| `token` | `SNODRA_SERVER_TOKEN` | none (kept for the credentials slice; not sent yet) |
| `tokenFile` | `SNODRA_SERVER_TOKEN_FILE` | none (wins over `token` in the credentials slice; not read yet) |

The other `SNODRA_*` names of the released libraries are deferred to the slices that use them: `SNODRA_SERVER_LOAD_FACTOR`,
`SNODRA_SERVER_TAGS`, `SNODRA_SERVER_PRIORITIES`, `SNODRA_SERVER_MAX_SUBSCRIPTIONS`,
`SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS`, the `SNODRA_SERVER_RETRY_*` policy, `SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB`,
the identity settings (`SNODRA_JWKS_URL`, `SNODRA_ISSUER`, `SNODRA_SECURITY_ROLES_CLAIM`, `SNODRA_FORWARD_JWT`), TLS
and OAuth2, and the events, sagas, stores and processors settings. No `SNODRA_*` variable configures the shutdown: the
reference libraries use the protocol's own bounds, and so does `stop()`.

### Errors

Every error the library raises has a stable `code`; match the code, not the message text. The protocol codes are
`NO_HANDLER`, `TIMEOUT`, `HANDLER_DISCONNECTED`, `HANDLER_ERROR`, `UNAUTHENTICATED`, `INVALID_REQUEST`,
`PERMISSION_DENIED`, `RESOURCE_EXHAUSTED` and `CANCELLED`, each with a class of the same meaning. The library adds
`NEVER_SENT` (the request was not written, including the readiness wait and a pre-write abort), `OUTCOME_UNKNOWN` (it
was written but no answer came), `REJECTED` (the hub refused the `Register`), `CONTRACT_REJECTED` (the hub refused it
because a contract is live with another schema), `REGISTRATION_CLOSED` (a handler registered after `start()`),
`INVALID_CONTRACT` (a contract cannot be declared), `CONFIGURATION` (a bad setting) and `CONNECTION_FAILED`.
`HandlerError` is the one a handler throws; `RemoteHandlerError` is the one a caller receives for a handler's
`HANDLER_ERROR`; `ContractRejected` extends `Rejected`, so a caller that catches the base still catches it.

## Payload codec

A payload is a plain UTF-8 JSON object. The caller names the top-level fields that hold integers. For each named field,
the codec:

- reads the exact JSON number token, not the rounded JavaScript `number` that `JSON.parse` produces;
- accepts integer values in the range `-(2^53 - 1)` to `2^53 - 1`, including equivalent forms such as `1.20e1` and
  `90071992547409910e-1`;
- refuses a missing field, a non-number, a fractional value, and a value outside the safe range, so it never silently
  rounds;
- writes only values that are already safe integers, and refuses the rest.

Fields not named as integers are left to the JSON encoder and decoder. The codec refuses malformed UTF-8, malformed
JSON, a root that is not an object, and an encoding input that is not a plain object. A leading UTF-8 BOM is stripped,
and duplicate keys keep the last value, as `JSON.parse` does; tests pin both.

This slice checks top-level fields only. The public message layer validates every integer in the shape, nested ones
included, before it hands the top-level integer names to the codec.

## Requirements

- Node.js 24 or later
- npm

## Development

```sh
npm ci
npm test
npm run typecheck
npm run build
npm run format:check
npm run lint
npm run check
bash scripts/check-proto-sync.test.sh
bash scripts/gen-proto.sh
```

`npm test` builds the package first, then runs the tests. The payload tests import the TypeScript sources directly;
the message, binding and stream tests import the built ESM output. `npm run typecheck` also checks the type-level
tests in `packages/snodra-messaging/tests/types.test.ts`. `npm run build` emits JavaScript under
`packages/snodra-messaging/dist`, which is ignored by Git.

`scripts/check-proto-sync.sh` compares `proto/hub.proto` with the server's copy. `scripts/gen-proto.sh` regenerates the
bindings with the pinned `ts-proto` generator and the `protoc` npm package's bundled compiler. The generated file is committed;
CI regenerates it and fails on a difference. Generated code is excluded from the formatter and linter, as is common
for generator output; it is still typechecked and tested.

## Limits

This slice serves **one hub per app**: a comma-separated `SNODRA_SERVER_ADDRESS` is refused, and the pool, failover,
round-robin, rendezvous hashing, permit top-ups (`Permits.grant`) and `InstanceStatus` reporting of the released
libraries are later slices. It has command and query handlers, unary sending, flow-control permits, the message
contracts of the handled types and their version headers, start/stop/run and the reconnect stack; it has no event
contracts, credentials or identity (a token is read but not sent, `caller` is always `undefined`, TLS is not
configured), local in-process dispatch, request retry or move, `ready(timeoutMs)`, `authStatus()`, events, processors,
sagas, stores, add-ons, gather, streaming, subscriptions or example service. A hub refusal ends reconnection with the
rejection kept and surfaces as `Rejected` (or `ContractRejected` for a schema conflict) on the next call rather than
being retried.

The generated bindings, the `@grpc/grpc-js` dependency, the stream wrapper, the heartbeat loop, the stream reader, the
connect handshake, the reconnect loop, the handler context storage and the test fixtures are internal. The production
dial uses `@grpc/grpc-js` with insecure credentials for now. Tests never dial a real hub: they use the in-memory pair
and the scripted hub, and the app takes its dial and clock from an internal test seam.

The handler's return value is validated at run time against the reply definition, not by the compiler: a value that
does not match answers `HANDLER_ERROR`. Write `return OrderReceipt({...})` so the definition's own call checks it at
the call site. `app.send` finds the request's definition from the value that definition built (a `WeakMap`), so a
hand-built object is refused with a `TypeError`; pass `PlaceOrder({...})`. `app.send`'s request is `unknown` at the
type level, so the request/reply pairing is not checked: a phantom brand on the value `message()` returns is the
pre-v1 improvement for that. The local guard is the hub's bound for the request plus 1 s (the per-type override or the
ack's maximum; 60 s when an ack names neither), whether or not the call chose a timeout.

`stop()` follows the reference order: the empty `Register` and its ack (at most 1 s), then the handlers in flight
finish with their replies still going out (at most 5 s), then whatever is still running is aborted through its
`signal`, then the heartbeat stops and the stream half-closes (at most 2 s more for the hub's side), and only then do
calls still waiting for an answer fail with `OUTCOME_UNKNOWN`. A handler that finishes during `stop()` therefore still
gets its reply. There is no release workflow and nothing is published. Integers wider than the JavaScript safe
range remain refused rather than represented by a private extension. The open specification questions are in
[`SPEC-GAPS.md`](SPEC-GAPS.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).

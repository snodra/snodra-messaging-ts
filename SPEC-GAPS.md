# Specification gaps

Places where the [library specification](https://snodra.damoreira.com/docs/library-authors/) is silent or ambiguous.
Each entry says what the specification says, what this library does where it leaves a choice, and whether the question
is settled; where an entry is settled its behaviour is the specification. The code carries a
`// TODO(spec-gap): SG-<n>` comment at the spot.

## Format of an entry

### SG-<n>: short title

- **Specification:** what the specification says (or that it is silent).
- **This library:** what the TypeScript code does, and in which file.
- **Question:** the open question, or that it is settled.
- **Wire change:** whether the answer changes the bytes on the hub or the broker.

## Entries

### SG-1: JSON integers a JavaScript number cannot hold

- **Specification:** [messages.md, Payloads](https://snodra.damoreira.com/docs/library-authors/messages/) says an
  event's payload integers fit in a signed 64-bit integer and the hub never reads a payload;
  [contracts.md](https://snodra.damoreira.com/docs/library-authors/contracts/) requires an integer field's schema to be
  `{"type":"integer"}`. It does not say how a JavaScript service holds a JSON integer above `2^53 - 1` without losing
  precision.
- **This library:** `packages/snodra-messaging/src/internal/payload.ts` reads the exact JSON number token and refuses
  an integer outside `-(2^53 - 1) .. 2^53 - 1` on read and write, rather than rounding. The message layer
  (`packages/snodra-messaging/src/message.ts`) refuses such a payload with an `INVALID_REQUEST` error before any
  bytes are written. On the level-2 read path, `packages/snodra-messaging/src/internal/consumer.ts` treats a record
  whose payload its handler's message cannot hold — an integer above the safe range included — as invalid: it is
  logged, counted `failed` and acknowledged, never rounded and never retried. The decode attempt itself is timed once
  for the handler-duration instrument, as the released consumers time the attempt that failed to decode.
- **Question:** open: should the specification add a wider integer type, or keep the safe range? A wider type changes
  the bytes on the wire, so the owner decides.
- **Wire change:** yes, if a wider integer type is added; no change for the current refusal.

### SG-2: number forms in an integer field

- **Specification:** [contracts.md, Field schemas](https://snodra.damoreira.com/docs/library-authors/contracts/) says an
  integer field's schema is `{"type":"integer"}`; [messages.md, Payloads](https://snodra.damoreira.com/docs/library-authors/messages/)
  fixes JSON payloads but does not say whether `1.0`, `1.20e1`, `1.5` or `"3"` is accepted in an integer field.
- **This library:** `packages/snodra-messaging/src/internal/payload.ts` accepts exact integer-valued JSON number forms
  such as `1.0`, `1.20e1` and `9.007199254740991e15`, and refuses fractional numbers (`1.5`), strings (`"3"`),
  booleans, `null` and objects. It never truncates or coerces. An implementation that truncates `1.5` to `1` is a
  suspected defect and is not copied.
- **Question:** open: should the specification require this refusal explicitly, and forbid coercion of strings and
  fractional numbers into integer fields?
- **Wire change:** no for the current reader; a reader that accepts extra forms would change only its read behaviour,
  not the bytes it writes.

### SG-3: an undefined field and an absent field

- **Specification:** [messages.md, Payloads](https://snodra.damoreira.com/docs/library-authors/messages/) says unknown
  fields are ignored on read. It is silent on a JavaScript `undefined` value.
- **This library:** `packages/snodra-messaging/src/internal/payload.ts` treats an undefined field as absent:
  `JSON.stringify` omits it. A declared integer field omitted from the encoded bytes is refused, while an undeclared
  undefined field is omitted. The encoder validates the bytes it actually emits, not the input object.
- **Question:** open: should the specification state that an undefined field and an absent field are the same?
- **Wire change:** no.

### SG-4: a request whose version headers name a version the instance does not serve

- **Specification:** [feature-levels.md](https://snodra.damoreira.com/docs/library-authors/feature-levels/) says a
  library "sends the version headers and refuses a version it does not serve, as Message contracts specifies";
  [protocol.md, Message contracts](https://snodra.damoreira.com/docs/library-authors/protocol/#message-contracts) says
  a hub with the catalogue on routes only to instances serving the exact `(type, payload version, response version)` and
  passes the headers to the handler unchanged, and that with the catalogue off it serves every type as 1/1. Neither
  page says what a handler does when a request that reaches it (a fake hub, a catalogue-off hub, an in-process path)
  names another version.
- **This library:** `packages/snodra-messaging/src/app.ts` decodes the payload with the request definition and encodes
  the reply with the reply definition, and hands the request headers to the handler as `HandlerContext.headers`; it
  does not refuse on a mismatch. The Kotlin, Rust, Go and Python libraries do the same (Go `dispatch.go` clones
  `req.GetHeaders()` into the handler's context and reads no version from it).
- **Question:** open: should a handler answer `NO_HANDLER` when the headers name a version it does not serve, which
  would change behaviour with a catalogue-off hub or a fake hub? The answer is a refusal instead of a reply, so the
  owner decides.
- **Wire change:** yes, if a mismatch is refused instead of answered.

### SG-5: a registration refusal is retried at the cap

- **Specification:** [protocol.md, Refusals](https://snodra.damoreira.com/docs/library-authors/protocol/) says a
  library "must keep the service running, keep retrying at its backoff cap (no tight loop: after a refused `Register`
  it waits at least 1 s, and at most its backoff cap of at most 5 s, before the next attempt to that hub) and expose
  the reason" for `ALREADY_EXISTS`, `INVALID_ARGUMENT`, `FAILED_PRECONDITION`, `UNAUTHENTICATED` and
  `PERMISSION_DENIED`, and that a close after the ack is a refusal too. [feature-levels.md](https://snodra.damoreira.com/docs/library-authors/feature-levels/)
  (`L1-REJECTION`) and the conformance contract (`L1-REJECTION`, `L1-CONTRACT-REFUSED`) say the same.
- **This library:** `packages/snodra-messaging/src/internal/reconnect.ts` retries every refusal of the five at 80-100 %
  of the cap, keeps the latest in `lastRejection` (readable through `app.rejection()` and reported by `app.ready()` as
  `Rejected`/`ContractRejected`), and retires the access token only on `UNAUTHENTICATED`. This settles the earlier
  terminal-catalogue deviation: it was wrong, and the specification is not silent.
- **Question:** settled; the specification and the four references agree. (A token-endpoint failure is kept as an
  `UNAUTHENTICATED` rejection and retried at the ordinary backoff, per `protocol.md`, Credentials.)
- **Wire change:** no; the bytes on the wire are unchanged, only the retry schedule.

### SG-6: `ready()` before `start()`, after `stop()` and without a hub

- **Specification:** [protocol.md, Starting and stopping](https://snodra.damoreira.com/docs/library-authors/protocol/)
  says a service registers before it serves but not what a readiness wait does when there is nothing to wait for. The
  released libraries differ: Python raises `RuntimeError` without a hub and waits to its timeout before `start()`;
  Kotlin and Go wait until their timeout or context ends.
- **This library:** `packages/snodra-messaging/src/app.ts` refuses `ready()` before `start()`, after `stop()` and when
  `hubEnabled` is false with `RegistrationClosedError`, because nothing can ever acknowledge the registration there.
  With a hub it rejects at once on a refusal (`Rejected`, or `ContractRejected` for `FAILED_PRECONDITION`) while the
  connection keeps retrying it at the cap — the released libraries' `Ready` ends the wait on a refusal too — and
  resolves once a retried attempt is acknowledged.
- **Question:** open: should the specification fix one behaviour for all libraries?
- **Wire change:** no.

### SG-7: a renewed client certificate and the live rollover

- **Specification:** [protocol.md, Credentials](https://snodra.damoreira.com/docs/library-authors/protocol/) says a
  client certificate is presented in the TLS handshake and the hub closes the session at its `notAfter`; it does not
  say how a library rolls a live session over to a renewed pair.
- **This library:** `packages/snodra-messaging/src/internal/tls.ts` reads the pair at every connection and, on the
  heartbeat tick (`renewed()`), notices when the pair's files changed: a changed fingerprint counts one rotation
  (`authStatus()` and `certificateRotated()`), a half-written pair keeps the last good one, and the live streams are
  closed so each reconnect presents the renewed pair before the old certificate's `notAfter`, without a restart — also
  on every hub of a several-hubs app. The hub's close of a certificate session at `notAfter` (`UNAUTHENTICATED`
  "certificate expired") is an ordinary reconnect at the backoff floor, not a refusal. A pair that has already expired
  is not rejected locally before a dial (the references do reject one there): it is presented, and the hub's close is
  the ordinary reconnect, so L1-MTLS observes the same reconnect either way.
- **Question:** settled: the rollover closes every live stream at once. The references roll one hub at a time after a
  random delay (at most a tenth of the remaining validity, at most 30 s), wait for the re-register, warn near expiry
  and refuse a not-yet-valid pair; a multi-hub instance here is briefly unregistered everywhere. A follow-up may match
  that schedule (review F-6).
- **Wire change:** no.

### SG-8: the token fetch's bound and the lenient response forms

- **Specification:** [protocol.md, Credentials](https://snodra.damoreira.com/docs/library-authors/protocol/) says a
  token endpoint is asked with the OAuth2 client-credentials grant but not how long the exchange may take, nor which
  `expires_in` forms and status codes are accepted.
- **This library:** `packages/snodra-messaging/src/internal/credentials.ts` bounds the exchange at 10 s with an
  `AbortSignal.timeout` over the whole request plus Node's socket-inactivity timeout, accepts any 2xx status and an
  `expires_in` that is a number or a numeric string (Kotlin requires 200 and a number), reads a missing `expires_in`
  as 60 s, caps a lifetime at 10 years, and refuses a `token_type` that is present and not `Bearer` in any case.
- **Question:** settled for this library; the extra lenience changes nothing the references accept.
- **Wire change:** no.

### SG-9: the JWKS fetch's bound, redirects and refresh throttle

- **Specification:** [messages.md, Forwarded identity](https://snodra.damoreira.com/docs/library-authors/messages/)
  says a token is verified against the issuer's JWKS (signature, expiry, issuer) and that a token fails when the JWKS
  endpoint is down. It does not say how the keys are fetched or cached, how long a fetch may take, whether a redirect
  is followed, or how often an unknown `kid` may force a refetch.
- **This library:** `packages/snodra-messaging/src/internal/jwks.ts` bounds a fetch at 5 s with `AbortSignal.timeout`,
  reads at most 1 MiB, refuses a redirect, caches the keys after the first successful load, and refetches for an
  unknown `kid` at most once a minute measured from the last forced refetch (the references differ: one measures from
  the last fetch, another from the last forced one). A fetch failure is `UNAUTHENTICATED` for the caller and the next
  token tries again.
- **Question:** open: should the specification fix the bound, the redirect policy and the refresh interval?
- **Wire change:** no; the bytes on the hub are unchanged.

### SG-10: a guard rule's result and a rule that throws

- **Specification:** [messages.md, Forwarded identity](https://snodra.damoreira.com/docs/library-authors/messages/)
  says a caller a guard refuses is `PERMISSION_DENIED`, but not what a rule returning a truthy non-boolean, or one
  that throws, does.
- **This library:** `packages/snodra-messaging/src/guards.ts` allows a caller only when the rule returns the literal
  `true` (an async rule's promise refuses every caller rather than allowing them all), and
  `packages/snodra-messaging/src/app.ts` refuses a caller when a rule throws. The released libraries differ: one
  requires `is True`, another treats any truthy value as an allow, and all refuse a throwing rule.
- **Question:** open: should the specification require a boolean result and name the refusal of a throwing rule?
- **Wire change:** no; a refusal is an `Error` either way.

### SG-11: a subscription's pair document and a checked-in override

- **Specification:** [contracts.md, Subscription responses](https://snodra.damoreira.com/docs/library-authors/contracts/)
  says a subscription's response schema holds both the initial and the update type under `$defs`, titled
  `<request type>.Response`, with the version of the initial type, and that an override is looked up by the same title
  and version. It does not say how a library's public surface declares an override for that pair.
- **This library:** `packages/snodra-messaging/src/contracts.ts` generates the pair document with
  `generateSubscriptionSchema` (`packages/snodra-messaging/src/schema.ts`) from the two `message()` definitions. A
  `message()` override is keyed by the message's own name, so neither the initial nor the update type can carry the
  pair's override; declaring one on either is refused with `InvalidContractError`, naming the type and the pair's
  title, before anything connects. A released library does offer a whole-document override for the pair (Kotlin
  `MessageContracts.kt:130-140`, keyed by the `<request type>.Response` title), so this refusal is a limitation of the
  TypeScript surface, not of the protocol.
- **Question:** open: should the TypeScript surface offer a pair override (for example an option on
  `subscriptionHandler`), as Kotlin does, or is a generated pair the only supported form here?
- **Wire change:** yes, if a pair override can be declared and sent instead of the generated document.

### SG-12: the error a lost part reports

- **Specification:** [protocol.md, Streaming](https://snodra.damoreira.com/docs/library-authors/protocol/) requires a
  sender to detect a lost part (a gap in `ReplyPart.seq`, or a clean `ReplyEnd` that counts more parts than arrived),
  cancel the stream and report the loss. It does not name the error or its code.
- **This library:** `packages/snodra-messaging/src/errors.ts` adds `LostPartsError`, whose stable code is `LOST_PARTS`,
  with the message `stream <type> lost N part(s)` or `subscription <type> lost N part(s)`; the stream or subscription is
  cancelled at the hub first, and the parts already read stay read. The released libraries differ (one sentinel error,
  one `INVALID_REQUEST`, one class of its own), so this code is this library's own and is not on the protocol's list.
- **Question:** open: should the specification fix one code for a lost part, or leave it a library error?
- **Wire change:** no; a `Cancel` is written either way.

### SG-13: recognising a subscription's initial request by its `#0` id

- **Specification:** [protocol.md, Subscription](https://snodra.damoreira.com/docs/library-authors/protocol/) says the
  initial request is the hub's own `<id>#0` and reaches the subscription handler as an ordinary unary request, and that
  the handler answers any other unary request with `INVALID_REQUEST`. It does not say how a library recognises it.
- **This library:** `packages/snodra-messaging/src/app.ts` (`refusalFor`) recognises the initial request by the `#0`
  suffix of `Request.id`, as the Go library does; through a hub no other unary request of the type reaches it.
- **Question:** open: should a library track the initial requests it sent instead of trusting the id's suffix?
- **Wire change:** no.

### SG-14: a request that was never written, with no outbound buffer

- **Specification:** [protocol.md, Several hubs](https://snodra.damoreira.com/docs/library-authors/protocol/#several-hubs)
  says a request never handed to a stream's transport — "the stream dropped before the client noticed, or the request
  still sat in the library's outbound buffer" — goes to another hub with the same id and its full timeout, at most 8
  moves, and that a request already written is bound to its hub.
- **This library:** `packages/snodra-messaging/src/app.ts` (`sendPending` and `movePending`) has no outbound buffer:
  `RegisteredConnection.send` writes to the duplex at once and throws once the stream is closed. A request therefore
  moves only when that write throws — the same id and the caller's full timeout on the next hub, at most 8 moves, and
  no new hop after the call's deadline. A request written into a stream that then drops is `OUTCOME_UNKNOWN`, never
  moved. The references' buffer is an artefact of their writer goroutine/task, not a protocol requirement.
- **Question:** open: should a library with no buffer model the buffered case (for example by queueing a write while a
  stream is being replaced), or is a throwing write the only observable "never written"?
- **Wire change:** no.

### SG-15: a drained DNS address is closed before its in-flight work ends

- **Specification:** [protocol.md, Several hubs](https://snodra.damoreira.com/docs/library-authors/protocol/#several-hubs)
  says an address that leaves a `dns:///` answer "leaves the routing at once, gets a `Register` with no types, and is
  closed once nothing of the instance is in flight on it". It does not say what "in flight" covers (unary calls,
  gathers, streams, subscriptions, served requests) or how long a library may wait.
- **This library:** `packages/snodra-messaging/src/internal/pool.ts` (`drain`) takes the address out of the routing,
  writes the empty `Register` through `RegisteredConnection.deregister()` (waiting at most its 1 s ack bound) and then
  shuts the stream down; a call already written to that stream fails `OUTCOME_UNKNOWN` when it ends instead of being
  awaited. The graceful drain the reference libraries do needs a per-connection in-flight count (the app has one:
  `pending`, `gathers`, `outboundStreams`, `servedStreams` and the served subscriptions) and a bounded wait.
- **Question:** open: should a drained stream wait for its in-flight calls and served requests, and for how long?
- **Wire change:** no; it changes when the stream is closed and how a call already on it fails.

### SG-16: the failover candidates are the live hubs when the call started

- **Specification:** [protocol.md, Several hubs](https://snodra.damoreira.com/docs/library-authors/protocol/#several-hubs)
  says a hub that did not take a request is not tried again in the same call, and that "only when no live hub is left
  to try, none declined and the live hubs then change (a hub reconnected) does the call start over with the live hubs,
  within its deadline". It does not say whether a hub that becomes live after the call started is added to the walk.
- **This library:** `packages/snodra-messaging/src/app.ts` takes the routing order once, in `prepareCall`
  (`connectionsFor`), and a move or a `NO_HANDLER` hop advances through that list only. A hub that reconnects while the
  call runs is not added; when the list is exhausted the call fails `NEVER_SENT` (nothing was written) or answers the
  last `NO_HANDLER` (every live hub declined), without starting over with a changed live set. Go re-ranks over the
  current live hubs on every hop (`send.go`, `attempt`/`untried`) and would wait for one to appear until the deadline.
- **Question:** open: should the walk re-rank over the current live hubs on every hop and start over when the live set
  changed, or is the snapshot taken at the call's start acceptable?
- **Wire change:** no.

### SG-17: the telemetry interface and the instrument names

- **Specification:** the design's feature list says a library has "a telemetry interface in the core with a no-op
  default; a separate OpenTelemetry package with the six `snodra.hub.client.*` instruments, a server span per handled
  request as a child of the incoming `traceparent`, and the trace carried on", and the observability page names the
  hub-client instruments and their prefixes. Neither the library-author specification nor that page fixes the
  interface's method names, the outcome and result label values, the span's name or its attributes, nor the level-2
  outbox and event instruments (`snodra.outbox.published`, `snodra.events.consumed`, `snodra.event.handler.duration`,
  `snodra.outbox.pending`, `snodra.outbox.oldest.age`) that the monitoring page lists for the level-4 libraries.
- **This library:** `packages/snodra-messaging/src/telemetry.ts` names the interface `Telemetry` with `requestDone`,
  `tokenFetched`, `certificateRotated`, `credentialsRefreshSent`, `observeGauges`, `handle` and `inject` for level 1,
  and `outboxPublished(outcome)`, `eventConsumed(processor, type, outcome)`, `eventHandled(processor, type, seconds)`
  and `countsOutbox` for level 2, with `NoTelemetry` as the default; the outcome names are the hub's codes in lower
  case (`no_handler`, `timeout`, `handler_disconnected`, `resource_exhausted`, `handler_error`, `denied`,
  `invalid_request`, `cancelled`), plus `ok`, `unavailable` and `error`, the token fetch results are `ok`,
  `http_error`, `oauth_error`, `io_error` and `bad_response`, and the consumed outcomes are `handled`, `duplicate`,
  `skipped` and `failed`. `packages/snodra-messaging-observability/src/index.ts` uses the released instrument names
  (the six `snodra.hub.client.*` and the five level-2 ones, with the monitoring page's labels and units), the message
  type as the server span's name and no span attributes. Two series rules are this package's reading of the released
  libraries: the outbox counter and its two gauges exist from the relay's first count (none before it, so an uncounted
  outbox never reads as empty), and a record whose payload its handler's message cannot hold gets one
  `event.handler.duration` sample for the decode attempt, as Kotlin, Go and Python each time the attempt that failed to
  decode. The level-3 processor instruments and, on `main`, the nine level-4 saga, deadline and external-call
  instruments use the released names too. Two level-4 series rules follow the API note and Go rather than Kotlin:
  no saga gauge series exists before the app's first successful sample (Kotlin registers `snodra.sagas.active` and
  `snodra.saga.dispatch.pending` at 0 from construction), and `snodra.deadlines.due` is observed only when the app
  counts sagas (`countsSagas`). `snodra.external.calls`' `handler` is the handled message type, as in Go; Kotlin and
  Python name the handler function.
- **Question:** open: should the specification fix the interface, the label sets, the span shape and the level-2
  instrument semantics, so that every library's telemetry is substitutable rather than merely similar?
- **Wire change:** no.

### SG-18: a retry policy on unary calls only

- **Specification:** [protocol.md, Never sent or outcome unknown](https://snodra.damoreira.com/docs/library-authors/protocol/)
  fixes what a library that retries must do — a fresh id per attempt, one shared budget, a retry only when the handler
  never ran, a query also after an unknown outcome — and adds that "a streaming query is retried only until its first
  part" and "a subscription is retried only until its initial result"; it also says retries are opt-in, so it does not
  require a library to retry at all.
- **This library:** the policy applies to `send` and `query` only. A gather, a stream and a subscription are bound to
  the hub they were written to (`packages/snodra-messaging/src/app.ts`, `writeRequest`) and are never replayed, so a
  failure after the write is reported as it is. Go, Python and Rust also retry a gather and a stream or subscription
  before its first part (their `retryable` covers `Gather`, `Stream` and `Subscribe`).
- **Question:** open: should the next parity phase widen the policy to a gather and to a stream or subscription before
  its first part (each attempt a fresh id, the budget shared, the idle timeout sent whole), or keep unary-only?
- **Wire change:** no.

### SG-19: the longest one publish to the event store may take

- **Specification:** [writing-a-library.md, Relay](https://snodra.damoreira.com/docs/library-authors/writing-a-library/)
  says the relay hands each pending entry to the event store and marks it sent once the store accepted it; it does not
  bound how long one publish may take, so a store that never answers would hold the relay's batch, and its lease,
  forever.
- **This library:** `packages/snodra-messaging/src/internal/outbox.ts` counts a publish still unanswered after
  `OUTBOX_SEND_TIMEOUT_MS` (45 s) as one failed attempt: the batch ends, the attempt is recorded and the entry is
  retried at the next claim. `outboxLeaseMs` must be longer than it, and `resolveSettings` refuses a lease at or below
  it.
- **Question:** open: should the specification fix a bound for one publish, and the lease's relation to it?
- **Wire change:** no.

### SG-20: the outbox relay's defaults

- **Specification:** [writing-a-library.md, Relay](https://snodra.damoreira.com/docs/library-authors/writing-a-library/)
  describes what the relay does but fixes no poll interval, batch size, attempt count or lease; each library chooses
  its own.
- **This library:** `packages/snodra-messaging/src/settings.ts` defaults `outboxPollIntervalMs` to 200,
  `outboxBatchSize` to 100, `outboxMaxAttempts` to 10 and `outboxLeaseMs` to 120000, the level-2 API proposal's table;
  the variables are `SNODRA_OUTBOX_*`.
- **Question:** open: should the specification fix the defaults, so a deployment that sets only the add-on's settings
  behaves the same in every language?
- **Wire change:** no.

### SG-21: one event version across processors

- **Specification:** [contracts.md, Event contracts](https://snodra.damoreira.com/docs/library-authors/contracts/) says
  "two handlers of one event type that disagree on the version or on the schema are a registration error", without
  saying whether the rule spans processors.
- **This library:** `packages/snodra-messaging/src/internal/event-registry.ts` refuses a handler whose version differs
  from any handler of its type already registered, in any processor, naming both; `contracts.ts` refuses at start two
  handlers whose schemas differ. One event type therefore carries one `EventContract` whatever processors consume it.
- **Question:** open: is the rule per processor (a processor consumes one version) or per service (one contract per
  type)? This library reads it as the service's.
- **Wire change:** no.

### SG-22: a present but empty correlationId header

- **Specification:** [messages.md, Event headers](https://snodra.damoreira.com/docs/library-authors/messages/) says the
  correlation id is the handled message's, "a new UUID when there is none"; it does not say whether a present but empty
  `correlationId` header counts as none.
- **This library:** `packages/snodra-messaging/src/internal/event-build.ts` treats an empty handled correlation id as
  none and writes a fresh UUID, so a published event never carries an empty `correlationId`.
- **Question:** open: should a blank `correlationId` header be carried on, refused, or replaced?
- **Wire change:** no.

### SG-23: an event record's attempts and the wait between them

- **Specification:** [writing-a-library.md, Level 2: Events](https://snodra.damoreira.com/docs/library-authors/writing-a-library/)
  says a failing event handler is retried, that a record that cannot be handled is logged and acknowledged, and that a
  failed subscription is joined again after a backoff; it fixes neither the number of attempts nor the wait between
  them, nor the re-subscribe schedule.
- **The released libraries:** every one invokes a record's handlers at most five times, **one fixed second apart**:
  Kotlin `EventConsumer.kt:104` (`backOffMs = 1000L`) used unchanged at `:495-496`; Python `_consumer.py:566` with
  `_timings.py:77,175` (`event_handler_backoff=1.0`); Go `consumer.go:452` with `events.go:97-98`
  (`consumerTries: 5`, `consumerBackoff: time.Second`); Rust `events/consumer.rs:670-674` with `app.rs:1091`
  (`backoff: Duration::from_secs(1)`). A failed subscription is joined again on 1 s doubling to 30 s, reset after a
  record or 30 s of life (Kotlin `Resubscribe.kt:74-80`, unjittered).
- **This library:** `packages/snodra-messaging/src/settings.ts` defaults `consumerMaxAttempts` to 5
  (`SNODRA_CONSUMER_MAX_ATTEMPTS`). `packages/snodra-messaging/src/internal/consumer.ts` waits a fixed
  `attemptMs` of 1000 between two attempts of one record (`DEFAULT_EVENT_BACKOFF`), matching the four references, and
  joins a failed subscription again on their 1 s→30 s schedule with the same reset rule. Level 3 adds the dead
  letters: a record that exhausts its attempts goes to `SNODRA_EVENTS_DEAD_LETTER_MODE`'s sink, counted `parked`
  (`collection`, `event-store`) or `failed` (`log`).
- **Question:** open: should the specification fix the attempts and the waits, so a deployment behaves the same in
  every language? A `SNODRA_EVENTS_DEAD_LETTER_MODE` is deliberately not read at level 2.
- **Wire change:** no.

### SG-24: the message-store add-ons' retentions (MongoDB TTLs, SQL purges)

- **Specification:** [mongodb-layout.md, Retentions](https://snodra.damoreira.com/docs/library-authors/mongodb-layout/)
  gives the seven retentions, the TTL index each drives and their defaults (outbox 7 days, idempotency 30 days,
  external calls 30 days, ended sagas 30 days, saga dispatch 7 days, failed 30 days, deadlines 7 days), as settings of
  the Kotlin and Rust add-ons. The Go and Python SQL and MongoDB add-ons read them as `SNODRA_OUTBOX_RETENTION_MS`,
  `SNODRA_IDEMPOTENCY_RETENTION_MS`, `SNODRA_EXTERNAL_CALLS_RETENTION_MS`, `SNODRA_SAGAS_ENDED_RETENTION_MS`,
  `SNODRA_SAGAS_DISPATCH_RETENTION_MS`, `SNODRA_SAGAS_FAILED_RETENTION_MS` and `SNODRA_DEADLINES_RETENTION_MS`, and
  their SQL add-ons purge on `SNODRA_STORE_SQL_PURGE_INTERVAL_MS`.
- **This library:** settled by the owner before 0.4.0 (task 18b): both add-ons read the seven variables with Python's
  rules (a positive whole number of milliseconds; blank keeps the default; an unreadable value is a
  `ConfigurationError` naming the variable) into `SqlConfig` and `MongoConfig` fields of the same names
  (`outboxRetentionMs`, `idempotencyRetentionMs`, `externalCallsRetentionMs`, `sagasEndedRetentionMs`,
  `sagasDispatchRetentionMs`, `sagasFailedRetentionMs`, `deadlinesRetentionMs`).
  `packages/snodra-messaging-sql/src/sql.ts` reads `SNODRA_STORE_SQL_PURGE_INTERVAL_MS` (`purgeIntervalMs`, 60 000;
  0 or negative turns it off; in code, as in Go and Python, 0 is the default and a negative value turns it off) and
  its one background loop runs `purgeExpired()`: the released add-ons' ten batched steps with their predicates, each
  purge bounded at 30 s and each batch's lock wait at 5 s, a failure reported with `process.emitWarning`. On
  PostgreSQL the condition is repeated outside the batch's key subquery, so a row another transaction made current
  again while the purge waited for it is kept (the released PostgreSQL purges re-check only the key list).
  `packages/snodra-messaging-mongo/src/mongo.ts` creates each TTL index from its retention in whole seconds, rounded
  down as Python and Go do; `initSchema` leaves an existing index as it is, and `checkSchema` refuses one whose TTL
  differs, naming the index and the variable.
- **Question:** settled; the behaviour is the Go and Python add-ons'.
- **Wire change:** no.

### SG-25: the MongoDB outbox's optional fields without a value

- **Specification:** [mongodb-layout.md, Where the two add-ons differ
  today](https://snodra.damoreira.com/docs/library-authors/mongodb-layout/) says Rust writes `key: null`, `sentAt:
  null` and `failedAt: null` for an entry without those values, while Kotlin leaves all three out; every query uses
  `{field: null}`, which matches both. It says the choice is to be settled before a third add-on copies one side.
- **This library:** `packages/snodra-messaging-mongo/src/mongo.ts` writes the three fields as `null` (the Rust and Go
  rule) and reads a document with them absent as one with them `null`, marked `// TODO(spec-gap): SG-25`.
- **Question:** open: which shape should every add-on write?
- **Wire change:** no (a stored document's shape, not the bytes on the event store).

### SG-26: an empty header value on the RabbitMQ Streams wire

- **Specification:** [event-store-add-ons.md, RabbitMQ Streams wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules)
  says every header is an application property "with an AMQP string value", and
  [messages.md, Event headers](https://snodra.damoreira.com/docs/library-authors/messages/) says the `userId` header is
  empty when there is no verified user — the common case.
- **This library:** `packages/snodra-messaging-rabbitmq/src/client-patch.ts` keeps the client's AMQP 1.0 writer, which
  writes an empty string as an AMQP **null** (`amqpWriteString` has no empty-string form), and replaces its reader,
  which refuses both a null and an empty string with `invalid nextByteType`. That throw happens inside the decoder,
  called from the socket's `data` handler with no `try`, so it is an **uncaught exception that ends the process**
  (unless the host installs an `uncaughtException` handler) — not just the connection. The patched reader reads both as
  the empty value the header means, so a TypeScript subscriber survives an event every official library publishes. A
  reader that refuses nulls sees no value for that header.
- **Question:** open: should the wire rule name the encoding of an empty header value (null or an empty string), so a
  client that can only write one of them is conforming or not?
- **Wire change:** yes, for an empty header value only.

### SG-27: an empty event key on the RabbitMQ Streams wire

- **Specification:** [event-store-add-ons.md, RabbitMQ Streams wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules)
  says the message annotation `x-routing-key` holds "the event key as a string, absent for an unkeyed event", and that
  an empty key is a key, hashed like any other.
- **This library:** the client writes an empty string as an AMQP null, which every reader takes as an absent annotation,
  so `packages/snodra-messaging-rabbitmq/src/rabbitmq.ts` leaves the annotation out for an event whose key is empty
  rather than writing a null one. The routing still uses the empty key, so such an event lands on the partition every
  library puts it on; a reader of a TypeScript-published event sees no key.
- **Question:** open: should the annotation carry an empty string (as the Kotlin, Rust, Go and Python add-ons write it),
  which needs a client that can write one, or is an absent annotation for an empty key the agreed shape?
- **Wire change:** yes, for an empty event key only.

### SG-28: a delivery's time on RabbitMQ Streams

- **Specification:** [event-store-add-ons.md, RabbitMQ Streams wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules)
  says "an event's time is its chunk's timestamp", and `Delivery.timestampMs` is "the event store's append time".
- **This library:** `rabbitmq-stream-js-client` 1.1.0 parses a delivered chunk's timestamp into the chunk descriptor
  and then drops it before the handler (only the messages reach a consumer), so
  `packages/snodra-messaging-rabbitmq/src/rabbitmq.ts` reports the event's `timestamp` header as `timestampMs`, falling
  back to the delivery time when it is absent or unreadable. For an event this library publishes that is the record
  time to the millisecond; it does not move when the event comes again.
- **Question:** open: should a delivery's time be allowed to be the publisher's record time where a client cannot read
  the chunk's, or must the add-on write the frames itself (the spike's fallback) to read it?
- **Wire change:** no (a delivery's value, not the bytes on the store).

### SG-29: the node a RabbitMQ Streams subscription sits on

- **Specification:** [event-store-add-ons.md, RabbitMQ Streams wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules)
  says both official add-ons subscribe to each partition on its leader's connection, and that "offset reads, read-backs
  and a reset's stores go to each stream's leader".
- **This library:** `rabbitmq-stream-js-client` 1.1.0 chooses a replica for a consumer (its producer chooses the
  leader), so `packages/snodra-messaging-rabbitmq/src/rabbitmq.ts` reads and writes a subscription's offsets on the
  connection the consumer holds, whichever node that is. On one node the two are the same; on a cluster the read is
  answered by a replica.
- **Question:** open: does an offset read answered by a replica give the same value and the same failure modes as one
  answered by the leader, or must a client that cannot pin the leader be replaced?
- **Wire change:** no.

### SG-30: a position above 2^63 orders differently in Go

- **Specification:** [event-store-add-ons.md, RabbitMQ Streams wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules)
  says a position is the stream offset in decimal and the order of two positions of a segment is a contract
  (`EventStore.compare`), but does not fix the range an add-on parses: the protocol's offset is a uint64.
- **The released libraries:** Go (`rabbitmq/routing.go:88-90`, `strconv.ParseInt(…, 10, 64)`) reads a position as a
  signed 64-bit integer, so a value above `2^63 - 1` is not an offset there and sorts as text after every offset. Kotlin
  (`RabbitEventStore.kt:114-119`, `toLongOrNull() ?: throw EventStoreException.Invalid`) reads one the same way but
  **refuses** it as invalid. Rust (`snodra-messaging-rabbitmq/src/lib.rs:346`, `parse::<u64>()`) and Python
  (`routing.py:28,97`, `MAX_OFFSET = 2**64 - 1`) read the full uint64. This library reads the full uint64 like Rust and
  Python, so a position above `2^63 - 1` orders by value here where Go sorts it as text and Kotlin refuses it.
  Unreachable in practice (9.2e18 records on one partition), and the full-range behaviour is the more correct one for a
  uint64 offset, so it is recorded rather than changed.
- **This library:** `packages/snodra-messaging-rabbitmq/src/routing.ts` (`offsetOrUndefined`, `MAX_OFFSET`) accepts
  `0` to `2^64 - 1`; `routing.test.mjs` pins `18446744073709551615` as an offset that sorts above `9`.
- **Question:** open: should the specification fix the parsed range (uint64, as the protocol has it) so Go can be
  corrected, or is an add-on free to read only what its language's integer holds?
- **Wire change:** no (an ordering rule, not bytes).

### SG-31: the AMQP reader of the RabbitMQ Streams client and a Go `group-sequence`

- **Specification:** [event-store-add-ons.md, RabbitMQ Streams wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules)
  says every header is an application property with a string value, the event id is the string message-id and the key
  is the `x-routing-key` annotation; the message itself is AMQP 1.0, so a `properties` section may carry any of its
  fields in any of the type's encodings.
- **The released libraries:** Go's `rabbitmq-stream-go-client` 1.10.0 writes a message's `properties` list with the
  `group-sequence` field always present and zero, in the compact `uint0` form (one byte, no value). The AMQP 1.0
  specification allows that form for a uint of zero.
- **This library:** `rabbitmq-stream-js-client` 1.1.0's `Properties.parse` reads the field with a bare four-byte
  `readUInt32()` whatever its format code says, so a Go-published event desynchronises the reader on the next section
  (`Not supported format code 0`) and ends the connection. `packages/snodra-messaging-rabbitmq/src/client-patch.ts`
  replaces the reader with one that reads every property by its own format code, as the empty-header-value reader
  already does; the patch is installed with the client's other hooks.
- **Question:** open: does the client's maintainer want the fix upstream, and should the specification say a reader
  must accept every encoding AMQP 1.0 allows for a `properties` field (the wire rules say what an add-on writes, not
  what it must read from another language)?
- **Wire change:** no (a reader fix; the bytes are valid AMQP 1.0).

### SG-32: the RabbitMQ Streams add-on declares no replay at level 3

- **Specification:** [event-store-add-ons.md, RabbitMQ Streams wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules)
  says a reset needs the management API — its `GET /api/stream/consumers/{vhost}` lists the instances reading a
  subscription, and a reset is refused while any reads it — and the page's [capabilities
  section](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#capabilities) says the RabbitMQ
  Streams add-on "declares `replay` only when its management API is configured". A time target needs a chunk's
  timestamp and a segment's bounds need its first record, so the management settings alone are not enough.
- **The released libraries:** Go and Kotlin read those frames themselves — the chunk's timestamp and the stream's
  first record — and declare `replay` when their management API is configured (as the specification's rule above
  says), so their `admin()` works; the JavaScript client parses a chunk's timestamp and then drops it before the
  handler (SG-28) and offers no first-record read.
- **This library:** the pinned `rabbitmq-stream-js-client` 1.1.0 cannot obtain a chunk's timestamp (SG-28's root cause)
  or a stream's first record, so `packages/snodra-messaging-rabbitmq` declares no `replay` at level 3 (D-32b). It keeps
  `lag` and `native-dead-letter`; the management settings (`managementUrl`, `managementUsername`, `managementPassword`,
  `managementPasswordFile`, `managementCaFile`, `managementTimeoutMs`) remain accepted at this level and unread, and
  `admin()` throws `EventStoreUnsupportedError('replay')`.
- **Question:** open: does the specification let a client that cannot read a chunk's timestamp and a stream's bounds
  declare no `replay`, or must such an add-on write the frames itself (the level-2 spike's fallback) to read them? A
  client upgrade or a frame writer settles the add-on's side; D-32b settles only this library's behaviour until then.
- **Wire change:** no.

### SG-33: dead-letter expiry at expireAtMs inclusive

- **Specification:** [message-store-add-ons.md, The stores](https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#the-stores)
  says a letter is removed once its retention has elapsed, which also unblocks its key. It is silent on whether the
  expiry instant is inclusive or exclusive.
- **The released libraries:** Kotlin and the Go SQL store treat `expireAtMs` as inclusive (`expire_at > ?` keeps only
  strictly later); Go's memory store compares strictly before (`Before`).
- **This library:** `packages/snodra-messaging/src/store-memory.ts` and the consumer filter expired letters at
  `expireAtMs <= nowMs` (inclusive: at `expireAtMs` the letter is gone).
- **Question:** settled: expiry at `expireAtMs` is inclusive.
- **Wire change:** no.

### SG-34: dead-letter earlier comparison within position kind

- **Specification:** [message-store-add-ons.md, The stores](https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#the-stores)
  defines `earlier(processor, key, position)` as returning the earliest letter before `position`.
- **The released libraries:** Kotlin (`MemoryStores.kt:207`) compares only positions of the same kind
  (`sameKind(it.position, position)`), so a decimal position is not ordered against a hash or opaque string.
- **This library:** `packages/snodra-messaging/src/store.ts` documents that positions are compared within their kind,
  and `packages/snodra-messaging/src/store-memory.ts` enforces `sameKind(letter.position, before)` before ordering.
- **Question:** settled: earlier compares only same-kind positions.
- **Wire change:** no.

### SG-35: reset target naming a segment twice is refused

- **Specification:** [event-store-add-ons.md, The operations](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#the-operations)
  defines `plan(target)` for a `positions` target. It is silent on a target listing the same segment multiple times.
- **The released libraries:** the Go control plane and the hub's parser refuse duplicate segments as invalid; the
  reference stores map permissively.
- **This library:** `packages/snodra-messaging/src/eventstore-memory.ts` refuses duplicate segments in a positions target
  with `EventStoreInvalidError`.
- **Question:** settled: a positions reset target naming a segment twice is refused INVALID.
- **Wire change:** no.

### SG-36: the Kafka client crashes describing a group a fresh broker has never known

- **Specification:** [event-store-add-ons.md, The operations](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#the-operations)
  says `members()` returns the subscription's members, empty when none reads it; it fixes no wire shape for the
  discovery, so an add-on may use any client call that answers.
- **The released libraries:** the Go (`kadm.DescribeGroups`) and Kotlin (`describeConsumerGroups`) admins answer a
  group that never existed with its not-found error; their clients read the description safely.
- **This library:** `@confluentinc/kafka-javascript` 1.11.1's `describeGroups` of a name that never existed
  **crashes the process** (`FromConsumerGroupDescription` passes the group's null partition assignor to
  `String::NewFromUtf8`; a SIGSEGV under lldb), but only on a broker whose coordinator has known no group at all —
  once any group has joined once, the same call answers a synthetic empty "simple" description. Its `fetchOffsets`
  of the same name times out on such a broker too (it answers `[]` once the coordinator exists). `listGroups` is safe
  either way, so `packages/snodra-messaging-kafka/src/admin.ts` reads the listing first and answers empty for a group
  that is not on it, describing (live, empty or dead) only one that is.
- **Question:** open: does the client's maintainer want the null check upstream (confluentinc/confluent-kafka-javascript,
  `src/common.cc`, `FromConsumerGroupDescription`), and should the specification say a reset side must answer a group
  that never existed rather than fail?
- **Wire change:** no (a client workaround; the broker's answers are valid protocol).

### SG-37: a lapsed lock holder still renews by operation id

- **Specification:** [protocol.md, Processor control](https://snodra.damoreira.com/docs/library-authors/protocol/#processor-control)
  says a `reset_prepare` "takes the processor's lock for `ResetPrepare.operation_id` until `ResetPrepare.lease_ms`
  from now", that "the same operation again renews the lease", and that a `CONTROL_REFUSAL_NOT_PREPARED` answers "a
  renewal whose lock is gone". It does not say whether a lock whose lease has passed is gone while no other operation
  has taken it.
- **The released libraries:** Kotlin (`JdbcProcessorControlStore.kt:99-102`, `renew`), Go (`sql/control.go:201` in
  `Lock` and `:322` in `Extend`) and Python (`snodra_sql/sql.py:1567-1572`, the `lock` renewal, and `:1618-1623`,
  `extend`) all renew with `WHERE processor = ? AND op_id = ?` and no lease condition, so a lapsed holder renews by its
  operation id until another operation has taken the lock.
- **This library:** `packages/snodra-messaging-sql/src/control.ts`'s `#renew` is that same statement, and `lock` renews
  before the conditional take (`op_id IS NULL OR op_lease_until <= ?`), so a lapsed holder whose lock no one has taken
  keeps it, and the third branch's renewal of a concurrently prepared same operation keeps it too. That branch is
  untested here (Python's `_lock_step` makes its race deterministic; this store has no seam for it).
- **Question:** open: must a renewal also hold `op_lease_until > now`, so a lapsed operation re-acquires through the
  take path only and a renewal racing another operation's take loses?
- **Wire change:** no (a conditional write's shape, not bytes).

### SG-38: MongoDB dead-letter reads filter `expireAt > now`, not `>= now`

- **Specification:** [message-store-add-ons.md, The stores](https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#the-stores)
  says a letter is removed once its retention has elapsed (SG-33 settled `expireAtMs` as inclusive: at `expireAtMs`
  the letter is gone). The MongoDB layout says `dead_letters_expire` (TTL, `expireAfterSeconds: 0`) deletes the
  expired; it is silent on whether reads also filter the expiry.
- **The released libraries:** Python (`snodra_mongo/mongo.py`) and Kotlin (`MongoDeadLetterStore.kt`) do not filter
  `expireAt` on reads: they rely on the TTL monitor alone. The SQL stores filter `expire_at > now` because they
  sweep expired letters themselves (the SQL layout says `expire_at > NOW()` on every read).
- **This library:** `packages/snodra-messaging-mongo/src/dead-letters.ts` filters `expireAt: { $gt: now }` on every
  read, matching SG-33's inclusive ruling (`$gt` means `expireAt > now`, so a letter is gone at or after its expiry).
  This keeps the per-read promise that a TTL monitor lag cannot resurrect a letter, and it matches the SQL store's
  SG-33 intent; it deviates from Python and Kotlin, which leave all filtering to the TTL index.
- **Question:** open: should the MongoDB layout page require a read-time filter, or leave it to the TTL monitor?
- **Wire change:** no (a read filter, not bytes on the hub or broker).

### SG-39: saga dispatch leases shorter than the heartbeat floor

- **Specification:** [writing a library, Level 4: Sagas](https://snodra.damoreira.com/docs/library-authors/writing-a-library/#level-4-sagas)
  requires a relay to dispatch each saga under a lease, but does not give a minimum lease or heartbeat interval.
- **The released Kotlin library:** `SagaDispatchRelay.kt` accepts a positive 1 ms lease and schedules its first
  heartbeat after `max(lease / 3, 10 ms)`. A second relay can take a literal 1 ms lease at 2 ms, before the first
  heartbeat. The TypeScript deterministic two-relay test attempts this claim and then advances through multiple
  heartbeats while the original send is blocked.
- **This library:** `packages/snodra-messaging/src/internal/saga-dispatch.ts` keeps the supported setting range
  and uses a 30 ms effective minimum, allowing three nominal 10 ms heartbeat intervals. Short configurations
  can therefore delay takeover by up to 29 ms. Stalls can still cause expiry. An expired renewal acknowledgement
  cannot authorize settlement, and the store ports cannot atomically fence a write already issued.
- **Question:** open: should the specification require a lease a minimum number of heartbeat intervals long?
- **Wire change:** no (local scheduling and stored lease timing only).

### SG-40: an external call's "as read" match also compares attempts and update time

- **Specification:** [mongodb-layout.md, external_calls](https://snodra.damoreira.com/docs/library-authors/mongodb-layout/)
  says the writes on a record read earlier (take over, give up) match `{_id, status: "IN_PROGRESS", owner: <as read>,
  leaseUntil: <as read>}`. The published SQL layout (`V1__snodra.sql`) defines only the tables, not the writes; the
  Kotlin (`JdbcExternalCallStore.kt`) and Python (`snodra_sql/sql.py`) SQL stores match the owner and the lease in the
  same way. The Kotlin and Python add-ons, MongoDB and SQL, match exactly those fields.
- **This library:** `takeOver` and `expire` in `packages/snodra-messaging-sql/src/external-calls.ts` and
  `packages/snodra-messaging-mongo/src/external-calls.ts` also require the stored `attempts` and `updated_at` /
  `updatedAt` to be the ones read, following `MemoryStore`'s `#asRead` in `packages/snodra-messaging/src/store-memory.ts`
  (which compares the reply and error too; both are absent while a call is in progress). A record taken over and lapsed
  again with the same owner token and lease is then not mistaken for the one read. Every write that matches under
  this rule also matches under the layout's, so a legitimate take-over is never refused; documents and fields are
  unchanged.
- **Question:** open: should the layouts require the stricter match, or say the owner and the lease are enough?
- **Wire change:** no.

### SG-41: a reserved source name is refused by its first `:`-component

- **Specification:** [feature-levels.md, `L4-INGRESS`](https://snodra.damoreira.com/docs/library-authors/feature-levels/#level-4-sagas)
  says a blank source or key, "and the reserved names `processor`, `saga`, `ingress` and `failed`", are refused before
  anything runs. It does not say whether a source such as `failed:x`, whose dedupe id `failed:x:<key>` starts with a
  reserved marker family, is reserved too.
- **The released libraries:** Kotlin (`ExternalEventIngress.kt`, `ExternalSources.kt`), Rust
  (`src/external/mod.rs`, `is_reserved_source_name`), Go (`ingress.go`) and Python (`snodra/_ingress.py`) refuse only
  the exact names.
- **This library:** `packages/snodra-messaging/src/internal/ingress.ts` (`acceptExternal`) and
  `packages/snodra-messaging/src/internal/external-source.ts` (`app.externalSource`) refuse a source whose first
  `:`-separated component is reserved, so an ingress or partner-source id can never take the form of a failure
  notice's `failed:<sagaId>:<seq>` or another marker family's id. Every name the released libraries refuse is refused
  here too; `failed:x` is refused here and accepted there.
- **Question:** open: should the specification reserve the families by prefix, or keep the exact names?
- **Wire change:** no (a registration and call refusal; no marker changes form).

### SG-42: a MongoDB commit whose outcome is unknown is committed again

- **Specification:** [mongodb-layout.md, sagas](https://snodra.damoreira.com/docs/library-authors/mongodb-layout/#sagas)
  makes a write conflict (code 112) or an error labelled `TransientTransactionError` the store's retryable conflict,
  which the runtime retries as a whole attempt. It does not say what a store does with a commit the driver labels
  `UnknownTransactionCommitResult`, which may have landed.
- **The released libraries:** Kotlin does not commit again; Rust (`crates/snodra-messaging-mongo/src/lib.rs:177-179`,
  `commit`, through `store_error` at `:223-235`) does not commit again either and reports the error as
  `StoreError::Failed` unless it also carries the `TransientTransactionError` label or a conflict code; Python maps the
  label to its conflict, so the runtime retries an attempt that may already have committed (a saga marker then makes it
  a duplicate); Go returns the driver's error.
- **This library:** `packages/snodra-messaging-mongo/src/mongo.ts` (`commitSession`) commits again, never running the
  transaction's body again, until `COMMIT_RETRY_MS` (120 s, the bound of the driver's own `withTransaction`) has
  passed since the first attempt; a commit that ran out of its `maxTimeMS` is not retried. Any other transient error,
  in the body or at commit, is `MessageStoreConflictError`. The store never uses `withTransaction`, which would run the
  body again below the caller's attempts.
- **Question:** open: should the MongoDB layout say how an unknown commit outcome is handled, so every add-on counts
  attempts and conflicts alike?
- **Wire change:** no.

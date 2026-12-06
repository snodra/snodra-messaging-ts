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
  bytes are written.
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

### SG-5: a registration refusal — retried or terminal

- **Specification:** [protocol.md, Refusals](https://snodra.damoreira.com/docs/library-authors/protocol/) lists the
  five statuses a hub refuses a `Register` with (`ALREADY_EXISTS`, `INVALID_ARGUMENT`, `FAILED_PRECONDITION`,
  `UNAUTHENTICATED`, `PERMISSION_DENIED`) but not what a library does with them. [feature-levels.md](https://snodra.damoreira.com/docs/library-authors/feature-levels/)
  only says a refused contract is "handled as a refusal".
- **This library:** `packages/snodra-messaging/src/internal/reconnect.ts` retries the two access-control refusals
  (`UNAUTHENTICATED`, `PERMISSION_DENIED`) at 80-100 % of the backoff cap, as the Kotlin, Rust, Go and Python libraries
  do, and retires the presented access token on `UNAUTHENTICATED` so the next attempt fetches a new one. The three
  catalogue refusals stay terminal, kept in `app.rejection()` and surfaced as `Rejected`/`ContractRejected` on the next
  call, which the contracts slice pinned.
- **Question:** open: should a library retry all five at the cap (the references' behaviour) or expose the catalogue
  refusals as terminal, so a schema conflict is not retried forever? The owner decides.
- **Wire change:** no; the bytes on the wire are the same, only the retry schedule differs.

### SG-6: `ready()` before `start()`, after `stop()` and without a hub

- **Specification:** [protocol.md, Starting and stopping](https://snodra.damoreira.com/docs/library-authors/protocol/)
  says a service registers before it serves but not what a readiness wait does when there is nothing to wait for. The
  released libraries differ: Python raises `RuntimeError` without a hub and waits to its timeout before `start()`;
  Kotlin and Go wait until their timeout or context ends.
- **This library:** `packages/snodra-messaging/src/app.ts` refuses `ready()` before `start()`, after `stop()` and when
  `hubEnabled` is false with `RegistrationClosedError`, because nothing can ever acknowledge the registration there.
  With a hub it waits through an access refusal (it is retried) and rejects at once on a terminal catalogue refusal.
- **Question:** open: should the specification fix one behaviour for all libraries?
- **Wire change:** no.

### SG-7: a renewed client certificate without a live rollover

- **Specification:** [protocol.md, Credentials](https://snodra.damoreira.com/docs/library-authors/protocol/) says a
  client certificate is presented in the TLS handshake and the hub closes the session at its `notAfter`; it does not
  say how a library rolls a live session over to a renewed pair.
- **This library:** `packages/snodra-messaging/src/internal/tls.ts` reads the pair at every connection, so a renewed
  pair is presented at the next reconnect, and `authStatus()` counts the rotations. The references additionally roll a
  live stream over before `notAfter` (a random delay, one hub at a time); this slice serves one hub and leaves the
  rollover to the multi-hub slice.
- **Question:** open: should a library roll a live stream over, or is the next reconnect enough?
- **Wire change:** no.

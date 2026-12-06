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

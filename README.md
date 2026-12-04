# Snodra Messaging for TypeScript

> Work in progress. This repository is not published, it claims no feature level, and its public API is not fixed.

The TypeScript package for [Snodra](https://snodra.damoreira.com/), the messaging library for services that talk to a
Snodra hub. This first slice is a strict TypeScript workspace and an internal JSON payload codec. It does not connect
to a hub yet.

## What is in this repository

- An npm workspace rooted at `packages/*`, with the library package under `packages/snodra-messaging`.
- An internal codec (`packages/snodra-messaging/src/internal/payload.ts`) that reads and writes a JSON object as UTF-8
  bytes and treats named top-level fields as integers without losing precision.
- Standalone tests run by Node.js's built-in test runner. They exercise the real codec; there are no mocks.
- `SPEC-GAPS.md`, which records the specification questions this slice leaves open.

The package is private and exposes no entry point. The codec is deliberately not part of a public API.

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

This slice checks top-level fields only. Nested integer fields need the message shape that the public API will carry,
which is not part of this scaffold.

## Requirements

- Node.js 24 or later
- npm

## Development

```sh
npm ci
npm test
npm run typecheck
npm run build
```

`npm test` runs the TypeScript sources directly with Node.js's type stripping. `npm run build` emits JavaScript under
`packages/snodra-messaging/dist`, which is ignored by Git.

## Limits

This repository has no hub connection, handlers, message definitions, schema generation, stores, add-ons or example
service. It has no release workflow and publishes nothing. Integers wider than the JavaScript safe range remain
refused rather than represented by a private extension. The open specification questions are in
[`SPEC-GAPS.md`](SPEC-GAPS.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).

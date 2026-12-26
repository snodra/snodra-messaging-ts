# conformance-service

The service the [Snodra conformance runner](https://github.com/snodra/snodra-conformance) drives to check this
library, written with the library's public API as an application writes it. It implements the `conformance.*` types
of the [conformance contract](https://github.com/snodra/snodra-conformance/blob/main/docs/contract.md), reads the
`CONFORMANCE_*` variables the runner sets, declares the shared schema files of `contract/overrides/` (vendored in
`schemas/` byte for byte), turns "always route through the hub" on, serves `conformance.Guarded` only when the runner
gives a JWKS, and stops within 5 s of SIGTERM.

`scripts/conformance.sh` builds it, starts one or two `snodra/snodra-server` containers, runs the runner and removes
the containers it created. From the repository root:

```sh
scripts/conformance.sh                       # every level-1 check, text report
scripts/conformance.sh --hubs 2              # the two-real-hub part of L1-HUBS
scripts/conformance.sh --only L1-CONTRACTS   # one check
SNODRA_HUB_PORT=17000 scripts/conformance.sh # when port 7000 is taken (AirPlay on macOS)
```

The service is built to `dist/`; `npm run build` at the root builds it with the packages. The report names one line
per check; a skipped check means the level was not reached, not that it passed.

Eight of the vendored files are unused: the four `conformance.runner.Probe*` payload/response pairs are declared with
generated schemas (the runner reads them from its fake hub, not from the hub's catalogue). They are kept byte-identical
to `contract/overrides/` so the set matches that directory; removing them is a cleanup for a later pass (review F-7).

`conformance.View.retry` reflects the configured policy: `CONFORMANCE_RETRY_MAX_ATTEMPTS` and
`CONFORMANCE_RETRY_INITIAL_BACKOFF_MS` build the policy of every send, as the references read them, so the runner
exercises `L1-RETRY` instead of skipping it. A `conformance.Send` may also take the contract's per-call `retry`.

`conformance.View.notices` lists the hub notices the app's `onNotice` callback received, oldest first, at most 16
(`{kind, type, payloadVersion, responseVersion, event, message}`, `kind` in lower case).

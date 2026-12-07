#!/usr/bin/env bash
# Packs the packages a release would upload, the way a publish does (from each package directory),
# and installs those tarballs into a scratch project: what is checked is what a consumer gets —
# the packed files (the built `dist` above all), the entry points and the runtime dependencies,
# with nothing of the workspace leaking in.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

npm --prefix "$root" run build >/dev/null

tarballs=()
for package in snodra-messaging snodra-messaging-observability; do
  directory="$root/packages/$package"
  version="$(node -p "require('$directory/package.json').version")"
  tarball="$work/$package-$version.tgz"
  # From the package directory, as `npm publish` runs it: an absolute path would be packed with
  # different defaults and would hide a `files` field that drops `dist`.
  (cd "$directory" && npm pack --silent --pack-destination "$work" >/dev/null)
  if [ ! -f "$tarball" ]; then
    echo "the pack of $package wrote no $tarball" >&2
    exit 1
  fi
  contents="$(tar -tzf "$tarball")"
  for required in package/dist/index.js package/dist/index.d.ts package/LICENSE package/README.md; do
    if ! grep -qx "$required" <<<"$contents"; then
      echo "$package-$version.tgz does not contain $required" >&2
      echo "$contents" >&2
      exit 1
    fi
  done
  if grep -q '^package/src/' <<<"$contents"; then
    echo "$package-$version.tgz ships its sources" >&2
    exit 1
  fi
  tarballs+=("$tarball")
done

mkdir "$work/consumer"
cd "$work/consumer"
npm init --yes >/dev/null
npm install --offline --ignore-scripts --no-audit --no-fund "${tarballs[@]}" >/dev/null

node --input-type=module -e '
import assert from "node:assert/strict";
import { App, message, NoTelemetry, settingsFromEnv, t } from "snodra-messaging";
import { Observability, observability, SCOPE_NAME } from "snodra-messaging-observability";

const Ping = message("pkg.Ping", { shape: t.object({ id: t.string() }) });
assert.equal(Ping({ id: "x" }).id, "x");
assert.equal(typeof App, "function");
assert.equal(typeof settingsFromEnv, "function");
assert.equal(new NoTelemetry().constructor.name, "NoTelemetry");
assert.equal(SCOPE_NAME, "snodra");
assert.ok(observability() instanceof Observability);
'

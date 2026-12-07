#!/usr/bin/env bash
# Packs the packages a release would upload and installs those tarballs into a scratch project, so
# what is checked is what a consumer gets: the packed files, the entry points and the runtime
# dependencies, with nothing of the workspace leaking in.
#
# The workspace is built first: `npm pack` packs `dist` as it is on disk.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

version="$(node -p "require('$root/packages/snodra-messaging/package.json').version")"

npm --prefix "$root" run build >/dev/null

for package in snodra-messaging snodra-messaging-observability; do
  npm pack --silent --pack-destination "$work" "$root/packages/$package" >/dev/null
  tarball="$work/$package-$version.tgz"
  if [ ! -f "$tarball" ]; then
    echo "the pack of $package wrote no $tarball" >&2
    exit 1
  fi
done

mkdir "$work/consumer"
cd "$work/consumer"
npm init --yes >/dev/null
npm install --offline --ignore-scripts --no-audit --no-fund \
  "$work/snodra-messaging-$version.tgz" "$work/snodra-messaging-observability-$version.tgz" >/dev/null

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

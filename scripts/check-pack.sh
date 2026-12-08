#!/usr/bin/env bash
# Packs the packages a release would upload, the way a publish does (from each package directory),
# and installs those tarballs into a scratch project: what is checked is what a consumer gets —
# the packed files (the built `dist` above all), the entry points and the runtime dependencies,
# with nothing of the workspace leaking in.
#
# The scratch install fetches the tarballs' runtime dependencies from the registry unless offline
# mode is asked for. A hosted runner's npm cache is cold for them (`npm ci` does not leave every
# tarball the scratch project resolves in the cache), so `--offline` there fails with ENOTCACHED;
# offline mode is for a local run whose npm cache is warm:
#
#   scripts/check-pack.sh                  # online (the default, and what CI runs)
#   scripts/check-pack.sh --offline        # the local npm cache only
#   CHECK_PACK_OFFLINE=1 scripts/check-pack.sh
#
# `snodra-messaging-kafka` is a native module: its install script fetches a prebuilt librdkafka
# binary with node-pre-gyp, and the scratch install runs with `--ignore-scripts`, so a tarball
# installed there would load a module without its binary. Its tarball is therefore checked by its
# contents only; the scratch project installs and imports the pure-JavaScript packages.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

offline=no
case "${CHECK_PACK_OFFLINE:-}" in
  1 | true | yes) offline=yes ;;
  "" | 0 | false | no) ;;
  *)
    echo "CHECK_PACK_OFFLINE must be 1/true/yes or 0/false/no, got '$CHECK_PACK_OFFLINE'" >&2
    exit 2
    ;;
esac
for argument in "$@"; do
  case "$argument" in
    --offline) offline=yes ;;
    --online) offline=no ;;
    *)
      echo "usage: $0 [--offline|--online]" >&2
      exit 2
      ;;
  esac
done

npm --prefix "$root" run build >/dev/null

tarballs=()
for package in snodra-messaging snodra-messaging-observability snodra-messaging-kafka snodra-messaging-sql snodra-messaging-mongo snodra-messaging-rabbitmq; do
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
  required=(package/dist/index.js package/dist/index.d.ts package/LICENSE package/README.md)
  case "$package" in
    snodra-messaging) required+=(package/dist/testing/index.js package/dist/testing/index.d.ts) ;;
    snodra-messaging-sql)
      required+=(package/dist/schema/postgresql/V1__snodra.sql package/dist/schema/mysql/V1__snodra.sql)
      ;;
  esac
  for entry in "${required[@]}"; do
    if ! grep -qx "$entry" <<<"$contents"; then
      echo "$package-$version.tgz does not contain $entry" >&2
      echo "$contents" >&2
      exit 1
    fi
  done
  if grep -q '^package/src/' <<<"$contents"; then
    echo "$package-$version.tgz ships its sources" >&2
    exit 1
  fi
  # The native Kafka add-on's contents are checked, but it is not installed: see the note above.
  if [ "$package" != snodra-messaging-kafka ]; then
    tarballs+=("$tarball")
  fi
done

mkdir "$work/consumer"
cd "$work/consumer"
npm init --yes >/dev/null
install_args=(--ignore-scripts --no-audit --no-fund)
if [ "$offline" = yes ]; then
  install_args=(--offline "${install_args[@]}")
fi
npm install "${install_args[@]}" "${tarballs[@]}" >/dev/null

node --input-type=module -e '
import assert from "node:assert/strict";
import { App, message, NoTelemetry, settingsFromEnv, t } from "snodra-messaging";
import {
  EVENT_STORE_CHECKS,
  MESSAGE_STORE_CHECKS,
  runEventStoreConformance,
  runStoreConformance,
} from "snodra-messaging/testing";
import { Observability, observability, SCOPE_NAME } from "snodra-messaging-observability";
import { SCHEMA_VERSION, sql, SqlStore } from "snodra-messaging-sql";
import { COLLECTIONS, LEVEL2_COLLECTIONS, mongo, MongoStore } from "snodra-messaging-mongo";
import { partitionFor, rabbitmq, RabbitMQEventStore, routingKey } from "snodra-messaging-rabbitmq";

const Ping = message("pkg.Ping", { shape: t.object({ id: t.string() }) });
assert.equal(Ping({ id: "x" }).id, "x");
assert.equal(typeof App, "function");
assert.equal(typeof settingsFromEnv, "function");
assert.equal(new NoTelemetry().constructor.name, "NoTelemetry");
assert.equal(SCOPE_NAME, "snodra");
assert.ok(observability() instanceof Observability);
assert.equal(EVENT_STORE_CHECKS.length, 9);
assert.equal(typeof runEventStoreConformance, "function");
assert.equal(MESSAGE_STORE_CHECKS.length, 9);
assert.equal(typeof runStoreConformance, "function");
assert.equal(SCHEMA_VERSION, 1);
assert.equal(typeof SqlStore, "function");
assert.equal(typeof sql, "function");
assert.equal(COLLECTIONS.length, 10);
assert.deepEqual(LEVEL2_COLLECTIONS, ["outbox", "processed_events"]);
assert.equal(typeof MongoStore, "function");
assert.equal(typeof mongo, "function");
assert.equal(typeof RabbitMQEventStore, "function");
assert.equal(typeof rabbitmq, "function");
assert.equal(partitionFor("order-1", 6), 0);
assert.equal(routingKey(undefined, "e-1"), "e-1");
'

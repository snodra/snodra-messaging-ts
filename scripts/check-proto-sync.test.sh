#!/usr/bin/env bash
# Tests for check-proto-sync.sh on a scratch copy: bash scripts/check-proto-sync.test.sh
set -u

root="$(cd "$(dirname "$0")/.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
failed=0

fail() {
  echo "FAIL $*"
  failed=1
}

ok() {
  echo "ok   $*"
}

mkdir -p "$work/scripts" "$work/proto" "$work/server/proto"
cp "$root/scripts/check-proto-sync.sh" "$work/scripts/"
cp "$root/proto/hub.proto" "$work/proto/hub.proto"
cp "$root/proto/hub.proto" "$work/server/proto/hub.proto"
source="$work/server/proto/hub.proto"

run_sync() {
  (cd "$work" && SNODRA_PROTO_SOURCE="$source" bash scripts/check-proto-sync.sh) 2>&1
}

if out="$(run_sync)"; then ok "the vendored copy matches"; else fail "the matching copy was refused: $out"; fi

printf '\n// drift\n' >>"$source"
if out="$(run_sync)"; then
  fail "drift was accepted"
elif printf '%s' "$out" | grep -Fq "drifted"; then
  ok "drift is refused"
else
  fail "drift failed without the expected message: $out"
fi
cp "$work/proto/hub.proto" "$source"

missing="$work/missing/hub.proto"
if out="$(SNODRA_PROTO_SOURCE="$missing" bash "$work/scripts/check-proto-sync.sh" 2>&1)"; then
  printf '%s' "$out" | grep -Fq "skipping" && ok "a missing server proto is skipped" \
    || fail "a missing server proto passed without a skip message: $out"
else
  fail "a missing server proto failed without SNODRA_PROTO_SYNC_REQUIRED: $out"
fi

if SNODRA_PROTO_SOURCE="$missing" SNODRA_PROTO_SYNC_REQUIRED=true bash "$work/scripts/check-proto-sync.sh" >/dev/null 2>&1; then
  fail "a required missing server proto was accepted"
else
  ok "a required missing server proto fails"
fi

exit $failed

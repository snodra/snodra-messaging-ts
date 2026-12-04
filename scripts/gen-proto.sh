#!/usr/bin/env bash
# Use the protoc binary shipped in the locked npm package, never one from PATH.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"
bin="$root/node_modules/.bin"
out="packages/snodra-messaging/src/hubpb"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

"$bin/protoc" -I proto \
  --plugin=protoc-gen-ts_proto="$bin/protoc-gen-ts_proto" \
  --ts_proto_out="$tmp" \
  --ts_proto_opt=outputServices=grpc-js,forceLong=bigint,oneof=unions,outputJsonMethods=false \
  hub.proto

mkdir -p "$out"
cp "$tmp/hub.ts" "$out/hub.ts"

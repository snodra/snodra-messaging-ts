#!/usr/bin/env bash
# Regenerates packages/snodra-messaging/src/hubpb/hub.ts from proto/hub.proto with the pinned ts-proto generator.
# The bundled grpc-tools protoc is used so the output does not depend on the machine's protoc.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
out="$root/packages/snodra-messaging/src/hubpb"
protoc="$root/node_modules/.bin/grpc_tools_node_protoc"
plugin="$root/node_modules/.bin/protoc-gen-ts_proto"

check_version() {
  package="$1"
  expected="$2"
  actual="$(cd "$root" && node -p "require('./node_modules/$package/package.json').version")"
  if [ "$actual" != "$expected" ]; then
    echo "gen-proto: $package $actual installed, $expected required" >&2
    exit 1
  fi
}

for tool in "$protoc" "$plugin"; do
  if [ ! -x "$tool" ]; then
    echo "gen-proto: $tool is missing; run npm ci" >&2
    exit 1
  fi
done

check_version ts-proto 2.23.13
check_version grpc-tools 1.13.1
protoc_version="$("$protoc" --version)"
if [ "$protoc_version" != "libprotoc 3.19.1" ]; then
  echo "gen-proto: $protoc_version installed, libprotoc 3.19.1 required" >&2
  exit 1
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

"$protoc" \
  -I "$root/proto" \
  --plugin=protoc-gen-ts_proto="$plugin" \
  --ts_proto_out="$tmp" \
  --ts_proto_opt=outputServices=grpc-js,forceLong=bigint,oneof=unions \
  hub.proto

mkdir -p "$out"
cp "$tmp/hub.ts" "$out/hub.ts"
echo "gen-proto: wrote packages/snodra-messaging/src/hubpb/hub.ts"

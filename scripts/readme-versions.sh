#!/bin/sh
# Writes a released version into the install lines of every README of this repository. Run from the repository root:
#
#   scripts/readme-versions.sh 0.5.0
#
# The READMEs are README.md and the README.md of every package under packages/ (each one npm publishes). An install
# line is a line of a code block that starts `npm install`; every `snodra-messaging…@X.Y.Z` it names takes the version,
# and packages/snodra-messaging/tests/readme.test.mjs checks that they all name one. No file holds the version: the
# release workflow runs this in each publish job, before `npm publish`, so the README npm shows names the version it
# ships, and once more after the tag, to push the result to main as `docs: install lines at X.Y.Z`.
#
# Fails, changing nothing, when a README has no install line or an install line names a snodra-messaging package
# without an X.Y.Z version (none, a range, a tag): every README is prepared as FILE.next first, and the prepared files
# are moved into place together at the end.
set -eu

version=${1:-}
# Strictly N.N.N without leading zeros, as the release workflow refuses anything else.
if ! printf '%s\n' "$version" | grep -Eqx '(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)' \
  || [ "$(printf '%s\n' "$version" | wc -l)" -ne 1 ]; then
  echo "usage: $0 X.Y.Z" >&2
  exit 2
fi

readmes="README.md"
for manifest in packages/*/package.json; do
  readmes="$readmes ${manifest%/package.json}/README.md"
done

# A failure leaves files prepared, or half-written: they go too, so a failed run writes nothing.
cleanup() {
  for f in $readmes; do rm -f "$f.next" "$f.tmp"; done
}
trap cleanup EXIT
cleanup # a killed run's leftovers are never read as input

for readme in $readmes; do
  if [ ! -f "$readme" ]; then
    echo "readme-versions: $readme does not exist" >&2
    exit 1
  fi
  if ! awk -v v="$version" '
    /^[ \t]*```/ { fenced = !fenced }
    fenced && /^[ \t]*npm (install|i)[ \t]/ {
      code = $0
      comment = ""
      c = index(code, "#")
      if (c > 0) {
        comment = substr(code, c)
        code = substr(code, 1, c - 1)
      }
      out = ""
      while (match(code, /snodra-messaging[-a-z0-9]*(@[^ \t]*)?/)) {
        package = substr(code, RSTART, RLENGTH)
        out = out substr(code, 1, RSTART - 1)
        code = substr(code, RSTART + RLENGTH)
        at = index(package, "@")
        if (at == 0 || substr(package, at + 1) !~ /^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$/) {
          bad = 1
        } else {
          package = substr(package, 1, at) v
          lines = lines + 1
        }
        out = out package
      }
      $0 = out code comment
    }
    { print }
    END { exit !(lines > 0 && !bad) }' "$readme" >"$readme.tmp"; then
    echo "readme-versions: $readme has no install line naming snodra-messaging…@X.Y.Z, or one that names another form" >&2
    exit 1
  fi
  mv "$readme.tmp" "$readme.next"
done

for f in $readmes; do mv "$f.next" "$f"; done

#!/bin/sh
# Tests for readme-versions.sh against copies of this repository's READMEs: sh scripts/readme-versions.test.sh
set -u
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failed=0

fail() {
  echo "FAIL $*"
  failed=1
}

# The READMEs: the repository's and every package's.
packages=""
for manifest in "$root"/packages/*/package.json; do
  p=${manifest%/package.json}
  packages="$packages ${p##*/}"
done
npackages=$(echo $packages | wc -w | tr -d ' ')

mkdir -p "$work/scripts" "$work/packages"
cp "$root/README.md" "$work/"
cp "$root/scripts/readme-versions.sh" "$work/scripts/"
for p in $packages; do
  mkdir "$work/packages/$p"
  cp "$root/packages/$p/package.json" "$root/packages/$p/README.md" "$work/packages/$p/"
done
cd "$work" || exit 1
readmes="README.md"
for p in $packages; do readmes="$readmes packages/$p/README.md"; done

[ "$npackages" -ge 6 ] && echo "ok   $npackages packages" || fail "only $npackages packages:$packages"

# The install lines: `npm install` lines inside a code block, and the snodra-messaging packages they name.
installs() { awk '/^[ \t]*```/ { f = !f; next } f && /^[ \t]*npm (install|i)[ \t]/' "$1"; }
named() { installs "$1" | sed 's/#.*//' | grep -oE 'snodra-messaging[-a-z0-9]*@[^ ]*'; }

if sh scripts/readme-versions.sh 9.9.9; then echo "ok   it runs"; else fail "it runs"; fi

# Every README's install lines name the new version, none names another, and only those lines changed.
for r in $readmes; do
  n=$(named "$r" | grep -c '@9\.9\.9$')
  other=$(named "$r" | grep -vc '@9\.9\.9$')
  [ "$n" -ge 1 ] && [ "$other" -eq 0 ] && echo "ok   $r install lines" || fail "$r install lines ($n new, $other other)"
  before=$(named "$root/$r" | grep -vc '@9\.9\.9$')
  lines=$(installs "$root/$r" | grep -c 'snodra-messaging[-a-z0-9]*@')
  changed=$(diff "$root/$r" "$r" | grep -c '^>')
  if [ "$before" -eq 0 ]; then
    echo "ok   $r already at 9.9.9"
  elif [ "$changed" -eq "$lines" ]; then
    echo "ok   $lines lines in $r"
  else
    fail "$changed lines changed in $r, want $lines"
  fi
done
# The comments of an install line are kept.
grep -q 'npm install snodra-messaging-kafka@9.9.9 *# Kafka event store' README.md \
  && echo "ok   a comment is kept" || fail "a comment is kept"

# Running it again with the same version changes nothing, and succeeds.
for r in $readmes; do cp "$r" "$r.before"; done
if sh scripts/readme-versions.sh 9.9.9; then echo "ok   a second run runs"; else fail "a second run runs"; fi
for r in $readmes; do
  diff -q "$r.before" "$r" >/dev/null && echo "ok   a second run keeps $r" || fail "a second run changed $r"
  rm -f "$r.before"
done

snapshot() { cat $readmes | cksum; }

# A failed run writes nothing: not the READMEs prepared before the failure, and no temporary file.
last=packages/${packages##* }/README.md
cp "$last" last.good
grep -v '^npm install' last.good >"$last"
before=$(snapshot)
if sh scripts/readme-versions.sh 9.9.10 2>/dev/null; then
  fail "a README without an install line fails"
else
  echo "ok   a README without an install line fails"
fi
[ "$(snapshot)" = "$before" ] && echo "ok   a failed run writes nothing" || fail "a failed run changed files"
left=$(find . -name '*.tmp' -o -name '*.next' | head -1)
[ -z "$left" ] && echo "ok   a failed run leaves no temporary file" || fail "a failed run left $left"
cp last.good "$last"

# An install line naming a package in another form (no version, a range, a tag, a prerelease) fails the run.
cp README.md readme.good
for bad in 'npm install snodra-messaging' 'npm install snodra-messaging@^0.4.0' 'npm install snodra-messaging@latest' \
  'npm install snodra-messaging-sql@1.2.3-rc.1' 'npm i snodra-messaging@0.4'; do
  cp readme.good README.md
  printf '\n```sh\n%s\n```\n' "$bad" >>README.md
  before=$(snapshot)
  if sh scripts/readme-versions.sh 9.9.11 2>/dev/null; then
    fail "the install line '$bad' fails"
  elif [ "$(snapshot)" = "$before" ]; then
    echo "ok   the install line '$bad' fails"
  else
    fail "the install line '$bad' changed files"
  fi
done
cp readme.good README.md

# An npm install line outside a code block is prose, left alone.
printf '\nnpm install snodra-messaging@1.0.0 is prose here.\n' >>README.md
if sh scripts/readme-versions.sh 9.9.12 && grep -q '^npm install snodra-messaging@1.0.0 is prose' README.md; then
  echo "ok   prose is left alone"
else
  fail "prose is left alone"
fi
cp readme.good README.md

# A missing README fails the run.
mv "$last" last.moved
if sh scripts/readme-versions.sh 9.9.13 2>/dev/null; then fail "a missing README fails"; else echo "ok   a missing README fails"; fi
mv last.moved "$last"

# A killed run's leftovers are removed before anything is read, never taken as input.
printf 'stale\n' >README.md.next
printf 'stale\n' >"$last.tmp"
if sh scripts/readme-versions.sh 9.9.14; then echo "ok   it runs over leftovers"; else fail "it runs over leftovers"; fi
grep -q '^stale$' README.md && fail "a leftover became README.md" || echo "ok   a leftover is not read"
left=$(find . -name '*.tmp' -o -name '*.next' | head -1)
[ -z "$left" ] && echo "ok   no leftover remains" || fail "$left remains"

# Only N.N.N is a version; nothing is written for anything else.
before=$(snapshot)
for bad in 1.x 0.7 1..2 . 0.07.0 1.2.3.4 v1.2.3 1.2.3-rc.1 '' '1.2.3
4.5.6'; do
  if sh scripts/readme-versions.sh "$bad" 2>/dev/null; then
    fail "the version '$bad' is refused"
  elif [ "$(snapshot)" = "$before" ]; then
    echo "ok   the version '$bad' is refused"
  else
    fail "the version '$bad' changed files"
  fi
done

exit $failed

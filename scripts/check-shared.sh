#!/bin/sh
# Compares the files every nfleet App Type repository shares with the other App Type checkouts
# beside this one (../nfleet-app-types-*), and fails when one differs or is missing. The shared
# files are written once and copied: a fix to one belongs in all of them.
#
#   scripts/check-shared.sh        (make check-shared)
#
# Each repository's own files are not compared: README.md, CHANGELOG.md, tools/public-allow.txt and
# everything under types/.
# This file is the same in every nfleet App Type repository.
set -eu
here=$(cd "$(dirname "$0")/.." && pwd)
cd "$here"
shared="LICENSE Makefile CONTRIBUTING.md SECURITY.md .gitignore .github/workflows/ci.yml .githooks/pre-push tools/public_check.py $(ls scripts/*.sh)"
status=0
others=0
for other in ../nfleet-app-types-*/; do
	other=${other%/}
	[ -d "$other/types" ] || continue
	[ "$(cd "$other" && pwd)" = "$here" ] && continue
	others=$((others + 1))
	for f in $shared; do
		if [ ! -f "$other/$f" ]; then
			echo "check-shared: $other has no $f" >&2
			status=1
		elif ! cmp -s "$f" "$other/$f"; then
			echo "check-shared: $f differs from $other/$f" >&2
			status=1
		fi
	done
	for f in "$other"/scripts/*.sh; do
		[ -f "scripts/$(basename "$f")" ] || { echo "check-shared: $f is not in this repository" >&2; status=1; }
	done
done
if [ "$others" = 0 ]; then
	echo "check-shared: no other App Type checkout beside this one (../nfleet-app-types-*): nothing to compare"
elif [ "$status" = 0 ]; then
	echo "check-shared: the shared files are the same in $others other checkout(s)"
fi
exit "$status"

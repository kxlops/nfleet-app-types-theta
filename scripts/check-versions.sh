#!/bin/sh
# Holds every type's version to two rules (make test runs it):
#
# 1. The version in manifest.yaml has its notes in CHANGELOG.md, a section "## <type> <version>".
# 2. A published version is never changed: when the tag <type>-v<version> exists, the type's folder
#    is what the tag holds. A change then needs a higher version, because operators have the
#    published archive installed. tests/ is not part of an archive and may change.
#
#   scripts/check-versions.sh types/<name> [types/<name> ...]
#
# Rule 2 needs the tags: a checkout without them (a shallow clone) checks rule 1 only.
# This file is the same in every nfleet App Type repository.
set -eu
here=$(cd "$(dirname "$0")/.." && pwd)
cd "$here"
status=0
for dir in "$@"; do
	dir=${dir%/}
	type=$(basename "$dir")
	version=$(sed -n 's/^version: *"\{0,1\}\([^"]*\)"\{0,1\} *$/\1/p' "$dir/manifest.yaml")
	if ! expr "$version" : '[0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*$' >/dev/null; then
		echo "check-versions: $dir/manifest.yaml: no line 'version: \"N.N.N\"'" >&2
		status=1
		continue
	fi
	scripts/release-notes.sh "$type" "$version" >/dev/null 2>&1 || {
		echo "check-versions: CHANGELOG.md has no section \"## $type $version\": add the version's notes" >&2
		status=1
	}
	tag="$type-v$version"
	git rev-parse --quiet --verify "refs/tags/$tag" >/dev/null 2>&1 || continue
	changed=$(
		git diff --name-only "$tag" -- "$dir" ":(exclude)$dir/tests"
		git ls-files --others --exclude-standard -- "$dir" ":(exclude)$dir/tests"
	)
	if [ -n "$changed" ]; then
		echo "check-versions: $type $version is published (tag $tag) and these files differ from it:" >&2
		echo "$changed" | sed 's/^/  /' >&2
		echo "  raise version in $dir/manifest.yaml and add its notes to CHANGELOG.md" >&2
		status=1
	fi
done
[ "$status" = 0 ] && echo "version check: every version has its notes, and no published version changed"
exit "$status"

#!/bin/sh
# Prints the notes of one published version from CHANGELOG.md: the section "## <type> <version>",
# without its heading, for the GitHub Release of the tag <type>-v<version>. Fails when the section is
# missing, so that no version is published without notes.
#
#   scripts/release-notes.sh <type> <version>
#
# This file is the same in every nfleet App Type repository.
set -eu
type=${1:?usage: scripts/release-notes.sh <type> <version>}
version=${2:?usage: scripts/release-notes.sh <type> <version>}
here=$(cd "$(dirname "$0")/.." && pwd)
notes=$(awk -v want="## $type $version" '
	$0 == want { on = 1; next }
	on && /^## / { exit }
	on { print }
' "$here/CHANGELOG.md" | sed -e '/./,$!d')
[ -n "$notes" ] || {
	echo "release-notes: CHANGELOG.md has no section \"## $type $version\"" >&2
	exit 1
}
printf '%s\n' "$notes"

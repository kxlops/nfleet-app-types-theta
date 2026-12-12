#!/bin/sh
# Searches every file below a folder for the words of the maintainer's private word list: host
# names, addresses, wallet prefixes, user names, home folders. The list and the tool that reads it
# live in the maintainer's private nfleet checkout, never in this repository; without them nothing
# is checked, and this script fails so that nothing is pushed or published unchecked.
#
#   scripts/leakcheck.sh <folder>
#
# Settings come from the environment or from the maintainer's settings file, which is outside every
# repository: ~/.config/nfleet/app-types.env (NFLEET_APP_TYPES_ENV names another one).
#
# NFLEET_SRC              the nfleet checkout (default ../nfleet, beside this repository)
# NFLEET_PRIVATE_WORDS    the list (default $NFLEET_SRC/.release-private-words)
# GO                      the go command (default go)
# LEAKCHECK_SHOW=1        print the words and the text around them (default: places only)
#
# A .tar.gz is searched member by member, a single .gz file unpacked.
# This file is the same in every nfleet App Type repository.
set -eu

dir=${1:?usage: scripts/leakcheck.sh <folder>}
settings=${NFLEET_APP_TYPES_ENV:-${XDG_CONFIG_HOME:-$HOME/.config}/nfleet/app-types.env}
# shellcheck disable=SC1090
if [ -f "$settings" ]; then . "$settings"; fi
here=$(cd "$(dirname "$0")/.." && pwd)
src=$(cd "$here" && cd "${NFLEET_SRC:-../nfleet}" 2>/dev/null && pwd) || {
	echo "leakcheck: the nfleet checkout ${NFLEET_SRC:-../nfleet} is missing: nothing is checked" >&2
	exit 1
}
words=${NFLEET_PRIVATE_WORDS:-$src/.release-private-words}
[ -f "$words" ] || {
	echo "leakcheck: the private word list $words is missing: nothing is checked" >&2
	exit 1
}

command -v "${GO:-go}" >/dev/null 2>&1 || {
	echo "leakcheck: the go command '${GO:-go}' was not found (set GO in $settings): nothing is checked" >&2
	exit 1
}
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
(cd "$src" && "${GO:-go}" build -o "$work/release" ./tools/release)

set --
mkdir "$work/unpacked"
n=0
for f in $(cd "$dir" && find . -path ./.git -prune -o -type f -print); do
	path="$dir/${f#./}"
	case "$f" in
	*.tar.gz) set -- "$@" -archive "$path" ;;
	*.gz)
		n=$((n + 1))
		gzip -dc "$path" >"$work/unpacked/$n-$(basename "$f" .gz)"
		set -- "$@" -file "$path" -file "$work/unpacked/$n-$(basename "$f" .gz)"
		;;
	*) set -- "$@" -file "$path" ;;
	esac
done

redact=-redact
[ "${LEAKCHECK_SHOW:-}" = 1 ] && redact=
"$work/release" leakcheck $redact -words "$words" "$@"

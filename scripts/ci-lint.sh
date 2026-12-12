#!/bin/sh
# What CI runs for `make lint`: it downloads one nfleet release, checks its SHA-256, puts the
# published catalog into dist/ (lint compares each type with its previous version) and runs
# `make lint` with that binary.
#
#   scripts/ci-lint.sh <nfleet version> <sha256 of the archive> <catalog index URL>
#
# The archive is nfleet_<version>_linux_amd64.tar.gz of the release v<version>; its SHA-256 is in
# that release's SHA256SUMS. A catalog that is not published yet is not an error.
#
# NFLEET_RELEASES_URL    where releases are downloaded from
#                        (default https://github.com/kxlops/nfleet-releases/releases/download)
# This file is the same in every nfleet App Type repository.
set -eu
version=${1:?usage: scripts/ci-lint.sh <nfleet version> <sha256> <catalog index URL>}
sha256=${2:?usage: scripts/ci-lint.sh <nfleet version> <sha256> <catalog index URL>}
index=${3:?usage: scripts/ci-lint.sh <nfleet version> <sha256> <catalog index URL>}
releases=${NFLEET_RELEASES_URL:-https://github.com/kxlops/nfleet-releases/releases/download}
here=$(cd "$(dirname "$0")/.." && pwd)
cd "$here"

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
archive="nfleet_${version}_linux_amd64.tar.gz"
curl -fsSL --retry 3 -o "$work/$archive" "$releases/v$version/$archive"
echo "$sha256  $work/$archive" | sha256sum -c - >/dev/null || {
	echo "ci-lint: $archive does not have the SHA-256 $sha256: nothing was run" >&2
	exit 1
}
tar -xzf "$work/$archive" -C "$work" nfleet

mkdir -p dist
if curl -fsSL --retry 3 -o "$work/index.yaml" "$index" 2>/dev/null; then
	cp "$work/index.yaml" dist/index.yaml
	# Each "url:" of the index: an address, or a file name beside the index.
	sed -n 's/^ *-\{0,1\} *url: *//p' "$work/index.yaml" | while read -r url; do
		case "$url" in *://*) ;; *) url="${index%/*}/$url" ;; esac
		curl -fsSL --retry 3 -o "dist/$(basename "$url")" "$url"
	done
	echo "ci-lint: the published catalog $index is in dist/"
else
	echo "ci-lint: no catalog at $index yet: lint has no previous version to compare with"
fi

make lint NFLEET="$work/nfleet"

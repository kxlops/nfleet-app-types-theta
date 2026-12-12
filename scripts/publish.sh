#!/bin/sh
# What `make publish` runs: it publishes every type version that is not published yet.
#
#   1. checks: a clean checkout of the source branch that is pushed, the pre-push check installed,
#      `make test` and `make lint`
#   2. takes the published catalog from the catalog branch, packs the new versions beside it and
#      holds the result: no published version changed, every archive has the SHA-256 of the index
#   3. searches the catalog and the release notes for private shapes and private words
#   4. shows what it is about to publish and asks
#   5. signs index.yaml with minisign (minisign asks for the key's password)
#   6. makes the catalog commit without checking the catalog branch out, tags each new version
#      <type>-v<version> and pushes both in one push; the pre-push check runs on it
#   7. creates a GitHub Release per new version with its notes and its archive
#
# Run again after a failure in step 7, it creates only the Releases that are missing.
#
# Settings come from the environment or from the maintainer's settings file, which is outside every
# repository: ~/.config/nfleet/app-types.env (NFLEET_APP_TYPES_ENV names another one).
#
#   MINISIGN_KEY     the minisign secret key; its public key is beside it as .pub (required)
#   NFLEET           the nfleet binary (default nfleet)
#   REMOTE           the git remote (default origin)
#   SOURCE_BRANCH    the branch versions are published from (default main)
#   CATALOG_BRANCH   the branch GitHub Pages serves (default gh-pages)
#   PUBLISH_SLUG     <owner>/<repository> on GitHub (default: read from the remote's address)
#   BASE_URL         where the catalog is served (default https://<owner>.github.io/<repository>)
#   YES=1            do not ask before publishing
#
# This file is the same in every nfleet App Type repository.
set -eu

here=$(cd "$(dirname "$0")/.." && pwd)
cd "$here"
settings=${NFLEET_APP_TYPES_ENV:-${XDG_CONFIG_HOME:-$HOME/.config}/nfleet/app-types.env}
# shellcheck disable=SC1090
if [ -f "$settings" ]; then . "$settings"; fi

NFLEET=${NFLEET:-nfleet}
MINISIGN=${MINISIGN:-minisign}
GH=${GH:-gh}
REMOTE=${REMOTE:-origin}
SOURCE_BRANCH=${SOURCE_BRANCH:-main}
CATALOG_BRANCH=${CATALOG_BRANCH:-gh-pages}
MINISIGN_KEY=${MINISIGN_KEY:-}

fail() {
	printf '\nmake publish stopped: %s\n' "$*" >&2
	exit 1
}
step() { printf '\n== %s\n' "$*"; }

step "Checks"
for tool in git python3 "$NFLEET" "$MINISIGN" "$GH"; do
	command -v "$tool" >/dev/null 2>&1 || fail "'$tool' was not found."
done
[ -n "$MINISIGN_KEY" ] || fail "MINISIGN_KEY is not set. Put the path of the catalog's minisign secret key into $settings."
[ -f "$MINISIGN_KEY" ] || fail "the minisign secret key $MINISIGN_KEY does not exist."
pub="${MINISIGN_KEY%.key}.pub"
[ -f "$pub" ] || fail "the public key $pub is missing beside the secret key."
[ -x "$(git rev-parse --git-common-dir)/hooks/pre-push" ] && [ -z "$(git config core.hooksPath || true)" ] ||
	fail "the pre-push check is not installed in this checkout. Run: make hooks"

slug=${PUBLISH_SLUG:-$(git remote get-url "$REMOTE" | sed -n 's#^.*github\.com[:/]\([^/]*/[^/]*\)$#\1#p' | sed 's/\.git$//')}
[ -n "$slug" ] || fail "the address of the remote $REMOTE is not a GitHub repository. Set PUBLISH_SLUG=<owner>/<repository>."
repo=${slug#*/}
BASE_URL=${BASE_URL:-https://${slug%%/*}.github.io/$repo}

[ "$(git symbolic-ref --quiet --short HEAD || true)" = "$SOURCE_BRANCH" ] || fail "this checkout is not on $SOURCE_BRANCH."
[ -z "$(git status --porcelain)" ] || fail "the checkout has changes that are not committed. A version is published from a commit."
git fetch --quiet --tags "$REMOTE" || fail "could not reach the remote $REMOTE."
[ "$(git rev-parse HEAD)" = "$(git rev-parse --quiet --verify "refs/remotes/$REMOTE/$SOURCE_BRANCH" || true)" ] ||
	fail "$SOURCE_BRANCH is not what $REMOTE/$SOURCE_BRANCH holds. Push it first, and let CI pass."

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/dist" "$work/notes"

# The types of this commit: which versions are new, which are tagged but have no Release yet.
new=""      # "<type> <version>" lines
pending=""  # the same, for a Release that a run before this one did not create
for manifest in types/*/manifest.yaml; do
	[ -f "$manifest" ] || fail "no type found: a type is a folder types/<name>/ with a manifest.yaml."
	type=$(basename "$(dirname "$manifest")")
	version=$(sed -n 's/^version: *"\{0,1\}\([^"]*\)"\{0,1\} *$/\1/p' "$manifest")
	[ -n "$version" ] || fail "$manifest has no line 'version: \"N.N.N\"'."
	if git rev-parse --quiet --verify "refs/tags/$type-v$version" >/dev/null; then
		"$GH" release view "$type-v$version" --repo "$slug" >/dev/null 2>&1 || pending="$pending$type $version
"
	else
		new="$new$type $version
"
	fi
done
if [ -z "$new" ] && [ -z "$pending" ]; then
	echo "Nothing to publish: every version of this commit is tagged and has its Release."
	exit 0
fi

if [ -n "$new" ]; then
	make --no-print-directory test >"$work/test.out" 2>&1 || { cat "$work/test.out"; fail "make test failed."; }
	echo "make test passed"
	make --no-print-directory lint NFLEET="$NFLEET" || fail "make lint failed."
fi

step "The catalog"
parent=$(git rev-parse --quiet --verify "refs/remotes/$REMOTE/$CATALOG_BRANCH" || true)
if [ -n "$parent" ]; then
	GIT_INDEX_FILE="$work/index" git read-tree "$parent"
	GIT_INDEX_FILE="$work/index" git --work-tree="$work/dist" checkout-index --all --prefix="$work/dist/"
	rm -f "$work/index"
	echo "the published catalog: $REMOTE/$CATALOG_BRANCH at $(git rev-parse --short "$parent")"
else
	echo "$REMOTE has no branch $CATALOG_BRANCH yet: this is the first catalog"
fi
if [ -f "$work/dist/index.yaml" ]; then cp "$work/dist/index.yaml" "$work/index.before.yaml"; fi

if [ -n "$new" ]; then
	dirs=$(echo "$new" | while read -r type version; do [ -n "$type" ] || continue; printf 'types/%s ' "$type"; done)
	# shellcheck disable=SC2086
	"$NFLEET" type pack $dirs --out "$work/dist" --base-url "$BASE_URL" --strict || fail "nfleet type pack failed."
	: >"$work/dist/.nojekyll" # GitHub Pages serves the files as they are
	rm -f "$work/dist/index.yaml.minisig"
fi

# The whole catalog is held, not only what is new: every version of the index has its archive with
# the SHA-256 the index names, and no version published before has another address or SHA-256.
python3 - "$work/dist" "$work/index.before.yaml" "$BASE_URL" <<'EOF' || fail "the catalog is not consistent; nothing was published."
import hashlib, os, sys, yaml
dist, before, base = sys.argv[1:4]
def versions(path):
    with open(path, encoding="utf-8") as handle:
        index = yaml.safe_load(handle) or {}
    return {(name, str(v["version"])): (v["url"], v["sha256"])
            for name, t in (index.get("types") or {}).items() for v in t.get("versions") or []}
now = versions(os.path.join(dist, "index.yaml"))
bad = 0
for (name, version), (url, sha) in sorted(now.items()):
    path = os.path.join(dist, os.path.basename(url))
    if not url.startswith(base.rstrip("/") + "/"):
        print("%s %s: its address %s is not below %s" % (name, version, url, base)); bad += 1
    elif not os.path.isfile(path):
        print("%s %s: the archive %s is not in the catalog" % (name, version, os.path.basename(url))); bad += 1
    elif hashlib.sha256(open(path, "rb").read()).hexdigest() != sha:
        print("%s %s: the archive does not have the SHA-256 of the index" % (name, version)); bad += 1
if os.path.exists(before):
    for key, old in sorted(versions(before).items()):
        if now.get(key) != old:
            print("%s %s is published and would change or vanish: %s -> %s" % (key[0], key[1], old, now.get(key))); bad += 1
print("the catalog holds %d version(s): %s" % (len(now), ", ".join("%s %s" % key for key in sorted(now))))
sys.exit(1 if bad else 0)
EOF

# The notes of each Release, as they will be published.
echo "$new$pending" | while read -r type version; do
	[ -n "$type" ] || continue
	archive="$work/dist/$type-$version.tar.gz"
	[ -f "$archive" ] || fail "the catalog has no archive $type-$version.tar.gz."
	{
		scripts/release-notes.sh "$type" "$version"
		printf '\nInstall: `nfleet type register %s@%s` from the catalog %s/index.yaml\n' "$type" "$version" "$BASE_URL"
		printf '\n%s, SHA-256: %s\n' "$type-$version.tar.gz" "$(sha256sum "$archive" | cut -d' ' -f1)"
	} >"$work/notes/$type-v$version.md" || fail "no notes for $type $version."
done || exit 1

step "Search for private shapes and words"
for d in dist notes; do
	(cd "$work/$d" && python3 "$here/tools/public_check.py") || fail "the shape check found something in the $d; nothing was published."
	scripts/leakcheck.sh "$work/$d" >"$work/leak.out" 2>&1 || { cat "$work/leak.out"; fail "the leak check found something in the $d; nothing was published."; }
done
echo "leak check: nothing found in the catalog and the notes"

step "About to, in $slug"
echo "$new" | while read -r type version; do
	[ -n "$type" ] || continue
	echo "  publish $type $version (tag $type-v$version, catalog $BASE_URL/index.yaml, a Release with its archive)"
done
echo "$pending" | while read -r type version; do
	[ -n "$type" ] || continue
	echo "  create the missing Release of $type $version (already tagged and in the catalog)"
done
if [ "${YES:-}" != "1" ]; then
	printf 'Type "publish" to go on: '
	read -r answer
	[ "$answer" = "publish" ] || fail "not confirmed; nothing was changed."
fi

if [ -n "$new" ]; then
	step "Signature (minisign asks for the key's password)"
	"$MINISIGN" -S -H -s "$MINISIGN_KEY" -m "$work/dist/index.yaml" -x "$work/dist/index.yaml.minisig" \
		-t "$repo catalog signed $(date -u +%Y-%m-%dT%H:%M:%SZ)" || fail "signing index.yaml failed; nothing was published."
	"$MINISIGN" -V -q -p "$pub" -m "$work/dist/index.yaml" -x "$work/dist/index.yaml.minisig" ||
		fail "the signature does not verify against $pub; nothing was published."

	step "Catalog commit, tags, push"
	GIT_INDEX_FILE="$work/index" git --work-tree="$work/dist" add -A .
	tree=$(GIT_INDEX_FILE="$work/index" git write-tree)
	rm -f "$work/index"
	message="catalog: $(echo "$new" | sed '/^$/d' | paste -sd, - | sed 's/,/, /g')"
	if [ -n "$parent" ]; then
		commit=$(git commit-tree "$tree" -p "$parent" -m "$message")
	else
		commit=$(git commit-tree "$tree" -m "$message")
	fi
	tags=$(echo "$new" | while read -r type version; do [ -n "$type" ] || continue; printf '%s-v%s ' "$type" "$version"; done)
	echo "$new" | while read -r type version; do
		[ -n "$type" ] || continue
		git tag -a "$type-v$version" -m "$type $version" HEAD
	done
	# One push for the catalog and the tags: both arrive or neither. The pre-push check runs on it.
	# shellcheck disable=SC2086
	if ! git push --atomic "$REMOTE" "$commit:refs/heads/$CATALOG_BRANCH" $tags; then
		# shellcheck disable=SC2086
		git tag -d $tags >/dev/null
		fail "the push was refused; nothing was published, and the tags were taken back."
	fi
fi

step "Releases"
echo "$new$pending" | while read -r type version; do
	[ -n "$type" ] || continue
	"$GH" release create "$type-v$version" --repo "$slug" --verify-tag --title "$type $version" \
		--notes-file "$work/notes/$type-v$version.md" "$work/dist/$type-$version.tar.gz" ||
		fail "the Release of $type $version was not created. The version is published in the catalog; run make publish again to create the Release."
done || exit 1

step "Done"
echo "catalog:  $BASE_URL/index.yaml (GitHub Pages needs a minute; the first time, switch Pages on for the branch $CATALOG_BRANCH)"
echo "check:    curl -fsSO $BASE_URL/index.yaml && curl -fsSO $BASE_URL/index.yaml.minisig && $MINISIGN -V -p $pub -m index.yaml"

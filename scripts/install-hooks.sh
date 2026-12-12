#!/bin/sh
# Enables the pre-push check in this checkout (make hooks runs it). A maintainer does this once per
# checkout, after `git config nfleet.publicEmail <the no-reply address public commits are made with>`.
#
# It installs a small starter in the checkout's own hooks folder, outside the working files. The
# starter runs .githooks/pre-push of the working files and refuses the push when that file is not
# there. So a push from a state without the check (the catalog branch checked out, a worktree of
# it) is refused, where a hooks folder inside the working files would silently check nothing.
# This file is the same in every nfleet App Type repository.
set -eu
[ -n "$(git config nfleet.publicEmail || true)" ] || {
	echo "install-hooks: first run: git config nfleet.publicEmail <the no-reply address public commits are made with>" >&2
	exit 1
}
hooks=$(git rev-parse --git-common-dir)/hooks
mkdir -p "$hooks"
cat >"$hooks/pre-push" <<'STARTER'
#!/bin/sh
# Installed by scripts/install-hooks.sh (make hooks). Do not edit: change .githooks/pre-push.
root=$(git rev-parse --show-toplevel)
for f in .githooks/pre-push tools/public_check.py scripts/leakcheck.sh; do
	[ -f "$root/$f" ] || {
		echo "pre-push: $root has no $f (is another branch checked out?): nothing was pushed" >&2
		echo "pre-push: push from a checkout of the sources, for example: git push origin <commit>:<branch>" >&2
		exit 1
	}
done
exec "$root/.githooks/pre-push" "$@"
STARTER
chmod +x "$hooks/pre-push"
# The starter is the one way in: a hooks folder set by an earlier setup would bypass it.
git config --unset core.hooksPath 2>/dev/null || true
echo "install-hooks: $hooks/pre-push is installed; every push from this checkout is checked"

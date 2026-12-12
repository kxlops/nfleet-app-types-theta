.PHONY: test check-public check-versions check-shared leakcheck hooks lint dist publish clean

# This file is the same in every nfleet App Type repository.
#
# App Type packages live under types/<name>/. `nfleet type pack` (from the nfleet binary) turns each
# folder into a deterministic <name>-<version>.tar.gz plus index.yaml: the catalog published on
# GitHub Pages, or used locally as a file:// catalog.
NFLEET ?= nfleet
TYPES_DIR ?= types
DIST ?= dist
BASE_URL ?=
# This repository's name, for the comment in the catalog's signature.
REPO ?= $(notdir $(CURDIR))

# Every type: a folder under types/ with a manifest.yaml.
TYPE_DIRS := $(patsubst %/manifest.yaml,%,$(sort $(wildcard $(TYPES_DIR)/*/manifest.yaml)))

# Optional signature of the catalog (minisign, https://jedisct1.github.io/minisign/). With
# MINISIGN_KEY, the path of a minisign secret key, `make dist` writes index.yaml.minisig beside
# index.yaml; minisign asks for the key's password. Without MINISIGN_KEY the signature of an earlier
# run is removed, because it no longer matches the new index. Keep the secret key out of this
# repository.
MINISIGN ?= minisign
MINISIGN_KEY ?=

define need_types
	@[ -n "$(TYPE_DIRS)" ] || { echo "make $@: no type found: a type is a folder $(TYPES_DIR)/<name>/ with a manifest.yaml" >&2; exit 1; }
endef
define need_nfleet
	@command -v $(NFLEET) >/dev/null || { echo "make $@: the nfleet binary '$(NFLEET)' was not found; set NFLEET=<path>" >&2; exit 1; }
endef

# The public check, the version check, and every type's tests (types/<name>/tests/test_*.py;
# python3 and PyYAML). A type without tests fails: nothing is published untested.
test: check-public check-versions
	$(need_types)
	@set -e; for d in $(TYPE_DIRS); do \
		tests=$$(ls $$d/tests/test_*.py 2>/dev/null || true); \
		[ -n "$$tests" ] || { echo "make test: $$d has no tests (tests/test_*.py)" >&2; exit 1; }; \
		for t in $$tests; do echo "== $$t"; (cd $$(dirname $$t) && python3 -B $$(basename $$t)); done; \
	done

# Fails on anything of a private shape: e-mail and computer addresses, home folders, wallet
# addresses, long hexadecimal ids, keys, tokens. Needs no private list (tools/public_check.py).
check-public:
	@python3 tools/public_check.py

# Every type's version has its notes in CHANGELOG.md, and a version that is published (tagged
# <type>-v<version>) still has the content it was published with (scripts/check-versions.sh).
check-versions:
	$(need_types)
	@scripts/check-versions.sh $(TYPE_DIRS)

# The maintainer's search with the private word list, over the working files and dist/. Needs the
# maintainer's nfleet checkout beside this one (scripts/leakcheck.sh); the pre-push hook runs the
# same search on every commit it pushes.
leakcheck:
	@scripts/leakcheck.sh .

# The files every nfleet App Type repository shares are the same here as in the other App Type
# checkouts beside this one (scripts/check-shared.sh).
check-shared:
	@scripts/check-shared.sh

# A maintainer's once-per-checkout setup of the pre-push check (scripts/install-hooks.sh).
hooks:
	@scripts/install-hooks.sh

# Conformance: every package must pack with no warnings (strict manifest, declared probe metrics,
# pinned images, stable counter names, compiling Python). Packs into a copy of dist/ so that the
# previous archives are there for the counter comparison.
lint:
	$(need_types)
	$(need_nfleet)
	@tmp=$$(mktemp -d); trap 'rm -rf -- "$$tmp"' EXIT; \
	cp $(DIST)/*.tar.gz $(DIST)/index.yaml $$tmp/ 2>/dev/null || true; \
	$(NFLEET) type pack $(TYPE_DIRS) --out $$tmp --strict >/dev/null && echo "lint ok: $(notdir $(TYPE_DIRS))"

dist:
	$(need_types)
	$(need_nfleet)
	@mkdir -p $(DIST)
	$(NFLEET) type pack $(TYPE_DIRS) --out $(DIST) $(if $(BASE_URL),--base-url $(BASE_URL),)
	@rm -f $(DIST)/index.yaml.minisig
ifneq ($(strip $(MINISIGN_KEY)),)
	$(MINISIGN) -S -H -s $(MINISIGN_KEY) -m $(DIST)/index.yaml -x $(DIST)/index.yaml.minisig \
		-t "$(REPO) catalog signed $$(date -u +%Y-%m-%dT%H:%M:%SZ)"
endif

# Publishes every type version that is not published yet: the signed catalog on the catalog
# branch, a tag <type>-v<version> and a GitHub Release each (scripts/publish.sh). It asks before it
# publishes, and minisign asks for the key's password. A maintainer's step, never CI's.
publish:
	@scripts/publish.sh

clean:
	rm -rf $(DIST)

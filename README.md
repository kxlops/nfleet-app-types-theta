# nfleet App Types: Theta Network

[Theta Network](https://www.thetatoken.org/) compute and consensus workloads for
[nfleet](https://kxlops.github.io/nfleet-docs/)
([releases](https://github.com/kxlops/nfleet-releases)):
run Theta Edge Nodes, EdgeCloud GPU providers, and Guardian Nodes across your Linux hosts using
spare capacity, with local pause control, schedules, verified keystore backups, and native
on-chain telemetry.

| Type | What it runs | Needs |
|---|---|---|
| [`edgenode`](types/edgenode/README.md) | Official Theta Edge Node (`thetalabsorg/edgelauncher_mainnet`, CPU-only: `edgecore`, `anycast`, `edgeencoder`, `edgerenderer`), unprivileged with read-only rootfs | nfleet 0.2.0+; x86-64 Linux; 2+ CPUs, 4+ GiB RAM |
| [`edgecloud`](types/edgecloud/README.md) | Theta EdgeCloud GPU & Kubernetes compute provider (isolated `systemd` + `containerd` + `kubelet` + NVIDIA GPU via Docker CDI) | nfleet 0.2.0+; x86-64 Linux with NVIDIA GPU & Container Toolkit; 8+ CPUs, 16+ GiB RAM, 50+ GiB free disk |
| [`guardian`](types/guardian/README.md) | Official Theta mainnet Guardian Node (pinned 4.1.4 binary, dual-transport P2P) | nfleet 0.2.0+; x86-64 Linux; 4+ CPUs, 16 GiB RAM, 80+ GiB free disk |

## What this needs

This repository holds *App Types*: packages that tell nfleet how to run each workload. They do
nothing on their own. nfleet installs them from the catalog below, deploys them to your computers,
schedules them, backs up their encrypted keystores, and monitors their health and earnings.

- **nfleet 0.2.0 or newer**, from [nfleet's releases](https://github.com/kxlops/nfleet-releases/releases).
  Each type version declares the oldest nfleet it works with (`requires_nfleet` in `manifest.yaml`).
  An older nfleet does not offer that version and tells you why.
- **On each computer that runs them:** Linux on x86-64 (`linux/amd64`), OpenSSH, and Docker Engine.
  `edgecloud` additionally requires an NVIDIA GPU and the NVIDIA Container Toolkit (configured by
  `nfleet host provision --gpu`).

## Install

The catalog is `https://kxlops.github.io/nfleet-app-types-theta/index.yaml`. Add it under
`types.catalogs` in `.nfleet.yml`:

```yaml
types:
  catalogs:
    - url: https://kxlops.github.io/nfleet-app-types-theta/index.yaml
      public_keys: ["RWRglNNNA/dNI33yyEJm9Unzsstt9ll4Solu8Bspd+xJyCpsrIZB5mT+"]
```

The catalog is signed with [minisign](https://jedisct1.github.io/minisign/) (`index.yaml.minisig`
beside it). With `public_keys`, nfleet uses the catalog only when its signature matches that key;
the catalog pins each archive's SHA-256, which nfleet verifies at every install.

Then:

```bash
nfleet type search                        # what the catalogs offer
nfleet type register edgenode             # or edgecloud, or guardian
```

Usage, import/migration workflows, operator commands, and telemetry details are in each type's
README:

- [types/edgenode/README.md](types/edgenode/README.md)
- [types/edgecloud/README.md](types/edgecloud/README.md)
- [types/guardian/README.md](types/guardian/README.md)

Protocol and RPC wire-shape notes live in [docs/](docs/):

- [docs/theta-api.md](docs/theta-api.md)
- [docs/edgenode-staking-api.md](docs/edgenode-staking-api.md)
- [docs/edgenode-payouts-ledger.md](docs/edgenode-payouts-ledger.md)
- [docs/guardian-api.md](docs/guardian-api.md)

What changed in each version is in [CHANGELOG.md](CHANGELOG.md). Every published version is tagged
`<type>-v<version>` (for example `edgenode-v1.6.1`) and has a
[Release](https://github.com/kxlops/nfleet-app-types-theta/releases) with its notes and archive.

## Develop

Types are plain files: YAML, Python, shell, and Dockerfiles, nothing compiled.

```bash
make test        # the public check, the version check and every type's tests (python3 + PyYAML)
make lint        # every package packs with no warnings (needs the nfleet binary)
make dist        # dist/<name>-<version>.tar.gz and dist/index.yaml, usable as a file:// catalog
```

Raise `version` in `manifest.yaml` whenever a package's content changes: archives are
deterministic, and a changed folder under an unchanged version would differ from what operators
have installed. Add the version's notes to `CHANGELOG.md` in the same change. `make test` enforces
both: a version without notes fails, and so does a change to a version that is already tagged.

Fixtures under `tests/fixtures/` are captured official responses sanitized for publication: every
value that could identify a person, host, wallet, peer, or on-chain transaction is replaced with a
made-up value of the same form. `make test` refuses anything of a private shape
(`tools/public_check.py`).

Contributions are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md). Security reports: see
[SECURITY.md](SECURITY.md).

## License

Copyright 2026 The nfleet Authors. Licensed under [Apache-2.0](LICENSE).

Theta Network binaries and container images are not part of this repository: each type pulls or
builds official upstream Theta releases under their own licenses. This project is not affiliated
with or endorsed by Theta Labs, Inc.; Theta, Theta Network, TFUEL, Theta Edge Node, Theta
EdgeCloud, and Theta Guardian Node are trademarks of their respective owners.

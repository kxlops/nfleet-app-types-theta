# Changelog

Every published version of a type in this repository, newest first. A published version is tagged
`<type>-v<version>` (for example `edgenode-v1.6.1`), and its GitHub Release carries the notes below
and the archive with its SHA-256. nfleet installs the same archive from the catalog.

This file is not part of any package, so editing it changes no type's version.

## edgecloud 0.6.0

- A node that looks ready while Theta's cluster cannot use it is now degraded, and the alert says
  why (`provider_state: impaired`). Once a minute the probe looks at the GPU discovery worker, also
  across replaced pods, and asks the cluster's internal API through the cluster tunnel.
- A fault has to last: 3 restarts or 3 failed replacements of the worker in 15 minutes, 5 minutes
  not ready, or 3 failed API checks over 2 minutes. It clears after 3 healthy checks in a row.
  Missing data neither raises nor clears it.
- New section "Cluster and GPU discovery": the worker's state, restarts and replacements, the
  internal API's state and the cluster tunnel's counters. "Recovery status" is now "Recovery
  checks": the guard's result is unchanged and does not cover the above.
- Reporting only. Recovery, the Docker healthcheck, the image and the files read at container start
  are unchanged.

## edgenode 1.6.3

- Updated the pinned `thetalabsorg/edgelauncher_mainnet` container image from `v1.4.0` to `v1.4.4`
  (Blender 4.4.3 renderer runtime with `BLENDER_EEVEE_NEXT` / `cyclesDevice: AUTO` fallback and
  upstream `edgecore` 0-peer bootstrap supervisor).
- Updated process supervision, readiness probes, and P2P socket scoping (`runtime/start.py`,
  `runtime/probe.py`, `runtime/recover.py`) to recognize the relocated `/opt/edge-node/original/edgecore`
  binary alongside `/usr/bin/edgecore`, and added the `v1.4.4` digest to `KNOWN_LAUNCHER_DIGESTS`.

## edgenode 1.6.2

- Added `title` and `description` metadata to `resources.memory_bytes` and `runtime.pids` in
  `settings.schema.yaml`.
- Runtime scripts, image, compose template, and validation rules are unchanged.

## edgecloud 0.5.4

- Added evidence-backed `title` and `description` metadata to `resources.gpu.price`,
  `runtime.pids`, `application.dns_fallbacks`, `application.ephemeral_storage_gib`, and
  `application.auto_onboard` in `settings.schema.yaml`.
- Runtime scripts, image, compose template, and validation rules are unchanged.

## guardian 0.3.2

- Added `title` and `description` metadata to `resources.memory_bytes` in `settings.schema.yaml`.
- Runtime scripts, image, compose template, and validation rules are unchanged.

## edgenode 1.6.1

First public release in `kxlops/nfleet-app-types-theta` (App Type Standard v2, `schema_version: 2`,
`requires_nfleet: "0.2.0"`).

- Runs `thetalabsorg/edgelauncher_mainnet` (pinned by digest) as an unprivileged container
  (`uid: 1000`, `read_only: true`, `cap_drop: [ALL]`, no Docker socket) for CPU `edgecore`,
  `anycast`, `edgeencoder`, and `edgerenderer` workloads.
- Reports native wei balances, pending rewards (with held-figure protection against transient
  upstream API outages), completed/failed/unlisted compute jobs, and on-chain compute payouts
  (encoder sends and renderer contract calls read directly from finalized Theta blocks).
- Tracks Elite Edge Node TFUEL staking, pending withdrawals, operator reward splits, checkpoint
  votes, and shared staking-wallet coinbase credits (`telemetry.accounts`).
- Includes automatic `edgecore` P2P seed reconnect recovery, operator commands (`reconnect`,
  `auto-reconnect-off`, `auto-reconnect-on`), worker process supervision, `anycast` empty-MANIFEST
  LevelDB repair, upstream Docker Hub release checks, and external archive migration
  (`edgenode:convert`).
- Cleaned documentation and sanitized test fixtures for public publication.

## edgecloud 0.5.3

First public release in `kxlops/nfleet-app-types-theta` (App Type Standard v2, `schema_version: 2`,
`requires_nfleet: "0.2.0"`).

- Runs the Theta EdgeCloud GPU & Kubernetes compute provider inside an isolated `systemd` +
  `containerd` + `kubelet` container with NVIDIA GPU attachment via Docker CDI (`driver: cdi`),
  graceful shutdown cordoning and boot-time uncordoning, and bounded autonomous recovery.
- Reports native `1/10,000 USD` hourly pricing (`scale: 4`), wei wallet balances (`scale: 18`),
  deduplicated `job_completed` USD reward events (`deduplicate: true`), candidate pool states
  (`listed`, `rented`, `relisting`, `unlisted`), GPU contention, stale NVIDIA driver mount
  detection, eviction churn, and `ondemand` pod crashloop detection.
- Includes `edgecloud:convert` archive migration and `edgecloud:market` candidate-pool comparison.
- Cleaned documentation and sanitized test fixtures for public publication.

## guardian 0.3.1

First public release in `kxlops/nfleet-app-types-theta` (App Type Standard v2, `schema_version: 2`,
`requires_nfleet: "0.2.0"`).

- Builds and runs the pinned official Theta mainnet Guardian 4.1.4 binary (SHA-256 verified) in
  dual-transport P2P mode (`opt: 2`) with snapshot validation/import, encrypted keystore
  persistence, and `staking-summary` operator command.
- Reports native wei active/withdrawn THETA stake, historical-pool checkpoint vote verification,
  reward split, upstream Theta binary release checks, and shared staking-wallet coinbase credits
  (`telemetry.accounts`, `deduplicate: true`).
- Cleaned documentation and sanitized test fixtures for public publication.

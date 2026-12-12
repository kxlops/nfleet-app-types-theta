# Theta Guardian Node

A fresh Theta mainnet Guardian, packaged for nfleet on Linux amd64. The initial
package pins the official **4.1.4** binaries (revision
`f60ce0c87b92672986ba5dc7e22d3a61066feae6`), verified from `thetacli version` on
2026-11-15. GitHub's latest release tag was still 4.1.3 that day.

## Deploy and stake

```sh
nfleet type register guardian
nfleet app create guardian <host> guardian-0001 --execute
nfleet app deploy guardian-0001 --execute
nfleet app command guardian-0001 staking-summary --execute
```

For development, use `nfleet type link /path/to/nfleet-app-types-theta/types/guardian`.
On a host with a shared pool, add `--pool shared` at creation. Pool limits replace
the standalone defaults. The package requests no GPU, host networking, exposed
ports, Docker socket, additional privileges, or changes to the host OS.

Wait for **ready to stake**, then copy the public holder summary into the
**Guardian Node** staking form in the official Theta Wallet. Staking is a separate
wallet transaction; nfleet never needs the staking wallet's private key or
password. The Guardian signing identity is distinct from stake-source wallets.
The current minimum deposit is 1,000 THETA, as documented by Theta.

Allow tens of minutes for the first snapshot validation/import, plus download
time; later starts reuse the database. Progress appears as
initializing, downloading snapshot, starting ledger, and syncing. Partial
downloads resume when the same snapshot is still current. A completed snapshot
is atomically installed; the Theta binary validates it before using it.

## Resources and scheduling

Standalone defaults: **4 CPUs, 16 GiB RAM**, no GPU. Admission requires **80 GiB
of free disk** as an operational allowance for the image, snapshot, chain data and
growth; it is not a storage quota or an official minimum. The 2026-11-15 snapshot
was approximately 4.85 GB. Theta documents 4+ CPU cores, 16 GB RAM and 5 Mbps up/down.

The app inherits nfleet's normal schedule and supports throttle, scheduled pause,
no schedule, local-user pause, stop/start, resource pools and CPU pinning. There
is no always-on exception. Resource limits are enforced by Docker. A paused node
does no Guardian work; after resuming it may need to catch up before it can
participate again. Memory reductions can prevent syncing or cause an OOM.
SIGINT and a 30-second grace period give the vendor node time to stop.

The official 4.1.4 binary panics on SIGINT in legacy-only P2P mode (`opt: 0`):
its signal handler calls `Stop()` on a nil libp2p messenger. This package uses
the supported dual-transport mode (`opt: 2`) to avoid that panic while retaining
the official checksum-pinned binary and legacy mainnet seeds. Both listeners
stay inside the container, with router port mapping disabled. The vendor's old
handler still uses a five-second shutdown fallback; it does not guarantee an
explicit database close. Restart uses LevelDB's journal recovery. See the
[open upstream shutdown fix](https://github.com/thetatoken/theta-protocol-ledger/pull/233).

## Identity, backup and updates

The first start creates one encrypted signing key with the official `thetacli`.
nfleet generates the password in `.nfleet/secrets/node_password`; the launcher
passes it privately to the node's process environment, never in Compose or argv.
Backups include the signing key, password, recorded identity, telemetry ledger and config, and
verify/decrypt the Ethereum-v3 keystore. Backups contain these credentials and
must be kept private. The database and snapshot are omitted; a restore downloads
a new snapshot and resynchronizes. The initial backup can run before syncing.

A restart refuses a missing, replaced, malformed, or ambiguous retained identity.
Updates use nfleet's ordinary build/runtime drift handling and retain app data.
Fresh builds verify the vendor binaries against fixed SHA-256 values in the
Dockerfile. If a vendor URL is replaced, the build fails until the type is updated.
External installation migration/conversion is deferred.

## Telemetry

Written for App Type Standard v2 (`schema_version: 2`). The probe sends every value as the node's
local, container-only RPC reports it and converts no unit:

- **Amounts are wei, as whole numbers.** The stake, the withdrawn stake, the staking wallet's
  balances and the credits are sent as Theta reports them; `scale: 18` in the manifest says where
  the decimal point goes, and nfleet shows THETA and TFUEL. The reward split is sent as the rule's
  basis points (`scale: 2`, shown in percent).
- **Times are RFC 3339 in UTC.** The ledger file keeps the block's own Unix time.
- **The RPC's own records are kept** as payloads beside the figures: the chain status, this
  holder's stake records, the staking wallets' accounts, the checkpoint evidence and the reward
  split rule.

Readiness requires mainnet, a matching identity, peers, synchronization and recent finalized
blocks. A synced, unstaked node is healthy and **ready to stake**. Unrecognized or failed stake
queries are **unknown**, with a visible warning, and never silently become zero stake.

### Node state and votes

**Active** means a ready, staked Guardian whose latest observed checkpoint vote is confirmed.
**Awaiting vote** means staked and eligible, with no signature in the latest aggregate;
**Awaiting checkpoint** means staked and not yet eligible at that checkpoint; **staked** means
the vote could not be read. For the vote itself, **Confirmed** means inclusion in the finalized
aggregate, **Pending** not yet eligible, **Unconfirmed** eligible but not included, **Unknown**
not read. The manifest declares which of these are expected; nfleet marks the others "not as
expected". A mark is not health: the app is degraded only by the readiness rules.

The probe fetches the voted block and its own historical pool, filters withdrawn holders exactly
as Theta's `GuardianCandidatePool.WithStake()` does, and checks the multiplier array length. It
trusts the local node's finalized block validation; it does not independently verify the
aggregate BLS signature or recompute the GCP hash (RPC omits pubkeys). A zero multiplier means
**not included in that aggregate**, not proof that the node failed to send any vote. Multipliers
are aggregation multiplicities, not counts of work. The checkpoint counters cover distinct voted
blocks sampled since monitoring began; they are not a complete history of every checkpoint.

### The staking wallet is a shared account

The wallets that stake to this holder are declared as a shared account (`telemetry.accounts`,
kind `theta-mainnet-account`): something this app watches and does not own. nfleet counts each
wallet once, whichever apps and types watch it, and shows it on the Earnings tab with its
credits, its balances and the apps that watch it side by side.

**A credit is the wallet's, not this Guardian's.** Theta's coinbase outputs combine the rewards
to a wallet for every Guardian and Elite Edge node staked from it. The probe records the actual
finalized coinbase outputs to the staking wallets as events (`staking_wallet_receipt`), each with
its amount in wei, the wallet, the transaction and, beside the fields, the chain's own record.
It never derives rewards from balance increases, and no share of a credit is worked out for
this node. Balances can include unrelated funds and are not earnings. The signing holder itself
may have no funded account; this is normal.

With one staking wallet the probe also sends the wallet's two balances as the account's
figures. With several wallets the two are not sent, because one balance would be read as each
account's; every wallet's balance is then in the accounts as reported.

**A second count to check the credits against.** The probe keeps its own running sum and count
of the credits it recorded, of all its staking wallets together (`wallet_receipts_tfuelwei_total`,
`wallet_receipts_total`), and sends them in every sample. They are not the account's figures:
the Earnings tab shows the credits nfleet stored, each once. The two are on the Metrics tab, and
over any period they rise by what nfleet's credits of that period add up to; a difference of
more than the credits recorded before the period's first sample means a credit was not stored.

Credit coverage starts at the latest finalized checkpoint on the first collector run. The
Earnings tab shows that start, the scanned-through block and the backlog. At most eight
checkpoints and eight source wallets are processed per run. Catch-up after pauses is bounded;
unavailable blocks retain the cursor for retry. A restore whose new snapshot skips unavailable
history explicitly reports a coverage gap. Changing the source-wallet set starts a new coverage
period. Stable top-level event `id`s (`coinbase:<tx>:<index>:<wallet>`) let the probe replay its
latest credits (up to 50 when caught up, 16 during catch-up) without one being counted twice: the
event is declared `deduplicate: true`.

### Strict App Type Standard v2 contract (0.3.0)

Version 0.3.0 (`requires_nfleet: "0.2.0"`) aligns with the strict App Type Standard v2 contract:
`staking_wallet_receipt` declares `deduplicate: true` and emits top-level `"id"`, the probe
reports the holder address in top-level `"identity"`, and legacy `backup.schema_version`,
`deployment.control`, `deployment.startup` and `was:` manifest keys are removed. Only
`manifest.yaml` and `runtime/` change, so `nfleet update app` live-syncs without recreating the
container.

### The collector's own files

The collector atomically stores its ledger under `state/guardian-telemetry.json`, protected by a
nonblocking lock. It is included in backups. Every 6 hours (30-minute retry on failure, cached in
`state/theta-release.json`) the collector also resolves Theta's official Linux binary endpoint
(`https://mainnet-data.thetatoken.org/binary?os=linux&name=theta`) and checks its S3 `HEAD`
metadata (`ETag` / `Last-Modified` / `Content-Length`, plus `version_number.txt` when the binary
changes) to report `update_available` on the `theta` component for nfleet's
`component_update_available` alert. nfleet readiness checks (`NFLEET_PROBE_MODE=check`) read
without writing or advancing cursors; Docker healthchecks and `staking-summary` omit the extra
diagnostics entirely. Optional query failures clear their values and report warnings
independently of RPC/sync readiness. The probe has a 20-second RPC budget inside nfleet's
30-second limit. Real staked, voting and coinbase captures are included in `tests/fixtures`
alongside synthetic malformed and stale cases.


## References

- [Requirements](https://docs.thetatoken.org/docs/guardian-node-overview)
- [CLI setup and staking](https://docs.thetatoken.org/docs/running-a-guardian-node-through-command-line)
- [Pinned binary source revision](https://github.com/thetatoken/theta-protocol-ledger/commit/f60ce0c87b92672986ba5dc7e22d3a61066feae6)
- [Snapshot discovery](https://mainnet-data.thetatoken.org/snapshot)

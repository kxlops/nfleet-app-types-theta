# Theta Edge Node

Runs the official Linux Theta Edge Node container (`thetalabsorg/edgelauncher_mainnet`, pinned by
digest) under nfleet on `linux/amd64` as an unprivileged container (`uid: 1000`, `read_only: true`,
`cap_drop: [ALL]`, no Docker socket).

The container runs `edgecore` (blockchain sync, P2P mesh, Elite Edge Node identity), `anycast`
(CDN relay), `edgeencoder` (CPU video transcoding), and `edgerenderer` (CPU Blender rendering).
For dedicated NVIDIA GPU EdgeCloud workloads, use the [`edgecloud`](../edgecloud/README.md) App
Type instead.

## Deploy and import

```bash
nfleet type register edgenode
nfleet app create edgenode <host> edgenode-0001 --execute
nfleet app deploy edgenode-0001 --execute
```

To migrate an existing Edge Node installation (Windows or Linux archive), use `nfleet app import`:

```bash
nfleet app import <archive.zip> --host <host> --execute
```

`tools/convert.py` repackages the archive into a native nfleet backup, preserves the Ethereum v3
keystore and persistent `identity` (`hex_6_2` key), keeps stock Theta `p2p.bootstrapSeeds`, and
excludes ephemeral chain/peer databases so the node starts clean.

## Operator commands

```bash
nfleet app command <app-id> reconnect --execute          # restart edgecore with live-verified P2P seeds
nfleet app command <app-id> auto-reconnect-off --execute # pause automatic edgecore reconnects
nfleet app command <app-id> auto-reconnect-on --execute  # re-enable automatic reconnects and reset counters
```

## Telemetry and Standard v2

Written for App Type Standard v2 (`schema_version: 2`, `requires_nfleet: "0.2.0"`):

- **Native units:** TFUEL and THETA amounts are reported in whole wei (`scale: 18` in
  `manifest.yaml`), except `edgeencoder`'s own `pending_tfuel` which Theta reports as a decimal
  number in TFUEL. Reward splits are reported in basis points (`scale: 2`).
- **Timestamps:** RFC 3339 in UTC.
- **Deduplicated events:** `job_completed`, `job_failed`, `job_ended_unlisted`, `payout`,
  `staking_wallet_receipt`, `checkpoint_vote`, `worker_down`, `anycast_db_repaired`,
  `edgecore_reconnected`, `pending_hold_started`, and `pending_hold_ended` emit top-level `"id"`
  (`deduplicate: true` where replayed) and keep Theta's raw records nested under `native`.
- **Identity:** Reported in top-level `"identity"` as the node's Ethereum-compatible wallet address.

### Compute earnings, pending balances, and payouts

- **Jobs (`runtime/probe.py`):** Counts completed and failed encoding/rendering jobs directly from
  `edgeencoder.GetStatus.recent_jobs` and `edgerenderer.GetStatus.past_jobs` into
  `state/telemetry_state.json`. An encoder job that finishes locally without appearing in
  `recent_jobs` after 30 minutes emits `job_ended_unlisted`.
- **Held figures:** Worker pending balances and wallet balances can transiently fail or dip to zero
  during upstream Theta API outages. When an upstream query fails or pending drops to zero without a
  matching wallet increase, the probe holds the last confirmed figure (`*_as_of` / `*_held`) and
  records `pending_hold_started` / `pending_hold_ended` instead of dropping metrics to zero.
- **On-chain compute payouts (`runtime/payouts.py`):** When the node's wallet balance rises, the
  probe inspects finalized blocks around the balance change via `theta.GetBlockByHeight` to identify
  Theta's encoder send payouts (`type: 2`) and renderer contract payouts (`type: 7`, reading
  `balance_changes`), emitting a `payout` event with the exact wei amount and transaction hash.
  See [edgenode-payouts-ledger.md](../../docs/edgenode-payouts-ledger.md).

### TFUEL staking, checkpoint votes, and shared staking wallets

- **Staking status (`runtime/staking.py`):** Queries Theta's Explorer API (`?types[]=eenp`) for
  active TFUEL stake (10,000–500,000 TFUEL per Elite Edge Node), Theta's partner RPC for pending
  withdrawals (`theta.GetAllPendingEliteEdgeNodeStakeReturns`) and operator reward splits
  (`theta.GetStakeRewardDistributionByHeight`). Failed or unrecognized queries report `Unknown`
  with a warning rather than zero.
- **Shared staking wallets (`telemetry.accounts`):** Source staking wallets are declared as shared
  accounts (`theta-mainnet-account`). Finalized coinbase outputs to watched staking wallets are
  recorded as `staking_wallet_receipt` events and counted once per wallet across all observing apps
  and types (Edge Nodes and Guardians). They never enter compute job earnings.
- **Checkpoint votes:** For staked nodes, the probe checks `elite_edge_node_votes` on each scanned
  checkpoint block (height ending in `01`), emits `checkpoint_vote` events, tracks 24-hour vote
  counts, and warns if a staked node goes 12 hours of scanned checkpoints without a vote.
  See [edgenode-staking-api.md](../../docs/edgenode-staking-api.md).

### Chain health, self-healing, and process supervision

- **Chain sync & automatic reconnect (`runtime/recover.py`):** Compares `edgecore` block height
  against Theta's latest finalized height (`blocks_behind`). If `edgecore` stays at 0 peers or
  stalled height while Theta's RPC is reachable, `recover.py` waits for active jobs (bounded on
  staked nodes), probes official mainnet seeds, bootstrap RPC peers, and cached healthy peers,
  transiently injects reachable `p2p.seeds`, restarts `edgecore`, and restores the stock
  `edgecore/config.yaml` once peers return.
- **Worker supervision & `anycast` DB repair (`runtime/start.py`, `runtime/anycast_db.py`):**
  Before launching, `start.py` verifies `anycast/ldb` and repairs an empty `MANIFEST` left by an
  abrupt power loss (preserving a backup of the damaged directory and emitting
  `anycast_db_repaired`). While running, `start.py` monitors `/proc` and exits for a clean container
  restart if a required worker dies and stays down (`worker_down` event).
- **Upstream launcher checks:** Every 6 hours, `probe.py` checks Docker Hub tags for
  `thetalabsorg/edgelauncher_mainnet` and surfaces newer upstream releases as a component update.

## References

- [Theta local and remote API notes](../../docs/theta-api.md)
- [Edge Node staking and checkpoint API notes](../../docs/edgenode-staking-api.md)
- [Compute payouts in Theta's ledger](../../docs/edgenode-payouts-ledger.md)

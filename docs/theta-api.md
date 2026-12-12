# Theta Edge Node & EdgeCloud API Data Sheet

This reference documents the local JSON-RPC endpoints exposed inside the
`thetalabsorg/edgelauncher_mainnet` (`edgenode`) and `edgecloud` containers, plus the read-only
remote Theta Mainnet APIs used to observe node health, wallet balances, pending rewards, staking
status, and compute job activity.

> **Linux (`edgenode` vs. `edgecloud`) vs. Windows Desktop GPU Support:**
> On **Windows**, Theta bundles CPU and GPU workloads into a single desktop application (using a
> hidden WSL2 VM for EdgeCloud GPU jobs).
> On **Linux / Docker**, Theta splits those workloads into two distributions, which map to two
> separate `nfleet` App Types:
> 1. **`edgenode` (`thetalabsorg/edgelauncher_mainnet`):** CPU-only worker container
>    (`gpu.enabled: false`). Runs `edgecore` (blockchain sync, P2P mesh, EENP staking), `anycast`
>    (CDN relay), CPU `edgeencoder` (video transcoding), and CPU `edgerenderer` (Blender 3D
>    rendering) as an unprivileged user (`uid: 1000`, `read_only: true`, `cap_drop: [ALL]`), with
>    no Docker socket mount.
> 2. **`edgecloud` (see [`types/edgecloud/README.md`](../types/edgecloud/README.md)):** Dedicated
>    NVIDIA GPU & Kubernetes compute provider (`gpu.enabled: true`). Runs containerd + kubelet +
>    NVIDIA GPU Operator alongside `edgecore`.

---

## 1. Local Container JSON-RPC Services (`127.0.0.1`)

All local worker endpoints accept `POST http://127.0.0.1:<port>/rpc` with standard JSON-RPC 2.0
payloads:
```json
{"jsonrpc": "2.0", "method": "<service>.<Method>", "params": [{}], "id": 1}
```

| Service | Binary | Local Port | Purpose |
|---|---|---|---|
| `edgelauncher` | `/bin/edgelauncher` | `15888` | Parent process supervisor & optional AI proxy RPC |
| `edgecore` | `/bin/edgecore` | `17888` | Theta Mainnet blockchain sync, P2P mesh, EENP summary, wallet identity |
| `edgeencoder` | `/bin/edgeencoder` | `17935` | Video transcoding worker status, active job progress, pending TFUEL, recent jobs |
| `edgerenderer` | `/bin/edgerenderer` | `17936` | 3D/Blender rendering worker status, active/past jobs, pending balances |
| `anycast` | `/bin/anycast` | `7935` / `1935` | P2P CDN relay & RTMP media transport (internal P2P ports) |

---

### 1.1 `edgecore` (`127.0.0.1:17888/rpc`)

#### `edgecore.GetStatus`
Returns node wallet identity, chain ID, and blockchain sync state.
```json
{
  "address": "0x5555555555555555555555555555555555555555",
  "chain_id": "mainnet",
  "peer_id": "0x5555555555555555555555555555555555555555",
  "current_height": "30333841",
  "current_time": "1792121008"
}
```
* **`address`** (`string`): Node's 20-byte Ethereum-compatible wallet address (`0x...`).
* **`chain_id`** (`string`): Must be `"mainnet"` when healthy.
* **`current_height`** (`string`): Latest synced Theta Mainnet block height.
* **`current_time`** (`string`): Unix epoch timestamp (seconds) of the node clock.

#### `edgecore.GetPeers`
Returns the list of currently connected P2P peer addresses.
```json
{
  "peers": [
    "0x1111111111111111111111111111111111111111",
    "0x2222222222222222222222222222222222222222"
  ]
}
```
* **`peers`** (`string[]`): Connected peer node IDs (`len(peers)` = active P2P peer count; healthy
  range is typically `16–96`).

**Bootstrap peer discovery:** At startup (and only at startup), `edgecore` queries one of its
`p2p.bootstrapSeeds` over HTTP via `theta.GetPeerURLs` and dials the returned peer list:
```
Query http://52.14.127.89:16888/rpc for initial peers
Failed to get peers: Post http://52.14.127.89:16888/rpc: dial tcp 52.14.127.89:16888: i/o timeout
Query http://34.71.142.231:16888/rpc for initial peers
Initial peers: [192.0.2.10:40011 192.0.2.11:40011 192.0.2.12:40011 ...]
[p2p] Connecting to seed and persisted peers...
[p2p] Failed to connect to seed peer 198.51.100.10:40011: connect: connection refused
[p2p] Successfully connected to seed peer 203.0.113.10:38085
```

Seed RPC request/response:
```json
// Request: POST http://34.71.142.231:16888/rpc
{"jsonrpc": "2.0", "method": "theta.GetPeerURLs", "params": [{"skip_edge_node": false}], "id": 1}
// Response:
{"jsonrpc": "2.0", "id": 1, "result": {"peer_urls": ["192.0.2.10:40011", "192.0.2.11:40011", "..."]}}
```

While running, `edgecore` re-dials only its existing peer table and does not re-query bootstrap
seeds. Because `PeerTable.DeletePeer()` can empty `edgecore/db/peer_table` during extended WAN
outages and `getAdditionalInitialPeers()` picks a single random entry from `p2p.bootstrapSeeds`,
`types/edgenode/runtime/recover.py` probes curated official mainnet `:21000` seeds, all
`bootstrapSeeds` RPCs, and cached healthy peers in parallel, transiently injects reachable
`p2p.seeds` on `0`-peer reconnects, and restores stock `edgecore/config.yaml` once peered.

#### `edgecore.GetEdgeNodeSummary`
Returns the signed Elite Edge Node (EEN) staking summary string used to stake TFUEL to this node in
the Theta Wallet:
```json
{
  "Summary": "0x5555555555555555555555555555555555555555..."
}
```

#### `edgecore.GetVersion`
Returns `version`, `git_hash`, and `timestamp`.

---

### 1.2 `edgeencoder` (`127.0.0.1:17935/rpc`)

#### `edgeencoder.GetLocalStatus`
Lightweight local worker readiness and active transcoding job progress.
```json
{
  "job_id": "",
  "status": "available",
  "block_status": "legitimate",
  "progress": "0.00"
}
```
* **`status`** (`string`): `"available"`, `"downloading"`, `"transcoding"`, `"uploading"`,
  `"busy"`, or `"error"`.
* **`job_id`** (`string`): Active transcoding job ID (empty when idle).
* **`progress`** (`string`): Current active job completion ratio (`"0.00"` to `"1.00"`).
* **`block_status`** (`string`): Node legitimacy status (`"legitimate"`).
* **Self-healing:** Because the container runs with `read_only: true`, `start.py` and `probe.py`
  ensure `data.path` points to `/edgelauncher/data/mainnet/edgeencoder/data`. If `edgeencoder`
  wedges in `status: "error"`, `probe.py` sends `SIGTERM` so `edgelauncher`'s watchdog respawns it
  without restarting the container. `start.py` also supervises `/proc` and triggers a clean
  container restart (`worker_down` event) if `edgecore`, `edgerenderer`, or `anycast` dies.

#### `edgeencoder.GetStatus`
Full encoder status including accumulated **pending TFUEL** and **recent completed/active jobs**.
```json
{
  "status": "ok",
  "address": "0x5555555555555555555555555555555555555555",
  "current_time": {},
  "encoder_state": "available",
  "pending_tfuel": 0,
  "progress": 0,
  "recent_jobs": [
    {
      "is_failed": false,
      "failed_at": "",
      "create_time": "2026-11-15T22:20:14.052Z",
      "error": "",
      "type": "encoding",
      "id": "job_example000000000000000001",
      "reward_tfuelwei": "108000000000000000",
      "finish_time": "2026-11-15T22:20:25.042Z",
      "start_time": "2026-11-15T22:20:14.052Z"
    }
  ]
}
```
* **`encoder_state`** (`string`): `"available"` or `"busy"`.
* **`pending_tfuel`** (`number`, TFUEL): Unclaimed/pending TFUEL tracked server-side per wallet by
  Theta's video backend (persists across container recreations or host moves until paid out).
* **`recent_jobs`** (`object[]`): Rolling window of up to 25 recent encoding jobs returned by
  Theta's backend. Jobs count as completed (`is_failed: false`) or failed (`is_failed: true`) only
  from this list; an active encoder job not listed 30 minutes after ending emits
  `job_ended_unlisted`.

#### `edgeencoder.GetVersion`
Returns `version`, `git_hash`, and `timestamp`.

---

### 1.3 `edgerenderer` (`127.0.0.1:17936/rpc`)

#### `edgerenderer.GetStatus`
Returns 3D/Blender renderer readiness, supported job types, pending balances, active jobs, and
recent jobs.
```json
{
  "address": "0x5555555555555555555555555555555555555555",
  "is_enabled": true,
  "status": "ok",
  "current_time": {},
  "pending_balances": [
    {"token_name": "tfuel", "chain_id": "361", "amount": "294000000000000000", "token_address": null}
  ],
  "current_jobs": [],
  "past_jobs": [
    {
      "id": 63124136,
      "type": "render_blender",
      "status": "finished",
      "assigned_to": "0x5555555555555555555555555555555555555555",
      "reward": {"amount": "75000000000000000", "chain_id": "361", "token_name": "tfuel"},
      "is_finished": true, "is_approved": true, "is_failed": false,
      "info": {"blend_file_url": "https://assets.thetatoken.org/edge-node-jobs/...", "args_start_frame": "1", "args_end_frame": "20"},
      "created_at": "2025-08-01T11:36:46.380Z",
      "assigned_at": "2026-11-10T02:50:10.221Z",
      "started_at": "2026-11-10T02:50:10.312Z",
      "finished_at": "2026-11-10T03:02:16.377Z",
      "status_updated_at": "2026-11-10T03:02:16.377Z",
      "approved_at": null, "failed_at": null, "error": null, "status_message": null, "upload_url": "..."
    }
  ],
  "supported_job_types": ["render_blender"]
}
```
* **`pending_balances`** (`object[]`): Unpaid rewards per token (`amount` in wei as a string).
  Because Theta's backend can transiently return zero without a payout, a drop to zero is held
  (`pending_hold_started` / `pending_hold_ended`) until confirmed by an on-chain wallet rise or
  timeout.
* **`current_jobs`** (`object[]`): Currently executing render jobs.
* **`past_jobs`** (`object[]`): Newest 20 jobs for the wallet, newest first, with `reward.amount`
  in wei as a string.

---

### 1.4 `edgelauncher` (`127.0.0.1:15888/rpc`)

* **`edgelauncher.GetStatus`**: Returns `{"Status": "ok"}`.
* **`edgelauncher.GetVersion`**: Returns `{"version": "...", "git_hash": "...", "timestamp": "..."}`.
* **`edgelauncher.GetPendingRewards`** / **`edgelauncher.GetPastJobs`**: Optional third-party AI
  worker proxy RPCs when enabled.

---

## 2. Remote Theta Mainnet & Explorer APIs (Read-Only Public Queries)

These public endpoints require only the node's public `0x...` wallet address (no private keys or
authentication).

### 2.1 Theta Partner Wallet RPC (`https://theta-bridge-wallet-partner.thetatoken.org/rpc`)

#### `theta.GetAccount`
Queries on-chain TFUEL and THETA balances in wei:
```json
// Request
{
  "jsonrpc": "2.0",
  "method": "theta.GetAccount",
  "params": [{"address": "0x5555555555555555555555555555555555555555"}],
  "id": 1
}
// Response
{
  "jsonrpc": "2.0",
  "id": 1,
  "result": {
    "sequence": "0",
    "coins": {
      "thetawei": "0",
      "tfuelwei": "5420000000000000000"
    },
    "reserved_funds": [],
    "last_updated_block_height": "13180762"
  }
}
```
* An unfunded address returns error code `-32000` (`Account with address 0x... is not found`), which
  corresponds to `0` TFUEL and `0` THETA.

---

### 2.2 Theta Explorer REST API (`https://explorer-api.thetatoken.org/api`)

#### `GET /api/stake/haseenpstake/<wallet_address>`
Returns `{"type": "hasEenpStake", "body": {"hasEenpStake": true|false}}`.

#### `GET /api/account/<wallet_address>`
Returns on-chain balance and transaction counters by type (`2` = SendTx, `9` = DepositStakeTx,
`10` = WithdrawStakeTx).

#### `GET /api/accounttx/<wallet_address>?type=-1&pageNumber=1&limitNumber=20&isEqualType=false`
Returns `{"type": "account_tx_list", "body": [...], "totalPageNumber": ..., "currentPageNumber": ...}`.
Encoder compute payouts appear here as sends (`type: 2`) from
`0x07a9591ef45321128b063da36460765bd87f5fd6`. Renderer payouts are smart-contract calls (`type: 7`)
and do not appear in `accounttx`; see [edgenode-payouts-ledger.md](edgenode-payouts-ledger.md).

---

## 3. `edgecloud` Local JSON-RPC (`127.0.0.1:9545/rpc`) & Stampede Prevention

Inside `edgecloud`, `edgecloud rpc --config /root/.edgecloud` listens on `127.0.0.1:9545/rpc` and
exposes `edgecloud.GetStatus`, `edgecloud.SetPrice`, `edgecloud.GetRewards`, `edgecloud.GetJobs`,
and `edgecloud.GetDeployments`.

- **GPU Hourly Rate (`price_hr` & `edgecloud.SetPrice`):** `edgecloud.GetStatus` returns `price_hr`
  as a string of integers in `1/10,000 USD` (`"1700"` = `$0.17/hr`, declared with `scale: 4`). When
  `settings.resources.gpu.price` is set, `probe.py` reconciles drift via `edgecloud.SetPrice`.
- **USD Amounts:** `reward_usd` and `pending_reward_usd` arrive as decimal strings (3–6 decimals)
  or `0` when empty; Standard v2 probes forward these verbatim without rounding.
- **Serial Processing & Stampede Prevention:** `edgecloud.GetStatus` queries Theta's control plane
  synchronously (8–12 s) and processes calls serially. `probe.py`, `recovery.sh`, and `monitor.sh`
  prevent local 3-way RPC stampedes by:
  1. Reusing `observations.sqlite3` snapshots (`<= 45s` old) before making a live RPC call.
  2. Coordinating live calls via a shared `flock` lock (`/run/lock/edgecloud-rpc.lock`).
  3. Staggering `edgecloud-monitor.timer` (`67s`) against `edgecloud-recovery.timer` (`60s`) and
     `nfleet-node` (`60s`).
  4. Falling back to fresh `recovery/status.json` or `monitor/status.json` (`<= 180s`) during
     transient control-plane latency.

See [`types/edgecloud/README.md`](../types/edgecloud/README.md) for the full `edgecloud` runtime
architecture.

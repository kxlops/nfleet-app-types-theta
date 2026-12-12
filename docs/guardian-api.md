# Guardian RPC notes

Observed against the official Theta 4.1.4 Guardian binary (revision
`f60ce0c87b92672986ba5dc7e22d3a61066feae6`). These notes describe the RPC wire shapes used by
`types/guardian/runtime/probe.py` and `guardian_telemetry.py`. Sanitized fixtures are in
[`types/guardian/tests/fixtures/`](../types/guardian/tests/fixtures/README.md).

Local endpoint: `POST http://127.0.0.1:16888/rpc`, private to the container.
Requests use JSON-RPC 2.0, method names below, and `params: [{}]`, or the stated
parameter object inside that list.

| Method | Observed result |
|---|---|
| `theta.GetStatus` | `address`, `chain_id`, `peer_id`, `syncing`, current/finalized/snapshot heights, hashes, epochs and times. Heights and Unix-second timestamps are decimal **strings**; `syncing` is a boolean. `current_time` is the node clock, not a block timestamp. |
| `theta.GetPeers` | `peers`, a list of peer-id strings. |
| `theta.GetVersion` | `version: "4.1.4"`, `git_hash`, and build `timestamp`. |
| `theta.GetGuardianInfo` | Capitalized `Address`, `BLSPubkey` (96 hex characters), `BLSPop` (192), and `Signature` (130). There is **no Summary field**. |
| `theta.GetGcpByHeight`, `{"height":"<finalized height>"}` | `BlockHashGcpPairs`, containing `BlockHash` and `Gcp.SortedGuardians`. Each guardian has capitalized `Holder` and `Stakes`; each stake has lowercase `source`, `amount`, `withdrawn`, and `return_height`. Amounts and return heights are strings. |

The public staking summary is `Address + BLSPubkey + BLSPop + Signature`, matching `thetacli query
guardian`. The holder is the signing identity; a stake's `source` is the external wallet that
deposited the stake. They are not interchangeable identities.

The probe preserves the native status object and this holder's native stake records, and derives
display heights, block age and THETA amounts separately. Only non-withdrawn stakes for the exact
holder count toward active stake. A missing or unrecognized response is reported as unknown with a
warning, never zero. An unstaked holder is ready to stake only once it is on mainnet, synchronized,
connected, has recent finalized blocks, and its finalized stake query succeeds.

## Staked-node RPC methods

| Method | Observed result |
|---|---|
| `theta.GetAccount`, `{"address":"<source wallet>"}` | `coins.thetawei`, `coins.tfuelwei`, `sequence` are decimal strings. Unlike the RPC Go struct declaration, this binary's response contains **no address field**: retain the request address beside the result. An unfunded signing holder returns an RPC account-not-found error, not a balance of zero. |
| `theta.GetStakeRewardDistributionByHeight`, `{"height":"<finalized>","address":"<holder>"}` | `BlockHashStakeRewardDistributionRuleSetPairs: [{BlockHash, StakeRewardDistributionRuleSet: [null]}]` for no split. Non-null rule fields follow upstream `core.RewardDistribution`: `StakeHolder`, `Beneficiary`, `SplitBasisPoint`. |
| `theta.GetBlockByHeight`, `{"height":"<checkpoint>"}`, and `theta.GetBlock`, `{"hash":"<voted hash>"}` | `height` and `timestamp` are decimal strings; `status` is a number (4/5/6 finalized). `guardian_votes` is null or `{Block,Gcp,Multiplies,Signature}` with capitalized keys and a numeric multiplier array. `transactions` contains `{type,hash,raw}`; type 0 has `raw.outputs: [{address,coins:{thetawei,tfuelwei}}]`. |

## Checkpoint votes and historical pools

A finalized checkpoint block carries `guardian_votes.Block`, naming the earlier voted checkpoint
block. A newly staked holder may appear in the current Guardian Candidate Pool while still absent
from the older voted checkpoint's pool, so using the current pool's index would be wrong. The probe
fetches `guardian_votes.Block`, then that block's pool (`theta.GetGcpByHeight`), matches
`BlockHash`, and filters withdrawn holders exactly as `GuardianCandidatePool.WithStake()` does
before checking the multiplier array length and indexing the holder. The local node validates GCP
hashes and BLS signatures itself; the probe trusts that finalized RPC result.

## Shared staking-wallet receipts

Theta's `tx_coinbase.go` merges Guardian/validator and Elite Edge Node rewards destined for the
same wallet into one coinbase output per checkpoint (`addRewardToMap`, after `handleSplit`). Neither
a coinbase output nor a wallet balance delta identifies which node produced the reward. The probe
records finalized coinbase outputs to watched staking wallets as `staking_wallet_receipt` events
(`id: "coinbase:<tx_hash>:<output_index>:<wallet>"`) with exact wei amounts (`fields.tfuelwei`) and
native block evidence, and keeps them separate from per-node earned-value metrics.

Monitoring starts at the first collector's latest finalized checkpoint; it does not fabricate
snapshot-era history. Coverage, catch-up backlog and snapshot gaps are reported explicitly.
Readiness check mode (`NFLEET_PROBE_MODE=check`) does not advance receipt cursors. A missed
optional RPC clears its fields to null/unknown so stale diagnostics are never presented as current.

Note that Theta's web wallet transaction list displays Send and TNT-20 transfers and omits coinbase
transactions, so a wallet balance can rise from coinbase credits without showing transfer rows
there.

## Telling the Guardian's part of a credit apart

A Guardian's unsplit reward is always a whole multiple of 12 TFUEL, whereas an Elite Edge Node's
reward is `3800 × weight / W` TFUEL. See
[edgenode-staking-api.md](edgenode-staking-api.md#what-a-credit-is-made-of) for the coinbase
formula.

# Edge Node TFUEL stake and sent-payment evidence

API reference for how `types/edgenode/runtime/staking.py` observes Elite Edge Node (EEN) TFUEL
stakes, pending withdrawals, reward splits, checkpoint votes, and shared staking-wallet coinbase
credits. Sanitized fixtures are in `types/edgenode/tests/fixtures/`. No payment is ever inferred
from a wallet balance delta.

## Terminology and payment calculation

The [official staking guide](https://docs.thetatoken.org/docs/elite-edge-node-staking-process)
calls a TFUEL-staked Edge Node an **Elite Edge Node**, with 10,000 TFUEL minimum and 500,000
maximum per node. Stake comes from external source wallets and rewards return to those sources
(subject to an optional operator beneficiary split of up to 10%; see the
[official split guide](https://docs.thetatoken.org/docs/set-fee-on-elite-edge-node)).

In Theta's [ledger implementation](https://github.com/thetatoken/theta-protocol-ledger/blob/master/ledger/execution/tx_coinbase.go),
`grantEliteEdgeNodeReward` requires the matching checkpoint Guardian/Elite Edge aggregate, computes
each eligible holder's `RandomRewardWeight`, allocates effective stake among its non-withdrawn
sources, and distributes the checkpoint's EEN reward proportionally across effective stakes.
`handleSplit` applies any optional beneficiary split, and `addRewardToMap` merges all credits to a
recipient (including Guardian/validator and other EEN rewards) into a single coinbase output. A
coinbase output therefore does **not** identify which specific node earned it.

Theta's [support FAQ](https://support.thetanetwork.org/hc/en-us/articles/32047322958995-Theta-Edge-Node-FAQ)
describes **Elite Booster** locks and monthly job/Booster distributions separately from checkpoint
coinbase outputs; those are not scanned here. Because withdrawal duration can vary, the dashboard
shows the native `return_height` block rather than a promised wall-clock time.

## Endpoint wire shapes

| Source | Request and observed result |
|---|---|
| Official Explorer | `GET https://explorer-api.thetatoken.org/api/stake/<holder>?types[]=eenp`: returns `type: "stake"`, `body.holderRecords` and `sourceRecords`. Each record has `_id`, `type: "eenp"`, lowercase `holder`, `source`, decimal-string `amount` (wei), boolean `withdrawn`, decimal-string `return_height`. **Omitting `types[]=eenp` defaults to Guardian/validator stakes and returns empty lists for an Edge Node.** |
| Partner RPC | `POST https://theta-bridge-wallet-partner.thetatoken.org/rpc`, JSON-RPC 2.0, `id: 1`, `params: [{...}]`. `theta.GetStatus` reports `chain_id`, boolean `syncing`, and decimal-string finalized/snapshot heights. |
| Finalized pool (reference) | `theta.GetEenpByHeight`, `{"height":"<finalized>"}`: `BlockHashEenpPairs:[{BlockHash,EENs:[{Holder,Stakes:[{source,amount,withdrawn,return_height}]}]}]`. Too large for routine per-node polling. |
| Individual stake (reference) | `theta.GetEenpStakeByHeight`, finalized `height`, `holder`, `source`, `withdrawn_only: false`: returns `stake:{source,amount,withdrawn,return_height}`. |
| Pending withdrawals | `theta.GetAllPendingEliteEdgeNodeStakeReturns`: `EENHeightStakeReturnsPairs:[{HeightKey:"ls/eensrk/<return height>",EENStakeReturns:[{Holder,Stake:{source,amount,withdrawn:true,return_height}}]}]`. |
| Reward split | `theta.GetStakeRewardDistributionByHeight`, finalized `height`, `address:<holder>`: `BlockHashStakeRewardDistributionRuleSetPairs:[{BlockHash,StakeRewardDistributionRuleSet:[null]}]` when no split is set, or `[{StakeHolder,Beneficiary,SplitBasisPoint}]` (basis points as a JSON integer, e.g. `1000` for 10%). The probe selects the pair matching the requested `BlockHash` and retries once if mismatched. |
| Finalized payments | `theta.GetBlockByHeight`, checkpoint `height`: mainnet block with decimal-string `height`/`timestamp`, numeric finalized `status` (4/5/6), `hash`, and `transactions:[{type:0,hash,raw:{block_height,outputs:[{address,coins:{thetawei,tfuelwei}}]}}]`. The coinbase `block_height` is its parent's height. |
| Checkpoint votes | The same checkpoint block's `elite_edge_node_votes`: `{Block, Multiplies:[...], Addresses:[...], Signature}`, listing the Elite Edge Nodes that voted at that checkpoint. |

**Rate limiting:** Theta's partner RPC and Explorer return `HTTP 403 Forbidden` (and may temporarily
block an IP address for several hours) after bursts of rapid requests. The probe spaces staking,
pending-return, and reward-split queries to 10–15 minute intervals and caches results. Avoid running
load tests against the public endpoints from an IP shared with live nodes.

Routine stake observations come from Explorer-indexed data (`stake_observed_at` records when read).
Unknown shapes fail visibly with a warning instead of turning into zero. Pending-return availability
and payment coverage are tracked independently from active-stake availability.

## Coinbase credit event format

Each observed positive TFUEL coinbase output to a watched staking wallet emits a
`staking_wallet_receipt` event with stable top-level `id`:

    coinbase:<transaction_hash>:<output_index>:<recipient_wallet>

Native source records stay nested under `native`, while `fields` carries exact decimal-string wei
(`payment_tfuelwei`), `payment_wallet`, and `payment_tx`. Because one wallet can stake multiple Edge
Nodes and Guardians, these receipts are scoped to the shared account (`telemetry.accounts`, kind
`theta-mainnet-account`) and never enter per-node compute earnings.

## Checkpoint votes

Checkpoint blocks (heights ending in `01`) carry `elite_edge_node_votes`; neighboring non-checkpoint
blocks have `null`.

| Field | Wire shape |
|---|---|
| `Addresses` | Lowercase addresses of Elite Edge Nodes that voted at the checkpoint (typically ~550–700 per checkpoint). |
| `Multiplies` | One JSON integer per address, same order and length. Kept verbatim in the event's `native` payload. |
| `Block` | Voted block hash, kept verbatim. |
| `Signature` | `{}` in RPC responses, kept verbatim. |

For every scanned checkpoint, the probe records in `state/telemetry_state.json` whether the node's
holder address appears in `Addresses` (retaining 26 hours of history), increments
`checkpoint_votes_total`, and emits a `checkpoint_vote` event (`id: "checkpoint_vote:<height>:<holder>"`).
No extra RPC call is required because the payment scan already fetches checkpoint blocks. Unstaked
nodes do not download checkpoint blocks.

- **Silence warning:** A healthy staked node typically votes roughly once every 7 checkpoints (~18
  times/day). If a staked node records zero votes across 12 hours of scanned checkpoints, the probe
  raises a `probe_warning` (`No checkpoint vote for ...: a staked Elite Edge Node that does not vote
  is not paid`).
- **Checkpoints without EEN votes:** Occasionally a finalized checkpoint carries `guardian_votes`
  and `"elite_edge_node_votes": null`. The probe treats this as a valid checkpoint with 0 EEN
  voters (counted in scanned checkpoints, not in votes, no warning).
- **Unknown shapes:** Any other malformed `elite_edge_node_votes` payload is recorded as unknown
  with a `probe_warning`, never silently treated as no vote.

## What a credit is made of

From Theta's ledger (`ledger/execution/tx_coinbase.go` and `ledger/state/elite_edge_node_pool.go`),
each checkpoint coinbase distributes 8,600 TFUEL:

| Part | Amount per checkpoint | Distribution rule |
|---|---|---|
| Validators and Guardians | 4,800 TFUEL (`48 × 100` blocks) | `issueRandomizedReward`: 400 draws in proportion to staked THETA; each draw pays `4800 / 400 = 12 TFUEL` (whole multiples of 12 TFUEL before any split). |
| Elite Edge Nodes | 3,800 TFUEL (`38 × 100` blocks) | `issueFixedReward`: proportional to `effective = 1e18 × weight × stake / node_total_stake`, then `handleSplit`. |

A node whose stake comes from one wallet earns `3800 × weight / W` TFUEL for that wallet, where `W`
is the sum of `RandomRewardWeight` across all Elite Edge Nodes that voted at that checkpoint.
`RandomRewardWeight` is derived from `sampleEENWeight` (seeded with the voted block hash and node
address), not from `Multiplies`. Because `RandomRewardWeight` depends on total network EEN stake at
the voted block, the probe does not attempt to split a shared wallet's coinbase output into per-node
TFUEL estimates.

# Compute payouts in Theta's ledger

Reference for how `types/edgenode/runtime/payouts.py` detects compute payouts directly from
finalized Theta mainnet blocks. Sanitized block fixtures are in
`types/edgenode/tests/fixtures/captured-payout-block-call.json` and
`captured-payout-block-send.json`.

## The two ways Theta pays

| Worker | How it pays |
|---|---|
| Encoder | A send (transaction `type: 2`) from `0x07a9591ef45321128b063da36460765bd87f5fd6` with up to 100 outputs, one per paid wallet |
| Renderer | A smart-contract call (`type: 7`) to `0x6497c326dee33d72221d7678c57872a01476b6ad` that pays up to 500 wallets from the call's own value |

## Why Explorer `accounttx` misses renderer payouts

Querying `GET /api/accounttx/<wallet>` on the Theta Explorer returns direct sends (`type: 2`) such
as encoder payouts, while `GET /api/account/<wallet>` reflects the updated balance from renderer
payouts without incrementing `txs_counter` for them. Because a renderer payout names each paid
wallet only inside the smart-contract call's input data, the paid wallet is not a top-level party
to the transaction and Explorer does not index the transaction under `accounttx/<wallet>`.

## Contract call structure (`type: 7`)

- `type`: `7`
- `from.address`: the batch payer wallet, with `from.coins.tfuelwei` equal to the total value
  distributed across all recipients in the call.
- `to.address`: `0x6497c326dee33d72221d7678c57872a01476b6ad`, with `to.coins` zero.
- `data`: ABI-encoded calldata (`selector 0x9ef596d5`) containing two arrays: up to 500 recipient
  addresses and 500 amounts in wei whose sum equals the sent value.
- `receipt`: empty `EvmErr`, `ContractAddress` equal to the contract, and a log entry carrying the
  same recipient and amount arrays.

## What `theta.GetBlockByHeight` returns

`theta.GetBlockByHeight` on Theta's partner RPC (already used by the probe for checkpoint scans)
includes `balance_changes` on each smart-contract transaction:

```json
"balance_changes": {
  "TxHash": "0x5555...5555",
  "ContractAddress": "0x6497...b6ad",
  "GasUsed": 5687070,
  "EvmErr": "",
  "EvmRet": "",
  "BalanceChanges": [
    {"address": "0x9999...9999", "token_type": 1, "is_negative": true,  "delta": 7460645000000000000000},
    {"address": "0x6497...b6ad", "token_type": 1, "is_negative": false, "delta": 7460645000000000000000},
    {"address": "0x6497...b6ad", "token_type": 1, "is_negative": true,  "delta": 6944000000000000000},
    {"address": "0x5555...5555", "token_type": 1, "is_negative": false, "delta": 6944000000000000000}
  ]
}
```

- `BalanceChanges` lists the payer's deposit into the contract (2 entries), followed by one pair per
  paid wallet (the contract's debit and the wallet's credit).
- `delta` is an unsigned JSON integer in wei; `is_negative` carries the sign. Because wei values
  exceed 53-bit float precision, they must be parsed as exact integers.
- `token_type: 1` denotes TFUEL.
- Coinbase transactions (`type: 0`) and direct sends (`type: 2`) have `balance_changes: null`. For
  encoder sends (`type: 2`), paid wallets appear directly in `raw.outputs` (`address` and
  `coins.tfuelwei` as decimal strings) with the payer in `raw.inputs`.

Thus the ledger states each wallet credit directly with its transaction hash, contract/payer, and
exact wei amount, without ABI-decoding calldata.

## Search window around a wallet balance rise

Because the partner RPC can lag a few blocks behind the node's own height when serving `GetAccount`,
a paying block can sit slightly before the last sample with the old balance or several blocks before
the first sample with the new balance. `runtime/payouts.py` searches from 10 blocks before the old
balance reading up to the height of the new balance reading (bounded to `SEARCH_MAX_BLOCKS = 150`
and `SEARCH_BLOCKS_PER_RUN = 4` per probe tick).

## Open edge cases

- If Theta changes the encoder payout wallet or renderer payout contract address, `payouts.py` still
  records the wallet credit from any matching transfer while attributing it as a known compute
  payout only when it matches the recognized payer/contract or a corresponding worker pending drop.
- Failed contract calls (`EvmErr` non-empty) and `token_type` values other than `1` are ignored.

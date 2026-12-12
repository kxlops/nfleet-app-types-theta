# Guardian captures

Captured from an official Theta 4.1.4 Guardian node (revision
`f60ce0c87b92672986ba5dc7e22d3a61066feae6`) and sanitized for publication. Every value that could
identify a node, wallet, host or transaction on-chain (node addresses, staking-wallet addresses,
libp2p peer IDs, BLS keys/signatures, wallet balances and sequences, block heights, output indexes
and transaction/block hashes) has been replaced consistently with made-up placeholders of the same
form.

- `captured-probe-0.1-starting.json`: probe output of version 0.1 during snapshot validation,
  before the RPC starts.
- `captured-probe-0.1-ready.json`: synced, unstaked readiness output of version 0.1 in dual P2P
  mode.
- `captured-rpc-syncing.json`: local RPC results while catching up after snapshot import, with
  `GetGcpByHeight` reduced to one guardian record.
- `captured-rpc-staked.json`: staked Guardian (1,000 THETA), source-wallet account and no-split
  responses, with the current GCP reduced to the node holder.
- `captured-checkpoint.json.gz`: finalized checkpoint, voted block and historical Guardian pool,
  reduced to a representative subset of guardians (including withdrawn and active entries) showing
  that a newly staked holder is not eligible at an older voted checkpoint.
- `captured-wallet-receipt.json`: finalized coinbase payment to the source wallet, with outputs
  reduced to two entries. This does not establish which Guardian or Elite Edge node earned that
  payment.
- `captured-probe-0.1-staked.json`: 0.1.x collector output including finalized checkpoint inclusion,
  native source-wallet account, reward split and shared-wallet receipt evidence.
- `captured-theta-release.json`: upstream Guardian binary discovery
  (`https://mainnet-data.thetatoken.org/binary?os=linux&name=theta`), S3 `HEAD` headers (`ETag`,
  `Last-Modified`, `Content-Length`), and `version_number.txt`.

Synthetic malformed, stale and mismatched examples are generated in `tests/test_guardian.py`.

## Probe lines of this version

`probe-guardian-starting.json`, `probe-guardian-syncing.json` and `probe-guardian-staked.json`
are the lines this version of the probe prints: `nfleet type pack` holds the manifest to them
(every metric they send is declared). Each is printed by `tests/test_guardian.py` from the
captured RPC answers above (`starting` from no answer at all), and the test fails when the probe's
line no longer equals the file. To write them again after a change to the probe:

    GUARDIAN_WRITE_FIXTURES=1 python3 -B tests/test_guardian.py

The three `captured-probe-0.1-*.json` files are what versions 0.1.x printed (converted THETA and
TFUEL figures, Unix times as text). The tests use the staked one as the ledger of an older version
that Standard v2 must read on.

# EdgeCloud fixtures

## Captured

- `captured-empty-jobs-page.json`: pagination metadata and the empty jobs list projected from
  a real local `edgecloud.GetJobs` answer. The client reports `total: 0`, `max_page: -1`, page 0,
  `first: true` and `last: false`. All included values retain their native form; interval times
  and the reward sum are omitted. No account, machine or record identifiers are included.
- `captured-edgecloud-answers.json`: captured EdgeCloud local RPC responses
  (`edgecloud.GetStatus`, `edgecloud.GetJobs`, `edgecloud.GetDeployments`, `edgecloud.GetRewards`)
  and the body of Theta's `pending_reward_usd` answer, sanitized for publication. Wallet address,
  machine ID, job IDs and deployment IDs have been replaced consistently with made-up placeholders.
  The fixture preserves the wire shapes the probe reads: `reward_usd` as a decimal text of 3 or 6
  decimals (`"0.007"`, `"0.007000"`, `"4.911680"`; the same job differs between `recent_jobs` and
  `GetJobs`), a zero sum as the JSON number `0`, `price_hr` as a text of digits in 1/10,000 USD
  (`"1700"`), job times in RFC 3339 with milliseconds, deployment times as `YYYY-MM-DD HH:MM:SS` in
  UTC.
- `captured-probe-0.3-cordoned.json`: captured version 0.3 probe line (a cordoned node) with
  placeholder wallet, machine ID and balance. Kept for schema/value reference; not a line of this
  version.

- `discovery-worker.json`: the GPU operator's node-feature-discovery worker pod and the cluster's
  API service as `kubectl` gives them on a real node, cut to the fields the probe reads. The pod
  name suffix, uid, times and service address are made up. The failures replayed from it in
  `ProviderHealthTests` are synthetic.

Not captured: `theta.GetAccount`, the EENP stake lookup and Theta's two `community` endpoints.
The tests answer those in the shapes documented in `docs/theta-api.md`.

## Probe lines of this version

`probe-edgecloud-working.json`, `probe-edgecloud-held.json` and `probe-edgecloud-starting.json`
are the lines this version of the probe prints: `nfleet type pack` holds the manifest to them
(every metric they send is declared). Each is printed in `tests/test_edgecloud.py` from the
captured answers above, with the clock set, and the test fails when the probe would print another
line. After a change of the probe:

    EDGECLOUD_WRITE_FIXTURES=1 python3 -B tests/test_edgecloud.py

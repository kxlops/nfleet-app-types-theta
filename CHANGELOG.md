# Changelog

Every published version of a type in this repository, newest first. A published version is tagged
`<type>-v<version>` (for example `edgenode-v1.6.1`), and its GitHub Release carries the notes below
and the archive with its SHA-256. nfleet installs the same archive from the catalog.

This file is not part of any package, so editing it changes no type's version.

## edgecloud 0.6.16

- The configured GPU price (`resources.gpu.price`) is also set while Theta's status fails on its job
  history. Theta gives a node that registers anew its default price, and until now that price stayed
  until the status answered again.

## edgecloud 0.6.15

What the app reports while Theta's status fails:

- Status reporting says since when Theta has not answered, the same way on every node. A copy the
  recovery guard keeps no longer reads as "Delayed".
- The GPU rate is the price on the node's own label and no longer empty, so a difference from
  Theta's record shows. A warning says when the node does not ask the configured price.
- The monitor's `prolonged_unhealthy` is left out when only the status is missing.
- A history read that recorded something ends the count of failures in a row. One that found the
  node's RPC line taken is due again after a minute and not after five.

## edgecloud 0.6.14

- A status call that Theta leaves hanging no longer shows the app as degraded for a minute when the
  call before it was answered with a history 503. A second unanswered call in a row still degrades
  it, because a client that hangs on the node looks the same.

## edgecloud 0.6.13

- "History is busy" comes in spells of a few seconds. The same read is now asked again after 1, 2 and
  4 seconds, within the probe's time budget, and a busy answer never lengthens the five minutes
  between two syncs. In 0.6.12 all tries could fall into one spell, and the next sync then waited
  up to 30 minutes.
- When the read of the newest hour times out, the older gap is still read in its smaller windows.

## edgecloud 0.6.12

- A node is no longer degraded only because Theta's status answers with a history 503. When Theta
  had confirmed the node before, Kubernetes has it ready and the cluster's internal API answered
  from it in the last five minutes, the app stays ready with a warning. The checks only the status
  can answer are left out, not sent as passed. Any other status error still degrades.
- A real fault during such a 503 degrades the app as before, now raises an alert of its own, and is
  named first in the message.
- Without a live status, each jobs sync first reads the newest hour, so new jobs are recorded while
  an older gap is still being filled.
- A "history is busy" answer is asked again after a second, twice at most. A batch that read at least
  one window keeps its window size and the five-minute cadence when a later read fails. Before, one
  busy answer could hold catch-up at one-minute windows every 30 minutes.
- Jobs found later are listed at their own time. Their income is counted when they are recorded, so
  the day the gap is filled shows it.

## edgecloud 0.6.11

- Request the first jobs page with the client's one-based input. If it is partial, read
  the complete window at its reported size and verify the job IDs before committing it.
  Split oversized intervals. Deployment pagination stays zero-based.
- Space history requests and limit catch-up to eight completed windows per source when
  over a day behind. After three consecutive status failures ending in a history 503,
  wait five minutes before the next regular status request. Retain the failure while waiting.

## edgecloud 0.6.10

- Add an opt-in, time-limited comparison of local RPC calls. For 30 minutes the normal probe
  spaces history-busy and history-timeout 503 retries five minutes apart. Deferred probes
  keep the failure visible. Recovery, monitoring and health checks retain their schedules.

## edgecloud 0.6.9

- A failed status request can no longer look ready through recovery files or an old snapshot.
  Only a live answer or a verified success under 45 seconds old can pass RPC readiness.
  The app may show degraded while local workloads continue. Recovery actions are unchanged.
- Ignore expired node observations, expire market and stake data independently, and show
  original times for reused pending rewards and wallet balances. Withhold starvation warnings
  when incomplete history could hide paid work.

## edgecloud 0.6.8

- Accept the client's empty-history page with zero total, `max_page: -1`, page 0 and
  `first: true` even though `last` is false. The old final-page assumption rejected this native
  response and stalled catch-up. Incomplete and contradictory pages remain errors.
- A full valid capped batch can grow a previously reduced request window toward its source
  limit while catch-up continues. Pending gaps and prior failures remain visible until the
  affected scan completes; time, call and window caps remain in force.

## edgecloud 0.6.7

- History reads can run independently of a failed GetStatus when the local service and identity
  are known. Jobs start with one-hour request windows and deployments with one-day windows;
  failures and dense responses reduce the window instead of repeating a large scan.
- Completed windows advance coverage and survive a later failure or budget stop. A persisted
  scan cursor resumes unfinished work and preserves the normal day of recent-history overlap;
  record identities, original event times and ledger arithmetic remain unchanged.
- Each source has its own bounded retry delay and jitter. Batches share the remaining probe
  time, leave time for other collection, and are capped at 64 calls/windows per source. RPC
  timeouts include time waiting for the shared lock. Check mode performs no history sync.
- Diagnostics include the next attempt, request-window limit and unfinished scan interval.
  History recovery does not clear a failed status query or claim that the workload is healthy.

## edgecloud 0.6.6

- Jobs and deployment history now report independent full-sync attempts, last successes, safe
  errors and HTTP codes, failure counts, and each run's skip reason. Failed history fetches are
  retained through probe restarts instead of being silently discarded. Check runs, unavailable
  live status, budget skips and lock waits cannot become successes or clear prior failures.
- Earnings now shows history coverage beside the ledger figures. Recent records and totals are
  preserved when a historical fetch fails; they do not advance the recorded checkpoint. Coverage
  describes only the shown interval, with legacy checkpoints retained as stored evidence.
- Missing/malformed pages and an incomplete final page cannot advance coverage. Empty successful
  intervals can advance it. Request windows, retries, backoff, accounting, readiness and recovery
  are unchanged; bounded catch-up remains a separate change.

## edgecloud 0.6.5

- Added Status reporting to the app/type headline, app table and Overview: live answer, recent
  cache, delayed or unavailable. The detail explains the safe fetch error, the source being used
  and the last recorded probe success, beside the original status observation time and age.
- A recorded status-fetch failure remains a reporting warning even when fallback preserves local
  readiness. Cache hits, check runs and RPC lock waits cannot clear it. The next normal successful
  live fetch explicitly clears the warning; independent provider-fault reasons stay visible.
- Workload readiness, recovery actions, history synchronization and notification rules are unchanged.

## edgecloud 0.6.4

- Added status-fetch diagnostics beside the probe source: the last live attempt and success,
  consecutive failures, a safe error class and the HTTP code when known. Cache fallback no longer
  hides those outcomes from collected telemetry. Cache hits, check runs and RPC lock waits do not
  count as new attempts or clear a failed attempt.
- Status observation time and age retain the original live or SQLite observation. Recovery-file
  fallback reports an unknown original observation time rather than treating a refreshed file as
  a fresh answer. Attempt history survives probe restarts in the existing observation database.
- Diagnostic collection only: readiness, recovery, history synchronization and workload protection
  retain their existing behavior.

## edgecloud 0.6.3

- Earned income (`income.earned`) now uses the rise of the ledger's running total
  (`recorded_total_usd`) instead of event timestamps, so multi-day GPU rentals appear on the hours
  and days they accrue rather than piling onto start or end dates. Itemized `job_completed` events
  remain listed on the Earnings tab.
- Added `recorded_jobs_usd` ("Jobs earned") and `recorded_deployments_usd` ("Rental income") as
  parts of `recorded_total_usd` and placed them on the Earnings tab so inference jobs and GPU
  rentals are visible separately alongside `active_jobs` ("Scheduled workload pods", work
  protection unchanged).
- Tracked positive reward revisions (`reward_changed_at`) in `observations.sqlite3` so a running
  rental lasting over 48 hours with rising income counts as paid activity and no longer raises a
  false `work_starved` warning, while a frozen rental still warns after 48 hours and event
  timestamps are not moved.
- Reporting only. The image and the files read at container start are unchanged (live sync).

## edgecloud 0.6.2

- EdgeCloud client 0.1.32 (from 0.1.30). It rebuilds Theta's firewall chains when they are missing
  or empty; 0.1.30 could not and logged `Error moving THETA-...` again and again. Scripts, units and
  dependencies of the package are unchanged.
- The client is part of the image, so this update recreates the container.

## edgecloud 0.6.1

- The alert for a node the cluster cannot use now starts at the oldest known time of the fault. When
  the internal API check failed first and the discovery worker qualified later, the alert kept the
  time of the first failed check, although Kubernetes had the worker not ready for longer.
- The tunnel's "received nothing for" now says "at least": it is counted from the first sample.
- Reporting only. The image and the files read at container start are unchanged.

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

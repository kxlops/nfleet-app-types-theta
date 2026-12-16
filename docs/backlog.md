# nfleet App Types (Theta) Backlog

Local backlog for **`nfleet-app-types-theta`** (`edgenode`, `edgecloud`, `guardian`). Core controller, CLI, and App Type Standard items live in `kxlops/nfleet` (`docs/backlog.md`).

- **Horizon tags:** `[Now]` (active priority), `[Next]` (upcoming after `Now`), `[Later]` (queued). Remove items as they ship.

---

## `edgecloud`

- [ ] `[Next]` **Prevent perpetual `DEFERRED (work active)` on pooled `edgecloud` nodes during upgrades:** `edgecloud` currently maps `active_jobs` (the count of scheduled customer containers from `count_customer_containers()` in `types/edgecloud/runtime/probe.py`) directly to `standard: work.active`. When a node sits in an active pool, long-lived/standby customer pods remain scheduled even when no compute job is actually running, keeping `work.active > 0` indefinitely so `nfleet update app` waits forever unless the operator passes `--force`.
  - Inspect real pod metadata, container/process state, GPU utilization/memory, and job logs/telemetry on pooled nodes to identify a reliable signal that distinguishes genuinely running/interrupt-sensitive work from idle standby pool pods.
  - Decide whether to keep scheduled pod count as a separate display metric while driving `standard: work.active` (or a future standard update-safe signal) strictly from active compute work, and document/test the behaviour with captured fixtures.

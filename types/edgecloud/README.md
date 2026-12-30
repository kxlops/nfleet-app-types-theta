# Theta EdgeCloud Client (`edgecloud`) App Type

Self-contained `nfleet` App Type for running the **Theta EdgeCloud GPU & Kubernetes compute provider** inside an isolated systemd + containerd + kubelet Docker container.

> **Relationship to `edgenode` & Windows Edge Node:**
> On Windows, the single "Theta Edge Node" desktop app includes GPU support and spins up a hidden WSL2 virtual machine to run EdgeCloud GPU jobs. On Linux, Theta splits CPU and GPU workloads into two separate distributions:
> - **`edgenode` (`thetalabsorg/edgelauncher_mainnet`):** CPU-only Edge Node (`gpu.enabled: false`) for `edgecore`, `anycast`, CPU `edgeencoder`, and CPU `edgerenderer`.
> - **`edgecloud` (`thetaedgecloud/edgecloud-client`):** Dedicated NVIDIA GPU node (`gpu.enabled: true`) running the Kubernetes + NVIDIA GPU Operator stack natively in Docker alongside `edgecore` (providing the same wallet identity and EENP staking support).

All image build steps, provider recovery timers, onboarding automation, telemetry probes, and archive migration profiles live inside `types/edgecloud/` so nothing is installed directly on the host OS and version upgrades happen from one place.

## Status freshness diagnostics

The app reports two separate facts. **RPC readiness** says whether the EdgeCloud client
returned a usable status. **Provider state**, Kubernetes readiness and active workloads describe
the local node. When Theta's status fails, nfleet shows a warning or degraded depending on the
error and the node's own checks, as described below. The probe does not stop work or request a restart.

| Status reporting | Evidence | Can satisfy RPC readiness? |
| --- | --- | --- |
| Fresh | Live answer for the expected identity with all four check fields | Yes, subject to the checks themselves |
| Cached | Matching complete SQLite answer under 45 seconds old, within this container's uptime, matching the last successful normal probe time with no outstanding failure | Yes, with the original age displayed |
| Delayed | Failed fetch with an answer up to 180 seconds old, or a recorded failure still outstanding | No |
| Unavailable | No usable answer; the detail says when Theta last answered | No |

Only a successful normal live probe clears a recorded failure. A check run, history read,
lock wait or cache hit cannot clear it. SQLite stores attempts, successes, safe error classes,
known HTTP status and consecutive failures per wallet and machine. The Overview and Metrics
show the source and original observation age. A matching SQLite fallback up to 180 seconds old
can supply the last reported payload for inspection. Recovery and monitor files can contain
copied checks, so their original RPC time remains unknown, and they are a source only while the
ledger holds no answer at all. Neither fallback supplies current RPC checks. While the status fails,
`price_hr` is the node's own label `price-hr`. When it differs from the configured price, that one is set
in the runs whose status call ended in a history 503, on a node Theta has accepted before (0.6.16).
`price_warning` names both prices while the label shows another one. The label is read up to 180 seconds
late, so the warning can appear for a run or two after the price was set. The monitor's
`prolonged_unhealthy` is left out while the status is all it misses. An explicit identity conflict also blocks history reads.

Kubernetes uses the newer eligible node observation from recovery or monitor within 180 seconds,
with direct node reads when needed. Future and expired samples are ignored. Market listing and
node spec expire separately after five minutes, with a one-minute pool recheck while off pool
and without a dedicated deployment. Missing evidence leaves the corresponding state unknown.
A balance refresh cannot renew staking status. Reused balances and pending rewards show their
original observation times. Gaps that could hide paid activity suppress the 48-hour starvation
warning and leave that condition unknown until coverage or a recent payment settles it.

Workspace owners can also read the warning through the local `nfleet --local-owner status -v`
route, without remote controller/token flags or `NFLEET_CONTROLLER`, `NFLEET_API_TOKEN`, or
`NFLEET_API_TOKEN_FILE` environment settings. Remote `status -v` and
`status --json` currently use a compact inventory response that omits these diagnostic details;
use the authorized app Overview or Metrics view, or the local owner's verbose route, for the
explanation. This is a generic CLI presentation limitation, separate from source collection.

Theta's status also asks for the node's recent jobs, and answers 503 when that part is busy or
times out. Since 0.6.12 this alone does not degrade the app: it stays ready with a warning while
all of these hold.

- The last attempt, at most 15 minutes ago, ended in a history-busy or history-timeout 503. One call
  that got no answer in our own eight seconds is judged by the attempt before it; a second in a row
  degrades the app, because a client that hangs on the node looks the same. So does a run right after
  the first that cannot make its call because the recovery timer holds the RPC lock.
- The last status Theta gave for this wallet and machine had all four checks complete, at any age.
- Kubernetes has the node ready with a GPU, the cluster's internal API answered from it within
  five minutes, and the provider checks (3.7) report no fault. The startup grace has passed.

The checks only the status can answer (RPC, connection, GPU detected and verified, network test)
are then left out of the sample, and **EdgeCloud RPC** stays No. Every condition in `degraded_when`
still degrades the app, and its reason comes first in the warning. So does a stopped service, a node
Kubernetes does not have ready, or no GPU to give out. An on-demand check judges its own
failure first. It is not stored, so it cannot clear one: right after an unanswered call it can say not ready
while the app is.

After three consecutive failed normal status requests, a latest history-busy or
history-timeout 503 defers the next normal status attempt until five minutes after
the previous attempt. This can delay detection of recovery. The probe continues local
health checks and independent history reads. A deferred sample has no new latency,
retains the failure and its RPC state stays unverified. A normal live success restores
the usual cadence. Recovery and monitor timers retain their own independent checks.

### Optional polling comparison

Inside one running container, create a private directory with
`install -d -m 700 /run/edgecloud-status-trial` and start a comparison with
`date +%s > /run/edgecloud-status-trial/start`. The marker is optional.
Allow one minute for the probe to instrument the running monitor and recovery script copies.
Measure five minutes with the normal policy, 30 minutes with reduced retries even on a
first history 503, then five minutes with the normal policy. After a history busy or timeout HTTP 503, only the normal probe waits
until five minutes since its last status attempt. A normal live success restores the usual
cadence immediately. Skips preserve the error and readiness rules and report null latency.
The probe still collects local health and history. Recovery, monitor and Docker checks
continue on schedule. A recovery or monitor answer cannot clear the probe's failure.

The temporary `calls` file in that directory records one line per completed local RPC call
or lock failure with Unix start milliseconds, caller, outcome and elapsed milliseconds
including the lock wait. Exclude `lock_busy` and `unsent` from request counts. Count
`jobs`, `deployments` and `price` separately from status callers. An `answer` describes a
response before readiness validation. This file cannot count the client's own upstream
retries. Check both timer copies for `trial_status` before interpreting a zero count.
The next probe after expiry or removal of the start file restores the original script
copies. The timer instrumentation also expires independently at minute 41. Results stay
in the container's temporary filesystem until removed or the container stops.

### History coverage

Earnings has a **History coverage** section for jobs and deployments separately; every diagnostic
is also on Metrics. Each stream retains its last full-sync attempt, last successful read, safe
error class/HTTP code and consecutive failures in the existing observation database. The current
run reports whether it synced, was not due, lacked live status, ran out of budget, waited for the
RPC lock or was a check run. Skips neither count as attempts nor clear a recorded failure.

The shown interval is the checkpoint as stored: older checkpoints are retained, not retroactively
reverified, and data outside that interval is not certified. A current interval means its end is
within the normal five-minute sync cadence with no outstanding full-sync failure; it does not
assert complete all-time history. A missing checkpoint is unknown. A stale interval or failed
sync is incomplete. Recent records and ledger totals remain available through a history failure,
but receiving recent records cannot move the checkpoint or prove that an older gap is filled.

New checkpoint advances require well-formed pages and the stated count of distinct records;
a missing or incomplete final page is an error, while a valid empty interval can advance coverage.
The client's zero-page form (`total: 0`, `max_page: -1`, page 0, `first: true`, `last: false`)
is also a complete empty answer. It is distinct from an empty page in an unfinished nonzero scan.
History coverage gates the starvation warning independently of RPC readiness.

Since 0.6.7, history reads can run when GetStatus fails if the local service is active and its
identity is known. Jobs use request windows of at most one hour; deployments use at most one day.
An overly dense window, or one that fails other than busy, shrinks, while successful windows are committed separately.
The next unfinished window and its fixed target survive probe restarts and budget stops. Normal
refresh still rereads a day of history, in bounded pieces, without moving a coverage watermark
backwards. A new ledger starts at the earliest known record or the preceding day; it does not
infer or certify unknown all-time history.

The jobs client can return page zero for several requested page numbers. Request RPC
page 1 (upstream page 0). For a partial first page of 25 jobs, request the same interval
once at its reported total, up to 200 jobs. Require the original IDs to be present, the
same total, a final page, matching interval when echoed, and that many distinct IDs.
A larger or truncated interval shrinks. At the minimum window, unresolved capacity
remains an explicit error. Deployments continue to use zero-based pagination.

History request starts are spaced by at least half a second within the probe. When
coverage is over a day behind, each source stops after eight complete windows per run
to limit catch-up traffic. A pacing stop retains the cursor and window size.
A busy answer is an immediate refusal, in spells of a few seconds: the read is asked again after 1,
2 and 4 seconds when at least two seconds would be left for it. Refusals never slow down the next
batch, and do not count towards the back-off of a later failure of another kind.
Each source has independent retry timing: normal attempts are five minutes apart. A batch that finds the
RPC lock taken before it read anything is due again at the next run. A batch that
fails otherwise before it completes a window backs off with jitter up to 30 minutes; one that completed a
window keeps the cadence, and its size unless the time budget ran out. While the status gives no recent jobs, each jobs batch first
reads the newest hour, also when its window is reduced, without moving coverage. When that read times out
or has too many jobs, the coverage windows are still read and the batch reports the failure. Batches are capped at 64 calls and completed windows per
source, share the remaining probe budget, and reserve four seconds for other work. RPC timeout
includes lock wait. Due history runs before optional market/pending lookups so those cannot
indefinitely starve catch-up. Skipped market checks are unknown. Pending rewards can be held
with their last observation time. Metrics includes next-attempt time, current window size and the unfinished scan interval.
A full valid batch that reaches its cap can double a reduced window toward the source limit;
it ends the count of earlier
failures and leaves the gap open, and budget-stopped batches do not grow windows.
No history work runs in check mode, and a successful history read cannot clear a GetStatus failure.

---

## 1. Packaging an Existing EdgeCloud Node into a `.zip` Archive

When migrating an existing EdgeCloud node (either installed natively on Linux or running inside a custom Docker container) into `nfleet`, create a single `.zip` archive preserving the standard Linux root-relative (`/`-relative) paths.

> **Important — Stop the Node Before Zipping:**
> Always stop the running EdgeCloud / `kubelet` instance before creating the archive and leave it stopped after migrating:
> 1. **Consistent State:** Ensures `kubelet` client certificates (`pki/kubelet-client-current.pem`), `cpu_manager_state`, and `memory_manager_state` are flushed cleanly.
> 2. **No Split-Brain / Duplicate Node Lease:** An EdgeCloud node is uniquely identified by its wallet key (`/root/.edgecloud/key/encrypted/*`), Kubernetes node certificate (`/var/lib/kubelet/pki/*`), and `/etc/machine-id`. Running two copies simultaneously will cause Kubernetes lease conflicts and Kilo WireGuard tunnel flapping.

### Required & Optional OS Paths Inside the `.zip`

The converter profile (`tools/profiles/edgecloud-docker-local.yaml`) expects paths relative to `/` (no leading slash):

| Path in `.zip` | Required | Purpose |
| :--- | :---: | :--- |
| `root/.edgecloud/**` | **Yes** | Encrypted Ethereum v3 keystore (`key/encrypted/<address>`), `config.yaml`, `public_key`, `authentication_signature`, `kubeadm_join_config.yaml`, `00-kubelet.conf` |
| `root/.kube/config` | Optional | Local `kubectl` config (usually symlinked or copied from `/etc/kubernetes/kubelet.conf`) |
| `usr/local/sbin/edgecloud-service-script.sh` | Optional | EdgeCloud daemon startup script containing the node password (`-password=...`) |
| `etc/containerd/config.toml` | Optional | Containerd configuration |
| `etc/machine-id` | Recommended | 32-hex Linux machine ID bound to the Kubernetes node identity |
| `etc/kubernetes/**` | Recommended | `kubelet.conf`, `pki/ca.crt`, `node-feature-discovery/`, `manifests/` |
| `etc/cni/net.d/**` | Recommended | `10-kilo.conflist` and `.kubernetes-cni-keep` |
| `var/lib/kubelet/{config.yaml,kubeadm-flags.env,cpu_manager_state,memory_manager_state,pki/**}` | Recommended | Kubelet node configuration, flags, and client TLS certificates (`pki/`). *(Exclude ephemeral runtime dirs: `pods/`, `plugins/`, `plugins_registry/`, `pod-resources/`, `device-plugins/`)* |
| `var/lib/edgecloud-experiment/observations.sqlite3` | Optional | Historical GPU job/deployment observation SQLite DB |

---

### Option A: Zipping from a Native Linux OS Installation

Run as `root` (or with `sudo`) on the source machine:

```bash
# 1. Stop EdgeCloud and kubelet services so state is clean and the old node goes offline
sudo systemctl stop edgecloud.service kubelet.service

# 2. Package only the persistent identity, Kubernetes PKI, and CNI configuration
#    (-y preserves symlinks such as kubelet-client-current.pem)
cd /
sudo zip -r -y ~/edgecloud-os-backup.zip \
  root/.edgecloud \
  root/.kube/config \
  usr/local/sbin/edgecloud-service-script.sh \
  etc/containerd/config.toml \
  etc/machine-id \
  etc/kubernetes \
  etc/cni/net.d \
  var/lib/kubelet/config.yaml \
  var/lib/kubelet/kubeadm-flags.env \
  var/lib/kubelet/cpu_manager_state \
  var/lib/kubelet/memory_manager_state \
  var/lib/kubelet/pki
```

---

### Option B: Zipping from a Containerized EdgeCloud Instance (`docker cp`)

If the node was running in a standalone Docker container (for example `edgecloud-client`):

```bash
CONTAINER="edgecloud-client"
ZIP_OUT="$PWD/imports/edgecloud-os-backup.zip"

# 1. Stop the container gracefully
docker stop -t 60 "$CONTAINER"

# 2. Stage the OS-relative paths from the stopped container
STAGE_DIR=$(mktemp -d /tmp/edgecloud-os-stage.XXXXXX)
mkdir -p \
  "$STAGE_DIR/root/.kube" \
  "$STAGE_DIR/usr/local/sbin" \
  "$STAGE_DIR/etc/containerd" \
  "$STAGE_DIR/etc/kubernetes" \
  "$STAGE_DIR/etc/cni/net.d" \
  "$STAGE_DIR/var/lib/kubelet" \
  "$STAGE_DIR/var/lib/edgecloud-experiment/recovery"

docker cp "$CONTAINER:/root/.edgecloud" "$STAGE_DIR/root/.edgecloud"
docker cp "$CONTAINER:/root/.kube/config" "$STAGE_DIR/root/.kube/config" 2>/dev/null || true
docker cp "$CONTAINER:/usr/local/sbin/edgecloud-service-script.sh" "$STAGE_DIR/usr/local/sbin/edgecloud-service-script.sh" 2>/dev/null || true
docker cp "$CONTAINER:/etc/containerd/config.toml" "$STAGE_DIR/etc/containerd/config.toml" 2>/dev/null || true
docker cp "$CONTAINER:/etc/machine-id" "$STAGE_DIR/etc/machine-id" 2>/dev/null || true
docker cp "$CONTAINER:/etc/kubernetes/." "$STAGE_DIR/etc/kubernetes/" 2>/dev/null || true
docker cp "$CONTAINER:/etc/cni/net.d/." "$STAGE_DIR/etc/cni/net.d/" 2>/dev/null || true

for item in config.yaml kubeadm-flags.env cpu_manager_state memory_manager_state pki; do
  docker cp "$CONTAINER:/var/lib/kubelet/$item" "$STAGE_DIR/var/lib/kubelet/$item" 2>/dev/null || true
done

# Optional: include recovery state and historical observations.sqlite3 if present
docker cp "$CONTAINER:/var/lib/edgecloud-experiment/machine-id" "$STAGE_DIR/var/lib/edgecloud-experiment/machine-id" 2>/dev/null || true
docker cp "$CONTAINER:/var/lib/edgecloud-experiment/recovery/." "$STAGE_DIR/var/lib/edgecloud-experiment/recovery/" 2>/dev/null || true

# 3. Create the self-contained OS-layout .zip archive (preserving symlinks with -y)
mkdir -p "$(dirname "$ZIP_OUT")"
(cd "$STAGE_DIR" && zip -r -y "$ZIP_OUT" root usr etc var)
rm -rf "$STAGE_DIR"
```

---

## 2. Importing vs. Converting the `.zip` Archive

The resulting `.zip` archive is **100% self-contained** — no external files or `--password` flags are required if `usr/local/sbin/edgecloud-service-script.sh` or `root/.edgecloud/experiment-service-script.sh` is present in the archive (or you can pass `--password '<password>'` explicitly).

You **do not** need to run `convert` before `import` — `nfleet app import` automatically runs the converter under the hood when given an external `.zip` archive.

| Workflow | Command | What It Does | Result State |
| :--- | :--- | :--- | :--- |
| **Import Directly to a Host (Recommended)** | `nfleet app import <zip> --host <host> --execute` | Auto-converts the OS `.zip` in memory, checks host capacity & split-brain safety, and streams the app data over SSH onto `<host>` (`/var/lib/nfleet/apps/<app-id>`). Add `--start` to also build the Docker image and start the container right away. | `STOPPED` on `<host>` (or `STARTING` with `--start`) |
| **Convert Only (Stage Offline as Backup)** | `nfleet type tool edgecloud:convert <zip> --execute` | Runs **locally only** (no SSH / no host required). Repackages the OS `.zip` into a native `nfleet` backup (`backups/<app-id>/<timestamp>-<app-id>.tar.gz`) and registers `apps/<app-id>/app.yaml` without assigning a host yet. | `ARCHIVED` (`host: -`), ready for `nfleet app restore` later |

### Option 1: One-Step Import Directly onto a Host
```bash
# Dry-run verification (no changes made)
nfleet app import imports/edgecloud-os-backup.zip --host <host>

# Import onto host (leaves container STOPPED on host until you run nfleet app start)
nfleet app import imports/edgecloud-os-backup.zip --host <host> --execute

# Or import + build image + start immediately in one command
nfleet app import imports/edgecloud-os-backup.zip --host <host> --start --execute
```

### Option 2: Two-Step Convert Offline (`ARCHIVED`), Then Restore Later
```bash
# 1. Convert external OS .zip into backups/<app-id>/<timestamp>-<app-id>.tar.gz (no host needed yet)
nfleet type tool edgecloud:convert imports/edgecloud-os-backup.zip --execute

# 2. Deploy/restore the archived app onto a host when ready
nfleet app restore <app-id> --host <host> --start --execute
```

### What `nfleet` Automates on Import & Boot
- **Wallet Identity Derivation:** Extracts the Ethereum v3 keystore from `root/.edgecloud/key/encrypted/<address>` (preserving its exact case-sensitive filename) and derives the persistent `app_key` (`0xXXXXXX-XX`).
- **Node Password Extraction:** Reads `-password=...` from `usr/local/sbin/edgecloud-service-script.sh` (or `root/.edgecloud/experiment-service-script.sh`) into `.nfleet/secrets/node_password` (`chmod 0600`).
- **Container Bridge IP & Hostname Reconciliation:** When starting inside a new Docker container (`build/boot.sh`), automatically updates `--node-ip` and `--hostname-override` in `/var/lib/kubelet/kubeadm-flags.env` and `/root/.edgecloud/kubeadm_join_config.yaml`, repairs the `/var/lib/kubelet/pki/kubelet-client-current.pem` symlink if needed, and preserves `/etc/machine-id`.
- **SQLite Observation History Migration:** `edgecloud:convert` migrates an imported `observations.sqlite3` once, while converting the archive (`migrate_observations_db` in `tools/convert.py`): `records` is rebuilt without the legacy `payload`/`observed`/`revision`/`priority` columns, deployments are re-keyed as `id@start`, `record_revisions` is dropped and the newest `snapshots` rows seed the status/pending tables. All jobs, deployments and emitted-event markers are kept. The probe and recovery assume the current schema.

---

## 3. Architecture & Runtime Internals (Lessons Learned)

The `edgecloud` App Type runs an isolated `systemd` (`PID 1`) + `containerd` + `kubelet` + Kilo WireGuard CNI + NVIDIA GPU Operator + Theta `edgecloud` provider stack inside a single Docker container with the NVIDIA GPU attached via Docker CDI (`driver: cdi`, `nvidia.com/gpu=<id>`).

### 3.1 Host Data Directory Layout & Backup Scope (`/var/lib/nfleet/apps/<app-id>/data`)

| Host Subdirectory | Container Mount | Backed Up (`nfleet app backup`) | Purpose |
| :--- | :--- | :---: | :--- |
| `identity/.edgecloud` | `/root/.edgecloud` | **Yes** | Wallet keystore (`key/encrypted/*`), `config.yaml`, `kubeadm_join_config.yaml`, `experiment-service-script.sh` |
| `identity/.kube` | `/root/.kube` | **Yes** | Local `kubectl` config (`kubelet.conf`) |
| `machine/` | `/var/lib/edgecloud-experiment` (selected files) | **Yes** | Persistent `machine-id` (bind-mounted to `/etc/machine-id`) and `observations.sqlite3` |
| `kubernetes/` | `/etc/kubernetes` | **Yes** | `kubelet.conf`, `pki/ca.crt`, `manifests/`, `node-feature-discovery/` |
| `kubelet/` | `/var/lib/kubelet` | **Yes** *(excludes `pods/`, `plugins/`)* | `config.yaml`, `kubeadm-flags.env`, `pki/kubelet-client-current.pem`, CPU/memory manager state |
| `cni/` | `/etc/cni/net.d` | **Yes** | `10-kilo.conflist` and `.kubernetes-cni-keep` |
| `.nfleet/secrets/` | `/run/nfleet/secrets` (`ro`) | **Yes** | `node_password` (`0600`) |
| `runtime/` | `/var/lib/containerd` | **No** *(~20–40 GiB cache)* | Inner `containerd` image store and pod sandboxes. Keeping `data/runtime` on disk lets restarts and in-place re-imports reach `RUNNING` in ~20–30s; on a fresh host with an empty `runtime/`, `kubelet` automatically re-pulls `kube-system` and `gpu-operator` images in ~2–5 minutes. |

Because `edgecloud` runs as `root` (`uid: 0, gid: 0`) inside the container, `nfleet` skips recursive `chown -R` over `/var/lib/nfleet/apps/<app-id>/data` during deploys and updates so it never walks `/var/lib/containerd` overlayfs layers.

### 3.2 Kubelet CPU, RAM & Ephemeral Storage Reservation Math (`build/kubelet-limits.sh`)

Inside a container, `kubelet` still reads host-wide `/proc/cpuinfo`, `/proc/meminfo`, and filesystem capacity (`df -Pk /var/lib/containerd`). To make Kubernetes advertise only the container's allocated budget, `experiment-kubelet-limits.service` runs before `kubelet` on every boot and writes `KUBELET_EXTRA_ARGS` to `/etc/default/kubelet`:

1. **[done]** **CPU & RAM Overhead Reservation:**
   - Reserves `1 CPU` and `1 GiB` (`1048576 KiB`) inside the container budget for Kubernetes/system daemons.
   - Example: An `8 CPU / 16 GiB` container reserves `host_cpus - 7` CPUs and `host_mem_kib - 15 GiB` in `--kube-reserved`, advertising **`7` allocatable CPUs** and **`15260Mi` allocatable RAM** to Theta EdgeCloud.
2. **[done (agent side)]** **Ephemeral Storage & the 10% Kubelet Eviction Threshold:**
   - Kubernetes `kubelet` automatically adds its default `nodefs.available<10%` eviction threshold (`eviction_kib = (disk_total + 9) / 10`) on top of `--kube-reserved=ephemeral-storage`.
   - On large host disks (e.g., a 1.86 TiB NVMe where `10%` is `~186 GiB`), setting `ephemeral_storage_gib` to `100 GiB` (`disk_reserve = disk_total - 100 GiB`) causes `disk_reserve + eviction_kib > disk_total`, which crashes `kubelet` on startup with `invalid capacity 0 on image filesystem: Expected capacity >= reservation`.
   - `ephemeral_storage_gib` therefore defaults to **`256` GiB**, and `kubelet-limits.sh` explicitly clamps `disk_reserve` against `disk_total - eviction_kib - 1 GiB` so `kubelet` can never overflow disk capacity on any host disk size.

### 3.3 First-Boot & Container Recreate Self-Healing (`build/boot.sh`, `build/dns.sh`, `build/runc-wrapper.sh`)

Before handing `PID 1` over to `exec /sbin/init`, `build/boot.sh` performs several critical container adaptations:
- **`/run/systemd` Permissions (`0755`):** `boot.sh` runs with `umask 077` while staging credentials; it explicitly `chmod 0755 /run/systemd /run/systemd/resolve` on the fresh `/run` `tmpfs` mount so unprivileged system services (`dbus.service` running as `messagebus`, `containerd`, etc.) are never blocked with `Permission denied` on `/run/systemd/private`.
- **Empty Directory Restoration:** Ensures `/etc/kubernetes/manifests` and `/etc/kubernetes/node-feature-discovery/features.d` exist even if omitted when extracting `.zip`/`.tar.gz` archives.
- **Bridge IP & Certificate Reconciliation:** Detects the container's current `eth0` IP (`hostname -I`) and updates `--node-ip` and `--hostname-override` in `/var/lib/kubelet/kubeadm-flags.env` and `/root/.edgecloud/kubeadm_join_config.yaml`, and repairs `/var/lib/kubelet/pki/kubelet-client-current.pem` if its target symlink broke during archive extraction.
- **Removing Legacy Drop-Ins:** Deletes any stale `/etc/systemd/system/kubelet.service.d/20-experiment-limits.conf` so `/etc/default/kubelet` is the single source of truth for `KUBELET_EXTRA_ARGS`.
- **`kube-proxy` Conntrack Wrapper (`build/runc-wrapper.sh`):** Intercepts inner `runc` container creation for `kube-proxy`, copies `/var/lib/kube-proxy/config.conf` to `/run/edgecloud-kube-proxy/config.conf` with `conntrack.maxPerCore: 0` and `min: 0`, and rewrites the OCI mount in `config.json` so `kube-proxy` never crashes attempting to modify host netfilter sysctls inside Docker.

### 3.4 Autonomous Recovery & PodCIDR / NFD Sandbox Healing (`build/recovery.sh`)

`experiment-recovery.timer` runs `/usr/local/sbin/experiment-recovery` once per minute:
- **Customer Workload Protection:** Filters `crictl ps` + `crictl pods` to count active customer jobs while ignoring platform work, defined once in `runtime/workloads.json` (namespaces `kube-system`, `gpu-operator`, `monitoring`; `community` pods and containers named `iperf3*`, `wsllabeler*`, `gpu-benchmark*`) and read by `probe.py`, `recovery.sh` and `monitor.sh`. Whenever a customer deployment (`ondemand/*`, etc.) is running, recovery records `reason: "active_workload"` and never restarts services; if the rules file cannot be read it records `runtime_unknown`, never idle.
- **Stale NFD Worker CNI Subnet Healing:** When Theta's control plane assigns or updates `node.spec.podCIDR` (for example `198.51.100.0/24`), an older `nfd-worker` pod sandbox left over from a previous subnet (for example `203.0.113.2`) cannot reach the control plane and stops refreshing `feature.node.kubernetes.io/*` labels, which in turn causes the GPU Operator to tear down `nvidia-device-plugin` (`nvidia.com/gpu: 0`). `recovery.sh` compares `node.spec.podCIDR` against the `nfd-worker` sandbox IP and stops the stale sandbox automatically so `kubelet` recreates it on the current CNI bridge.
- **Bounded Escalation:** Only restarts `edgecloud.service` / `kubelet.service` after 5 consecutive minutes of missing registration/readiness when idle, capped at 4 restarts per rolling 24-hour window.
- **Failed-unit repair (0.1.37):** a unit in systemd state `failed` (edgecloud.service after `StartLimitBurst=3` in 10 min) is `reset-failed` + restarted under the same budget/cooldown (`reason: service_failed`, `action: restart_failed_service`). Before 0.1.37 it was reported as `intentionally_stopped` forever while the Docker healthcheck trusted the fresh status file. `inactive` still means intentionally stopped; `activating` is reported as `service_restarting`.
- **Uncordon after restart:** when `machine/recovery/cordoned-by-shutdown` exists (written by `experiment-shutdown`, see 5.3) and the node is Ready but `spec.unschedulable` is true, recovery runs `kubectl uncordon`, removes the marker and reports `action: uncordon_after_restart`. No repair budget is used. It never lifts a cordon set by Theta or an operator, and skips while the container itself is stopping (`systemctl is-system-running` = `stopping`).
- **Uncordon at boot:** `edgecloud-uncordon.service` (`build/uncordon.sh`, `After=kubelet`) runs once per boot: when the marker exists it polls the node every 2 s and uncordons the moment Ready is True (typically 10–20 s after boot), writing `machine/recovery/last-uncordon.json` (`at`, `cordoned_seconds`, `seconds_after_boot`, `by`). Recovery keeps the same logic as a fallback (`by: recovery`) and writes the same record.
- **Bounded `status.json` emit (0.1.37):** only the handful of Node/GetStatus fields the file needs are passed to `jq`; the raw documents used to go through `--argjson` and could exceed `MAX_ARG_STRLEN`, which aborted `emit` under `set -e` and left `status.json` stale.

### 3.5 Telemetry Probe, Upstream APIs & Slow RPC Handling (`runtime/probe.py`)

The probe, recovery timer and monitor share the local client's RPC lock. A slow upstream
history request can hold up other callers. A lock wait indicates local contention and is
recorded separately from a failed live request. Staggered timers and snapshot reuse reduce
overlap without guaranteeing one request per minute. The status freshness rules above govern
nfleet readiness independently of Docker's healthcheck and the service recovery policy.

- **Monitor state (`monitor/state.json`):** `monitor.sh` reads only its current schema `{streak, last_snapshot, last_sample, workloads}`. Any other file raises `monitor_state_invalid` and is kept for inspection; delete it and the next run starts a fresh one.
- **Cloudflare-Protected Theta REST APIs (`User-Agent: nfleet-probe/2.0`):** Queries pending USD rewards (`api.thetaedgecloud.com/rewardCommunityNodes/pending_reward_usd/<wallet>/<machine_id>`, cached for `120s` only on fresh HTTP responses), wallet TFUEL/THETA balance (`theta-bridge-wallet-partner.thetatoken.org/rpc`), and EENP staking status (`explorer-api.thetatoken.org/api/stake/haseenpstake/<wallet>`, reading `body.hasEenpStake`) with an explicit `User-Agent` header.
- **Pod-Level Active Workload Counting:** `count_customer_containers()` deduplicates running non-platform containers by Kubernetes pod identity (`io.kubernetes.pod.uid` or `namespace/pod.name`), so customer deployments with helper/init containers (such as `ensure-ssh-permissions`) are counted accurately as a single active pod (`active_jobs`).
- **GPU Hourly Rate Reconciliation (`resources.gpu.price`):** Theta EdgeCloud automatically assigns a default hourly rental rate based on the detected GPU model (`onthetaedgecloud.com/price-hr`, in `1/10,000 USD` units where `2000` = `$0.20/hr`). In `apps/<id>/app.yaml`, `settings.resources.gpu.price` is materialized and defaults to `null` (preserving EdgeCloud's card-assigned rate). When set to a USD/hr number (e.g. `price: 0.20`, matching `edgecloud set --price 0.20`), `probe.py` converts it to `int(round(price * 10000))` and reconciles any drift via `edgecloud.SetPrice` once the node is connected and `/etc/kubernetes/kubelet.conf` is present.
- **Node scheduling & control-plane metrics (0.3.2):** the probe reads taints and pressure conditions from the fresh monitor sample (or from `kubectl get node` when it falls back to it) and reports:
  - `cordoned_since` and `cordoned_hours`, taken from the `node.kubernetes.io/unschedulable` taint's `timeAdded`.
  - `node_taints` (`key:effect`, ...), `node_pressure` (the `*Pressure` conditions that are True) and `node_under_pressure`.
  - `control_plane_ok`, `control_plane_latency_ms` and `dns_latency_ms` from the monitor's HTTPS/DNS checks against the control plane.
  - `monitor_alerts`.

  `schedulable` is the first column of the Clients table. It is authoritative; the taint list only supplies `cordoned_since`, because the monitor sample can lag a just-lifted cordon by a minute (0.3.3).
- **Eviction churn is DEGRADED (0.3.9):** `evicted_pods_30m` counts customer pods with `status.reason: Evicted` on this node in the last 30 minutes; three or more set `pod_eviction_churn`, name the `evicting_workload` (ReplicaSet) and the `last_eviction_reason`, mark the node DEGRADED and emit one `pod_eviction_churn` event per episode (plus `pod_eviction_churn_cleared`). `restart_cordon_seconds` / `last_restart_uncordon_at` and the `node_uncordoned_after_restart` event come from `last-uncordon.json` (3.4), so every restart's cordon window is visible in the dashboard's event list.
- **No paid work is a warning (0.3.4; active rental accrual 0.6.3):** `work_starved` (workload pods scheduled but no completed paid job or positive rental reward revision for 48h) no longer marks the node DEGRADED. Demand comes from Theta, not the node, so the probe only adds a `probe_warning` and nfleet shows the app as **WARNING** while nothing else is wrong. A running rental whose reward keeps increasing updates `reward_changed_at` without moving its event timestamp, so multi-day rentals do not trigger a false warning.
- **DEGRADED rules (0.3.2):** a connected node turns **DEGRADED**, and `probe_warning` says why, when it is cordoned (`schedulable: false`), under Memory/Disk/PID pressure (`node_under_pressure`), cannot reach the control plane (`control_plane_ok: false`), or kubelet keeps evicting customer pods (`pod_eviction_churn`, 0.3.9). The same applies to GPU contention, as before. `schedulable` used to be a connecting check, but any failing check pins nfleet at CONNECTING, so a cordoned node never showed as degraded. Right after a recreate the node shows DEGRADED for a minute or two, until recovery uncordons it.
- **Non-Consuming Readiness Checks (`NFLEET_PROBE_MODE=check`):** One-shot readiness probes executed by `nfleet` CLI lifecycle commands (`deploy`, `start`, `move`, `backup`) pass `NFLEET_PROBE_MODE=check`, skipping `claim_unemitted_events()` so CLI checks never consume `job_completed` outbox events before `nfleet-node` collects them.

### 3.6 Observation Store, Multi-Segment Deployments & RPC History Sync (`runtime/observation_store.py`, `runtime/observation_sync.py`)

`observations.sqlite3` (`/var/lib/edgecloud-experiment/observations.sqlite3`) maintains a deduplicated local ledger of all GPU jobs, on-demand/dedicated deployments, and daily reward summaries:
- **Composite Deployment Segment Keys (`<resourceId>@<start_at>`):** Theta EdgeCloud reuses the same deployment `resourceId` across multiple billing segments (`edgecloud.GetDeployments` and `edgecloud.GetStatus.current_deployments`). `observation_store.py` keys `deployments` by `<resourceId>@<start_at>` so new billing segments never overwrite prior segments' historical `usd_amount`, and automatically migrates legacy single-key deployment rows on startup.
- **ISO-8601 UTC Timestamp Normalization:** Normalizes space-separated RPC timestamps (`YYYY-MM-DD HH:MM:SS` → `YYYY-MM-DDTHH:MM:SSZ`) across both `GetStatus` (`start_time`/`end_time`) and `GetDeployments` (`startTime`/`stopTime`), and ignores zero sentinel timestamps (`0001-01-01 00:00:00`) on active deployments so ongoing workloads sort and bucket by their true `start_at` window.
- **30-Day RPC Window Cap & Incremental Checkpoints:** Theta's `edgecloud.GetJobs`, `edgecloud.GetDeployments`, and `edgecloud.GetRewards` RPCs reject time ranges $\ge 31$ days (`time range must be less than 31 days`). `observation_sync.py` caps all RPC queries to `MAX_RPC_SPAN = 30 days`, runs incremental background syncs every `300s` (`RECORD_SYNC_TTL_SECONDS`) with a `3600s` overlap window, and seeds initial `sync_checkpoints` from existing `records` when migrating a populated `observations.sqlite3`.
- **Revision-Aware Event Emission (`payload_sha256`):** `nfleet_emitted_events` tracks `payload_sha256` per record. When an active deployment accrues additional `reward_usd` or transitions to a completed `end_time`, `claim_unemitted_events()` re-emits the updated `job_completed` event with the same top-level `"id"`, and controller ingestion (`IngestTelemetryBatch` / `ComputeAppEarningsSummaries`) updates the existing `(app_id, id)` row in place without double-counting rewards across `Earned (24h)`, `Earned · 7d`, and `Earned (month)`.

### 3.7 Can the Cluster Use This Node? (`runtime/provider_health.py`)

A node can be registered, Ready, listed and pass every recovery check while Theta's cluster cannot use it: the GPU operator's node-feature-discovery worker fails without end, or the cluster tunnel no longer carries traffic although the public control plane answers. The probe reports this and repairs nothing.

- **One sample a minute, two parts:** the discovery worker (from the pod list the probe reads anyway) and one `GET /version` to the cluster's own API service. The service's address is read from the cluster (`default/kubernetes`, kept for an hour, never a public address), the answer is verified with the cluster's CA, and no credentials are sent. The request runs beside the `GetStatus` call, so a timeout takes none of the probe's 24 seconds.
- **A fault that lasts makes the app DEGRADED** (`provider_state: impaired`): 3 new restarts or 3 failed replacements in 15 minutes, 5 minutes not ready, or 3 failed API checks in a row over at least 2 minutes. It is one episode across replaced pods. It starts at the oldest known time of its parts, also when that part joins later, and ends after 3 healthy checks in a row of every part that failed.
- **Restarts are counted from one sample to the next** on the same pod. A worker with an old count of 20 that is ready is healthy. A replaced worker counts only when it was failing when last seen, so a rollout does not.
- **Unknown is neither a fault nor health.** It is shown after 3 samples and warned of after 15 minutes, only on a node where that part was read before. A TLS answer that does not verify is unknown, because the network did answer.
- **Startup grace:** failures inside `startup_grace_seconds` are not counted.
- **A quiet tunnel alone is normal** and is named only beside a failed API check.
- **State:** `provider-health.json` (a few KiB) survives container restarts and starts anew for another machine ID. `NFLEET_PROBE_MODE=check` reads it and adds no sample. It is in the probe and not in `monitor.sh` because `monitor.sh` is a start file: changing it recreates the container, and a rented node should not be recreated to gain a report.

### 3.8 In-Container Diagnostic Logs (Bounded)

Persistent diagnostic logs inside the container live under `/var/lib/edgecloud-experiment/` with strict size bounds:

| Path Inside Container | Rotation / Bound | Contents |
| :--- | :--- | :--- |
| `/var/lib/edgecloud-experiment/probe-debug.jsonl` | Auto-trims to last 100 lines at 2 MiB | Per-probe timing (`total_probe_ms`, `rpc_latency_ms`), `probe_source` (`live_rpc` / `sqlite_fresh_cache` / `sqlite_cache` / `recovery_cache`), `GetStatus` errors, and check states |
| `/var/lib/edgecloud-experiment/provider-health.json` | Single JSON file overwritten every 60s | Samples behind `provider_state` (3.7): check streaks, 15 minutes of worker failures, the open episode |
| `/var/lib/edgecloud-experiment/boot.log` | ~80 bytes per container boot | Timestamp, container `eth0` IP, `machine-id`, and whether `kubelet.conf` was present at boot |
| `/var/lib/edgecloud-experiment/monitor/status.json` | Single JSON file overwritten every 67s | Latest monitor snapshot (`dns`, `https`, `health`, `node`, `recovery`, `gpu`, `workloads`, `healthy`, `alerts`) |
| `/var/lib/edgecloud-experiment/monitor/samples-YYYYMMDD.jsonl` | 13-day retention, gzipped daily, 128 MiB cap | Historical 1-minute container readiness, DNS/HTTPS control-plane latency, and workload samples |
| `/var/lib/edgecloud-experiment/recovery/status.json` | Single JSON file overwritten every 60s | Latest recovery evaluation (`reason`, `action`, `missing_count`, `budget_used`, `node_ready`, `gpu_allocatable`) |

---

## 4. Updating the EdgeCloud Client Version

All image build artifacts live inside `types/edgecloud/`:
The probe reports the installed client and the newest one in Theta's apt index as a `client` component, so `nfleet update type` prints `EdgeCloud client X available` when the type lags behind.

1. Read the new entry from `https://us-apt.pkg.dev/projects/theta-edge-cloud-releases/dists/network/main/binary-amd64/Packages` (`Version`, `Filename`, `SHA256`).
2. Download the `.deb`, `dpkg-deb -R` it, and diff it against the previous one (`DEBIAN/` scripts, units, drop-ins). Record the SHA-256 of `usr/local/bin/edgecloud`.
3. Update `EDGECLOUD_DEB_URL`, `EDGECLOUD_DEB_SHA256` and `EDGECLOUD_BINARY_SHA256` in `Dockerfile` (the URL carries the version and a per-build ID, so there is no separate version ARG), bump `version` in `manifest.yaml`, then `make test lint dist`.
4. `nfleet update type --execute`, then recreate **one** app first (`nfleet update app <id> --execute`). Confirm `node_ready`, `schedulable` and `gpu_allocatable` before doing the rest.

**Kubernetes 1.30 is end-of-life.** The image pins `KUBE_VERSION=1.30.x` from the `pkgs.k8s.io` v1.30 repository, which upstream no longer patches. Do not move to a newer minor on your own: the `.deb` itself depends on `kubelet`/`kubectl`/`kubeadm` `>= 1.30, << 1.31`, the kubelet must never be newer than Theta's API server (it may lag by up to three minors), and the `.deb`'s units and drop-ins are written against the version Theta ships. Bump `KUBE_VERSION`, `CRI_TOOLS_VERSION` and the `v1.30` repository path together, and only when Theta's control plane (check `kubectl version` inside a node) or a new client package moves first.

| Client | Type | Package changes |
|---|---|---|
| 0.1.30 | 0.3.2 | New `kubelet.service.d/20-edgecloud-clock.conf` (`ExecStartPre=/usr/local/bin/edgecloud kubelet-clock-guard`), `postinst`/`postrm` that only `daemon-reload`. `edgecloud.service` and `edgecloud-service-script.sh` unchanged. 0.1.29 was skipped. |
| 0.1.32 | 0.6.2 | Only the binary changed; scripts, units and dependencies are those of 0.1.30. From 0.1.31: missing or empty `THETA-*` firewall chains are rebuilt (0.1.30 could only move a chain's jump rule, and logged `Error moving THETA-...` when the chain was gone). From 0.1.32: `edgecloud changelog` and `edgecloud update`; nothing updates by itself, and the image stays the source of the version. 0.1.31 was skipped. |

---

## 5. Operations, Host Prerequisites & Telemetry

### 5.1 Host prerequisites

`nfleet host provision` and `nfleet host update` enforce the Docker Engine hardening and NVIDIA Container Toolkit prerequisites on `gpu_enabled` hosts:

| Setting | Why | How |
|---|---|---|
| `docker.service` `TimeoutStopSec` >= `stop_grace_period` + margin (240 s) | A stock systemd default stop timeout (often 10 s) SIGKILLs `dockerd` before the container finishes its 180 s shutdown budget. | `/etc/systemd/system/docker.service.d/10-nfleet.conf` with `TimeoutStopSec=240`, then `systemctl daemon-reload`. |
| `"live-restore": true` in `/etc/docker/daemon.json` | Docker daemon restarts and upgrades leave running containers alone. | Applied by `nfleet host provision`; takes effect on the next `systemctl restart docker`. |
| Hold Docker packages against unattended GUI upgrades | Prevents an unexpected daemon restart while a customer GPU job runs. | Upgrade in a maintenance window when `active_jobs == 0`. |
| NVIDIA Container Toolkit + Docker CDI | `compose.yaml.j2` attaches the GPU via Docker CDI (`driver: cdi`, `nvidia.com/gpu=<id>`) so `systemctl daemon-reload` on cgroup v2 hosts preserves GPU device access inside the container scope. | `nfleet host provision <host> --gpu --execute` installs the toolkit and refreshes CDI specs; the NVIDIA host driver itself is managed by the host OS. |
| >= 50 GiB free on the data volume (`admission.minimum_free_bytes`) | Nested `containerd` images and Kubernetes state. | Check free disk space on the host's nfleet data mount before deploy. |
| Stable low-jitter uplink (wired Ethernet preferred; if Wi-Fi, use 5 GHz with power-save disabled) | EdgeCloud runs a live `kubelet` lease loop and pulls multi-GB container images over a remote Kubernetes control plane. 2.4 GHz Wi-Fi (especially overlapping channels or active power-save) causes link-layer retransmissions and 3–10 s stalls where DNS, TCP connect, and TLS latency spike together, triggering `control_plane_ok: false` (`DEGRADED`) and `kubelet` lease timeouts even when the Theta shard is healthy. | Prefer Ethernet. On Linux Wi-Fi hosts, connect to a 5 GHz band and disable power-save: `nmcli connection modify "<connection>" 802-11-wireless.powersave 2` (and for Intel `iwlwifi`/`iwlmvm`, `options iwlmvm power_scheme=1` in `/etc/modprobe.d/iwlwifi.conf`). Check `/proc/net/wireless` (`misc` discarded packets) and compare `monitor/samples-YYYYMMDD.jsonl` timings against another node on the same shard to separate local link jitter from a Theta control-plane outage. |

### 5.2 Graceful stop budget and uncordon behavior

1. `edgecloud-shutdown.service` (`build/shutdown.sh`) cordons a schedulable node, writes `machine/recovery/cordoned-by-shutdown`, SIGTERMs `kubelet`, and stops pod sandboxes (customer namespaces first) inside a 75 s budget (`TimeoutStopSec=90`).
2. `DefaultTimeoutStopSec=30s` and explicit 30 s drop-ins bound `containerd`, `kubelet`, and `edgecloud`.
3. `compose.yaml.j2` sets `stop_grace_period: 180s` (`SIGRTMIN+3`).
4. On the next boot, `edgecloud-uncordon.service` (`build/uncordon.sh`) uncordons the node as soon as it becomes `Ready` (typically 10–20 s) and removes the marker. Cordons placed by Theta or an operator carry no marker and are never lifted automatically.

### 5.3 Host journal noise and bounded storage

- `systemd` on the host may log `Couldn't move process N to requested cgroup ...: Device or resource busy` during `docker exec` probes because the nested systemd enables subtree controllers; this is harmless.
- Pod volume mounts appear and disappear in the host journal because the `kubelet` bind mount uses `rshared`.
- Inside the container, `journald` is capped (`SystemMaxUse=256M`, 30 days), `edgecloud.log` rotates via `logrotate` (20 MB, 4 rotations), and `probe.py` prunes old status snapshots in `observations.sqlite3` every 6 hours while preserving all job/deployment records and emitted-event markers.

### 5.4 Host requests, scheduling, and market tool

- **Declared `host_requests`:** `SYS_ADMIN`, `NET_ADMIN`, `SYS_RESOURCE`, `IPC_LOCK`, `SYS_PTRACE`, `/dev/net/tun`, `apparmor:unconfined`, `runtime/seccomp.json`, `gpu:nvidia`, and `shared-mounts` (`rshared` bind on `data/kubelet`).
- **No weekday CPU throttling:** `schedule.in_use_profile.mode: none`, because Kubernetes advertises CPU capacity once at boot and EdgeCloud bills by GPU hour. Hosts that need to yield to a local user can pause the workload via the `nfleet-node` local pause UI (`http://localhost:7420`).
- **Market pool inspection:** `nfleet type tool edgecloud:market` queries Theta's public candidate pool and compares GPU models, availability, and hourly prices across your fleet.

### 5.5 Standard v2 telemetry and health states

Written for App Type Standard v2 (`schema_version: 2`, `requires_nfleet: "0.2.0"`):

- **Cluster use (`provider_state`):** `impaired` marks the app DEGRADED while the GPU discovery worker or the cluster's internal API keeps failing (3.7).
- **Native units & accrual (0.6.3):** `price_hr` and `controller_price_hr` are sent in Theta's 1/10,000 USD integers (`scale: 4`); `wallet_tfuelwei` and `wallet_thetawei` are whole wei (`scale: 18`); `job_completed` events emit top-level `"id"` (`deduplicate: true`), `fields.reward_usd` as Theta reports it, and the raw record under `source` (listed on the Earnings tab). Period and daily Earned charts follow the rise of `recorded_total_usd` (split into `recorded_jobs_usd` and `recorded_deployments_usd`) so multi-day rentals are booked on the days they accrue.
- **Candidate pool state (`candidate_pool_state`):** Distinguishes `listed` (in `/community/nodes?env=prod`), `rented` (off-pool while a dedicated `user-*` customer deployment occupies the GPU), `relisting` (15-minute grace period after a workload finishes while Theta re-lists the node, polling every 60 s), and `unlisted` (flagged `not as expected`).
- **GPU & pod health (`DEGRADED` rules):** Flags cordoned nodes (`schedulable: false`), Kubernetes pressure conditions (`node_under_pressure`), control-plane loss (`control_plane_ok: false`), GPU contention (`gpu_contention`, standard slot `gpu.contended`), stale unlinked NVIDIA driver mounts after a host driver update awaiting reboot (`gpu_mounts_stale`), eviction churn (`pod_eviction_churn`), and non-OOM `ondemand` pod `StartError`/`CrashLoopBackOff` loops (`ondemand_pod_crashloop`).
- **Work starvation warning:** `work_starved` (`standard: work.starved`) raises a warning rather than marking the node `DEGRADED`, since job demand comes from Theta's network.

---

## 6. Issues Seen on the Theta Provider Side

Upstream Theta EdgeCloud platform behaviours observed in production that surface in telemetry or warnings even when the local container, GPU, and host are healthy.

### Shard dropped from the public candidate pool (`Not in pool` / `unlisted`)

- **Symptom:** A healthy, schedulable node (`node_ready: true`, `schedulable: true`, `control_plane_ok: true`, `controller_spec_drift: in_sync`) transitions from `listed` → `relisting` → `unlisted` (`Not in pool !`) after the 15-minute grace window, with `probe_warning`: `busy + unlisted shard (<shard>; candidate pool on <other-shard>)` (for example, a node on `s31` while `https://controller.thetaedgecloud.com/community/nodes?env=prod` only lists nodes on `s33`).
- **Observed behaviour:**
  - Theta's `/community/nodes?env=prod` candidate pool can temporarily serve only a subset of shards (e.g., `s33` only, with `0` nodes from `s31`), causing non-rented nodes on the omitted shard to drop out of the public pool together.
  - Affected nodes remain connected to their shard's control plane and can still receive `ondemand/*` pods (`active_jobs >= 1`). Because only dedicated `user-*` deployments classify a node as `rented`, a node running an `ondemand/*` pod on an omitted shard still reports `unlisted` (`Not in pool !`).
- **Operator action:** None required locally — restarting or recreating the container will not move an already-registered node to another shard. Confirm by inspecting the shards returned by `https://controller.thetaedgecloud.com/community/nodes?env=prod` (or `nfleet type tool edgecloud:market`); the state clears automatically once Theta re-includes the shard in the public candidate pool.

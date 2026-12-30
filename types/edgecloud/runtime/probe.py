#!/usr/bin/env python3
"""Container-internal health and telemetry probe for Theta EdgeCloud Client.

Fast healthcheck mode (`probe.py --health`):
  Verifies container init/systemd and local services without blocking on slow upstream RPCs.

Full telemetry mode (`probe.py`):
  Polls local EdgeCloud JSON-RPC (`127.0.0.1:9545/rpc`), Theta pending USD rewards,
  on-chain wallet balances/stake, Kubernetes/recovery guard status, CRICTL customer
  workloads, and NVIDIA GPU metrics; syncs deduplicated job/deployment history into
  `/var/lib/edgecloud-experiment/observations.sqlite3`; and outputs a single JSON
  telemetry envelope on stdout for `nfleet-node`.

What is sent (App Type Standard v2, manifest.yaml `telemetry`): every value as its source
reports it. Theta gives a USD amount as decimal text in USD ("0.007", "14.449165"): a metric
sends that number unrounded, an event's field the text itself. Theta gives a price as a whole
number of 1/10,000 USD an hour and a balance in wei: both are sent as that whole number, and the
manifest's `scale` says where the decimal point goes. A value the probe cannot read is sent as
null with a probe warning, never as 0. The source's own answer is kept beside the figures, as
a payload.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import socket
import sqlite3
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from observation_store import _DECIMAL_TEXT, Store, UnreadableRecord, dec_str, iso_z, parse_z, rfc3339  # noqa: E402
from observation_sync import (HistoryBudgetExceeded, HistoryPacingLimit, HistoryWindowTooLarge, MAX_HISTORY_WINDOW,
                              MIN_HISTORY_WINDOW, sync_kind)  # noqa: E402
from provider_health import (  # noqa: E402
    PROVIDER_HEALTH_FILE,
    advance,
    discovery_workers,
    evaluate,
    load_state,
    read_tunnel_counters,
    sample_due,
    save_state,
    start_internal_api_check,
)

EDGECLOUD_RPC_URL = os.environ.get("EDGECLOUD_RPC_URL", "http://127.0.0.1:9545/rpc")
PENDING_API_BASE = "https://api.thetaedgecloud.com/rewardCommunityNodes/pending_reward_usd"
THETA_PARTNER_RPC = "https://theta-bridge-wallet-partner.thetatoken.org/rpc"
THETA_EXPLORER_STAKE = "https://explorer-api.thetatoken.org/api/stake/haseenpstake"
THETA_COMMUNITY_NODES_URL = "https://controller.thetaedgecloud.com/community/nodes?env=prod"
THETA_NODE_SPEC_URL = "https://controller.thetaedgecloud.com/community/node-spec?nodes="

KEYSTORE_DIR = Path("/root/.edgecloud/key/encrypted")
MACHINE_ID_FILE = Path("/var/lib/edgecloud-experiment/machine-id")
OBSERVATIONS_DB = Path("/var/lib/edgecloud-experiment/observations.sqlite3")
RECOVERY_STATUS_FILE = Path("/var/lib/edgecloud-experiment/recovery/status.json")
MONITOR_STATUS_FILE = Path("/var/lib/edgecloud-experiment/monitor/status.json")
MONITOR_ENDPOINT_FILE = Path("/var/lib/edgecloud-experiment/monitor/endpoint")
UNSCHEDULABLE_TAINT = "node.kubernetes.io/unschedulable"
RPC_LOCK_PATH = Path("/run/lock/edgecloud-rpc.lock")
PROBE_DEBUG_LOG = Path("/var/lib/edgecloud-experiment/probe-debug.jsonl")
KUBECONFIG_FILE = Path("/etc/kubernetes/kubelet.conf")
NODE_JSON_FILE = Path("/nfleet-node.json")
# "-wei": versions before 0.4.0 kept converted balances in nfleet-edgecloud-chain-cache.json.
CHAIN_CACHE_PATH = Path("/tmp/nfleet-edgecloud-chain-cache-wei.json")
MARKET_CACHE_PATH = Path("/tmp/nfleet-edgecloud-market-cache.json")
# Theta's apt index publishes every EdgeCloud client release; the probe reports the installed client
# and the newest published one as a standard nfleet `components` entry (checked every 6h).
CLIENT_APT_INDEX_URL = "https://us-apt.pkg.dev/projects/theta-edge-cloud-releases/dists/network/main/binary-amd64/Packages"
CLIENT_RELEASE_CACHE = Path("/var/lib/edgecloud-experiment/client-release.json")
CLIENT_RELEASE_TTL_SECONDS = 6 * 3600
CLIENT_RELEASE_RETRY_SECONDS = 1800
PENDING_CACHE_PATH = Path("/tmp/nfleet-edgecloud-pending-cache.json")
CHAIN_CACHE_TTL_SECONDS = 60
PENDING_CACHE_TTL_SECONDS = 120
MARKET_CACHE_TTL_SECONDS = 300
MARKET_RECHECK_TTL_SECONDS = 60
CANDIDATE_RELISTING_GRACE_SECONDS = 900  # 15m: Theta host-gpu-probe + candidate pool refresh after pod transitions
STATUS_FRESH_TTL_SECONDS = 45
STATUS_CHECKS = ("connection_status", "gpu_detected", "gpu_verified", "network_test")
# GetStatus also asks Theta for the node's recent jobs. These two answers say that only that
# part failed at Theta: the client on the node works (status_only_fault).
STATUS_HISTORY_ERRORS = ("history_timeout", "history_busy")
STATUS_ATTEMPT_MAX_AGE_SECONDS = 900
INTERNAL_API_PROOF_SECONDS = 300
# "busy" is an immediate refusal. It comes in spells of a few seconds, so the waits before the same
# read is asked again reach past one.
HISTORY_BUSY_WAITS = (1.0, 2.0, 4.0)
HISTORY_LOCK_RETRY_SECONDS = 50  # due again at the next run: nothing was sent to Theta
HISTORY_READ_SECONDS = 2.0  # a read is not asked again when less time than this would be left for it
GPU_CONTENTION_RATIO = 0.85
GPU_OOM_RECENT_SECONDS = 1800
GPU_OOM_PATTERNS = (
    "cuda out of memory",
    "outofmemoryerror",
    "cuda error: out of memory",
    "cudaerrormemoryallocation",
    "cublas_status_alloc_failed",
)
WORK_STARVED_HOURS = 48.0
# Theta re-creates an evicted deployment pod within seconds, so a broken pod template shows up as a
# steady stream of Evicted customer pods while the node stays Ready, schedulable and "busy".
EVICTION_WINDOW_SECONDS = 1800
EVICTION_CHURN_MIN_PODS = 3
# Repeated non-OOM StartError / CrashLoopBackOff on a scheduled on-demand pod (e.g. broken nested
# runtime or stale NVIDIA bind-mounts) keeps the node idle without earning while reading Ready.
CRASHLOOP_MIN_RESTARTS = 3
CRASHLOOP_WAITING_REASONS = frozenset({
    "CrashLoopBackOff",
    "CreateContainerError",
    "CreateContainerConfigError",
    "RunContainerError",
    "StartError",
})
CRASHLOOP_START_REASONS = frozenset({
    "CreateContainerError",
    "CreateContainerConfigError",
    "RunContainerError",
    "StartError",
})
LAST_UNCORDON_FILE = Path("/var/lib/edgecloud-experiment/recovery/last-uncordon.json")
EVENT_STAMP_DIR = Path("/var/lib/edgecloud-experiment")
CRICTL_ENDPOINT = "unix:///run/containerd/containerd.sock"
RECORD_SYNC_TTL_SECONDS = 300
# nfleet-node stores the first 50 events of a run and refuses the rest, which the ledger would
# then count as sent. A long history is sent over several runs.
LEDGER_EVENTS_PER_RUN = 40
FRESH_RECOVERY_MAX_AGE_SECONDS = 180
STORE_MAINTENANCE_INTERVAL_SECONDS = 6 * 3600
STORE_MAINTENANCE_STAMP = Path("/var/lib/edgecloud-experiment/.store-maintained")
PROBE_BUDGET_SECONDS = 24.0
HTTP_USER_AGENT = "nfleet-probe/2.0"
PRICE_UNITS_PER_USD = 10000  # EdgeCloud price_hr / PriceHr are in 1/10,000 USD per hour

_NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def append_probe_debug_log(entry: dict, log_path: Path = PROBE_DEBUG_LOG) -> None:
    try:
        log_path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
        if log_path.is_file() and log_path.stat().st_size > 2 * 1024 * 1024:
            lines = log_path.read_text(encoding="utf-8", errors="ignore").splitlines()[-100:]
            log_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        with log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, separators=(",", ":")) + "\n")
    except Exception:
        pass


def systemd_running() -> bool:
    try:
        comm = Path("/proc/1/comm").read_text(encoding="utf-8").strip()
        if comm in ("systemd", "init"):
            return True
    except OSError:
        pass
    return Path("/run/systemd/system").is_dir()


def service_state(unit: str) -> str:
    """Raw `systemctl is-active` state (active, failed, activating, inactive, ...)."""
    try:
        proc = subprocess.run(
            ["systemctl", "is-active", unit],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
        return proc.stdout.strip() or "unknown"
    except Exception:
        return "unknown"


def service_active(unit: str) -> bool:
    try:
        proc = subprocess.run(
            ["systemctl", "is-active", unit],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
        return proc.returncode == 0 and proc.stdout.strip() == "active"
    except Exception:
        return False


def installed_client_version(run=subprocess.run) -> str:
    """Version of the edgecloud .deb installed in the image."""
    try:
        res = run(
            ["dpkg-query", "-W", "-f=${Version}", "edgecloud"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    return res.stdout.strip() if res.returncode == 0 else ""


def debian_version_key(version: str) -> tuple:
    """Sort key for Debian package versions: epoch, then dotted numeric upstream version."""
    v = version.strip()
    epoch = 0
    if ":" in v:
        head, v = v.split(":", 1)
        epoch = int(head) if head.isdigit() else 0
    upstream = v.split("-", 1)[0]
    parts = []
    for p in upstream.split("."):
        digits = "".join(ch for ch in p if ch.isdigit())
        parts.append(int(digits) if digits else 0)
    return (epoch, tuple(parts))


def parse_apt_versions(index_text: str, package: str = "edgecloud") -> list[str]:
    """Versions of package listed in a Debian Packages index, newest first."""
    versions = []
    for stanza in index_text.split("\n\n"):
        fields = {}
        for line in stanza.splitlines():
            if line[:1] in (" ", "\t") or ":" not in line:
                continue
            k, v = line.split(":", 1)
            fields[k.strip()] = v.strip()
        if fields.get("Package") == package and fields.get("Version"):
            versions.append(fields["Version"])
    return sorted(set(versions), key=debian_version_key, reverse=True)


def fetch_apt_index(url: str = CLIENT_APT_INDEX_URL, timeout: float = 5.0) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": "nfleet-edgecloud-probe"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read(4 * 1024 * 1024).decode("utf-8", "replace")


def latest_client_release(now: datetime, cache_path: Path = CLIENT_RELEASE_CACHE, fetch=fetch_apt_index, allow_fetch: bool = True) -> dict:
    """Newest published client release, cached; a failed lookup keeps the last good result."""
    cached: dict = {}
    try:
        cached = json.loads(cache_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        cached = {}
    try:
        attempted = parse_z(cached["attempted_at"]) if cached.get("attempted_at") else None
    except (TypeError, ValueError):
        attempted = None
    ttl = CLIENT_RELEASE_RETRY_SECONDS if cached.get("error") else CLIENT_RELEASE_TTL_SECONDS
    if not allow_fetch or (attempted and (now - attempted).total_seconds() < ttl):
        return cached
    result = dict(cached)
    result["attempted_at"] = iso_z(now)
    try:
        versions = parse_apt_versions(fetch())
        if not versions:
            raise ValueError("apt index lists no edgecloud package")
        result.update({"latest": versions[0], "checked_at": iso_z(now), "error": ""})
    except Exception as exc:  # noqa: BLE001 - any lookup failure is reported, never fatal
        result["error"] = str(exc)[:200]
    try:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_text(json.dumps(result), encoding="utf-8")
    except OSError:
        pass
    return result


def client_component(installed: str, release: dict) -> dict:
    """Standard nfleet probe component for the EdgeCloud client."""
    comp = {"name": "client", "label": "EdgeCloud client", "version": installed, "source": "apt:edgecloud"}
    latest = release.get("latest") or ""
    if latest:
        comp["latest"] = latest
        comp["update_available"] = debian_version_key(latest) > debian_version_key(installed)
    if release.get("checked_at"):
        comp["checked_at"] = release["checked_at"]
    if release.get("error"):
        comp["check_error"] = release["error"]
    return comp


def container_uptime_seconds() -> int:
    try:
        stat = Path("/proc/1").stat()
        return max(0, int(time.time() - stat.st_ctime))
    except OSError:
        return 0


def _acquire_rpc_lock(wait_seconds: float = 4.0):
    try:
        RPC_LOCK_PATH.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
        fh = RPC_LOCK_PATH.open("w", encoding="utf-8")
    except OSError:
        return None
    deadline = time.monotonic() + max(0.0, wait_seconds)
    while True:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fh
        except BlockingIOError:
            if time.monotonic() >= deadline:
                fh.close()
                raise TimeoutError("edgecloud RPC lock busy")
            time.sleep(0.1)
        except OSError:
            fh.close()
            return None


def rpc_call(method: str, params: list | None = None, timeout: float = 15.0) -> dict:
    t0 = time.monotonic()
    started = time.time()
    trace = trial_start(int(started)) is not None
    caller = {"edgecloud.GetJobs": "jobs", "edgecloud.GetDeployments": "deployments",
              "edgecloud.SetPrice": "price"}.get(method, "other")
    if method == "edgecloud.GetStatus":
        caller = "health" if "--health" in sys.argv[1:] else (
            "check" if os.environ.get("NFLEET_PROBE_MODE") == "check" else "probe")
    outcome = "unsent"
    lock_fh = None
    try:
        lock_fh = _acquire_rpc_lock(wait_seconds=min(8.0, max(0.01, timeout * 0.5)))
        rem_timeout = timeout - (time.monotonic() - t0)
        if rem_timeout <= 0:
            raise TimeoutError("edgecloud RPC deadline exhausted")
        payload = json.dumps(
            {"jsonrpc": "2.0", "method": method, "params": params or [], "id": 1}
        ).encode("utf-8")
        req = urllib.request.Request(
            EDGECLOUD_RPC_URL,
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        outcome = "transport_error"
        with _NO_PROXY_OPENER.open(req, timeout=rem_timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        if body.get("error"):
            raise RuntimeError(f"{method} error: {body['error']}")
        res = body.get("result")
        outcome = "answer" if isinstance(res, dict) else "invalid_payload"
        return res if isinstance(res, dict) else {}
    except Exception as exc:
        if trace:
            error, code = status_error_details(exc)
            if outcome != "unsent" or error == "lock_busy":
                outcome = "http_503" if code == 503 else error
        raise
    finally:
        if lock_fh is not None:
            try:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            lock_fh.close()
        if trace:
            trial_record(caller, outcome, started, time.monotonic() - t0)


def status_error_details(exc: Exception) -> tuple[str, int | None]:
    """Keep only allowlisted facts, never a wrapped URL, identifier or response body."""
    if isinstance(exc, TimeoutError) and str(exc) == "edgecloud RPC lock busy":
        return "lock_busy", None
    if isinstance(exc, urllib.error.HTTPError):
        return ("http_5xx" if 500 <= exc.code < 600 else "http_error"), exc.code
    if isinstance(exc, urllib.error.URLError) and isinstance(exc.reason, Exception):
        return status_error_details(exc.reason)
    if isinstance(exc, socket.gaierror):
        return "dns_failure", None
    if isinstance(exc, ssl.SSLError):
        return "tls_failure", None
    if isinstance(exc, TimeoutError):
        return "deadline", None
    if isinstance(exc, ConnectionResetError):
        return "connection_reset", None
    if isinstance(exc, ValueError):
        return "invalid_payload", None
    if isinstance(exc, OSError):
        return "transport_error", None
    # The client wraps an upstream HTTP response inside a JSON-RPC error string. Read
    # its status and known history reason without exporting the rest of the message.
    text = str(exc)
    match = re.search(r"request failed with status code ([1-5][0-9]{2})\b", text)
    if match:
        code = int(match.group(1))
        if code == 503 and "Node history query timed out" in text:
            return "history_timeout", code
        if code == 503 and "Node history is busy" in text:
            return "history_busy", code
        return ("http_5xx" if code >= 500 else "http_error"), code
    return "rpc_error", None


def fetch_error_text(error: str, code: int | None) -> str:
    reason = {
        "history_timeout": "history query timed out", "history_busy": "history is busy",
        "http_5xx": "HTTP service error", "http_error": "HTTP request refused",
        "deadline": "local request deadline exceeded", "dns_failure": "DNS lookup failed",
        "tls_failure": "TLS verification or connection failed", "connection_reset": "connection reset",
        "invalid_payload": "unreadable source response", "transport_error": "transport failed",
        "rpc_error": "RPC request failed",
        "storage_failure": "observation storage failed",
        "page_capacity": "history window exceeds the bounded page capacity",
    }.get(error, "request failed")
    if type(code) is int:
        reason += f" (HTTP {code})"
    return reason


def status_reporting(metrics: dict) -> tuple[str, str]:
    """Explain reporting independently of local workload readiness, using safe facts only."""
    source = metrics.get("probe_source")
    error = metrics.get("status_error_class")
    if source == "unavailable":
        state = "unavailable"
    elif error or source in ("sqlite_cache", "recovery_cache"):
        state = "delayed"
    elif source == "live_rpc":
        state = "fresh"
    elif source == "sqlite_fresh_cache":
        state = "cached"
    else:
        state = "unavailable"

    parts = []
    if error:
        parts.append(f"Probe status fetch failed: {fetch_error_text(error, metrics.get('status_http_status'))}.")
    if source == "live_rpc":
        parts.append("This run received a live status answer.")
    elif source in ("sqlite_fresh_cache", "sqlite_cache"):
        age = metrics.get("status_age_seconds")
        age_text = f"{age} s old" if type(age) is int else "age unknown"
        parts.append(f"SQLite status ({age_text}).")
    elif source == "recovery_cache":
        parts.append("Recovery checks available for context only, original status time unknown.")
    else:
        parts.append("No usable status.")
    if state in ("delayed", "unavailable"):
        parts.append("Current RPC readiness unverified.")
    success = metrics.get("status_last_success_at")
    parts.append(f"Theta last answered {success}." if success else "No answer from Theta on record.")
    return state, " ".join(parts)


def within(value: object, now: datetime, seconds: int) -> bool:
    try:
        return 0 <= (now - parse_z(value)).total_seconds() <= seconds
    except (ValueError, TypeError, AttributeError):
        return False


def monitor_misses_only_status(mon: dict) -> bool:
    """The monitor calls the node unhealthy for want of Theta's status and nothing else (monitor.sh, healthy)."""
    node, health = mon.get("node") or {}, mon.get("health") or {}
    return bool(
        all(health.get(k) in (None, "", "unknown", "complete") for k in STATUS_CHECKS)
        and (mon.get("dns") or {}).get("ok") and (mon.get("https") or {}).get("ok")
        and node.get("ready") is True and node.get("schedulable") is True
        and (whole_number(node.get("gpu_allocatable")) or 0) > 0
        and mon.get("workloads") is not None and mon.get("gpu") is not None
    )


def status_only_fault(outcome: dict, confirmed_at: str | None, metrics: dict, now: datetime) -> bool:
    """GetStatus fails only on Theta's job history, and the node is shown to work without it.

    The proof is this run's own: Kubernetes has the node ready and the cluster's internal API
    answered from it within minutes. confirmed_at is when Theta last reported all of STATUS_CHECKS
    complete; a node Theta never confirmed, or whose last status was incomplete, stays not ready."""
    return bool(
        outcome.get("http_status") == 503 and outcome.get("error_class") in STATUS_HISTORY_ERRORS
        and within(outcome.get("attempted_at"), now, STATUS_ATTEMPT_MAX_AGE_SECONDS)
        and confirmed_at and metrics.get("node_ready") is True
        and metrics.get("provider_state") != "impaired"
        and within(metrics.get("internal_api_last_ok_at"), now, INTERNAL_API_PROOF_SECONDS)
    )


def history_diagnostics(store: Store | None, identity: str, kind: str, now: datetime, result: str) -> dict:
    """Report only the interval in the existing checkpoint, never inferred all-time coverage."""
    outcome = {"attempted_at": None, "last_success_at": None, "error_class": "",
               "http_status": None, "failure_count": None}
    checkpoint = updated = None
    policy = {"window_seconds": None, "next_attempt_at": None, "cursor_at": None, "target_at": None}
    if store is not None:
        outcome = store.source_outcome(identity, kind)
        checkpoint = store.checkpoint(identity, kind)
        updated = store.checkpoint_updated_at(identity, kind)
        policy = store.history_policy(identity, kind)
    successes = [s for s in (outcome["last_success_at"], iso_z(updated) if updated else None) if s]
    last_success = max(successes) if successes else None
    start = end = None
    state = "unknown"
    parts = ["No recorded history coverage."]
    if checkpoint is not None:
        start, end = checkpoint
        age = (now - end).total_seconds()
        if start <= end <= now:
            state = "incomplete" if age >= RECORD_SYNC_TTL_SECONDS or outcome["error_class"] or policy["cursor_at"] else "current"
        parts = [f"Recorded interval {iso_z(start)} to {iso_z(end)}."]
        if policy["cursor_at"]:
            parts.append(f"History refresh incomplete from {policy['cursor_at']} to {policy['target_at']}.")
        elif state == "incomplete":
            parts.append(f"History incomplete after {iso_z(end)}.")
        elif state == "unknown":
            parts.append("Coverage timing is unknown.")
        parts.append("Data outside this interval is not certified.")
    if outcome["error_class"]:
        parts.append(f"Last recorded failure: {fetch_error_text(outcome['error_class'], outcome['http_status'])}.")
    reason = {"success": "Sync completed.", "failed": "Sync failed this run.",
              "not_due": "Not due this run.", "status_unavailable": "Not attempted: live status unavailable.",
              "source_unavailable": "Not attempted: local service or verified identity unavailable.",
              "progress": "Completed bounded windows; catch-up remains.", "backoff": "Not attempted: retry delay.",
              "budget_skipped": "Not attempted: probe budget exhausted.", "check_skipped": "Not attempted in check mode.",
              "lock_busy": "Not attempted: RPC lock busy.", "unavailable": "History ledger not read."}[result]
    parts.append(reason)
    if policy["next_attempt_at"]:
        parts.append(f"Next attempt {policy['next_attempt_at']}.")
    parts.append(f"Last successful read {last_success}." if last_success else "Last successful read unknown.")
    prefix = f"history_{kind}_"
    return {prefix + k: v for k, v in {
        "state": state, "detail": " ".join(parts), "last_result": result,
        "last_attempt_at": outcome["attempted_at"], "last_success_at": last_success,
        "error_class": outcome["error_class"], "http_status": outcome["http_status"],
        "failure_count": outcome["failure_count"], "covered_from": iso_z(start) if start else None,
        "covered_through": iso_z(end) if end else None,
        "next_attempt_at": policy["next_attempt_at"], "window_seconds": policy["window_seconds"],
        "refresh_from_at": policy["cursor_at"], "refresh_until_at": policy["target_at"],
    }.items()}


def collect_history_diagnostics(store: Store, identity: str, now: datetime, now_s: str, status: dict,
                                live_rpc_ok: bool, deadline: float, fetch_page, *, local_ready: bool = False) -> dict:
    metrics = {}
    # Share a start-rate limit across the two sources, outside the RPC lock.
    next_read = 0.0
    for index, kind in enumerate(("deployments", "jobs")):
        updated = store.checkpoint_updated_at(identity, kind)
        policy = store.history_policy(identity, kind)
        previous = store.source_outcome(identity, kind)
        if os.environ.get("NFLEET_PROBE_MODE") == "check":
            result = "check_skipped"
        elif not local_ready:
            result = "source_unavailable"
        elif policy["next_attempt_at"] and now < parse_z(policy["next_attempt_at"]):
            result = "backoff" if previous["error_class"] else "not_due"
        elif not policy["next_attempt_at"] and updated is not None and (now - updated).total_seconds() < RECORD_SYNC_TTL_SECONDS:
            result = "not_due"
        elif deadline - time.monotonic() <= 4.0:
            result = "budget_skipped"
        else:
            available = deadline - time.monotonic() - 4.0
            source_deadline = time.monotonic() + available / (2 - index)
            def limited_fetch(which, start, end, page, size):
                nonlocal next_read
                if next_read >= source_deadline:
                    raise HistoryPacingLimit()
                for busy_wait in (*HISTORY_BUSY_WAITS, None):
                    wait = next_read - time.monotonic()
                    if wait > 0:
                        time.sleep(wait)
                    started = time.monotonic()
                    next_read = started + 0.5
                    remaining = source_deadline - started
                    if remaining <= 0:
                        raise HistoryBudgetExceeded()
                    try:
                        return fetch_page(which, start, end, page, size, request_timeout=min(4.0, remaining))
                    except Exception as exc:
                        if busy_wait is None or status_error_details(exc)[0] != "history_busy":
                            raise
                        retry_at = max(next_read, time.monotonic() + busy_wait)
                        if retry_at + HISTORY_READ_SECONDS > source_deadline:
                            raise  # and leave next_read alone: the other source must not sit out this wait
                        next_read = retry_at
            error, code = "", None
            stats = {"calls": 0, "windows": 0, "window_seconds": policy["window_seconds"],
                     "cursor_at": policy["cursor_at"], "target_at": policy["target_at"]}
            try:
                batch = sync_kind(store, identity, kind, now, now_s,
                                  list(status.get(f"recent_{kind}") or []) if live_rpc_ok else [], limited_fetch,
                                  deadline=source_deadline, window_seconds=policy["window_seconds"], stats=stats,
                                  cursor_at=policy["cursor_at"], target_at=policy["target_at"],
                                  read_recent=kind == "jobs" and not live_rpc_ok,
                                  smaller_may_help=lambda exc: status_error_details(exc)[0] in ("history_timeout", "deadline"))
                if batch.get("recent_error"):
                    raise batch["recent_error"]
                result = "success" if batch["complete"] else "progress" if batch["windows"] else "budget_skipped"
            except Exception as exc:
                if isinstance(exc, sqlite3.Error):
                    error = "storage_failure"
                elif isinstance(exc, UnreadableRecord):
                    error = "invalid_payload"
                elif isinstance(exc, HistoryWindowTooLarge):
                    error = "page_capacity"
                else:
                    error, code = status_error_details(exc)
                result = "lock_busy" if error == "lock_busy" else "failed"
            if stats["calls"] or result == "failed":
                store.record_source_outcome(identity, kind, now_s, error if result == "failed" else "", code,
                                            incomplete=result not in ("success", "failed") and not stats["windows"],
                                            success_at=now_s if stats["windows"] else None,
                                            new_streak=previous["error_class"] == "history_busy" != error)
            window = stats["window_seconds"]
            delay = RECORD_SYNC_TTL_SECONDS
            if result == "failed" and not stats["windows"] and error != "history_busy":
                # Neither a batch that completed a window nor a refusal is a reason to slow down
                # or to ask for less: the refusal is short and says nothing about the request.
                window = max(MIN_HISTORY_WINDOW, window // 2)
                failures = store.source_outcome(identity, kind)["failure_count"]
                jitter = int.from_bytes(hashlib.sha256(f"{identity}:{kind}:{now_s}".encode()).digest()[:2], "big") % 31
                delay = min(1800, RECORD_SYNC_TTL_SECONDS * 2 ** min(max(failures - 1, 0), 3) + jitter)
            elif result == "lock_busy" and not stats["calls"]:
                delay = HISTORY_LOCK_RETRY_SECONDS
            elif result == "success" or (result == "progress" and not batch["budget_exhausted"]):
                # A full valid capped batch can recover from a previously shrunken
                # window before the entire historical gap has finished scanning.
                window = min(3600 if kind == "jobs" else MAX_HISTORY_WINDOW, window * 2)
            store.save_history_policy(identity, kind, window, iso_z(now + timedelta(seconds=delay)),
                                       stats["cursor_at"], stats["target_at"])
        metrics.update(history_diagnostics(store, identity, kind, now, result))
    return metrics


def keystore_wallet_address(keystore_dir: Path = KEYSTORE_DIR) -> str:
    if not keystore_dir.is_dir():
        return ""
    for entry in sorted(keystore_dir.iterdir()):
        if not entry.is_file():
            continue
        name = entry.name.strip()
        if name.startswith("0x") and len(name) == 42:
            return name.lower()
        if len(name) == 40:
            return "0x" + name.lower()
        try:
            data = json.loads(entry.read_text(encoding="utf-8"))
            addr = str(data.get("address") or "").strip().lower()
            if addr:
                return addr if addr.startswith("0x") else f"0x{addr}"
        except Exception:
            continue
    return ""


def read_machine_id() -> str:
    for candidate in (MACHINE_ID_FILE, Path("/etc/machine-id")):
        if candidate.is_file():
            raw = "".join(
                ch
                for ch in candidate.read_text(encoding="utf-8").strip().lower()
                if ch in "0123456789abcdef"
            )
            if len(raw) >= 32:
                return raw[:32]
    return ""


def usd_price_to_price_hr(price_usd: object) -> int | None:
    """Convert a USD/hr float/number (e.g. 0.20) to EdgeCloud's 1/10,000 USD integer (e.g. 2000)."""
    if price_usd is None or isinstance(price_usd, bool):
        return None
    s = str(price_usd).strip()
    if not s:
        return None
    try:
        val = float(s)
        if not math.isfinite(val) or val <= 0:
            return None
        return int(math.floor(val * PRICE_UNITS_PER_USD + 0.5))
    except (TypeError, ValueError):
        return None


def price_text(price_hr: int) -> str:
    """A price in 1/10,000 USD as USD for a sentence: at least two decimals, no digit dropped (850 is 0.085)."""
    text = f"{Decimal(price_hr) / PRICE_UNITS_PER_USD:.4f}".rstrip("0")
    whole, _, frac = text.partition(".")
    return f"{whole}.{frac.ljust(2, '0')}"


def startup_grace_seconds(node_json_path: Path = NODE_JSON_FILE) -> int:
    """settings.runtime.startup_grace_seconds from /nfleet-node.json, where nfleet nests node.json.j2 under "application" (0 when unreadable)."""
    try:
        return int(json.loads(node_json_path.read_text(encoding="utf-8"))["application"]["startup_grace_seconds"])
    except Exception:
        return 0


def configured_target_price_hr(node_json_path: Path = NODE_JSON_FILE) -> int | None:
    """Read target price_hr (in 1/10,000 USD) from /nfleet-node.json if resources.gpu.price is configured."""
    if not node_json_path.is_file():
        return None
    try:
        data = json.loads(node_json_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return None
        return usd_price_to_price_hr(data["application"].get("gpu_price"))
    except Exception:
        return None


def reconcile_configured_price(
    status_res: dict,
    connection_ok: bool,
    node_json_path: Path = NODE_JSON_FILE,
    kubeconfig_path: Path = KUBECONFIG_FILE,
    timeout: float = 5.0,
) -> tuple[int | None, bool, str]:
    """Ensure the node's active EdgeCloud price_hr matches /nfleet-node.json when gpu_price is set."""
    target_price_hr = configured_target_price_hr(node_json_path)
    # Theta gives price_hr as a whole number of 1/10,000 USD, as a text of digits ("1700").
    # Anything else is not read as a price: it is never cut to a whole number.
    observed_price_hr = whole_number(status_res.get("price_hr"))

    if target_price_hr is None:
        return observed_price_hr, False, ""
    if observed_price_hr == target_price_hr:
        return observed_price_hr, False, ""
    if not connection_ok or not kubeconfig_path.is_file():
        return observed_price_hr, False, ""

    try:
        rpc_call("edgecloud.SetPrice", [{"price_hr": str(target_price_hr)}], timeout=timeout)
        status_res["price_hr"] = str(target_price_hr)
        return target_price_hr, True, ""
    except Exception as exc:
        return observed_price_hr, False, f"SetPrice({target_price_hr}) failed: {exc}"


def pending_matches(payload: dict, wallet: str, machine_id: str) -> bool:
    body = payload.get("body") if isinstance(payload, dict) else None
    return (isinstance(body, dict) and payload.get("status") == "success"
            and str(body.get("wallet_address", "")).lower() == wallet.lower()
            and str(body.get("machine_id", "")).lower() == machine_id.lower())


def fetch_pending_rewards(wallet: str, machine_id: str, timeout: float = 5.0) -> tuple[dict, str | None]:
    """Theta's pending_reward_usd answer for this wallet and machine, and since when it is held.

    Only a live answer has no held time. Cache hits retain the original observation
    time even inside the request cooldown. Return ({}, None) when no answer exists.
    """
    if not wallet or not machine_id:
        return {}, None
    now_ts = time.time()
    cached: dict = {}
    cached_at: float | None = None

    if PENDING_CACHE_PATH.is_file():
        try:
            cached_at = PENDING_CACHE_PATH.stat().st_mtime
            loaded = json.loads(PENDING_CACHE_PATH.read_text(encoding="utf-8"))
            if pending_matches(loaded, wallet, machine_id) and cached_at <= now_ts:
                cached = loaded
        except Exception:
            cached = {}
    if cached and cached_at is not None and 0 <= now_ts - cached_at < PENDING_CACHE_TTL_SECONDS:
        return cached, iso_z(datetime.fromtimestamp(cached_at, timezone.utc))

    url = f"{PENDING_API_BASE}/{wallet.lower()}/{machine_id}"
    try:
        req = urllib.request.Request(
            url,
            headers={"Accept": "application/json", "User-Agent": HTTP_USER_AGENT},
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        if pending_matches(payload, wallet, machine_id):
            try:
                PENDING_CACHE_PATH.write_text(json.dumps(payload), encoding="utf-8")
            except OSError:
                pass
            return payload, None
    except Exception:
        pass

    if cached and cached_at is not None:
        return cached, iso_z(datetime.fromtimestamp(cached_at, timezone.utc))
    return {}, None


def pending_metrics(answer: dict, held_since: str | None) -> tuple[dict, list[str]]:
    """The three pending figures as Theta gives them (decimal text in USD), unrounded, with the
    answer itself and the time it is held from. A figure that is no number is null and warned of."""
    metrics: dict = {
        "pending_usd": None,
        "pending_jobs_usd": None,
        "pending_deployments_usd": None,
        "pending_as_of": None,
        "pending_reported": None,
    }
    warnings: list[str] = []
    body = answer.get("body") if isinstance(answer, dict) else None
    if not isinstance(body, dict) or not body:
        return metrics, warnings
    metrics["pending_reported"] = answer
    metrics["pending_as_of"] = held_since
    for key in ("pending_usd", "pending_jobs_usd", "pending_deployments_usd"):
        if key not in body or body[key] is None:
            continue
        number = source_number(body[key])
        if number is None:
            warnings.append(f"Theta's {key} is not a number: {body[key]!r}"[:160])
        metrics[key] = number
    return metrics, warnings


_DIGITS_TEXT = re.compile(r"^[0-9]+$")


def source_number(value: object) -> int | float | None:
    """A number the source gave as decimal text ("14.449165") or as a JSON number, as the JSON
    number it is: nothing is rounded. None for anything else: a value that is not read is never 0.

    A decimal text of up to 15 significant digits prints as a JSON number with the same digits
    (trailing zeros apart); the text itself stays in the payload sent beside it.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, str):
        text = value.strip()
        if not _DECIMAL_TEXT.match(text):
            return None
        dec = Decimal(text)
        return int(dec) if dec == dec.to_integral_value() else float(dec)
    return None


def whole_number(value: object) -> int | None:
    """A whole number of the source's smallest unit (wei, 1/10,000 USD), given as a text of digits
    or as a JSON whole number. None for anything else, a fraction included: never rounded, never 0."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, str) and _DIGITS_TEXT.match(value.strip()):
        return int(value.strip())
    return None


def fetch_wallet_chain_info(address: str, timeout: float = 4.0) -> tuple[dict, list[str]]:
    """The wallet's balances in wei as the chain reports them, and whether it has an EENP stake.

    The balance and stake have separate observation times. Without an answer the last
    confirmed balances are sent again, held, with the time they were confirmed (wallet_as_of); with
    none confirmed yet nothing is sent. An account the chain does not know holds 0 of both.
    Returns (metrics, warnings).
    """
    if not address:
        return {}, []
    now = time.time()
    cached: dict = {}
    try:
        if CHAIN_CACHE_PATH.is_file():
            loaded = json.loads(CHAIN_CACHE_PATH.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and loaded.get("address") == address:
                cached = loaded
    except Exception:
        cached = {}

    def held(entry: dict) -> dict:
        out: dict = {}
        coins = entry.get("coins")
        read_at = entry.get("read_at")
        if (type(read_at) in (int, float) and 0 < read_at <= now and isinstance(coins, dict)
                and type(coins.get("tfuelwei")) is int and type(coins.get("thetawei")) is int):
            out["wallet_as_of"] = iso_z(datetime.fromtimestamp(read_at, timezone.utc))
            out["wallet_tfuelwei"] = coins["tfuelwei"]
            out["wallet_thetawei"] = coins["thetawei"]
            out["wallet_account_reported"] = entry.get("account")
        stake_at = entry.get("stake_at")
        if (isinstance(entry.get("eenp_staked"), bool) and type(stake_at) in (int, float)
                and 0 <= now - stake_at < CHAIN_CACHE_TTL_SECONDS):
            out["eenp_staked"] = entry["eenp_staked"]
        return out

    metrics = held(cached)
    if ("wallet_tfuelwei" in metrics and "eenp_staked" in metrics
            and now - cached["read_at"] < CHAIN_CACHE_TTL_SECONDS):
        return metrics, []

    warnings: list[str] = []
    entry: dict = dict(cached)
    entry["address"] = address
    confirmed = False
    try:
        payload = json.dumps(
            {"jsonrpc": "2.0", "method": "theta.GetAccount", "params": [{"address": address}], "id": 1}
        ).encode("utf-8")
        req = urllib.request.Request(
            THETA_PARTNER_RPC,
            data=payload,
            headers={"Content-Type": "application/json", "User-Agent": HTTP_USER_AGENT},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        err = body.get("error")
        if isinstance(err, dict) and "not found" in str(err.get("message", "")).lower():
            entry["coins"], entry["account"], confirmed = {"tfuelwei": 0, "thetawei": 0}, None, True
        else:
            account = body.get("result")
            coins = account.get("coins") if isinstance(account, dict) else None
            if isinstance(coins, dict) and coins:
                tfuelwei = whole_number(coins.get("tfuelwei"))
                thetawei = whole_number(coins.get("thetawei"))
                if tfuelwei is None or thetawei is None:
                    warnings.append(f"theta.GetAccount coins are not whole wei: {coins!r}"[:200])
                else:
                    entry["coins"], entry["account"], confirmed = {"tfuelwei": tfuelwei, "thetawei": thetawei}, account, True
    except urllib.error.HTTPError as exc:
        try:
            err_body = exc.read().decode("utf-8", errors="ignore")
            if "not found" in err_body.lower():
                entry["coins"], entry["account"], confirmed = {"tfuelwei": 0, "thetawei": 0}, None, True
        except Exception:
            pass
    except Exception:
        pass
    if confirmed:
        entry["read_at"] = now

    try:
        req = urllib.request.Request(
            f"{THETA_EXPLORER_STAKE}/{address}",
            headers={"Accept": "application/json", "User-Agent": HTTP_USER_AGENT},
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            stake_body = json.loads(resp.read().decode("utf-8"))
        body_val = stake_body.get("body")
        stake = body_val.get("hasEenpStake") if isinstance(body_val, dict) else body_val
        if isinstance(stake, bool):
            entry.update(eenp_staked=stake, stake_at=now)
    except Exception:
        pass

    metrics = held(entry)
    if confirmed:
        metrics["wallet_as_of"] = None
    if metrics:
        try:
            CHAIN_CACHE_PATH.write_text(json.dumps(entry), encoding="utf-8")
        except Exception:
            pass
    return metrics, warnings


# Platform pods and containers (not customer work), shared with recovery.sh and monitor.sh.
WORKLOAD_RULES = json.loads((SCRIPT_DIR / "workloads.json").read_text(encoding="utf-8"))


def is_platform_workload(namespace: str, name: str) -> bool:
    return namespace in WORKLOAD_RULES["platform_namespaces"] or (
        namespace == "community" and any(name.startswith(p) for p in WORKLOAD_RULES["community_platform_prefixes"])
    )


def is_customer_container(container: dict) -> bool:
    """Return True if a CRICTL container belongs to a customer workload rather than infrastructure."""
    ns = str((container.get("labels") or {}).get("io.kubernetes.pod.namespace") or "")
    return bool(ns) and not is_platform_workload(ns, str((container.get("metadata") or {}).get("name") or ""))


def count_customer_containers() -> int | None:
    try:
        proc = subprocess.run(
            [
                "crictl",
                "--runtime-endpoint",
                "unix:///run/containerd/containerd.sock",
                "ps",
                "-o",
                "json",
            ],
            capture_output=True,
            text=True,
            timeout=4,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            data = json.loads(proc.stdout) or {}
            containers = data.get("containers")
            if isinstance(containers, list):
                pod_keys: set[str] = set()
                for idx, c in enumerate(containers):
                    if not isinstance(c, dict) or not is_customer_container(c):
                        continue
                    labels = c.get("labels") or {}
                    pod_uid = str(labels.get("io.kubernetes.pod.uid") or "").strip()
                    pod_name = str(labels.get("io.kubernetes.pod.name") or "").strip()
                    pod_ns = str(labels.get("io.kubernetes.pod.namespace") or "").strip()
                    if pod_uid:
                        pod_keys.add(pod_uid)
                    elif pod_name:
                        pod_keys.add(f"{pod_ns}/{pod_name}")
                    else:
                        pod_keys.add(str(c.get("id") or f"idx-{idx}"))
                return len(pod_keys)
    except Exception:
        pass
    return None


def read_fresh_monitor_status(now_unix: int, path: Path | None = None) -> dict | None:
    """Latest monitor/status.json sample, or None when missing, unreadable or stale."""
    path = path or MONITOR_STATUS_FILE
    try:
        mon = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    if not isinstance(mon, dict):
        return None
    obs = mon.get("observed_unix")
    if type(obs) not in (int, float) or not 0 <= now_unix - obs <= FRESH_RECOVERY_MAX_AGE_SECONDS:
        return None
    return mon


def parse_k8s_cpu(raw: object) -> float | None:
    """A Kubernetes CPU quantity ('7', '6995m') in cores, not rounded: 6995m is 6.995."""
    s = str(raw or "").strip()
    if not s:
        return None
    try:
        if s.endswith("m"):
            val = float(Decimal(s[:-1]) / 1000)
        elif s.endswith("n"):
            val = float(Decimal(s[:-1]) / 1_000_000_000)
        else:
            val = float(Decimal(s))
        if not math.isfinite(val):
            return None
        return int(val) if val.is_integer() else val
    except (ArithmeticError, TypeError, ValueError):
        return None


def parse_k8s_gib(raw: object) -> float | None:
    """A Kubernetes memory or storage quantity ('15260Mi', '246Gi', '75312500220') in GiB, not
    rounded: 15260Mi is 14.90234375. The quantity itself is in k8s_node_reported."""
    s = str(raw or "").strip()
    if not s:
        return None
    units = {
        "Ki": 1024,
        "Mi": 1024**2,
        "Gi": 1024**3,
        "Ti": 1024**4,
        "K": 1000,
        "M": 1000**2,
        "G": 1000**3,
        "T": 1000**4,
    }
    try:
        for suffix, mult in units.items():
            if s.endswith(suffix):
                val = float(Decimal(s[: -len(suffix)]) * mult / (1024**3))
                break
        else:
            val = float(Decimal(s) / (1024**3))
        if not math.isfinite(val):
            return None
        return int(val) if val.is_integer() else val
    except (ArithmeticError, TypeError, ValueError):
        return None


def normalize_shard(raw: object, control_plane_host: str = "") -> str:
    """Normalize a Theta shard label or control-plane hostname to canonical 'sNN' form."""
    s = str(raw or "").strip().lower()
    if s:
        if s.isdigit():
            return f"s{s}"
        return s
    m = re.search(r"\btec-(s\d+)\b", str(control_plane_host or "").lower())
    return m.group(1) if m else ""


def read_control_plane_host(
    mon: dict | None = None,
    endpoint_file: Path | None = None,
    kubeconfig_file: Path | None = None,
) -> str:
    """Resolve the active Kubernetes control-plane hostname from monitor sample, endpoint file, or kubelet.conf."""
    target = str((mon or {}).get("target") or "").strip()
    if target:
        return target
    ep_path = endpoint_file if endpoint_file is not None else MONITOR_ENDPOINT_FILE
    kc_path = kubeconfig_file if kubeconfig_file is not None else KUBECONFIG_FILE
    for candidate in (ep_path, kc_path):
        try:
            if candidate.is_file():
                text = candidate.read_text(encoding="utf-8", errors="ignore")
                m = re.search(r"https://([a-zA-Z0-9.-]+)", text)
                if m:
                    return m.group(1)
        except Exception:
            pass
    return ""


def extract_k8s_node_detail(node_obj: dict) -> dict:
    """Extract taints, pressure conditions, allocatable/capacity quantities, and public labels from a K8s Node."""
    status = node_obj.get("status") or {}
    conds = status.get("conditions") or []
    alloc = status.get("allocatable") or {}
    cap = status.get("capacity") or {}
    raw_labels = (node_obj.get("metadata") or {}).get("labels") or {}
    labels = {
        str(k): str(v)
        for k, v in raw_labels.items()
        if isinstance(k, str)
        and (
            k.startswith("nvidia.com/")
            or k.startswith("onthetaedgecloud.com/")
            or k in ("kubernetes.io/arch", "kubernetes.io/os")
        )
    }
    return {
        "taints": (node_obj.get("spec") or {}).get("taints") or [],
        "pressure": [
            {"type": c.get("type"), "status": c.get("status")}
            for c in conds
            if isinstance(c, dict) and str(c.get("type") or "").endswith("Pressure")
        ],
        "allocatable": {
            "cpu": str(alloc.get("cpu") or ""),
            "memory": str(alloc.get("memory") or ""),
            "ephemeral_storage": str(alloc.get("ephemeral-storage") or alloc.get("ephemeral_storage") or ""),
            "gpu": str(alloc.get("nvidia.com/gpu") or alloc.get("gpu") or "0"),
        },
        "capacity": {
            "cpu": str(cap.get("cpu") or ""),
            "memory": str(cap.get("memory") or ""),
            "ephemeral_storage": str(cap.get("ephemeral-storage") or cap.get("ephemeral_storage") or ""),
            "gpu": str(cap.get("nvidia.com/gpu") or cap.get("gpu") or "0"),
        },
        "labels": labels,
    }


def metrics_from_node_labels(labels: dict, cp_host: str) -> dict:
    """Placement metrics from the node's nvidia.com / onthetaedgecloud.com labels (shard falls back to cp_host)."""
    metrics: dict = {}
    shard = normalize_shard(labels.get("onthetaedgecloud.com/shard"), cp_host)
    if shard:
        metrics["shard"] = shard
    gpu_product = str(labels.get("nvidia.com/gpu.product") or "").strip()
    if gpu_product:
        metrics["gpu_model"] = gpu_product
    country = str(labels.get("onthetaedgecloud.com/country") or "").replace("_", " ").strip()
    province = str(labels.get("onthetaedgecloud.com/province") or "").replace("_", " ").strip()
    if country and province:
        metrics["node_location"] = f"{country} / {province}"
    elif country or province:
        metrics["node_location"] = country or province
    for lbl_key, met_key in (
        ("onthetaedgecloud.com/download-speed-mbps", "download_speed_mbps"),
        ("onthetaedgecloud.com/upload-speed-mbps", "upload_speed_mbps"),
    ):
        speed = source_number(labels.get(lbl_key))  # the label's own number, not cut to a whole one
        if speed is not None:
            metrics[met_key] = speed
    # The two labels as Theta's agent sets them. Versions before 0.4.0 sent them as one text,
    # "busy (allocated_compute)".
    gpu_state = str(labels.get("onthetaedgecloud.com/host-gpu-state") or "").strip()
    if gpu_state:
        metrics["k8s_host_gpu_state"] = gpu_state
        metrics["k8s_host_gpu_reason"] = str(labels.get("onthetaedgecloud.com/host-gpu-reason") or "").strip()
    return metrics


def evaluate_node_detail(k8s_info: dict, now: datetime) -> tuple[dict, list[str]]:
    """Raw Kubernetes node settings and control-plane reachability from the node detail and monitor sample.

    `schedulable` itself comes from read_recovery_and_k8s_state; here it only drives the warning text.
    """
    # cordoned_since and cordoned_hours are sent on every run, null while the node accepts jobs:
    # nfleet-node repeats a key the probe leaves out for up to 30 minutes.
    metrics: dict = {"cordoned_since": None, "cordoned_hours": None}
    warnings: list[str] = []
    detail = k8s_info.get("node_detail")
    if isinstance(detail, dict):
        metrics["k8s_node_reported"] = detail

    taints = [t for t in (detail or {}).get("taints") or [] if isinstance(t, dict)]
    cordon_taint = next((t for t in taints if t.get("key") == UNSCHEDULABLE_TAINT), None)
    if detail is not None:
        metrics["node_taints"] = ", ".join(f"{t.get('key')}:{t.get('effect')}" for t in taints) or "none"
        pressured = [
            str(p.get("type"))
            for p in detail.get("pressure") or []
            if isinstance(p, dict) and p.get("status") == "True"
        ]
        metrics["node_pressure"] = ", ".join(pressured) or "none"
        metrics["node_under_pressure"] = bool(pressured)
        others = [x for x in pressured if x != "DiskPressure"]  # DiskPressure has its own warning
        if others:
            warnings.append(f"Kubernetes node under {', '.join(others)}")

    # `schedulable` (recovery status or kubectl) is authoritative; the monitor's taint list can be a
    # minute older and still show a cordon recovery just lifted, so the taint only supplies the time.
    # Only a registered, Ready node can be cordoned; a node that is not up yet is just not ready.
    if k8s_info.get("node_ready") and not k8s_info.get("schedulable"):
        since = str((cordon_taint or {}).get("timeAdded") or "")
        if since:
            try:
                metrics["cordoned_since"] = rfc3339(parse_z(since))
            except Exception:
                warnings.append(f"the cordon taint's timeAdded is not a time: {since!r}"[:160])
            try:
                metrics["cordoned_hours"] = round(max(0.0, (now - parse_z(since)).total_seconds()) / 3600.0, 2)
            except Exception:
                pass
        when = f" since {since}" if since else ""
        warnings.append(f"Kubernetes node is unschedulable (cordoned){when}: EdgeCloud sends it no new jobs")

    mon = k8s_info.get("monitor") or {}
    cp_host = str(k8s_info.get("control_plane_host") or mon.get("target") or "").strip()
    if cp_host:
        metrics["control_plane_host"] = cp_host

    labels = (detail or {}).get("labels") if isinstance(detail, dict) else None
    metrics.update(metrics_from_node_labels(labels if isinstance(labels, dict) else {}, cp_host))

    alloc = (detail or {}).get("allocatable") if isinstance(detail, dict) else None
    if isinstance(alloc, dict) and alloc:
        cpu_alloc = parse_k8s_cpu(alloc.get("cpu"))
        if cpu_alloc is not None:
            metrics["k8s_cpu_allocatable"] = cpu_alloc
        mem_gib = parse_k8s_gib(alloc.get("memory"))
        if mem_gib is not None:
            metrics["k8s_memory_allocatable_gib"] = mem_gib
        stor_gib = parse_k8s_gib(alloc.get("ephemeral_storage") or alloc.get("ephemeral-storage"))
        if stor_gib is not None:
            metrics["k8s_storage_allocatable_gib"] = stor_gib

    https = mon.get("https")
    if isinstance(https, dict) and "ok" in https:
        metrics["control_plane_ok"] = https.get("ok") is True
        if not metrics["control_plane_ok"]:
            warnings.append("EdgeCloud control plane unreachable over HTTPS from inside the container")
        try:
            metrics["control_plane_latency_ms"] = int(round(float(https.get("total_seconds")) * 1000))
        except (TypeError, ValueError):
            pass
    dns = mon.get("dns")
    if isinstance(dns, dict) and isinstance(dns.get("elapsed_ms"), (int, float)):
        metrics["dns_latency_ms"] = int(dns["elapsed_ms"])
    if isinstance(mon.get("alerts"), list):
        metrics["monitor_alerts"] = ", ".join(str(a) for a in mon["alerts"]) or "none"
    return metrics, warnings


def read_recovery_and_k8s_state(machine_id: str, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc).replace(microsecond=0)
    now_unix = int(now.timestamp())
    info: dict = {
        "node_ready": False,
        "disk_pressure": False,
        "schedulable": False,
        "gpu_allocatable": 0,
        "active_jobs": 0,
        "recovery_reason": "initializing",
        "recovery_budget_used": 0,
        "recovery_fresh": False,
        "recovery_health": {},
    }

    recovery_at = None
    if RECOVERY_STATUS_FILE.is_file():
        try:
            rec = json.loads(RECOVERY_STATUS_FILE.read_text(encoding="utf-8"))
            observed = rec.get("observed_unix") if isinstance(rec, dict) else None
            if type(observed) in (int, float) and 0 <= now_unix - observed <= FRESH_RECOVERY_MAX_AGE_SECONDS:
                recovery_at = observed
                info["recovery_fresh"] = True
                info["node_ready"] = rec.get("node_ready") is True
                info["disk_pressure"] = rec.get("disk_pressure") is True
                info["schedulable"] = rec.get("schedulable") is True
                try:
                    info["gpu_allocatable"] = int(Decimal(str(rec.get("gpu_allocatable") or 0)))
                except Exception:
                    info["gpu_allocatable"] = 0
                info["recovery_reason"] = str(rec.get("reason") or "healthy")
                if info["disk_pressure"] and info["recovery_reason"] in ("healthy", "initializing", "checks_pending"):
                    info["recovery_reason"] = "disk_pressure"
                try:
                    info["recovery_budget_used"] = int(rec.get("budget_used") or 0)
                except (TypeError, ValueError):
                    info["recovery_budget_used"] = 0
                info["recovery_health"] = {
                    k: str(rec.get(k) or "unknown")
                    for k in ("connection_status", "gpu_detected", "gpu_verified", "network_test")
                }
        except Exception:
            pass

    # Read the monitor once. RPC context and Kubernetes observations are
    # independent. An older node sample cannot reverse a newer condition.
    mon_sample = read_fresh_monitor_status(now_unix)
    if mon_sample is not None:
        info["monitor"] = mon_sample
        mon_health = mon_sample.get("health")
        if (info["recovery_health"].get("connection_status") in (None, "", "unknown")
                and isinstance(mon_health, dict)
                and mon_health.get("connection_status") not in (None, "", "unknown")):
            info["recovery_fresh"] = True
            info["recovery_health"] = {k: str(mon_health.get(k) or "unknown") for k in STATUS_CHECKS}
        mon_node = mon_sample.get("node")
        if isinstance(mon_node, dict):
            if "ready" in mon_node and (recovery_at is None or mon_sample["observed_unix"] > recovery_at):
                info["node_ready"] = mon_node.get("ready") is True
                info["schedulable"] = mon_node.get("schedulable") is True
                try:
                    info["gpu_allocatable"] = int(Decimal(str(mon_node.get("gpu_allocatable") or 0)))
                except Exception:
                    info["gpu_allocatable"] = 0
            info["node_detail"] = {
                "taints": mon_node.get("taints") or [],
                "pressure": mon_node.get("pressure") or [],
                "allocatable": mon_node.get("allocatable") or {},
                "capacity": mon_node.get("capacity") or {},
                "labels": mon_node.get("labels") or {},
            }

    cp_host = read_control_plane_host(mon_sample)
    if cp_host:
        info["control_plane_host"] = cp_host

    need_kubectl = (
        not info["recovery_fresh"]
        or not info["node_ready"]
        or not isinstance((info.get("node_detail") or {}).get("labels"), dict)
        or not (info.get("node_detail") or {}).get("labels")
    )
    if need_kubectl and machine_id and KUBECONFIG_FILE.is_file():
        try:
            proc = subprocess.run(
                [
                    "kubectl",
                    f"--kubeconfig={KUBECONFIG_FILE}",
                    "--request-timeout=4s",
                    "get",
                    "node",
                    machine_id,
                    "-o",
                    "json",
                ],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                node_obj = json.loads(proc.stdout)
                conds = (node_obj.get("status") or {}).get("conditions") or []
                ready_vals = [c.get("status") for c in conds if c.get("type") == "Ready"]
                dp_vals = [c.get("status") for c in conds if c.get("type") == "DiskPressure"]
                info["node_ready"] = bool(ready_vals and ready_vals[0] == "True")
                info["disk_pressure"] = bool(dp_vals and dp_vals[0] == "True")
                info["schedulable"] = not bool((node_obj.get("spec") or {}).get("unschedulable"))
                info["node_detail"] = extract_k8s_node_detail(node_obj)
                alloc = ((node_obj.get("status") or {}).get("allocatable")) or {}
                info["gpu_allocatable"] = int(Decimal(str(alloc.get("nvidia.com/gpu") or 0)))
                if info["disk_pressure"]:
                    info["recovery_reason"] = "disk_pressure"
                elif info["node_ready"] and info["recovery_reason"] == "initializing":
                    info["recovery_reason"] = "healthy"
        except Exception:
            pass

    cust_count = count_customer_containers()
    if cust_count is not None:
        info["active_jobs"] = cust_count

    return info


def query_gpu_metrics() -> dict:
    try:
        proc = subprocess.run(
            [
                "nvidia-smi",
                "--query-gpu=utilization.gpu,memory.used,temperature.gpu,memory.total",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=4,
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            return {}
        return parse_gpu_query(proc.stdout)
    except Exception:
        return {}


def parse_gpu_query(text: str) -> dict:
    """Parse `nvidia-smi --query-gpu=utilization.gpu,memory.used,temperature.gpu,memory.total` CSV output."""
    utils: list[int] = []
    mems: list[int] = []
    temps: list[int] = []
    totals: list[int] = []
    for line in text.strip().splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) >= 3:
            try:
                utils.append(int(float(parts[0])))
                mems.append(int(float(parts[1])))
                temps.append(int(float(parts[2])))
            except ValueError:
                continue
            if len(parts) >= 4:
                try:
                    totals.append(int(float(parts[3])))
                except ValueError:
                    pass
    if not utils:
        return {}
    # nvidia-smi inside this container, under names of the type's own: nfleet-node measures the
    # host's GPUs itself (nfleet_gpu_...). The utilisation is the average over the GPUs, not rounded.
    average = sum(utils) / len(utils)
    out = {
        "client_gpu_utilization_pct": int(average) if average.is_integer() else average,
        "client_gpu_memory_used_mib": sum(mems),
        "client_gpu_temp_c": max(temps),
    }
    if totals:
        out["client_gpu_memory_total_mib"] = sum(totals)
    return out


def query_gpu_process_memory_mib() -> int | None:
    """Sum of GPU memory held by compute processes visible to nvidia-smi inside this container.

    Inside the EdgeCloud container the nested Kubernetes pods' processes are listed, while host
    processes (a desktop ComfyUI, games, ...) are not. The difference between memory.used and this
    sum is therefore the best available estimate of VRAM held outside the node.
    """
    try:
        proc = subprocess.run(
            ["nvidia-smi", "--query-compute-apps=pid,used_memory", "--format=csv,noheader,nounits"],
            capture_output=True,
            text=True,
            timeout=4,
            check=False,
        )
        if proc.returncode != 0:
            return None
        total = 0
        for line in proc.stdout.strip().splitlines():
            parts = [p.strip() for p in line.split(",")]
            if len(parts) >= 2:
                try:
                    total += int(float(parts[1]))
                except ValueError:
                    continue
        return total
    except Exception:
        return None


def list_node_pods(machine_id: str, timeout: float = 5.0) -> list[dict] | None:
    """Pods scheduled on this node (kubelet credentials may list pods; pods/log is forbidden)."""
    if not machine_id or not KUBECONFIG_FILE.is_file():
        return None
    try:
        proc = subprocess.run(
            [
                "kubectl",
                f"--kubeconfig={KUBECONFIG_FILE}",
                f"--request-timeout={int(timeout)}s",
                "get",
                "pods",
                "-A",
                f"--field-selector=spec.nodeName={machine_id}",
                "-o",
                "json",
            ],
            capture_output=True,
            text=True,
            timeout=timeout + 1.0,
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            return None
        items = (json.loads(proc.stdout) or {}).get("items")
        return items if isinstance(items, list) else None
    except Exception:
        return None


def summarize_node_pods(items: list[dict]) -> dict:
    """Reduce a pod list to what contention detection and candidate-pool state need."""
    customer_running = 0
    active_pods: list[str] = []
    user_deployments: list[str] = []
    ondemand: list[dict] = []
    evicted: list[dict] = []
    for pod in items or []:
        if not isinstance(pod, dict):
            continue
        meta = pod.get("metadata") or {}
        ns = str(meta.get("namespace") or "")
        name = str(meta.get("name") or "")
        pod_status = pod.get("status") or {}
        phase = str(pod_status.get("phase") or "")
        reason = str(pod_status.get("reason") or "")
        statuses = pod_status.get("containerStatuses") or []
        running = False
        waiting_reason = ""
        waiting_message = ""
        restarts = 0
        last_reason = ""
        last_message = ""
        last_exit = None
        last_finished = ""
        for cs in statuses:
            if not isinstance(cs, dict):
                continue
            st = cs.get("state") or {}
            if isinstance(st.get("running"), dict):
                running = True
            waiting = st.get("waiting")
            if isinstance(waiting, dict) and waiting.get("reason"):
                waiting_reason = str(waiting.get("reason"))
                if waiting.get("message"):
                    waiting_message = " ".join(str(waiting.get("message")).split())
            try:
                restarts = max(restarts, int(cs.get("restartCount") or 0))
            except (TypeError, ValueError):
                pass
            term = (cs.get("lastState") or {}).get("terminated")
            if isinstance(term, dict):
                last_reason = str(term.get("reason") or last_reason)
                if term.get("message"):
                    last_message = " ".join(str(term.get("message")).split())
                if term.get("exitCode") is not None:
                    try:
                        last_exit = int(term.get("exitCode"))
                    except (TypeError, ValueError):
                        pass
                last_finished = str(term.get("finishedAt") or last_finished)
        if running and ns and not is_platform_workload(ns, name):
            customer_running += 1
            if ns and name:
                active_pods.append(f"{ns}/{name}")
        if ns.startswith("user-") and (running or (phase in ("Pending", "Running") and reason != "Evicted")):
            user_deployments.append(f"{ns}/{name}" if name else ns)
        if ns and not is_platform_workload(ns, name) and reason == "Evicted":
            finished = ""
            for cs in statuses:
                term = (cs.get("state") or {}).get("terminated") if isinstance(cs, dict) else None
                if isinstance(term, dict) and term.get("finishedAt"):
                    finished = str(term.get("finishedAt"))
            owners = [o.get("name") for o in meta.get("ownerReferences") or [] if isinstance(o, dict) and o.get("name")]
            evicted.append(
                {
                    "name": f"{ns}/{name}",
                    "owner": str(owners[0] if owners else (meta.get("labels") or {}).get("app") or name),
                    "evicted_at": finished or str(meta.get("creationTimestamp") or ""),
                    "message": " ".join(str(pod_status.get("message") or "").split()),
                }
            )
        if ns == "ondemand":
            ondemand.append(
                {
                    "name": name,
                    "running": running,
                    "waiting_reason": waiting_reason,
                    "waiting_message": waiting_message,
                    "restarts": restarts,
                    "last_reason": last_reason,
                    "last_message": last_message,
                    "last_exit_code": last_exit,
                    "last_finished_at": last_finished,
                }
            )
    return {
        "customer_running": customer_running,
        "active_pods": active_pods,
        "user_deployments": user_deployments,
        "ondemand": ondemand,
        "evicted": evicted,
    }


def evaluate_pod_evictions(pods: dict | None, now: datetime) -> tuple[dict, list[str]]:
    """Count customer pods kubelet evicted recently; a steady stream means Theta keeps re-creating a pod this node cannot run.

    Seen 2026-11-06: a deployment whose template set cpu/memory/ephemeral-storage limits to 0 was evicted
    ("Pod ephemeral local storage usage exceeds the total limit of containers 0") about 10 s after each start,
    ~95 times an hour, while holding the node's only GPU. Returns (metrics, warnings); pod_eviction_churn
    marks the node DEGRADED (manifest telemetry.readiness.degraded_when).
    """
    # The three details are sent on every run, empty when there is nothing to report, so that
    # nfleet-node does not repeat an eviction that is over for 30 minutes.
    metrics: dict = {
        "evicted_pods_30m": 0,
        "pod_eviction_churn": False,
        "evicting_workload": "",
        "last_eviction_reason": "",
        "last_eviction_at": None,
    }
    warnings: list[str] = []
    recent: list[dict] = []
    for ev in list((pods or {}).get("evicted") or []):
        at = str(ev.get("evicted_at") or "")
        try:
            age = (now - parse_z(at)).total_seconds()
        except Exception:
            continue
        if 0 <= age <= EVICTION_WINDOW_SECONDS:
            recent.append(ev)
    metrics["evicted_pods_30m"] = len(recent)
    if not recent:
        return metrics, warnings
    recent.sort(key=lambda e: str(e.get("evicted_at") or ""))
    last = recent[-1]
    metrics["last_eviction_at"] = rfc3339(parse_z(str(last.get("evicted_at"))))
    reason = str(last.get("message") or "")
    if reason:
        metrics["last_eviction_reason"] = reason[:200]
    owners = sorted({str(e.get("owner") or "") for e in recent if e.get("owner")})
    churn = len(recent) >= EVICTION_CHURN_MIN_PODS
    metrics["pod_eviction_churn"] = churn
    if churn:
        metrics["evicting_workload"] = ", ".join(owners)[:200]
        warnings.append(
            f"kubelet evicted {len(recent)} customer pod(s) in {EVICTION_WINDOW_SECONDS // 60} min and Theta keeps re-creating them"
            f" ({', '.join(owners)}); the pod holds the GPU, so no other work can land. Last reason: {reason or 'unknown'}"
        )
    return metrics, warnings


def read_last_uncordon(now: datetime, path: Path | None = None) -> dict:
    """The last uncordon-after-restart record written by experiment-uncordon or recovery.sh, or {}."""
    path = path or LAST_UNCORDON_FILE
    try:
        rec = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    if not isinstance(rec, dict) or not rec.get("at"):
        return {}
    try:
        parse_z(str(rec["at"]))
    except Exception:
        return {}
    return rec


def uncordon_metrics(rec: dict) -> dict:
    """restart_cordon_seconds and last_restart_uncordon_at from an uncordon record."""
    if not rec:
        return {}
    metrics: dict = {"last_restart_uncordon_at": rfc3339(parse_z(str(rec.get("at"))))}
    secs = rec.get("cordoned_seconds")
    if isinstance(secs, (int, float)) and not isinstance(secs, bool) and secs >= 0:
        metrics["restart_cordon_seconds"] = int(secs)
    return metrics


def uncordon_event(rec: dict) -> dict:
    """The event of one uncordon after a restart: its details in fields, the record beside them."""
    fields: dict = {"by": str(rec.get("by") or "")}
    for key in ("cordoned_seconds", "seconds_after_boot"):
        value = rec.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 0:
            fields[key] = value
    return {
        "type": "node_uncordoned_after_restart",
        "occurred_at": rfc3339(parse_z(str(rec.get("at")))),
        "fields": fields,
        "source": rec,
    }


def claim_probe_event(key: str, value: str, stamp_dir: Path | None = None) -> bool:
    """True once per distinct value of key: the stamp file records what was last emitted, so nfleet gets one event, not one per probe run."""
    stamp = (stamp_dir or EVENT_STAMP_DIR) / f".event-{key}"
    try:
        if stamp.is_file() and stamp.read_text(encoding="utf-8").strip() == value:
            return False
        stamp.parent.mkdir(parents=True, exist_ok=True)
        stamp.write_text(value, encoding="utf-8")
        return True
    except OSError:
        return False


def find_oom_error(log_text: str) -> str:
    """Return the first CUDA/GPU out-of-memory line in a container log, trimmed for telemetry."""
    for line in (log_text or "").splitlines():
        low = line.lower()
        if any(pat in low for pat in GPU_OOM_PATTERNS):
            cleaned = " ".join(line.strip().split())
            return cleaned[:240]
    return ""


def last_exited_container_id(pod_name: str) -> str:
    """ID of the most recently exited container of pod_name via crictl, or ''."""
    if not pod_name:
        return ""
    try:
        proc = subprocess.run(
            ["crictl", "--runtime-endpoint", CRICTL_ENDPOINT, "ps", "-a", "-o", "json"],
            capture_output=True,
            text=True,
            timeout=4,
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            return ""
        containers = (json.loads(proc.stdout) or {}).get("containers") or []
        candidates = []
        for c in containers:
            if not isinstance(c, dict):
                continue
            labels = c.get("labels") or {}
            if str(labels.get("io.kubernetes.pod.name") or "") != pod_name:
                continue
            if str(c.get("state") or "") != "CONTAINER_EXITED":
                continue
            try:
                created = int(c.get("createdAt") or 0)
            except (TypeError, ValueError):
                created = 0
            candidates.append((created, str(c.get("id") or "")))
        if not candidates:
            return ""
        candidates.sort(reverse=True)
        return candidates[0][1]
    except Exception:
        return ""


def last_exited_container_log(pod_name: str, tail: int = 200) -> str:
    """Log tail of the most recently exited container of pod_name via crictl (works without pods/log RBAC)."""
    cid = last_exited_container_id(pod_name)
    if not cid:
        return ""
    try:
        logs = subprocess.run(
            ["crictl", "--runtime-endpoint", CRICTL_ENDPOINT, "logs", "--tail", str(tail), cid],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        return (logs.stdout or "") + "\n" + (logs.stderr or "")
    except Exception:
        return ""


def last_exited_container_error(pod_name: str) -> str:
    """Runtime status reason/message of the most recently exited container of pod_name via crictl inspect."""
    cid = last_exited_container_id(pod_name)
    if not cid:
        return ""
    try:
        insp = subprocess.run(
            ["crictl", "--runtime-endpoint", CRICTL_ENDPOINT, "inspect", cid],
            capture_output=True,
            text=True,
            timeout=4,
            check=False,
        )
        if insp.returncode != 0 or not insp.stdout.strip():
            return ""
        status = (json.loads(insp.stdout) or {}).get("status") or {}
        reason = str(status.get("reason") or "").strip()
        msg = " ".join(str(status.get("message") or "").split())
        if reason and msg:
            return f"{reason}: {msg}"[:240]
        return (msg or reason)[:240]
    except Exception:
        return ""


def evaluate_nvidia_mounts(mountinfo_text: str | None = None) -> tuple[dict, list[str]]:
    """Detect NVIDIA driver binaries or shared libraries bind-mounted into this container that were
    unlinked on the host (//deleted in /proc/1/mountinfo) after a host driver upgrade without reboot.

    Ignores /run/nvidia-persistenced/socket so a harmless persistenced restart does not false-alert.
    Returns (metrics, warnings); gpu_mounts_stale marks the node DEGRADED (manifest degraded_when).
    """
    if mountinfo_text is None:
        try:
            mountinfo_text = Path("/proc/1/mountinfo").read_text(encoding="utf-8", errors="ignore")
        except OSError:
            return {"gpu_mounts_stale": False}, []

    stale_paths: list[str] = []
    for line in mountinfo_text.splitlines():
        parts = line.split()
        if len(parts) < 5:
            continue
        root_path, mount_point = parts[3], parts[4]
        if not root_path.endswith("//deleted"):
            continue
        mp_low = mount_point.lower()
        is_nvidia_bin = mp_low.startswith("/usr/bin/nvidia-") or mp_low.startswith("/usr/local/bin/nvidia-")
        is_nvidia_lib = "nvidia" in mp_low and ".so" in mp_low
        if is_nvidia_bin or is_nvidia_lib:
            stale_paths.append(mount_point)

    if not stale_paths:
        return {"gpu_mounts_stale": False}, []

    sample = stale_paths[0]
    return (
        {"gpu_mounts_stale": True},
        [
            f"host NVIDIA driver files were replaced under this container ({len(stale_paths)} stale //deleted mounts, e.g. {sample}); "
            "nested workload pods cannot start until the host is rebooted"
        ],
    )


def evaluate_pod_crashloop(
    pods: dict | None,
    gpu_contention: bool = False,
    last_oom_error: str = "",
    inspect_lookup=None,
) -> tuple[dict, list[str]]:
    """Detect scheduled on-demand pods stuck in StartError / CrashLoopBackOff for non-OOM reasons.

    When runc fails to start a pod (e.g. missing/stale bind-mount, exit 128 StartError), container
    logs are empty so OOM detection does not fire and active_jobs stays 0. Returns (metrics, warnings);
    ondemand_pod_crashloop marks the node DEGRADED (manifest telemetry.readiness.degraded_when).
    """
    metrics: dict = {"ondemand_pod_crashloop": False}
    warnings: list[str] = []
    ondemand = list((pods or {}).get("ondemand") or [])
    if not ondemand:
        return metrics, warnings

    # CUDA OOM is owned by gpu_contention (which has its own dedicated alert rule in nfleet).
    if gpu_contention and last_oom_error:
        return metrics, warnings

    failing: list[tuple[int, str, str, str]] = []
    for pod in ondemand:
        if pod.get("running"):
            continue
        name = str(pod.get("name") or "")
        restarts = int(pod.get("restarts") or 0)
        waiting_reason = str(pod.get("waiting_reason") or "")
        last_reason = str(pod.get("last_reason") or "")
        is_crashloop = (
            (waiting_reason in CRASHLOOP_WAITING_REASONS and restarts >= CRASHLOOP_MIN_RESTARTS)
            or (waiting_reason in CRASHLOOP_START_REASONS and (restarts >= 1 or bool(pod.get("waiting_message"))))
            or (restarts >= CRASHLOOP_MIN_RESTARTS and last_reason in ("StartError", "ContainerCannotRun", "Error"))
        )
        if not is_crashloop:
            continue
        detail = str(pod.get("last_message") or "").strip() or str(pod.get("waiting_message") or "").strip()
        if not detail and inspect_lookup and name:
            detail = str(inspect_lookup(name) or "").strip()
        reason = last_reason or waiting_reason or "CrashLoopBackOff"
        failing.append((restarts, name, reason, detail[:240]))

    if not failing:
        return metrics, warnings

    failing.sort(reverse=True)
    restarts, pod_name, reason, detail = failing[0]
    metrics["ondemand_pod_crashloop"] = True
    err_text = f"{reason}: {detail}"[:240] if (detail and not detail.startswith(reason)) else (detail or reason)[:240]
    if not last_oom_error and err_text:
        metrics["ondemand_pod_last_error"] = err_text
    if detail:
        warnings.append(f"on-demand pod {pod_name} is failing to start ({reason}, {restarts} restarts): {detail}")
    else:
        warnings.append(f"on-demand pod {pod_name} is failing to start ({reason}, {restarts} restarts)")
    return metrics, warnings


def evaluate_gpu_contention(
    gpu_live: dict,
    visible_mib: int | None,
    pods: dict | None,
    now: datetime,
    last_error_lookup=None,
) -> tuple[dict, list[str]]:
    """Derive GPU contention metrics and operator warnings.

    Contention is reported when VRAM that no pod of this node accounts for exceeds
    GPU_CONTENTION_RATIO of the card, or when an on-demand pod restarted recently with a
    CUDA out-of-memory error in its last log. Returns (metrics, warnings).
    """
    metrics: dict = {}
    warnings: list[str] = []
    used = int(gpu_live.get("client_gpu_memory_used_mib") or 0)
    total = int(gpu_live.get("client_gpu_memory_total_mib") or 0)
    pods = pods or {}
    customer_running = int(pods.get("customer_running") or 0)
    ondemand = list(pods.get("ondemand") or [])

    external: int | None = None
    if total > 0:
        if visible_mib is not None:
            external = max(0, used - int(visible_mib))
        elif customer_running == 0 and pods:
            external = used
    if external is not None:
        metrics["gpu_memory_external_mib"] = external

    restarts = 0
    last_error = ""
    oom_recent = False
    for pod in ondemand:
        restarts = max(restarts, int(pod.get("restarts") or 0))
        if int(pod.get("restarts") or 0) <= 0 and not pod.get("waiting_reason"):
            continue
        log_text = last_error_lookup(pod.get("name") or "") if last_error_lookup else ""
        err = find_oom_error(log_text)
        if not err:
            continue
        last_error = err
        recent = str(pod.get("waiting_reason") or "") != "" or not pod.get("running")
        finished = str(pod.get("last_finished_at") or "")
        if finished:
            try:
                age = (now - parse_z(finished)).total_seconds()
                recent = recent or 0 <= age <= GPU_OOM_RECENT_SECONDS
            except Exception:
                recent = True
        else:
            recent = True
        oom_recent = oom_recent or recent
    metrics["ondemand_pod_restarts"] = restarts
    if last_error:
        metrics["ondemand_pod_last_error"] = last_error

    external_ratio = (external / total) if (external is not None and total > 0) else 0.0
    external_high = external_ratio >= GPU_CONTENTION_RATIO
    contention = external_high or oom_recent
    metrics["gpu_contention"] = contention
    if contention:
        held = ""
        if external is not None and total > 0:
            held = f" ({external / 1024:.1f} GB of {total / 1024:.0f} GB)"
        if external_high and oom_recent:
            warnings.append(f"GPU memory held by a process outside the node{held}; Theta jobs are failing with CUDA OOM")
        elif external_high:
            warnings.append(f"GPU memory held by a process outside the node{held} while no Theta workload is running")
        else:
            warnings.append(
                f"Theta on-demand pod restarted {restarts} time(s), last error: {last_error}"
            )
    return metrics, warnings


def evaluate_work_starvation(active_jobs: int, last_paid_s: str | None, now: datetime, *,
                             coverage_current: bool = True) -> tuple[dict, list[str]]:
    """Flag pods that are scheduled but have not produced a paid job/deployment for WORK_STARVED_HOURS."""
    # A gap may hide newer work. A recent paid event still rules out starvation.
    metrics: dict = {
        "work_starved": None if active_jobs and not coverage_current else False,
        "last_paid_job_at": None, "hours_since_paid_job": None,
    }
    warnings: list[str] = []
    if not last_paid_s:
        return metrics, warnings
    try:
        last_paid = parse_z(last_paid_s)
        hours = max(0.0, (now - last_paid).total_seconds() / 3600.0)
    except Exception:
        warnings.append(f"the ledger's last paid time is not a time: {last_paid_s!r}"[:160])
        return metrics, warnings
    metrics["last_paid_job_at"] = rfc3339(last_paid)
    metrics["hours_since_paid_job"] = round(hours, 1)
    starved = active_jobs > 0 and hours >= WORK_STARVED_HOURS
    if starved and not coverage_current:
        return metrics, warnings
    metrics["work_starved"] = starved
    if starved:
        warnings.append(
            f"no paid job or deployment completed for {int(hours)}h while {active_jobs} workload pod(s) are scheduled"
        )
    return metrics, warnings


def nvidia_components(detail: dict | None) -> list[dict]:
    """NVIDIA driver and CUDA runtime versions from the node's nvidia.com labels, as probe components."""
    labels = (detail or {}).get("labels") if isinstance(detail, dict) else None
    if not isinstance(labels, dict):
        return []
    out = []
    for name, label, key in (
        ("nvidia-driver", "NVIDIA driver", "nvidia.com/cuda.driver-version.full"),
        ("cuda", "CUDA runtime", "nvidia.com/cuda.runtime-version.full"),
    ):
        version = str(labels.get(key) or "").strip()
        if version:
            out.append({"name": name, "label": label, "version": version, "source": f"node label {key}"})
    return out


UNKNOWN_MARKET = {"candidate_pool_state": "unknown", "candidate_listed": None,
                  "controller_spec_reported": None, "controller_price_hr": None, "controller_spec_drift": None}


def fetch_theta_market_info(
    machine_id: str,
    gpu_model: str = "",
    shard: str = "",
    active_jobs: int = 0,
    price_hr: int | None = None,
    k8s_storage_gib: float | None = None,
    user_deployment_active: bool = False,
    timeout: float = 4.0,
    cache_path: Path = MARKET_CACHE_PATH,
    fetch_json=None,
    now_ts: float | None = None,
) -> tuple[dict, list[str]]:
    """Query Theta's public community node-spec and candidate pool APIs (cached 5m; 1m while re-listing) and compare against live K8s state."""
    if not machine_id:
        return {}, []
    now = time.time() if now_ts is None else float(now_ts)
    # A successful spec read says nothing about when the pool last answered.
    # Older cache files have only one shared timestamp, so refresh both once.
    cache = {}
    try:
        saved = json.loads(cache_path.read_text(encoding="utf-8"))
        if isinstance(saved, dict) and saved.get("machine_id") == machine_id and "timestamp" not in saved:
            cache = saved
    except (OSError, ValueError):
        pass

    def fresh(at, ttl):
        return type(at) in (int, float) and 0 <= now - at < ttl

    def valid_pool(nodes):
        return isinstance(nodes, list) and all(
            isinstance(n, dict) and isinstance(n.get("node"), str) and n["node"].strip() for n in nodes
        )

    def _default_fetch(url: str) -> dict:
        req = urllib.request.Request(
            url,
            headers={"Accept": "application/json", "User-Agent": HTTP_USER_AGENT},
        )
        with _NO_PROXY_OPENER.open(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    getter = fetch_json or _default_fetch
    spec_entry = cache.get("spec")
    nodes_list = cache.get("nodes")
    last_ok_at = cache.get("last_ok_at")
    if not fresh(last_ok_at, CANDIDATE_RELISTING_GRACE_SECONDS):
        last_ok_at = None
    changed = False
    if not isinstance(spec_entry, dict) or not fresh(cache.get("spec_at"), MARKET_CACHE_TTL_SECONDS):
        spec_entry = None
        try:
            spec_body = getter(f"{THETA_NODE_SPEC_URL}{machine_id}").get("body")
            if isinstance(spec_body, list) and (not spec_body or isinstance(spec_body[0], dict)):
                spec_entry = spec_body[0] if spec_body else {}
                cache.update(spec=spec_entry, spec_at=now)
                changed = True
        except Exception:
            pass
    cached_listed = valid_pool(nodes_list) and any(n["node"].strip().lower() == machine_id.lower() for n in nodes_list)
    ttl = MARKET_CACHE_TTL_SECONDS if cached_listed or user_deployment_active else MARKET_RECHECK_TTL_SECONDS
    if not valid_pool(nodes_list) or not fresh(cache.get("pool_at"), ttl):
        nodes_list = None
        try:
            nodes_body = getter(THETA_COMMUNITY_NODES_URL).get("body")
            if valid_pool(nodes_body):
                nodes_list = nodes_body
                cache.update(nodes=nodes_list, pool_at=now)
                changed = True
        except Exception:
            pass

    out = dict(UNKNOWN_MARKET)
    warnings: list[str] = []
    if spec_entry is not None:
        # Theta's record of the node as it gave it; {} while it has none.
        out["controller_spec_reported"] = spec_entry
        if spec_entry:
            if not gpu_model and spec_entry.get("GPUModel"):
                out["gpu_model"] = str(spec_entry["GPUModel"]).strip()
            # PriceHr is a whole number of 1/10,000 USD, as price_hr is; sent as that number.
            raw_p = spec_entry.get("PriceHr")
            ctrl_price = whole_number(raw_p)
            if ctrl_price is not None:
                out["controller_price_hr"] = ctrl_price
            elif raw_p not in (None, ""):
                warnings.append(f"Theta's node-spec PriceHr is not a whole number: {raw_p!r}"[:160])
            ctrl_stor = parse_k8s_gib(spec_entry.get("StorageRequest"))
            drifts: list[str] = []
            if ctrl_price is not None and price_hr is not None and ctrl_price != price_hr:
                drifts.append(f"price (${price_text(ctrl_price)} vs ${price_text(price_hr)})")
            if ctrl_stor is not None and k8s_storage_gib is not None and abs(ctrl_stor - k8s_storage_gib) >= 5.0:
                drifts.append(f"storage ({ctrl_stor:.1f} vs {k8s_storage_gib:.1f} GiB)")
            if drifts:
                out["controller_spec_drift"] = ", ".join(drifts)
            elif None not in (ctrl_price, price_hr, ctrl_stor, k8s_storage_gib):
                out["controller_spec_drift"] = "in_sync"

    if nodes_list is not None:
        shard_counts: dict[str, int] = {}
        listed = False
        for n in nodes_list:
            sh = normalize_shard(n.get("shard") or n.get("cluster"))
            if sh:
                shard_counts[sh] = shard_counts.get(sh, 0) + 1
            if str(n.get("node") or "").strip().lower() == machine_id.lower():
                listed = True
        if listed or user_deployment_active:
            last_ok_at = now if user_deployment_active else cache["pool_at"]
        if listed:
            pool_state = "listed"
        elif user_deployment_active:
            pool_state = "rented"
        elif last_ok_at is not None and 0 <= now - last_ok_at < CANDIDATE_RELISTING_GRACE_SECONDS:
            pool_state = "relisting"
        else:
            pool_state = "unlisted"
        out["candidate_listed"] = listed
        out["candidate_pool_state"] = pool_state
        if not listed and active_jobs > 0 and shard and shard_counts and shard not in shard_counts:
            pool_on = ", ".join(s for s, _ in sorted(shard_counts.items(), key=lambda kv: (-kv[1], kv[0])))
            warnings.append(f"busy + unlisted shard ({shard}; candidate pool on {pool_on})")

    if changed or last_ok_at != cache.get("last_ok_at"):
        try:
            cache.update(machine_id=machine_id, last_ok_at=last_ok_at)
            cache_path.write_text(json.dumps(cache), encoding="utf-8")
        except OSError:
            pass
    return out, warnings


# Opt-in, container-local trial. Leave a minute for the probe to sync the two timer
# copies, measure five minutes at either end and reduce failed retries for 30 minutes.
TRIAL_DIR = Path("/run/edgecloud-status-trial")
TRIAL_BEGIN = 360
TRIAL_END = TRIAL_BEGIN + 1800
TRIAL_STOP = TRIAL_END + 300


def trial_start(now: int) -> int | None:
    try:
        start = int((TRIAL_DIR / "start").read_text())
    except (OSError, ValueError):
        return None
    return start if 0 <= now - start < TRIAL_STOP else None


def defer_status(previous: dict, now: int, start: int | None) -> bool:
    comparing = start is not None and TRIAL_BEGIN <= now - start < TRIAL_END
    if not comparing and previous.get("failure_count", 0) < 3:
        return False
    if previous.get("http_status") != 503 or previous.get("error_class") not in STATUS_HISTORY_ERRORS:
        return False
    try:
        return 0 <= now - parse_z(previous["attempted_at"]).timestamp() < 300
    except (ValueError, TypeError, AttributeError, KeyError):
        return False


def trial_record(caller: str, outcome: str, started: float, elapsed: float) -> None:
    try:
        with (TRIAL_DIR / "calls").open("a") as stream:
            stream.write(f"{int(started * 1000)} {caller} {outcome} {round(elapsed * 1000)}\n")
    except OSError:
        pass


def trial_script(data: bytes, caller: str, start: int) -> bytes:
    """Observe only the existing locked curl in the two timer copies. Never replay it."""
    target = b"raw=$(flock -w 5 /run/lock/edgecloud-rpc.lock curl"
    if data.count(target) != 1:
        return data
    # Keep the original shell's command substitution, including its exit code. The lock's
    # distinct conflict code separates unsent calls. No response text goes into the log.
    wrapper = rf"""
trial_status() {{
    local reply rc=0 outcome=transport_error began finished
    began=$(date +%s%3N)
    if (( began < {start * 1000} || began >= {(start + TRIAL_STOP) * 1000} )); then
        flock "$@"
        return $?
    fi
    reply=$(flock -E 75 "$@") || rc=$?
    finished=$(date +%s%3N)
    if (( rc == 75 )); then outcome=lock_busy
    elif (( rc == 0 )); then
        if [[ "$reply" == *"request failed with status code 503"* ]]; then outcome=http_503
        elif jq -e '.result.connection_status' <<< "$reply" >/dev/null 2>&1; then outcome=answer
        else outcome=rpc_error
        fi
    fi
    printf '%s {caller} %s %s\n' "$began" "$outcome" "$((finished-began))" >> '{TRIAL_DIR}/calls' || :
    printf '%s' "$reply"
    return "$rc"
}}
"""
    return data.replace(b"#!/bin/bash\n", b"#!/bin/bash\n" + wrapper.encode(), 1).replace(
        target, target.replace(b"$(flock", b"$(trial_status"))


def sync_runtime_scripts(
    runtime_dir: Path = SCRIPT_DIR,
    sbin_dir: Path = Path("/usr/local/sbin"),
    kubelet_env_file: Path | None = None,
) -> None:
    """Live-sync updated kubelet-limits/recovery/monitor scripts from /managed into /usr/local/sbin without container recreate."""
    start = trial_start(int(time.time()))
    limits_updated = False
    for src_name, dst_name in (
        ("kubelet-limits.sh", "experiment-kubelet-limits"),
        ("recovery.sh", "experiment-recovery"),
        ("monitor.sh", "experiment-monitor"),
    ):
        src = runtime_dir / src_name
        dst = sbin_dir / dst_name
        try:
            if not src.is_file() or not sbin_dir.is_dir():
                continue
            data = src.read_bytes()
            if start is not None and src_name in ("recovery.sh", "monitor.sh"):
                data = trial_script(data, src.stem, start)
            if dst.is_file() and dst.read_bytes() == data:
                continue
            tmp = sbin_dir / f".{dst_name}.tmp"
            tmp.write_bytes(data)
            os.chmod(tmp, 0o755)
            os.replace(tmp, dst)
            if dst_name == "experiment-kubelet-limits":
                limits_updated = True
        except Exception:
            pass

    try:
        if kubelet_env_file is None:
            kubelet_env_file = Path("/etc/default/kubelet") if sbin_dir == Path("/usr/local/sbin") else sbin_dir / "kubelet.default"
        limits_bin = sbin_dir / "experiment-kubelet-limits"
        if kubelet_env_file.is_file() and limits_bin.is_file():
            env_text = kubelet_env_file.read_text(encoding="utf-8", errors="ignore")
            if limits_updated or "--eviction-hard=" not in env_text:
                subprocess.run(
                    [str(limits_bin), "--reconcile-live"],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=15,
                    check=False,
                )
    except Exception:
        pass


def run_healthcheck() -> int:
    # Read-only by design: this runs under Docker's 10 s healthcheck timeout. Script sync (which can
    # restart kubelet through experiment-kubelet-limits --reconcile-live) belongs to start.py and the
    # telemetry probe, never here.
    if not systemd_running():
        return 1
    uptime = container_uptime_seconds()
    if not service_active("containerd"):
        return 1 if uptime > 60 else 0
    if uptime < startup_grace_seconds():
        return 0
    edgecloud_state = service_state("edgecloud")
    kubelet_state = service_state("kubelet")
    if edgecloud_state == "active" and kubelet_state == "active":
        return 0
    if "failed" in (edgecloud_state, kubelet_state):
        # A unit that exhausted its StartLimitBurst stays failed until recovery resets it; a fresh
        # recovery status file must not mask that.
        return 1
    if RECOVERY_STATUS_FILE.is_file():
        try:
            rec = json.loads(RECOVERY_STATUS_FILE.read_text(encoding="utf-8"))
            obs_unix = int(rec.get("observed_unix") or 0)
            if 0 <= int(time.time()) - obs_unix <= FRESH_RECOVERY_MAX_AGE_SECONDS:
                return 0
        except Exception:
            pass
    try:
        status = rpc_call("edgecloud.GetStatus", timeout=5.0)
        if status.get("wallet_address") or status.get("machine_id"):
            return 0
    except Exception:
        return 1
    return 0


def maybe_maintain_store(store: "Store", now: datetime, stamp: Path = STORE_MAINTENANCE_STAMP) -> bool:
    """Prune old snapshots/revisions and checkpoint the WAL at most every STORE_MAINTENANCE_INTERVAL_SECONDS."""
    try:
        if stamp.is_file() and time.time() - stamp.stat().st_mtime < STORE_MAINTENANCE_INTERVAL_SECONDS:
            return False
        store.maintain(now)
        stamp.parent.mkdir(parents=True, exist_ok=True)
        stamp.touch()
        return True
    except Exception:
        return False


def collect_provider_health(
    state: dict,
    api_check,
    now_unix: int,
    machine_id: str,
    starting: bool,
    pod_items: list[dict] | None,
    node_detail: dict | None,
    control_plane_ok: bool | None,
    wait_seconds: float,
) -> tuple[dict, list[str]]:
    """The figures of provider_health.py; with api_check this run is a sample and is kept."""
    warnings: list[str] = []
    if api_check is not None:
        labels = (node_detail or {}).get("labels")
        state = advance(state, {
            "at": now_unix,
            "machine": machine_id,
            "starting": starting,
            "workers": None if pod_items is None else discovery_workers(pod_items),
            "api": api_check(wait_seconds),
            "tunnel": read_tunnel_counters(),
            "gpu_state": str(labels.get("onthetaedgecloud.com/host-gpu-state") or "") if isinstance(labels, dict) else None,
        })
        try:
            save_state(PROVIDER_HEALTH_FILE, state)
        except OSError:
            warnings.append("the provider checks could not be saved: a lasting fault cannot be told from a passing one")
    metrics, found = evaluate(state, now_unix, control_plane_ok)
    return metrics, found + warnings


def collect_probe() -> dict:
    sync_runtime_scripts()
    started_mono = time.monotonic()
    deadline = started_mono + PROBE_BUDGET_SECONDS
    now = datetime.now(timezone.utc).replace(microsecond=0)
    now_s = iso_z(now)
    uptime = container_uptime_seconds()

    sysd_ok = systemd_running()
    containerd_ok = service_active("containerd")
    edgecloud_svc_ok = service_active("edgecloud")

    wallet_hint = keystore_wallet_address()
    machine_hint = read_machine_id()

    # One sample a minute of whether the cluster can use this node. The request to the internal
    # API runs beside the calls below. A check run of the CLI reads the last sample and adds none.
    now_unix = int(now.timestamp())
    provider_state = load_state(PROVIDER_HEALTH_FILE)
    api_check = None
    if os.environ.get("NFLEET_PROBE_MODE") != "check" and sample_due(provider_state, now_unix):
        api_check = start_internal_api_check(provider_state, read_control_plane_host(), now_unix)

    store_warning = ""
    cached_status_entry = None
    previous_status = {}
    identity_hint = f"{wallet_hint}:{machine_hint}" if wallet_hint and machine_hint else None
    try:
        store = Store(OBSERVATIONS_DB)
    except Exception as exc:
        store = None
        store_warning = str(exc)
    if store is not None and identity_hint:
        try:
            previous_status = store.source_outcome(identity_hint, "status")
            cached_status_entry = store.latest_status(identity_hint)
        except Exception:
            store_warning = "Status cache could not be read"

    status_res: dict = {}
    live_rpc_ok = False
    identity_mismatch = False
    rpc_ok = False
    rpc_error = ""
    probe_source = "unavailable"
    rpc_latency_ms = 0
    status_attempted = False
    status_error_class = ""
    status_http_status = None
    check_mode = os.environ.get("NFLEET_PROBE_MODE") == "check"

    # When Theta last reported this node complete, whatever its age: never proof of readiness by
    # itself, only that Theta had accepted the node (status_only_fault).
    status_confirmed_at = None
    status_answered_at = cached_status_entry[0] if cached_status_entry is not None else None
    if cached_status_entry is not None:
        observed, cached = cached_status_entry
        if (str(cached.get("wallet_address", "")).lower() == wallet_hint
                and str(cached.get("machine_id", "")).lower() == machine_hint
                and all(cached.get(k) == "complete" for k in STATUS_CHECKS)):
            status_confirmed_at = observed

    # The snapshot table is shared with recovery. Only a timestamp matching this
    # identity's last successful probe may bridge closely spaced probe ticks.
    if cached_status_entry is not None and edgecloud_svc_ok:
        observed, cached = cached_status_entry
        try:
            cached_age = (now - parse_z(observed)).total_seconds()
        except (ValueError, TypeError, AttributeError):
            cached_age = -1
        if (not 0 <= cached_age <= FRESH_RECOVERY_MAX_AGE_SECONDS
                or str(cached.get("wallet_address", "")).lower() != wallet_hint
                or str(cached.get("machine_id", "")).lower() != machine_hint):
            cached_status_entry = None
        elif (cached_age < min(STATUS_FRESH_TTL_SECONDS, uptime) and not previous_status.get("error_class")
              and previous_status.get("last_success_at") == observed
              and all(cached.get(k) == "complete" for k in STATUS_CHECKS)):
            status_res = dict(cached)
            rpc_ok = True
            probe_source = "sqlite_fresh_cache"
    else:
        cached_status_entry = None

    deferred = not check_mode and defer_status(previous_status, now_unix, trial_start(now_unix))
    if deferred:
        rpc_latency_ms = None
    elif not rpc_ok:
        rpc_t0 = time.monotonic()
        status_attempted = True
        try:
            answer = rpc_call("edgecloud.GetStatus", timeout=8.0)
            required = ("wallet_address", "machine_id", *STATUS_CHECKS)
            if not isinstance(answer, dict):
                raise ValueError("invalid status response")
            if any(hint and isinstance(answer.get(k), str) and answer[k].strip().lower() != hint
                   for k, hint in (("wallet_address", wallet_hint), ("machine_id", machine_hint))):
                identity_mismatch = True
                raise ValueError("status identity mismatch")
            if not all(isinstance(answer.get(k), str) and answer[k].strip() for k in required):
                raise ValueError("incomplete status response")
            status_res = answer
            live_rpc_ok = rpc_ok = True
            probe_source = "live_rpc"
        except Exception as exc:
            status_error_class, status_http_status = status_error_details(exc)
            status_attempted = status_error_class != "lock_busy"
            rpc_error = f"EdgeCloud status: {status_error_class}"
            if status_http_status is not None:
                rpc_error += f" (HTTP {status_http_status})"
        rpc_latency_ms = int(round((time.monotonic() - rpc_t0) * 1000))

    wallet = str(status_res.get("wallet_address") or "").strip().lower() or wallet_hint
    machine_id = str(status_res.get("machine_id") or "").strip().lower() or machine_hint

    k8s_info = read_recovery_and_k8s_state(machine_id, now)
    gpu_live = query_gpu_metrics()
    gpu_visible_mib = query_gpu_process_memory_mib() if gpu_live else None
    node_pod_items = list_node_pods(machine_id) if (gpu_live or k8s_info.get("node_ready")) else None
    node_pods = summarize_node_pods(node_pod_items) if node_pod_items is not None else None
    warnings: list[str] = []
    if store_warning:
        warnings.append(f"the node's own ledger could not be opened: {store_warning}"[:200])
    events: list[dict] = []
    probe_events: list[dict] = []  # what happened on the node itself (an uncordon after a restart), ahead of the ledger's events

    try:
        # A fallback describes the previous observation only. Never fill missing
        # fields in a live response or derive the current identity from a cache.
        if not rpc_ok:
            if cached_status_entry is not None:
                probe_source = "sqlite_cache"
            # The guard copies its last checks forward under a new time every minute, so its file says
            # nothing once the ledger holds an answer to go by: that one is older than 180 seconds here.
            elif (edgecloud_svc_ok and status_answered_at is None and k8s_info.get("recovery_fresh")
                  and (k8s_info.get("recovery_health") or {}).get("connection_status") not in (None, "", "unknown")):
                probe_source = "recovery_cache"

        status_outcome = {
            "attempted_at": None, "last_success_at": None, "error_class": "", "http_status": None, "failure_count": 0,
        }
        if status_attempted and not check_mode:
            status_outcome.update(attempted_at=now_s, last_success_at=now_s if live_rpc_ok else None,
                                  error_class=status_error_class, http_status=status_http_status,
                                  failure_count=0 if live_rpc_ok else 1)
        if store is not None and wallet and machine_id:
            try:
                identity = f"{wallet}:{machine_id}"
                if status_attempted and not check_mode:
                    status_outcome = store.record_source_outcome(identity, "status", now_s,
                                                                 status_error_class, status_http_status)
                else:
                    status_outcome = store.source_outcome(identity, "status")
            except Exception:
                warnings.append("Status diagnostic history could not be read or saved")
        status_observed_at = None
        if probe_source == "live_rpc":
            status_observed_at = now_s
        elif probe_source in ("sqlite_fresh_cache", "sqlite_cache") and cached_status_entry is not None:
            status_observed_at = cached_status_entry[0]
        # A recovery/monitor file can be refreshed from another cached file. Its mtime or
        # observed_unix is not proof of when GetStatus last answered, so leave that unknown.
        status_age_seconds = None
        if status_observed_at is not None:
            try:
                age = (now - parse_z(status_observed_at)).total_seconds()
                if age >= 0:
                    status_age_seconds = int(age)
            except (ValueError, TypeError):
                status_observed_at = None

        # A check-mode result or replay cannot clear a persisted failure.
        rpc_ok = rpc_ok and not status_outcome["error_class"]
        connection_ok, gpu_detected, gpu_verified, network_test = (
            rpc_ok and status_res.get(key) == "complete" for key in STATUS_CHECKS
        )

        checks = {
            "systemd_running": sysd_ok,
            "containerd_running": containerd_ok,
            "edgecloud_service": edgecloud_svc_ok,
            "rpc_ready": rpc_ok,
            "connection_ok": connection_ok,
            "gpu_detected": gpu_detected,
            "gpu_verified": gpu_verified,
            "network_test": network_test,
            "node_ready": bool(k8s_info["node_ready"]),
        }

        metrics: dict = {
            "uptime_seconds": uptime,
            "rpc_ready": rpc_ok,
            "rpc_latency_ms": rpc_latency_ms,
            "probe_source": probe_source,
            "status_last_attempt_at": status_outcome["attempted_at"],
            # The outcome is recorded since 0.6.6; an answer from before that is in the ledger.
            "status_last_success_at": max(filter(None, (
                status_outcome["last_success_at"], status_answered_at, now_s if live_rpc_ok else None)), default=None),
            "status_error_class": status_outcome["error_class"],
            "status_http_status": status_outcome["http_status"],
            "status_failure_count": status_outcome["failure_count"],
            "status_observed_at": status_observed_at,
            "status_age_seconds": status_age_seconds,
            "node_ready": bool(k8s_info["node_ready"]),
            "disk_pressure": bool(k8s_info.get("disk_pressure", False)),
            "schedulable": bool(k8s_info["schedulable"]),
            "gpu_allocatable": int(k8s_info["gpu_allocatable"]),
            "active_jobs": int(k8s_info["active_jobs"]),
            "recovery_reason": str(k8s_info["recovery_reason"]),
            "recovery_budget_used": int(k8s_info["recovery_budget_used"]),
            # Sent on every run, empty when there is nothing to warn about: nfleet-node repeats a
            # key the probe leaves out, from the last sample, for up to 30 minutes, so a warning
            # that has cleared is sent empty and not left out.
            "store_warning": store_warning,
            "price_warning": "",
            "price_hr": None,
            **UNKNOWN_MARKET,
            "eenp_staked": None,
            **pending_metrics({}, None)[0],
            "wallet_as_of": None,
            "wallet_account_reported": None,
            "wallet_tfuelwei": None,
            "wallet_thetawei": None,
            "control_plane_ok": None,
            "node_under_pressure": None,
            # Explicit defaults prevent carry-forward if ledger collection fails.
            "gpu_contention": False,
            "work_starved": None if k8s_info["active_jobs"] else False,
            # Sent on every run for the same reason as the warnings: empty or null when there is
            # nothing to report.
            "ondemand_pod_last_error": "",
            "gpu_memory_external_mib": None,
            "last_paid_job_at": None,
            "hours_since_paid_job": None,
            "status_reported": None,
        }
        reporting_state, reporting_detail = status_reporting(metrics)
        if deferred:
            reporting_detail += " Status retry deferred until five minutes after the last attempt."
        metrics["status_reporting_state"] = reporting_state
        metrics["status_reporting_detail"] = reporting_detail
        for kind in ("jobs", "deployments"):
            metrics.update(history_diagnostics(None, "", kind, now, "unavailable"))
        # edgecloud.GetStatus as it answered (in this run, or the ledger's copy of an answer),
        # without the two lists that are sent as events. Not sent for a status pieced together
        # from the recovery guard's file.
        reported = cached_status_entry[1] if probe_source == "sqlite_cache" else status_res
        if reported:
            metrics["status_reported"] = {
                k: v for k, v in reported.items() if k not in ("recent_jobs", "recent_deployments")
            }
        if k8s_info.get("disk_pressure"):
            warnings.append("Kubernetes node DiskPressure is True (free disk space on data_dir is below eviction threshold)")
        node_metrics, node_warnings = evaluate_node_detail(k8s_info, now)
        metrics.update(node_metrics)
        warnings.extend(node_warnings)
        try:
            provider_metrics, provider_warnings = collect_provider_health(
                provider_state, api_check, now_unix, machine_id, uptime < startup_grace_seconds(), node_pod_items,
                k8s_info.get("node_detail"), metrics.get("control_plane_ok"), min(8.0, deadline - time.monotonic() - 4.0),
            )
        except Exception as exc:
            # Never at the cost of the figures and rewards below: start anew with the next run.
            PROVIDER_HEALTH_FILE.unlink(missing_ok=True)
            provider_metrics, provider_warnings = evaluate({}, now_unix, None)
            provider_warnings.append(f"the provider checks failed and start anew ({type(exc).__name__})")
        metrics.update(provider_metrics)
        if provider_metrics["provider_state"] == "impaired":
            warnings = provider_warnings + warnings  # first: the alert's text begins with it
        else:
            warnings.extend(provider_warnings)
        eviction_metrics, eviction_warnings = evaluate_pod_evictions(node_pods, now)
        metrics.update(eviction_metrics)
        warnings.extend(eviction_warnings)
        uncordon_rec = read_last_uncordon(now)
        metrics.update(uncordon_metrics(uncordon_rec))
        if os.environ.get("NFLEET_PROBE_MODE") != "check":
            # One event per uncordon after a restart, with its details in the declared fields.
            # Eviction churn starting and ending is no event: pod_eviction_churn is a state, and
            # nfleet shows its change from the samples (versions before 0.4.0 sent two events).
            if uncordon_rec and claim_probe_event("uncordon", str(uncordon_rec.get("at"))):
                probe_events.append(uncordon_event(uncordon_rec))
        if machine_id:
            metrics["machine_id"] = machine_id
        metrics.update(gpu_live)
        if node_pods is not None:
            active_pod_list = list(node_pods.get("active_pods") or [])
            metrics["active_workload_pod"] = ", ".join(active_pod_list) if active_pod_list else "idle"
        if gpu_live:
            contention_metrics, contention_warnings = evaluate_gpu_contention(
                gpu_live, gpu_visible_mib, node_pods, now, last_error_lookup=last_exited_container_log
            )
            metrics.update(contention_metrics)
            warnings.extend(contention_warnings)
        elif node_pods is not None:
            metrics["ondemand_pod_restarts"] = max(
                (int(p.get("restarts") or 0) for p in list(node_pods.get("ondemand") or [])),
                default=0,
            )

        mount_metrics, mount_warnings = evaluate_nvidia_mounts()
        metrics.update(mount_metrics)
        warnings.extend(mount_warnings)

        crashloop_metrics, crashloop_warnings = evaluate_pod_crashloop(
            node_pods,
            gpu_contention=bool(metrics.get("gpu_contention")),
            last_oom_error=str(metrics.get("ondemand_pod_last_error") or ""),
            inspect_lookup=last_exited_container_error,
        )
        metrics.update(crashloop_metrics)
        warnings.extend(crashloop_warnings)

        if store is not None and wallet and machine_id:
            identity = f"{wallet}:{machine_id}"
            if live_rpc_ok and not check_mode:
                store.save_status(identity, now_s, status_res)
                for kind in ("jobs", "deployments"):
                    recent_list = list(status_res.get(f"recent_{kind}") or [])
                    if recent_list:
                        store.upsert_records(identity, kind, recent_list, now_s)

            def fetch_page(kind: str, start: datetime, end: datetime, page: int, size: int,
                           request_timeout: float = 4.0) -> dict:
                method = "edgecloud.GetJobs" if kind == "jobs" else "edgecloud.GetDeployments"
                # GetJobs RPC 0 produced upstream page -1. RPC 1 requests upstream page 0.
                # GetDeployments uses the supplied zero-based index directly.
                rpc_page = page + 1 if kind == "jobs" else page
                return rpc_call(method, [{"start": iso_z(start), "end": iso_z(end), "page": rpc_page, "size": size}],
                                timeout=min(request_timeout, max(0.01, deadline - time.monotonic() - 4.0)))
            verified_local = bool(identity_hint and not identity_mismatch)
            metrics.update(collect_history_diagnostics(store, f"{wallet}:{machine_id}", now, now_s, status_res,
                                                       live_rpc_ok, deadline, fetch_page,
                                                       local_ready=edgecloud_svc_ok and (live_rpc_ok or verified_local)))

        resolved_price_hr, price_updated, price_err = reconcile_configured_price(
            status_res,
            connection_ok=connection_ok and live_rpc_ok,
            timeout=min(5.0, max(2.0, deadline - time.monotonic())),
        )
        if resolved_price_hr is not None:
            # The whole number of 1/10,000 USD, as Theta gives it; the manifest's scale: 4 reads it
            # as USD an hour. Versions before 0.4.0 also sent it divided (gpu_price_usd_hr).
            metrics["price_hr"] = resolved_price_hr
        elif status_res.get("price_hr") not in (None, ""):
            warnings.append(f"EdgeCloud's price_hr is not a whole number: {status_res.get('price_hr')!r}"[:160])
        if price_err:
            metrics["price_warning"] = price_err
        if metrics["price_hr"] is None and not live_rpc_ok:
            # The node's label has the price Theta lists it at, also while the status fails. Theta gives
            # a node that registers anew its default price, so the configured one is set from here too:
            # on a node Theta has accepted, in a run whose status call failed on Theta's history alone.
            labels = (k8s_info.get("node_detail") or {}).get("labels") or {}
            label_price = whole_number(labels.get("onthetaedgecloud.com/price-hr"))
            if label_price is not None:
                metrics["price_hr"], _, price_err = reconcile_configured_price(
                    {"price_hr": label_price},
                    connection_ok=bool(status_attempted and status_error_class in STATUS_HISTORY_ERRORS and not check_mode
                                       and status_confirmed_at and edgecloud_svc_ok and k8s_info["node_ready"]
                                       and deadline - time.monotonic() > 3.0),
                    timeout=min(5.0, max(2.0, deadline - time.monotonic())),
                )
                target = configured_target_price_hr()
                if target not in (None, metrics["price_hr"]):
                    metrics["price_warning"] = (
                        f"The node's label shows ${price_text(metrics['price_hr'])} an hour and not the configured "
                        f"${price_text(target)}" + (f": {price_err}" if price_err else ""))
                    warnings.append(metrics["price_warning"])

        if machine_id and (deadline - time.monotonic()) > 2.0:
            market_metrics, market_warnings = fetch_theta_market_info(
                machine_id=machine_id,
                gpu_model=str(metrics.get("gpu_model") or ""),
                shard=str(metrics.get("shard") or ""),
                active_jobs=int(metrics.get("active_jobs") or 0),
                price_hr=metrics.get("price_hr"),
                k8s_storage_gib=(
                    float(metrics["k8s_storage_allocatable_gib"])
                    if "k8s_storage_allocatable_gib" in metrics
                    else None
                ),
                user_deployment_active=bool((node_pods or {}).get("user_deployments")),
                timeout=min(4.0, max(1.5, deadline - time.monotonic())),
            )
            metrics.update(market_metrics)
            warnings.extend(market_warnings)

        if store is not None and wallet and machine_id:
            identity = f"{wallet}:{machine_id}"
            if price_updated and live_rpc_ok and not check_mode:
                store.save_status(identity, now_s, status_res)

            # Pending as Theta answers. Without an answer the last one is sent again, held, with
            # the time it was given (pending_as_of): from the cache file, else from the ledger.
            remaining = deadline - time.monotonic()
            pending_res, pending_held = (
                fetch_pending_rewards(wallet, machine_id, timeout=min(4.0, max(1.5, remaining)))
                if remaining > 2.0
                else ({}, None)
            )
            pending_fresh = bool(pending_res) and pending_held is None
            if not pending_res:
                cached_pending = store.latest_pending(identity)
                if cached_pending is not None and pending_matches(cached_pending[1], wallet, machine_id):
                    try:
                        observed = parse_z(cached_pending[0])
                        if observed <= now:
                            pending_res, pending_held = cached_pending[1], rfc3339(observed)
                    except (ValueError, OverflowError):
                        warnings.append("Pending reward observation time is invalid")
            pending_now, pending_warnings = pending_metrics(pending_res, pending_held)
            metrics.update(pending_now)
            warnings.extend(pending_warnings)
            if pending_fresh and not pending_warnings and pending_now["pending_reported"] is not None:
                store.save_pending(identity, now_s, pending_res)

            # Totals only: nfleet works out period and daily earnings from these running totals so
            # multi-day rentals are booked on the hours and days they accrue. recorded_total_usd is
            # the ledger's own sum of every job and deployment reward, split into recorded_jobs_usd
            # and recorded_deployments_usd.
            jobs_all = store.summary(identity, "jobs")
            depl_all = store.summary(identity, "deployments")

            metrics["jobs_total"] = int(jobs_all["count"])
            metrics["deployments_total"] = int(depl_all["count"])
            jobs_hist_usd = Decimal(dec_str(jobs_all["reward_usd"]))
            depl_hist_usd = Decimal(dec_str(depl_all["reward_usd"]))
            total_hist_usd = jobs_hist_usd + depl_hist_usd
            metrics["recorded_jobs_usd"] = source_number(str(jobs_hist_usd))
            metrics["recorded_deployments_usd"] = source_number(str(depl_hist_usd))
            metrics["recorded_total_usd"] = source_number(str(total_hist_usd))
            latest_svc = store.latest_service(identity)
            if latest_svc:
                metrics["latest_service"] = latest_svc
            starvation_metrics, starvation_warnings = evaluate_work_starvation(
                int(metrics["active_jobs"]), store.latest_paid_event_time(identity), now,
                coverage_current=all(
                    metrics[f"history_{kind}_state"] == "current"
                    and parse_z(metrics[f"history_{kind}_covered_from"]) <= now - timedelta(hours=WORK_STARVED_HOURS)
                    for kind in ("jobs", "deployments")
                ),
            )
            metrics.update(starvation_metrics)
            warnings.extend(starvation_warnings)

            if os.environ.get("NFLEET_PROBE_MODE") != "check":
                events, event_warnings = store.claim_unemitted_events(
                    identity, now_s, limit=max(1, LEDGER_EVENTS_PER_RUN - len(probe_events))
                )
                warnings.extend(event_warnings)
            store.conn.commit()
            maybe_maintain_store(store, now)
    except Exception as exc:
        # Also a warning with the app, not only a figure on its Metrics tab: while this lasts
        # the ledger's totals and events are not sent.
        metrics["store_warning"] = str(exc)
        warnings.append(f"the node's own ledger: {exc}"[:200])
    finally:
        if store is not None:
            store.close()

    if wallet and (deadline - time.monotonic()) > 1.5:
        wallet_metrics, wallet_warnings = fetch_wallet_chain_info(wallet, timeout=min(4.0, max(1.5, deadline - time.monotonic())))
        metrics.update(wallet_metrics)
        warnings.extend(wallet_warnings)

    # Of what the node itself shows, the first thing that is wrong.
    local_fault = next((text for ok, text in (
        (sysd_ok, "systemd is not running in the container"),
        (containerd_ok, "containerd is not running"),
        (edgecloud_svc_ok, "the EdgeCloud client service is not running"),
        (checks["node_ready"], "Kubernetes does not have this node ready"),
        (int(metrics.get("gpu_allocatable", 0)) >= 1, "Kubernetes has no GPU to give out on this node"),
    ) if not ok), "")
    # Some of Theta's history failures take longer than our own limit and never arrive as a 503. One
    # such call right after a 503 is judged by that 503. A second in a row is judged by the first,
    # so it is a fault: a client on the node that hangs looks the same.
    unanswered = status_attempted and status_error_class == "deadline"
    # A check run is not stored, so status_outcome is then an earlier run's: an answer or an error
    # of this run that says something else counts before it.
    answered_otherwise = status_attempted and (
        any(status_res.get(k) != "complete" for k in STATUS_CHECKS) if live_rpc_ok
        else status_error_class not in STATUS_HISTORY_ERRORS and not unanswered)
    status_unverified = (not rpc_ok and uptime >= startup_grace_seconds() and not local_fault and not answered_otherwise
                         and status_only_fault(previous_status if unanswered else status_outcome,
                                               status_confirmed_at, metrics, now))
    if status_unverified:
        # Nothing is known now about what only GetStatus tells, so those checks are left out and
        # not sent as failed: nfleet takes a missing check as passed while the probe says ready.
        for key in ("rpc_ready", "connection_ok", "gpu_detected", "gpu_verified", "network_test"):
            del checks[key]
        # The monitor has no such rule and alerts after three minutes without a status.
        if monitor_misses_only_status(k8s_info.get("monitor") or {}):
            alerts = [a for a in str(metrics.get("monitor_alerts") or "none").split(", ") if a != "prolonged_unhealthy"]
            metrics["monitor_alerts"] = ", ".join(alerts) or "none"

    starting_ok = all(checks.get(k, status_unverified) for k in ("systemd_running", "containerd_running", "edgecloud_service", "rpc_ready"))
    connecting_ok = all(
        checks.get(k, status_unverified)
        for k in ("connection_ok", "gpu_detected", "gpu_verified", "network_test", "node_ready")
    ) and int(metrics.get("gpu_allocatable", 0)) >= 1

    # Mirrors manifest telemetry.readiness.degraded_when: connected, but not getting (or able to run) work.
    # work_starved only warns (probe_warning): no paid work is a demand signal, not a node fault.
    degraded_conditions = [k for k in ("gpu_contention", "gpu_mounts_stale", "ondemand_pod_crashloop", "node_under_pressure", "pod_eviction_churn") if metrics.get(k) is True]
    degraded_conditions += [k for k in ("schedulable", "control_plane_ok") if metrics.get(k) is False]
    degraded_conditions += ["provider_state"] if metrics.get("provider_state") == "impaired" else []
    if starting_ok and connecting_ok and degraded_conditions:
        ready = False
        status_str = "degraded"
    elif starting_ok and connecting_ok:
        ready = True
        status_str = "ok"
    elif not starting_ok:
        ready = False
        status_str = "starting" if uptime < 180 else "degraded"
        if rpc_error and not metrics.get("status_error_class"):
            warnings.append(rpc_error)
    else:
        ready = False
        status_str = "connecting" if uptime < startup_grace_seconds() else "degraded"
    if not rpc_ok:
        # The status text comes last, so that the reason for a real fault is read first.
        if local_fault and uptime >= startup_grace_seconds():
            warnings.append(local_fault)
        if ready:
            metrics["status_reporting_detail"] += (
                " The node's own checks pass, so it counts as ready.")
        warnings.append(metrics["status_reporting_detail"])
    # The agent repeats absent keys for up to 30 minutes: an explicit empty warning is
    # required to clear a reporting warning after the next verified live success.
    metrics["probe_warning"] = "; ".join(dict.fromkeys(w for w in warnings if w))

    components = nvidia_components(k8s_info.get("node_detail"))
    client_version = installed_client_version()
    if client_version:
        release = latest_client_release(now, allow_fetch=deadline - time.monotonic() > 6.0)
        components.append(client_component(client_version, release))

    total_probe_ms = int(round((time.monotonic() - started_mono) * 1000))
    metrics["probe_duration_ms"] = total_probe_ms
    append_probe_debug_log(
        {
            "observed_at": now_s,
            "status": status_str,
            "ready": ready,
            "probe_source": probe_source,
            "rpc_latency_ms": rpc_latency_ms,
            "total_probe_ms": total_probe_ms,
            "rpc_error": rpc_error or None,
            "store_warning": metrics.get("store_warning") or None,
            "recovery_reason": metrics.get("recovery_reason"),
            "active_jobs": metrics.get("active_jobs"),
            "checks": checks,
        }
    )

    # identity is the app's identity for nfleet: the node's wallet.
    return {
        "ready": ready,
        "status": status_str,
        "identity": wallet,
        "checks": checks,
        "components": components,
        "metrics": metrics,
        "events": probe_events + events,
    }


def main() -> int:
    if "--health" in sys.argv[1:]:
        return run_healthcheck()
    envelope = collect_probe()
    print(json.dumps(envelope, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

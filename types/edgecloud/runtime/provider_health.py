"""Can Theta's cluster use this node? Reporting only: nothing here restarts, stops or repairs.

A node can be registered, Ready and listed while its cluster cannot use it: the GPU operator's
node-feature-discovery worker fails without end, or the node no longer reaches the cluster's
internal API through the tunnel. The recovery guard's checks all pass then. This module keeps a
small state file between probe runs, about one sample a minute, and tells a fault that lasts from
one that passes.

A sample has two parts, the discovery worker (from the probe's own pod list) and one request to
the cluster's internal API. Each part is healthy, failing or not known. Not known is neither a
fault nor health: it starts no fault and ends none.

Nothing that names a pod, a machine or an address is sent, and no text of an error: only words
from the lists below, counts and times.
"""

from __future__ import annotations

import base64
from datetime import datetime, timezone
import http.client
import ipaddress
import json
import os
from pathlib import Path
import re
import socket
import ssl
import subprocess
import threading
import time

from observation_store import iso_z, parse_z

PROVIDER_HEALTH_FILE = Path("/var/lib/edgecloud-experiment/provider-health.json")
KUBECONFIG_FILE = Path("/etc/kubernetes/kubelet.conf")
TUNNEL_STATISTICS_DIR = Path("/sys/class/net/kilo0/statistics")  # Kilo's WireGuard interface

SAMPLE_MIN_SECONDS = 45  # two runs closer than this are one sample
MAX_GAP_SECONDS = 300  # checks further apart than this are not consecutive
WINDOW_SECONDS = 900  # restarts and failed replacements are counted over 15 minutes
WORKER_MIN_FAILURES = 3
WORKER_UNREADY_SECONDS = 300
API_MIN_FAILURES = 3
API_MIN_SECONDS = 120
HEALTHY_TO_CLEAR = 3
UNKNOWN_MIN_SAMPLES = 3
UNKNOWN_WARN_SECONDS = 900
TARGET_TTL_SECONDS = 3600
CHECK_STEP_SECONDS = 3.0
CHECK_TOTAL_SECONDS = 6.0

# What one request to the internal API gave, with the operator's words for a failure.
API_FAILURES = {
    "connect_timeout": "timed out",
    "connect_refused": "refused the connection",
    "no_route": "had no route",
    "tls_timeout": "timed out in the TLS handshake",
    "connection_reset": "dropped the connection",
    "response_timeout": "did not answer",
}
API_REACHED = {"reachable", "auth_refused", "http_error"}  # an HTTP answer, also a refusal
# An answer that does not verify against the cluster's CA is neither.
API_RESULTS = set(API_FAILURES) | API_REACHED | {"tls_failure", "unknown"}
PROVIDER_STATES = {"healthy", "checking", "impaired", "unknown", "not_checked"}
WORKER_STATES = {"ready", "not_ready", "failing", "absent", "unreadable"}
CRASH_REASONS = {"CrashLoopBackOff", "CreateContainerError", "CreateContainerConfigError", "RunContainerError",
                 "StartError", "ImagePullBackOff", "ErrImagePull"}
_WORD = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")
_SHARED_ADDRESSES = ipaddress.ip_network("100.64.0.0/10")


# --- The state file ---------------------------------------------------------------------------


def load_state(path: Path) -> dict:
    """The state of the last run; empty when there is none or it cannot be read."""
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return state if isinstance(state, dict) and state.get("schema") == 1 else {}


def save_state(path: Path, state: dict) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(state, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp, path)


def sample_due(state: dict, now: int) -> bool:
    last = state.get("at")
    return last is None or not 0 <= now - last < SAMPLE_MIN_SECONDS


# --- The internal API -------------------------------------------------------------------------


def _valid_target(host: object, port: object) -> dict | None:
    """host and port when they can be a service address inside a cluster; never a public address."""
    try:
        ip = ipaddress.ip_address(str(host))
    except ValueError:
        return None
    if ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_unspecified:
        return None
    if not (ip.is_private or (ip.version == 4 and ip in _SHARED_ADDRESSES)):
        return None
    if type(port) is not int or not 0 < port < 65536:
        return None
    return {"host": str(ip), "port": port}


def service_target(service: dict | None) -> dict | None:
    """Address and https port of the cluster's own API service (default/kubernetes)."""
    spec = (service or {}).get("spec") or {}
    for port in spec.get("ports") or []:
        if isinstance(port, dict) and port.get("name") == "https":
            return _valid_target(spec.get("clusterIP"), port.get("port"))
    return None


def _kubectl(*args: str) -> str:
    try:
        proc = subprocess.run(
            ["kubectl", f"--kubeconfig={KUBECONFIG_FILE}", "--request-timeout=4s", *args],
            capture_output=True, text=True, timeout=5, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    return proc.stdout if proc.returncode == 0 else ""


def _lookup_target() -> dict | None:
    try:
        return service_target(json.loads(_kubectl("get", "service", "kubernetes", "-n", "default", "-o", "json")))
    except (ValueError, AttributeError):
        return None


def _cluster_ca() -> str:
    """The cluster's public CA from the kubelet's configuration; no key or certificate of the node."""
    raw = _kubectl("config", "view", "--raw", "--flatten", "-o", "jsonpath={.clusters[0].cluster.certificate-authority-data}")
    try:
        return base64.b64decode(raw, validate=True).decode("ascii")
    except ValueError:
        return ""


def check_internal_api(target: dict | None, ca_pem: str) -> dict | None:
    """One GET /version without credentials, or None when there is no address or CA to trust."""
    if not target or not ca_pem:
        return None
    started = time.monotonic()

    def left() -> float:
        return max(0.5, min(CHECK_STEP_SECONDS, CHECK_TOTAL_SECONDS - (time.monotonic() - started)))

    def failed(result: str) -> dict:
        return {"result": result, "latency_ms": None}

    sock = None
    try:
        try:
            context = ssl.create_default_context(cadata=ca_pem)
        except (ssl.SSLError, ValueError):
            return None
        try:
            sock = socket.create_connection((target["host"], target["port"]), timeout=left())
        except TimeoutError:
            return failed("connect_timeout")
        except ConnectionRefusedError:
            return failed("connect_refused")
        except OSError:
            return failed("no_route")
        try:
            sock.settimeout(left())
            sock = context.wrap_socket(sock, server_hostname=target["host"])
        except TimeoutError:
            return failed("tls_timeout")
        except (ConnectionError, ssl.SSLEOFError):
            return failed("connection_reset")
        except (ssl.SSLError, ValueError):
            return failed("tls_failure")
        except OSError:
            return failed("connection_reset")
        try:
            sock.settimeout(left())
            conn = http.client.HTTPSConnection(target["host"], target["port"], context=context)
            conn.sock = sock
            conn.request("GET", "/version", headers={"User-Agent": "nfleet-probe/2.0", "Connection": "close"})
            response = conn.getresponse()
            status = int(response.status)
        except TimeoutError:
            return failed("response_timeout")
        except (OSError, http.client.HTTPException):
            return failed("connection_reset")
        result = "reachable" if 200 <= status < 300 else "auth_refused" if status in (401, 403) else "http_error"
        return {"result": result, "latency_ms": int(round((time.monotonic() - started) * 1000))}
    finally:
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass


def start_internal_api_check(state: dict, cluster: str, now: int):
    """Start the check beside the probe's other work, so that a timeout takes none of its time.

    Returns wait(seconds), which gives the answer, or None when there is none by then. The
    address is the cluster's own answer, kept for an hour and only for the same cluster."""
    answer: dict = {}

    def run() -> None:
        try:
            kept = state.get("target") or {}
            target = _valid_target(kept.get("host"), kept.get("port")) if kept.get("cluster") == cluster else None
            found_at = kept.get("at")
            if target is None or not isinstance(found_at, int) or not 0 <= now - found_at < TARGET_TTL_SECONDS:
                found = _lookup_target()
                if found:
                    target, found_at = found, now
            if target is None:
                return
            checked = check_internal_api(target, _cluster_ca())
            answer["value"] = dict(checked or {"result": None, "latency_ms": None},
                                   target=dict(target, cluster=cluster, at=found_at))
        except Exception:
            pass  # no answer: the sample's internal API is not known

    thread = threading.Thread(target=run, daemon=True)
    thread.start()

    def wait(seconds: float) -> dict | None:
        thread.join(max(0.0, seconds))
        return answer.get("value")

    return wait


def read_tunnel_counters(directory: Path = TUNNEL_STATISTICS_DIR) -> dict | None:
    """The tunnel's counters as the kernel keeps them, or None without the interface."""
    try:
        return {name: int((directory / name).read_text(encoding="ascii")) for name in ("rx_bytes", "tx_bytes", "tx_dropped")}
    except (OSError, ValueError):
        return None


# --- The discovery worker ---------------------------------------------------------------------


def _word(value: object) -> str:
    """A one-word Kubernetes reason; anything longer could carry a name or a message."""
    text = str(value or "")
    return text if _WORD.match(text) else ""


def _unix(value: object) -> int | None:
    try:
        return int(parse_z(str(value)).timestamp()) if value else None
    except ValueError:
        return None


def discovery_workers(items: list[dict]) -> list[dict]:
    """The GPU operator's node-feature-discovery worker pods in the node's pod list."""
    out: list[dict] = []
    for pod in items or []:
        if not isinstance(pod, dict):
            continue
        meta = pod.get("metadata") or {}
        labels = meta.get("labels") or {}
        if meta.get("namespace") != "gpu-operator" or not meta.get("uid"):
            continue
        if not (
            (labels.get("app.kubernetes.io/name") == "node-feature-discovery" and labels.get("role") == "worker")
            or str(meta.get("name") or "").startswith("gpu-operator-node-feature-discovery-worker-")
        ):
            continue
        status = pod.get("status") or {}
        container = next((c for c in status.get("containerStatuses") or [] if isinstance(c, dict)), {})
        now_state = container.get("state") or {}
        ended = now_state.get("terminated") or (container.get("lastState") or {}).get("terminated") or {}
        ready = next((c for c in status.get("conditions") or [] if isinstance(c, dict) and c.get("type") == "Ready"), {})
        exit_code = ended.get("exitCode")
        out.append({
            "uid": str(meta["uid"]),
            "created": _unix(meta.get("creationTimestamp")) or 0,
            "deleting": bool(meta.get("deletionTimestamp")),
            "phase": _word(status.get("phase")),
            "ready": ready.get("status") == "True",
            "ready_changed": _unix(ready.get("lastTransitionTime")),
            "restarts": container["restartCount"] if type(container.get("restartCount")) is int else 0,
            "waiting_reason": _word((now_state.get("waiting") or {}).get("reason")),
            "ended_now": isinstance(now_state.get("terminated"), dict),
            "last_exit_code": exit_code if type(exit_code) is int else None,
            "last_reason": _word(ended.get("reason")),
            "last_finished": _unix(ended.get("finishedAt")),
        })
    return out


def _current(workers: list[dict]) -> dict | None:
    """The worker that should be serving: the newest that is not on its way out."""
    live = [w for w in workers if not w["deleting"] and w["phase"] != "Failed"]
    return max(live or workers, key=lambda w: w["created"], default=None)


# --- One sample -------------------------------------------------------------------------------


def _near(then: int | None, now: int, limit: int) -> bool:
    return then is not None and 0 <= now - then <= limit


def _step(streak: dict | None, outcome: str, now: int) -> dict:
    """Count one sample. outcome: ok, fail, unsteady (no failure, and no proof of health) or unknown."""
    s = dict(streak or {"ok": 0, "fail": 0, "fail_since": None, "at": None, "last_ok": None})
    if outcome == "unknown":
        return s
    if not _near(s["at"], now, MAX_GAP_SECONDS):
        s.update(ok=0, fail=0, fail_since=None)
    s["at"] = now
    if outcome == "ok":
        s.update(ok=s["ok"] + 1, fail=0, fail_since=None, last_ok=now)
    else:
        s["ok"] = 0
        if outcome == "fail":
            s.update(fail=s["fail"] + 1, fail_since=now if s["fail_since"] is None else s["fail_since"])
    return s


def _step_unknown(unknown: dict | None, is_unknown: bool, now: int) -> dict | None:
    if not is_unknown:
        return None
    if unknown is None or not _near(unknown["at"], now, MAX_GAP_SECONDS):
        return {"n": 1, "since": now, "at": now}
    return {"n": unknown["n"] + 1, "since": unknown["since"], "at": now}


def _track_workers(state: dict, workers: list[dict], now: int, counting: bool) -> bool:
    """Count new restarts and failed workers that were replaced. True when one was new this time."""
    known: dict = state.get("workers") or {}
    # Without a list from the last 15 minutes every count is an old one: take it as it is.
    recent = _near(state.get("workers_at"), now, WINDOW_SECONDS)
    events: list = state["failures"]
    before = len(events)
    seen: dict = {}
    for w in workers:
        # A pod made since the last list started at 0; any other count new to this list is an old one.
        made_since = recent and w["created"] >= state["workers_at"]
        rec = dict(known.get(w["uid"]) or {"restarts": 0 if made_since else w["restarts"], "restarted": None,
                                            "failed": False, "counted": not recent and w["phase"] == "Failed"})
        new = w["restarts"] - rec["restarts"] if recent else 0
        if new > 0 and counting:
            events.append([now, "restart", new])
            rec["restarted"] = now
        rec["restarts"] = w["restarts"]
        if not w["deleting"]:
            rec["failed"] = not w["ready"] and (
                w["phase"] == "Failed" or w["waiting_reason"] in CRASH_REASONS
                or (w["ended_now"] and w["last_exit_code"] not in (None, 0))
                or _near(rec["restarted"], now, WINDOW_SECONDS)
            )
        if w["phase"] == "Failed" and not rec["counted"]:
            rec["counted"] = True
            if counting:
                events.append([now, "replaced", 1])
        seen[w["uid"]] = rec
    if seen:
        # A worker that is gone counts once, and only when it was failing when last seen.
        for uid, rec in known.items():
            if uid not in seen and rec["failed"] and not rec["counted"] and recent and counting:
                events.append([now, "replaced", 1])
        state["workers"] = seen
    state["workers_at"] = now
    return len(events) > before


def advance(state: dict, sample: dict) -> dict:
    """The state after one more sample:

    at (unix time), machine, starting (inside the startup grace), workers (discovery_workers(), None
    when the pod list could not be read), api (what wait() gave), tunnel (read_tunnel_counters())
    and gpu_state (Theta's label on the node, None when the node was not read)."""
    now = int(sample["at"])
    machine = str(sample.get("machine") or "")
    if state.get("schema") != 1 or (machine and state.get("machine") not in ("", machine)):
        state = {"schema": 1, "machine": machine, "episode": None, "failures": []}
    state = dict(state, at=now, machine=machine or state["machine"])
    # A clock set back puts old failures in the future: they are dropped with the ones that aged out.
    state["failures"] = [e for e in state["failures"] if 0 <= now - e[0] < WINDOW_SECONDS]
    counting = not sample.get("starting")

    workers = sample.get("workers")
    current = None
    outcome = "unknown"
    if workers is not None:
        known = state.get("workers") or {}
        followed = _near(state.get("workers_at"), now, WINDOW_SECONDS) and bool(known)
        new_failure = _track_workers(state, workers, now, counting)
        current = _current(workers)
        if current is not None:
            if not current["ready"]:
                outcome = "fail"
            elif new_failure or (followed and current["uid"] not in known):
                outcome = "unsteady"
            else:
                outcome = "ok"
    state["worker"] = _step(state.get("worker"), "unsteady" if outcome == "fail" and not counting else outcome, now)
    state["worker_now"] = None if current is None else {k: v for k, v in current.items() if k not in ("uid", "deleting", "ended_now")}
    if current is not None:
        state["worker_now"]["failing"] = bool(state["workers"][current["uid"]]["failed"])
    state["worker_read"] = workers is not None
    state["worker_seen"] = bool(state.get("worker_seen") or current)

    api = sample.get("api") or {}
    result = api.get("result")
    outcome = "ok" if result in API_REACHED else "fail" if result in API_FAILURES else "unknown"
    state["api"] = _step(state.get("api"), "unsteady" if outcome == "fail" and not counting else outcome, now)
    state["api_now"] = {"result": result or "unknown", "latency_ms": api.get("latency_ms")}
    state["api_seen"] = bool(state.get("api_seen") or outcome != "unknown")
    if api.get("target"):
        state["target"] = api["target"]

    tunnel = sample.get("tunnel")
    if tunnel is None:
        state["tunnel"] = None
    else:
        old = state.get("tunnel")
        same = old is not None and old["rx_bytes"] == tunnel["rx_bytes"] and 0 <= now - old["rx_since"]
        state["tunnel"] = dict(tunnel, rx_since=old["rx_since"] if same else now, tx_then=old["tx_then"] if same else tunnel["tx_bytes"])

    gpu = sample.get("gpu_state")
    if gpu and gpu != "unknown":
        state["gpu_seen"] = True
    unknown = state.get("unknown") or {}
    state["unknown"] = {
        "worker_unreadable": _step_unknown(unknown.get("worker_unreadable"), counting and bool(state["worker_seen"]) and workers is None, now),
        "worker_absent": _step_unknown(unknown.get("worker_absent"), counting and bool(state["worker_seen"]) and workers is not None and current is None, now),
        "api": _step_unknown(unknown.get("api"), counting and state["api_seen"] and state["api_now"]["result"] in ("unknown", "tls_failure"), now),
        "gpu_state": _step_unknown(unknown.get("gpu_state"), counting and bool(state.get("gpu_seen")) and gpu == "unknown", now),
    }
    _qualify(state, now, worker_bad=current is not None and state["worker"]["at"] == now and state["worker"]["ok"] == 0 and counting)
    return state


def _qualify(state: dict, now: int, worker_bad: bool) -> None:
    """Open the episode when a failure has lasted, close it when every failed part is healthy again."""
    parts = dict((state.get("episode") or {}).get("parts") or {})
    worker, api = state["worker"], state["api"]
    counts = _counts(state)
    if worker_bad and "worker" not in parts:
        unready = worker["fail"] >= WORKER_MIN_FAILURES and now - worker["fail_since"] >= WORKER_UNREADY_SECONDS
        if unready or max(counts.values()) >= WORKER_MIN_FAILURES:
            began = [e[0] for e in state["failures"]] + [worker["fail_since"] or now]
            if not state["worker_now"]["ready"]:
                # Kubernetes' own time: a failure can be older than the first sample of it.
                began.append(state["worker_now"]["ready_changed"] or now)
            parts["worker"] = min(now, *began)
    if api["at"] == now and api["fail"] >= API_MIN_FAILURES and now - api["fail_since"] >= API_MIN_SECONDS:
        parts.setdefault("api", api["fail_since"])
    for name in list(parts):
        if state[name]["ok"] >= HEALTHY_TO_CLEAR:
            del parts[name]
    if not parts:
        state["episode"] = None
    else:
        # A part that joins later can be the older fault. The start only moves back, also when the
        # older part is healthy again before the others.
        since = (state.get("episode") or {}).get("since")
        state["episode"] = {"since": min(parts.values() if since is None else (since, *parts.values())), "parts": parts}


def _counts(state: dict) -> dict:
    out = {"restart": 0, "replaced": 0}
    for _, kind, n in state.get("failures") or []:
        out[kind] += n
    return out


# --- What the probe sends ---------------------------------------------------------------------


def _time(unix: int | None) -> str | None:
    return None if unix is None else iso_z(datetime.fromtimestamp(unix, timezone.utc))


def _minute(unix: int) -> str:
    return datetime.fromtimestamp(unix, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def _span(seconds: int) -> str:
    minutes = max(0, seconds) // 60
    if minutes < 120:
        return f"{minutes} min"
    return f"{minutes // 60} h" if minutes < 48 * 60 else f"{minutes // 1440} days"


def _count(n: int, one: str, many: str) -> str:
    return f"{n} {one if n == 1 else many}"


def evaluate(state: dict, now: int, control_plane_ok: bool | None) -> tuple[dict, list[str]]:
    """(metrics, warnings) of the state. Every metric is sent on every run, null or empty when there
    is nothing to report: nfleet-node repeats a key that is left out."""
    worker, api = state.get("worker") or {}, state.get("api") or {}
    pod, counts = state.get("worker_now"), _counts(state)
    episode, tunnel = state.get("episode"), state.get("tunnel") or {}
    api_now = state.get("api_now") or {"result": "unknown", "latency_ms": None}
    fresh = _near(state.get("at"), now, MAX_GAP_SECONDS)
    unknown = {k: v for k, v in (state.get("unknown") or {}).items() if v and v["n"] >= UNKNOWN_MIN_SAMPLES}

    if pod is not None:
        worker_state = "ready" if pod["ready"] else "failing" if pod["failing"] else "not_ready"
    else:
        worker_state = "absent" if state.get("worker_read") else "unreadable"
    known = [s for s in (worker, api) if s.get("at") is not None]
    if episode:
        provider_state = "impaired"
    elif not fresh or not known:
        provider_state = "not_checked"
    elif unknown:
        provider_state = "unknown"
    elif all(s["ok"] >= HEALTHY_TO_CLEAR for s in known):
        provider_state = "healthy"
    else:
        provider_state = "checking"

    warnings: list[str] = []
    reason = ""
    if episode:
        reason = _message(state, now, control_plane_ok, counts, unknown)
        warnings.append(reason)
    elif provider_state == "unknown":
        texts = {
            "worker_absent": "this node has no GPU discovery worker, and had one before",
            "worker_unreadable": "the GPU discovery worker could not be read",
            "api": "the cluster's internal API could not be checked",
            "gpu_state": "Theta reads this node's GPU state as unknown",
        }
        lasting = {k: f"{texts[k]} (for {_span(now - v['since'])})" for k, v in unknown.items()}
        reason = "; ".join(lasting[k] for k in texts if k in lasting)
        warnings += [lasting[k] for k in texts if k in lasting and now - unknown[k]["since"] >= UNKNOWN_WARN_SECONDS]

    return {
        "provider_state": provider_state,
        "provider_reason": reason,
        "provider_impaired_since": _time(episode["since"]) if episode else None,
        "provider_checked_at": _time(state.get("at")),
        "discovery_worker_state": worker_state,
        "discovery_worker_restarts": pod["restarts"] if pod else None,
        "discovery_restarts_15m": counts["restart"],
        "discovery_replaced_15m": counts["replaced"],
        "discovery_last_ready_at": _time(worker.get("last_ok")),
        "discovery_worker_reported": None if pod is None else {
            "phase": pod["phase"], "ready": pod["ready"], "restarts": pod["restarts"],
            "waiting_reason": pod["waiting_reason"], "last_exit_code": pod["last_exit_code"],
            "last_reason": pod["last_reason"], "last_finished_at": _time(pod["last_finished"]),
            "created_at": _time(pod["created"] or None), "ready_changed_at": _time(pod["ready_changed"]),
        },
        "internal_api_state": api_now["result"],
        "internal_api_latency_ms": api_now["latency_ms"],
        "internal_api_failures": api.get("fail", 0),
        "internal_api_last_ok_at": _time(api.get("last_ok")),
        "cluster_tunnel_rx_bytes": tunnel.get("rx_bytes"),
        "cluster_tunnel_tx_bytes": tunnel.get("tx_bytes"),
        "cluster_tunnel_tx_dropped": tunnel.get("tx_dropped"),
    }, warnings


def _message(state: dict, now: int, control_plane_ok: bool | None, counts: dict, unknown: dict) -> str:
    """One paragraph for the operator: what fails and since when, the facts beside it, what to check."""
    episode, worker, api, pod = state["episode"], state["worker"], state["api"], state.get("worker_now")
    discovery = "worker" in episode["parts"] or worker["fail"] > 0
    subject, last = ("GPU discovery unavailable", worker["last_ok"]) if discovery else (
        "This node cannot reach its cluster's internal API", api["last_ok"])
    when = f"since {_minute(episode['since'])}"
    # The last healthy sample says more only when it is the one before the fault.
    if last is not None and last <= episode["since"]:
        when += f", last {'ready' if discovery else 'reached'} {_minute(last)}"
    parts = [f"{subject} for {_span(now - episode['since'])} ({when})."]
    api_fails = api["fail"] > 0
    if api_fails:
        how = API_FAILURES.get(state["api_now"]["result"], "failed")
        parts.append(f"Internal Kubernetes API {how} on {_count(api['fail'], 'check', 'consecutive checks')}.")
    elif state["api_now"]["result"] in API_REACHED:
        parts.append("Internal Kubernetes API reachable.")
    if counts["replaced"]:
        parts.append(f"{_count(counts['replaced'], 'failed worker was', 'failed workers were')} replaced in 15 min.")
    if counts["restart"]:
        parts.append(f"The discovery worker restarted {_count(counts['restart'], 'time', 'times')} in 15 min.")
    if pod and not pod["ready"] and pod["last_exit_code"]:
        parts.append(f"Its last exit code was {pod['last_exit_code']}.")
    tunnel = state.get("tunnel")
    if api_fails and tunnel and tunnel["tx_bytes"] > tunnel["tx_then"] and now - tunnel["rx_since"] >= API_MIN_SECONDS:
        # "At least": the kernel does not say when the last byte came, only that none came since our first sample of it.
        parts.append(f"The cluster tunnel received nothing for at least {_span(now - tunnel['rx_since'])} while it was sending.")
    if "gpu_state" in unknown:
        parts.append("Theta reads this node's GPU state as unknown.")
    if control_plane_ok is not None:
        parts.append(f"External control plane {'reachable' if control_plane_ok else 'unreachable too'}.")
    healthy = min(state[name]["ok"] for name in episode["parts"])
    if healthy:
        parts.append(f"Recovering: {healthy} of {HEALTHY_TO_CLEAR} healthy checks.")
    parts.append("Work delivery may be affected.")
    parts.append("Check the cluster tunnel and the shared network." if api_fails or "api" in episode["parts"]
                 else "Check the discovery worker in the gpu-operator namespace.")
    return " ".join(parts)

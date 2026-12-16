#!/usr/bin/env python3
"""Unit tests for the edgecloud App Type runtime and conversion tooling."""

from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
import io
import json
import os
from pathlib import Path
import re
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

TYPE_DIR = Path(__file__).resolve().parents[1]
RUNTIME_DIR = TYPE_DIR / "runtime"
TOOLS_DIR = TYPE_DIR / "tools"
sys.path.insert(0, str(RUNTIME_DIR))
sys.path.insert(0, str(TOOLS_DIR))

import convert  # noqa: E402
import market  # noqa: E402
from observation_store import Store, UnreadableRecord, iso_z  # noqa: E402
from observation_sync import sync_kind  # noqa: E402
import probe  # noqa: E402
import provider_health  # noqa: E402
import start  # noqa: E402



def write_legacy_edgecloud_docker_db(path: Path, identity: str, records: list[tuple[str, str, dict]]) -> None:
    """An edgecloud-docker .local/observations.sqlite3: legacy records columns and a snapshots table."""
    import sqlite3

    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE snapshots (
          evidence_id INTEGER PRIMARY KEY, identity TEXT NOT NULL, kind TEXT NOT NULL,
          observed TEXT NOT NULL, payload TEXT NOT NULL
        );
        CREATE TABLE records (
          identity TEXT, kind TEXT, record_id TEXT, payload TEXT NOT NULL,
          observed TEXT NOT NULL, revision TEXT, priority INTEGER NOT NULL,
          PRIMARY KEY(identity,kind,record_id)
        );
        """
    )
    for kind, rid, item in records:
        conn.execute(
            "INSERT INTO records VALUES (?,?,?,?,?,?,?)",
            (identity, kind, rid, json.dumps(item), "2026-09-28T09:50:00Z", None, 2),
        )
    wallet, machine = identity.split(":")
    conn.execute(
        "INSERT INTO snapshots VALUES (?,?,?,?,?)",
        (1, identity, "GetStatus", "2026-10-17T07:00:00Z",
         json.dumps({"wallet_address": wallet, "machine_id": machine, "price_hr": 2000, "connection_status": "complete"})),
    )
    conn.commit()
    conn.close()


FIXTURES_DIR = TYPE_DIR / "tests" / "fixtures"
RFC3339 = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$")
DECIMAL_TEXT = re.compile(r"^-?[0-9]+(\.[0-9]+)?$")

# A node as kubectl gives it (the labels Theta's agent and NVIDIA's set, cut to the ones read).
NODE_OBJ = {
    "metadata": {
        "labels": {
            "nvidia.com/gpu.product": "NVIDIA-GeForce-RTX-3090",
            "nvidia.com/gpu.family": "ampere",
            "nvidia.com/cuda.driver-version.full": "595.99.02",
            "nvidia.com/cuda.runtime-version.full": "13.2",
            "onthetaedgecloud.com/shard": "33",
            "onthetaedgecloud.com/country": "United_States",
            "onthetaedgecloud.com/province": "Texas",
            "onthetaedgecloud.com/download-speed-mbps": "644",
            "onthetaedgecloud.com/upload-speed-mbps": "154",
            "onthetaedgecloud.com/price-hr": "1300",
            "onthetaedgecloud.com/host-gpu-state": "clear",
            "onthetaedgecloud.com/host-gpu-reason": "visible_compute_clear",
        }
    },
    "spec": {"taints": []},
    "status": {
        "conditions": [{"type": "Ready", "status": "True"}],
        "allocatable": {"cpu": "7", "memory": "15260Mi", "ephemeral-storage": "246Gi", "nvidia.com/gpu": "1"},
        "capacity": {"cpu": "48", "memory": "65721404Ki", "ephemeral-storage": "1921724608Ki", "nvidia.com/gpu": "1"},
    },
}


def manifest_doc() -> dict:
    import yaml

    return yaml.safe_load((TYPE_DIR / "manifest.yaml").read_text(encoding="utf-8"))


def captured_answers() -> dict:
    return json.loads((FIXTURES_DIR / "captured-edgecloud-answers.json").read_text(encoding="utf-8"))


class _Answer:
    """What urllib's urlopen gives: a context manager with read()."""

    def __init__(self, body: dict) -> None:
        self._raw = json.dumps(body).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *exc) -> bool:
        return False

    def read(self) -> bytes:
        return self._raw


def run_whole_probe(tmp: Path, now: datetime, *, node_answers: bool = True, theta_answers: bool = True,
                    wallet: str = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", mode: str = "",
                    worker: dict | None = None, api: dict | None = None) -> dict:
    """One whole run of collect_probe at a set time, in a folder of its own.

    The node's RPC answers as captured-edgecloud-answers.json holds them; Theta's public addresses
    answer in the shapes of docs/theta-api.md. Nothing outside the folder is read or written, no
    address is called, and the clock is the one given, so the line is the same on every run.
    """
    captured = captured_answers()
    machine = captured["edgecloud.GetStatus"]["machine_id"]
    tmp.mkdir(parents=True, exist_ok=True)

    def rpc(method: str, params: list | None = None, timeout: float = 15.0) -> dict:
        if not node_answers:
            raise RuntimeError("rpc down")
        return copy.deepcopy(captured[method])

    def urlopen(req, timeout: float = 0):
        url = req.full_url if hasattr(req, "full_url") else str(req)
        if not theta_answers:
            raise OSError("no route to host")
        if url.startswith(probe.PENDING_API_BASE):
            return _Answer({"status": "success", "body": captured["pending_reward_usd.body"]})
        if url == probe.THETA_PARTNER_RPC:
            return _Answer({"jsonrpc": "2.0", "id": 1, "result": {
                "sequence": "0", "coins": {"thetawei": "0", "tfuelwei": "2330550935528617701293"},
                "reserved_funds": [], "last_updated_block_height": "13180762"}})
        if url.startswith(probe.THETA_EXPLORER_STAKE):
            return _Answer({"type": "hasEenpStake", "body": {"hasEenpStake": False}})
        raise AssertionError(f"the probe called an address the test does not know: {url}")

    def market_fetch(url: str) -> dict:
        if not theta_answers:
            raise OSError("no route to host")
        if "node-spec" in url:
            return {"body": [{"GPUModel": "NVIDIA-GeForce-RTX-3090", "GPUMemory": "24576", "NodeGPUCount": 1, "GPURequest": "1",
                              "CPURequest": "7", "MemoryRequest": "15260Mi", "StorageRequest": "264140488704", "PriceHr": "1700"}]}
        return {"body": [{"node": machine, "shard": "s33", "label_nvidia_com_gpu_product": "NVIDIA-GeForce-RTX-3090",
                          "label_onthetaedgecloud_com_price_hr": 1700, "availability": 99.99}]}

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz) if tz else now

    detail = probe.extract_k8s_node_detail(NODE_OBJ)
    k8s_info = {
        "node_ready": node_answers, "disk_pressure": False, "schedulable": node_answers,
        "gpu_allocatable": 1 if node_answers else 0, "active_jobs": 1 if node_answers else 0,
        "recovery_reason": "active_workload" if node_answers else "initializing", "recovery_budget_used": 0,
        "recovery_fresh": node_answers, "recovery_health": {},
    }
    if node_answers:
        k8s_info.update(
            node_detail=detail,
            control_plane_host="controlplane.tec-s33.onthetaedgecloud.com",
            monitor={"dns": {"ok": True, "elapsed_ms": 89}, "https": {"ok": True, "http_code": 403, "total_seconds": 0.183892},
                     "alerts": []},
        )
    pods = [{"metadata": {"namespace": "ondemand", "name": "oda-sd-1"},
             "status": {"phase": "Running", "containerStatuses": [{"name": "c", "restartCount": 0, "state": {"running": {}}}]}},
            worker or worker_pod(restarts=20)]
    api = api or {"result": "reachable", "latency_ms": 131}
    uncordon_file = tmp / "last-uncordon.json"
    if node_answers and not uncordon_file.exists():
        uncordon_file.write_text(json.dumps({"at": "2026-10-17T02:10:21Z", "cordoned_at": "2026-10-17T02:09:31Z",
                                             "cordoned_seconds": 50, "seconds_after_boot": 19, "by": "uncordon-service"}), encoding="utf-8")
    real_market = probe.fetch_theta_market_info
    real_price = probe.reconcile_configured_price
    real_mounts = probe.evaluate_nvidia_mounts
    with patch.multiple(
        probe,
        datetime=Clock,
        OBSERVATIONS_DB=tmp / "observations.sqlite3",
        CHAIN_CACHE_PATH=tmp / "chain-cache.json",
        PENDING_CACHE_PATH=tmp / "pending-cache.json",
        EVENT_STAMP_DIR=tmp,
        LAST_UNCORDON_FILE=uncordon_file,
        PROVIDER_HEALTH_FILE=tmp / "provider-health.json",
        start_internal_api_check=lambda state, cluster, now: (lambda wait: copy.deepcopy(api) if node_answers else None),
        read_tunnel_counters=lambda: {"rx_bytes": 122681236, "tx_bytes": 126826308, "tx_dropped": 1} if node_answers else None,
        sync_runtime_scripts=lambda: None,
        container_uptime_seconds=lambda: 600 if node_answers else 20,
        systemd_running=lambda: True,
        service_active=lambda unit: node_answers,
        keystore_wallet_address=lambda: wallet if node_answers else "",
        read_machine_id=lambda: machine if node_answers else "",
        rpc_call=rpc,
        read_recovery_and_k8s_state=lambda machine_id, now: copy.deepcopy(k8s_info),
        query_gpu_metrics=lambda: probe.parse_gpu_query("8, 7838, 33, 24576\n") if node_answers else {},
        query_gpu_process_memory_mib=lambda: 7202,
        list_node_pods=lambda machine_id: copy.deepcopy(pods) if node_answers else None,
        last_exited_container_log=lambda pod, tail=200: "",
        last_exited_container_error=lambda pod: "",
        evaluate_nvidia_mounts=lambda: real_mounts(""),
        reconcile_configured_price=lambda status, connection_ok, timeout: real_price(
            status, connection_ok, node_json_path=tmp / "no-node.json", kubeconfig_path=tmp / "no-kubeconfig", timeout=timeout),
        fetch_theta_market_info=lambda **kw: real_market(cache_path=tmp / "market-cache.json", fetch_json=market_fetch, **kw),
        startup_grace_seconds=lambda: 300,
        installed_client_version=lambda: "",
        maybe_maintain_store=lambda store, now: False,
        append_probe_debug_log=lambda entry: None,
    ), patch.object(probe.urllib.request, "urlopen", urlopen), patch.object(probe.time, "time", lambda: now.timestamp()), patch.object(
        probe.time, "monotonic", lambda: 1000.0
    ), patch.dict(os.environ, {"NFLEET_PROBE_MODE": mode}):
        line = probe.collect_probe()
    # The probe reads the age of Theta's pending answer from its file's time: give it the test's clock.
    if (tmp / "pending-cache.json").exists() and theta_answers:
        os.utime(tmp / "pending-cache.json", (now.timestamp(), now.timestamp()))
    return json.loads(json.dumps(line))


def whole_probe_lines() -> dict:
    """The three lines the fixtures hold: a working node, the same node two hours later while
    Theta's addresses do not answer, and a container that has just started."""
    lines: dict = {}
    with tempfile.TemporaryDirectory() as tmp:
        first = datetime(2026, 10, 17, 6, 0, 46, tzinfo=timezone.utc)
        lines["working"] = run_whole_probe(Path(tmp) / "node", first)
        lines["held"] = run_whole_probe(Path(tmp) / "node", first + timedelta(hours=2), theta_answers=False)
        lines["starting"] = run_whole_probe(Path(tmp) / "new", first, node_answers=False, theta_answers=False)
    return lines


class EdgeCloudRuntimeTests(unittest.TestCase):
    def test_start_configure_environment_and_onboard_check(self) -> None:
        env: dict[str, str] = {}
        cfg = {
            "cpus": 8.0,
            "memory_bytes": 17179869184,
            "dns_fallbacks": "1.1.1.1 8.8.8.8",
        }
        start.configure_environment(cfg, env)
        self.assertEqual(env["EDGECLOUD_ADVERTISED_CPUS"], "8")
        self.assertEqual(env["EDGECLOUD_ADVERTISED_MEM_KIB"], "16777216")
        self.assertEqual(env["EDGECLOUD_ADVERTISED_STORAGE_KIB"], "268435456")
        self.assertEqual(env["EDGECLOUD_DNS_FALLBACKS"], "1.1.1.1 8.8.8.8")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            node_json = tmp_path / "node.json"
            node_json.write_text(
                json.dumps(
                    {
                        "node_id": "edgecloud-0002",
                        "settings_sha256": "abc123",
                        "application": {
                            "node_id": "edgecloud-0002",
                            "cpus": 4,
                            "memory_bytes": 17179869184,
                            "dns_fallbacks": "1.1.1.1 8.8.8.8",
                            "ephemeral_storage_gib": 256,
                            "auto_onboard": True,
                        },
                    }
                ),
                encoding="utf-8",
            )
            loaded_cfg = start.load_node_config(node_json)
            self.assertEqual(loaded_cfg["cpus"], 4)
            self.assertTrue(loaded_cfg["auto_onboard"])
            env2: dict[str, str] = {}
            start.configure_environment(loaded_cfg, env2)
            self.assertEqual(env2["EDGECLOUD_ADVERTISED_CPUS"], "4")
            # nfleet always nests the template under "application"; a flat file is not read.
            flat = tmp_path / "flat.json"
            flat.write_text(json.dumps({"cpus": 4, "gpu_price": 0.2}), encoding="utf-8")
            self.assertEqual(start.load_node_config(flat), {})
            self.assertIsNone(probe.configured_target_price_hr(flat))

            svc_script = tmp_path / "experiment-service-script.sh"
            ks_dir = tmp_path / "encrypted"
            ks_dir.mkdir(parents=True)
            self.assertFalse(start.has_onboarded_state(svc_script, ks_dir))
            svc_script.write_text("#!/bin/sh\n", encoding="utf-8")
            (ks_dir / "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb").write_text("{}", encoding="utf-8")
            self.assertTrue(start.has_onboarded_state(svc_script, ks_dir))

    def test_probe_customer_filter_and_recovery_flat_schema(self) -> None:
        # One rule for probe.py, recovery.sh and monitor.sh: runtime/workloads.json.
        self.assertTrue(probe.is_platform_workload("community", "gpu-benchmark-7f9c"))
        self.assertTrue(probe.is_platform_workload("gpu-operator", "anything"))
        self.assertFalse(probe.is_platform_workload("ondemand", "oda-sd-1"))
        self.assertFalse(probe.is_platform_workload("community", "custom-app"))
        for script in ("recovery.sh", "monitor.sh"):
            src = (RUNTIME_DIR / script).read_text(encoding="utf-8")
            self.assertIn("/managed/workloads.json", src)
            self.assertNotIn('"kube-system"', src)
        self.assertFalse(
            probe.is_customer_container(
                {"labels": {"io.kubernetes.pod.namespace": "monitoring"}, "metadata": {"name": "node-exporter"}}
            )
        )
        self.assertFalse(
            probe.is_customer_container(
                {"labels": {"io.kubernetes.pod.namespace": "community"}, "metadata": {"name": "iperf3"}}
            )
        )
        self.assertFalse(
            probe.is_customer_container(
                {"labels": {"io.kubernetes.pod.namespace": "community"}, "metadata": {"name": "wsllabeler"}}
            )
        )
        self.assertFalse(
            probe.is_customer_container(
                {"labels": {"io.kubernetes.pod.namespace": "community"}, "metadata": {"name": "gpu-benchmark"}}
            )
        )
        self.assertTrue(
            probe.is_customer_container(
                {"labels": {"io.kubernetes.pod.namespace": "ondemand"}, "metadata": {"name": "worker"}}
            )
        )

        with tempfile.TemporaryDirectory() as tmp:
            rec_file = Path(tmp) / "status.json"
            now = datetime(2026, 10, 17, 7, 0, 0, tzinfo=timezone.utc)
            rec_file.write_text(
                json.dumps(
                    {
                        "observed_unix": int(now.timestamp()) - 30,
                        "reason": "healthy",
                        "action": "none",
                        "missing_count": 0,
                        "budget_used": 1,
                        "budget_limit": 6,
                        "connection_status": "complete",
                        "gpu_detected": "complete",
                        "gpu_verified": "complete",
                        "network_test": "complete",
                        "node_ready": True,
                        "schedulable": True,
                        "gpu_allocatable": "1",
                    }
                ),
                encoding="utf-8",
            )
            with (
                patch.object(probe, "RECOVERY_STATUS_FILE", rec_file),
                patch.object(probe, "count_customer_containers", return_value=0),
            ):
                info = probe.read_recovery_and_k8s_state("11111111111111111111111111111111", now)
                self.assertTrue(info["recovery_fresh"])
                self.assertTrue(info["node_ready"])
                self.assertTrue(info["schedulable"])
                self.assertEqual(info["gpu_allocatable"], 1)
                self.assertEqual(info["active_jobs"], 0)
                self.assertEqual(info["recovery_reason"], "healthy")
                self.assertEqual(info["recovery_budget_used"], 1)
                self.assertEqual(info["recovery_health"]["connection_status"], "complete")

            # Verify fallback to monitor/status.json when recovery/status.json had an RPC timeout ("unknown")
            rec_file.write_text(
                json.dumps(
                    {
                        "observed_unix": int(now.timestamp()) - 15,
                        "reason": "active_workload",
                        "action": "none",
                        "missing_count": 0,
                        "budget_used": 0,
                        "budget_limit": 6,
                        "connection_status": "unknown",
                        "gpu_detected": "unknown",
                        "gpu_verified": "unknown",
                        "network_test": "unknown",
                        "node_ready": True,
                        "schedulable": True,
                        "gpu_allocatable": "1",
                    }
                ),
                encoding="utf-8",
            )
            mon_file = Path(tmp) / "monitor-status.json"
            mon_file.write_text(
                json.dumps(
                    {
                        "observed_unix": int(now.timestamp()) - 10,
                        "health": {
                            "connection_status": "complete",
                            "gpu_detected": "complete",
                            "gpu_verified": "complete",
                            "network_test": "complete",
                        },
                        "node": {
                            "ready": True,
                            "schedulable": True,
                            "gpu_allocatable": "1",
                        },
                    }
                ),
                encoding="utf-8",
            )
            with (
                patch.object(probe, "RECOVERY_STATUS_FILE", rec_file),
                patch.object(probe, "MONITOR_STATUS_FILE", mon_file),
                patch.object(probe, "count_customer_containers", return_value=1),
            ):
                info_fb = probe.read_recovery_and_k8s_state("11111111111111111111111111111111", now)
                self.assertTrue(info_fb["recovery_fresh"])
                self.assertEqual(info_fb["active_jobs"], 1)
                self.assertEqual(info_fb["recovery_health"]["connection_status"], "complete")
                self.assertEqual(info_fb["recovery_health"]["gpu_verified"], "complete")

    def test_observation_store_and_event_claiming(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "observations.sqlite3"
            store = Store(db_path)
            try:
                now = datetime(2026, 4, 16, 12, 0, 0, tzinfo=timezone.utc)
                now_s = iso_z(now)
                identity = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb:11111111111111111111111111111111"
                jobs = [
                    {
                        "id": "infr_rqst_1",
                        "reward_usd": "0.007",
                        "service_name": "Stable Diffusion XL Turbo",
                        "success_time": "2026-04-16T11:30:00Z",
                    },
                    {
                        "id": "infr_rqst_2",
                        "reward_usd": "0.015",
                        "service_name": "Llama 3.1 70B",
                        "success_time": "2026-04-16T11:45:00Z",
                    },
                ]

                def fake_fetch_page(kind: str, start_dt: datetime, end_dt: datetime, page: int, size: int) -> dict:
                    return {"total": len(jobs), "last": True, kind: jobs}

                def fake_fetch_rewards(start_dt: datetime, end_dt: datetime) -> dict:
                    return {"jobs_reward_usd": "0.022", "deployments_reward_usd": "0", "total_reward_usd": "0.022"}

                res = sync_kind(store, identity, "jobs", now, now_s, jobs[:1], fake_fetch_page, fake_fetch_rewards)
                self.assertEqual(res["inserted"], 2)

                summary = store.summary(identity, "jobs")
                self.assertEqual(summary["count"], 2)
                self.assertEqual(summary["reward_usd"], "0.022")
                self.assertEqual(store.latest_service(identity), "Llama 3.1 70B")

                claimed, claim_warnings = store.claim_unemitted_events(identity, now_s)
                self.assertEqual(claim_warnings, [])
                self.assertEqual(len(claimed), 2)
                self.assertEqual(claimed[0]["type"], "job_completed")
                self.assertEqual(claimed[0]["id"], "infr_rqst_1")
                self.assertEqual(claimed[0]["occurred_at"], "2026-04-16T11:30:00Z")
                # The reward is Theta's own text, in the declared fields; Theta's record is beside
                # them, and nothing of the event is at its top but what nfleet reads there.
                self.assertEqual(
                    claimed[0]["fields"],
                    {"worker": "jobs", "service": "Stable Diffusion XL Turbo", "status": "completed", "reward_usd": "0.007"},
                )
                self.assertEqual(claimed[0]["source"], jobs[0])
                self.assertEqual(set(claimed[0]), {"type", "id", "occurred_at", "fields", "source"})

                # Second claim must be empty (deduplicated)
                self.assertEqual(store.claim_unemitted_events(identity, now_s), ([], []))

                # The amount as Theta wrote it: six decimals stay six decimals, a JSON 0 stays 0,
                # a record without a reward has none, and a reward of another shape is left out
                # of the event and warned of (never sent as 0).
                odd = [
                    {"id": "infr_rqst_3", "reward_usd": "4.911680", "success_time": "2026-04-16T11:50:00.25Z"},
                    {"id": "infr_rqst_4", "reward_usd": 0, "success_time": "2026-04-16T11:51:00Z"},
                    {"id": "infr_rqst_5", "success_time": "2026-04-16T11:52:00Z"},
                ]
                store.upsert_records(identity, "jobs", odd, now_s)
                # The ledger takes no record whose reward it cannot read, and says which one.
                unread = {"id": "infr_rqst_6", "reward_usd": {"amount": "7"}, "success_time": "2026-04-16T11:53:00Z"}
                with self.assertRaisesRegex(UnreadableRecord, "jobs record infr_rqst_6: reward_usd is not a decimal amount"):
                    store.upsert_records(identity, "jobs", [unread], now_s)
                # A ledger of an older version may hold one: the event is still sent, without an amount.
                store.conn.execute(
                    "INSERT INTO records (identity, kind, record_id, first_seen_at, last_seen_at, event_time, reward_usd,"
                    " payload_sha256, payload_json) VALUES (?,?,?,?,?,?,?,?,?)",
                    (identity, "jobs", "infr_rqst_6", now_s, now_s, "2026-04-16T11:53:00Z", "0", "x", json.dumps(unread)),
                )
                claimed, claim_warnings = store.claim_unemitted_events(identity, now_s)
                by_id = {e["id"]: e for e in claimed}
                self.assertEqual(by_id["infr_rqst_3"]["fields"]["reward_usd"], "4.911680")
                self.assertEqual(by_id["infr_rqst_3"]["occurred_at"], "2026-04-16T11:50:00.25Z")
                self.assertEqual(by_id["infr_rqst_4"]["fields"]["reward_usd"], 0)
                self.assertNotIn("reward_usd", by_id["infr_rqst_5"]["fields"])
                self.assertNotIn("reward_usd", by_id["infr_rqst_6"]["fields"])
                self.assertEqual(by_id["infr_rqst_6"]["source"]["reward_usd"], {"amount": "7"})
                self.assertEqual(len(claim_warnings), 1)
                self.assertIn("infr_rqst_6", claim_warnings[0])

                # No more events in a run than asked for; the rest follow on the next runs.
                many = [{"id": f"infr_many_{i:03d}", "reward_usd": "0.001", "success_time": "2026-04-16T11:55:00Z"} for i in range(45)]
                store.upsert_records(identity, "jobs", many, now_s)
                first, _ = store.claim_unemitted_events(identity, now_s, limit=40)
                second, _ = store.claim_unemitted_events(identity, now_s, limit=40)
                self.assertEqual((len(first), len(second)), (40, 5))
            finally:
                store.close()

    def test_convert_migrates_legacy_observations_db(self) -> None:
        import sqlite3

        identity = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb:11111111111111111111111111111111"
        job = {
            "id": "infr_rqst_legacy_1",
            "reward_usd": "0.007",
            "service_name": "Stable Diffusion XL Turbo",
            "create_time": "2026-09-28T09:47:07.300Z",
            "success_time": "2026-09-28T09:47:10.350Z",
        }
        deployment = {"resourceId": "depl_1", "reward_usd": "0.5", "start_time": "2026-09-01T00:00:00Z"}

        def columns(db: Path) -> set[str]:
            conn = sqlite3.connect(db)
            try:
                return {r[1] for r in conn.execute("PRAGMA table_info(records)")}
            finally:
                conn.close()

        def tables(db: Path) -> set[str]:
            conn = sqlite3.connect(db)
            try:
                return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            finally:
                conn.close()

        with tempfile.TemporaryDirectory() as tmp:
            # edgecloud-docker .local/observations.sqlite3 as exported.
            db_path = Path(tmp) / "docker.sqlite3"
            write_legacy_edgecloud_docker_db(db_path, identity, [("jobs", job["id"], job), ("deployments", "depl_1", deployment)])
            result = convert.migrate_observations_db(db_path)
            self.assertEqual(result, {"records": 2, "rekeyed": 1})
            self.assertNotIn("payload", columns(db_path))
            self.assertNotIn("record_revisions", tables(db_path))
            store = Store(db_path)
            try:
                summary = store.summary(identity, "jobs")
                self.assertEqual(summary["count"], 1)
                self.assertEqual(summary["reward_usd"], "0.007")
                self.assertEqual(store.latest_service(identity), "Stable Diffusion XL Turbo")
                latest_st = store.latest_status(identity)
                assert latest_st is not None
                self.assertEqual(latest_st[1]["price_hr"], 2000)
                rids = [r[0] for r in store.conn.execute("SELECT record_id FROM records WHERE kind='deployments'")]
                self.assertEqual(rids, ["depl_1@2026-09-01T00:00:00Z"])
            finally:
                store.close()

            # The shape both live nodes had before 0.3.8: legacy NOT NULL columns without defaults, the
            # current columns added beside them, record_revisions, and events already emitted to nfleet.
            live = Path(tmp) / "live.sqlite3"
            write_legacy_edgecloud_docker_db(live, identity, [("jobs", job["id"], job)])
            conn = sqlite3.connect(live)
            for col in ("first_seen_at", "last_seen_at", "event_time", "start_time", "end_time", "reward_usd",
                        "service_name", "state", "payload_sha256", "payload_json"):
                conn.execute(f"ALTER TABLE records ADD COLUMN {col} TEXT")
            raw = json.dumps(job, sort_keys=True, separators=(",", ":"))
            digest = __import__("hashlib").sha256(raw.encode()).hexdigest()
            conn.execute(
                "UPDATE records SET first_seen_at='2026-09-28T09:50:00Z', last_seen_at='2026-11-01T00:00:00Z',"
                " event_time='2026-09-28T09:47:10.350Z', reward_usd='0.007', payload_sha256=?, payload_json=?",
                (digest, raw),
            )
            conn.executescript(
                "CREATE TABLE record_revisions (identity TEXT, kind TEXT, record_id TEXT, payload_sha256 TEXT,"
                " observed_at TEXT, payload_json TEXT);"
                "CREATE TABLE nfleet_emitted_events (identity TEXT NOT NULL, kind TEXT NOT NULL, record_id TEXT NOT NULL,"
                " emitted_at TEXT NOT NULL, payload_sha256 TEXT NOT NULL DEFAULT '', PRIMARY KEY (identity, kind, record_id));"
            )
            conn.execute("INSERT INTO nfleet_emitted_events VALUES (?,?,?,?,?)", (identity, "jobs", job["id"], "2026-10-01T00:00:00Z", digest))
            conn.commit()
            conn.close()
            self.assertEqual(convert.migrate_observations_db(live), {"records": 1, "rekeyed": 0})
            self.assertEqual(convert.migrate_observations_db(live), {"records": 1, "rekeyed": 0})  # idempotent
            self.assertEqual(
                columns(live),
                {"identity", "kind", "record_id", "first_seen_at", "last_seen_at", "event_time", "start_time",
                 "end_time", "reward_usd", "service_name", "state", "payload_sha256", "payload_json"},
            )
            self.assertNotIn("record_revisions", tables(live))
            store = Store(live)
            try:
                self.assertEqual(store.claim_unemitted_events(identity, "2026-11-06T00:00:00Z"), ([], []))  # nothing re-sent
                row = store.conn.execute("SELECT first_seen_at, last_seen_at FROM records").fetchone()
                self.assertEqual(row, ("2026-09-28T09:50:00Z", "2026-11-01T00:00:00Z"))
                self.assertEqual(store.upsert_records(identity, "jobs", [dict(job, id="infr_rqst_new")], "2026-11-06T00:00:00Z"), (1, 0))
            finally:
                store.close()

    def test_convert_tool_creates_valid_nfleet_archive(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            src_dir = tmp_path / "src"
            (src_dir / ".local/secrets").mkdir(parents=True)
            keystore = {
                "address": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "crypto": {"cipher": "aes-128-ctr", "ciphertext": "abcd"},
                "version": 3,
            }
            (src_dir / ".local/secrets/provider-keystore.json").write_text(
                json.dumps(keystore), encoding="utf-8"
            )
            (src_dir / ".local/secrets/provider-wallet-password").write_text(
                "supersecretpassword\n", encoding="utf-8"
            )
            write_legacy_edgecloud_docker_db(
                src_dir / ".local/observations.sqlite3",
                "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb:11111111111111111111111111111111",
                [("jobs", "infr_rqst_1", {"id": "infr_rqst_1", "reward_usd": "0.007", "success_time": "2026-09-28T09:47:10Z"})],
            )

            out_tar = tmp_path / "edgecloud-backup.tar.gz"
            profiles = convert.load_profiles()
            result = convert.convert_archive(
                profile=profiles["edgecloud-docker-local"],
                src=src_dir,
                out_archive=out_tar,
                app_id="edgecloud-0001",
                secret_overrides={},
                dry_run=False,
            )
            self.assertEqual(result["status"], "ok")
            self.assertEqual(result["app_key"], "0xbbbbbb-bb")
            self.assertEqual(result["identity"], "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
            self.assertTrue(result["observations_included"])
            self.assertEqual(result["observations_migration"], {"records": 1, "rekeyed": 0})
            self.assertTrue(out_tar.is_file())
            import sqlite3
            import tarfile

            with tarfile.open(out_tar) as tf:
                member = next(m for m in tf.getmembers() if m.name.endswith("machine/observations.sqlite3"))
                (tmp_path / "archived.sqlite3").write_bytes(tf.extractfile(member).read())
            conn = sqlite3.connect(tmp_path / "archived.sqlite3")
            try:
                self.assertNotIn("payload", {r[1] for r in conn.execute("PRAGMA table_info(records)")})
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM records").fetchone()[0], 1)
            finally:
                conn.close()

            # Subprocess CLI contract check: self-loaded profiles without NFLEET_TOOL_PROFILES_JSON or
            # --profiles-dir, preserving mixed-case identity and emitting archive-converter-v1 fields.
            mixed_dir = tmp_path / "src_mixed"
            (mixed_dir / ".local/secrets").mkdir(parents=True)
            mixed_addr = "0123456789ABCDEF0123456789abcdef01234567"
            (mixed_dir / ".local/secrets/provider-keystore.json").write_text(
                json.dumps({"address": mixed_addr, "crypto": {"cipher": "aes-128-ctr", "ciphertext": "abcd"}, "version": 3}),
                encoding="utf-8",
            )
            clean_env = {k: v for k, v in os.environ.items() if k != "NFLEET_TOOL_PROFILES_JSON"}
            proc = subprocess.run(
                [sys.executable, str(TYPE_DIR / "tools" / "convert.py"), "--file", str(mixed_dir)],
                capture_output=True,
                text=True,
                env=clean_env,
                check=True,
            )
            cli_out = json.loads(proc.stdout)
            self.assertEqual(cli_out["identity"], f"0x{mixed_addr}")
            self.assertEqual(cli_out["app_key"], "0x012345-67")
            self.assertNotIn("wallet_address", cli_out)
            self.assertIsInstance(cli_out["origin"], dict)
            self.assertEqual(cli_out["origin"]["target_type"], "edgecloud")
            self.assertIsInstance(cli_out["mapped_sources"], dict)
            self.assertIsInstance(cli_out["warnings"], list)
            self.assertTrue(cli_out["tar_gz_base64"])

    def test_market_tool_marks_fleet_nodes(self) -> None:
        pool = [
            {"node": "aa" * 16, "shard": "s31", "availability": "99.9", "label_nvidia_com_gpu_product": "NVIDIA-GeForce-RTX-3090",
             "label_onthetaedgecloud_com_price_hr": 2600},
            {"node": "bb" * 16, "cluster": "prod-s33", "availability": "98", "label_nvidia_com_gpu_product": "NVIDIA-GeForce-RTX-3090",
             "label_onthetaedgecloud_com_price_hr": 1300},
            {"node": "cc" * 16, "shard": "s31", "label_nvidia_com_gpu_product": "NVIDIA-GeForce-RTX-3060"},
        ]
        fleet = [
            {"app_id": "edgecloud-0001", "machine_id": "bb" * 16, "gpu_model": "NVIDIA-GeForce-RTX-3090", "shard": "s33"},
            {"app_id": "edgecloud-0002", "machine_id": "dd" * 16, "gpu_model": "NVIDIA-GeForce-RTX-3070", "shard": "s33"},
            {"app_id": "edgecloud-0003"},
        ]
        out = market.render(pool, fleet)
        self.assertIn("Candidate pool: 3 nodes on s31 (2), s33 (1)", out)
        self.assertIn("No probe sample with a machine id yet: edgecloud-0003", out)
        self.assertIn("NVIDIA-GeForce-RTX-3090: 2 in pool", out)
        row = next(line for line in out.splitlines() if line.strip().startswith("bb" * 16))
        self.assertIn("$0.130", row)  # customer
        self.assertIn("$0.100", row)  # operator = customer / 1.3
        self.assertIn("<- edgecloud-0001", row)
        self.assertIn("NVIDIA-GeForce-RTX-3070: 0 in pool", out)
        self.assertIn("<- edgecloud-0002 (not in pool)", out)
        self.assertNotIn("RTX-3060", out)

    def test_gpu_price_conversion_and_reconciliation(self) -> None:
        self.assertIsNone(probe.usd_price_to_price_hr(None))
        self.assertIsNone(probe.usd_price_to_price_hr(""))
        self.assertIsNone(probe.usd_price_to_price_hr(0))
        self.assertIsNone(probe.usd_price_to_price_hr(-0.10))
        self.assertEqual(probe.usd_price_to_price_hr(0.20), 2000)
        self.assertEqual(probe.usd_price_to_price_hr("0.19"), 1900)
        self.assertEqual(probe.usd_price_to_price_hr(0.1755), 1755)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            node_json = tmp_path / "node.json"
            kubeconf = tmp_path / "kubelet.conf"
            kubeconf.write_text("apiVersion: v1\n", encoding="utf-8")

            # 1. When gpu_price is null, no SetPrice RPC call is made and existing price_hr is preserved.
            node_json.write_text(
                json.dumps({"node_id": "edgecloud-0001", "application": {"gpu_price": None}}),
                encoding="utf-8",
            )
            status_res = {"price_hr": "2000"}
            with patch.object(probe, "rpc_call") as mock_rpc:
                price_hr, updated, err = probe.reconcile_configured_price(
                    status_res,
                    connection_ok=True,
                    node_json_path=node_json,
                    kubeconfig_path=kubeconf,
                )
                self.assertEqual(price_hr, 2000)
                self.assertFalse(updated)
                self.assertEqual(err, "")
                mock_rpc.assert_not_called()

            # 2. When gpu_price is 0.19 (1900) and observed is 2000, SetPrice is called with {"price_hr": "1900"}.
            node_json.write_text(
                json.dumps({"node_id": "edgecloud-0001", "application": {"gpu_price": 0.19}}),
                encoding="utf-8",
            )
            with patch.object(probe, "rpc_call", return_value={}) as mock_rpc:
                price_hr, updated, err = probe.reconcile_configured_price(
                    status_res,
                    connection_ok=True,
                    node_json_path=node_json,
                    kubeconfig_path=kubeconf,
                )
                self.assertEqual(price_hr, 1900)
                self.assertTrue(updated)
                self.assertEqual(err, "")
                self.assertEqual(status_res["price_hr"], "1900")
                mock_rpc.assert_called_once_with("edgecloud.SetPrice", [{"price_hr": "1900"}], timeout=5.0)

            # 3. Once observed price_hr already matches target 1900, SetPrice is not called again.
            with patch.object(probe, "rpc_call") as mock_rpc:
                price_hr, updated, err = probe.reconcile_configured_price(
                    status_res,
                    connection_ok=True,
                    node_json_path=node_json,
                    kubeconfig_path=kubeconf,
                )
                self.assertEqual(price_hr, 1900)
                self.assertFalse(updated)
                self.assertEqual(err, "")
                mock_rpc.assert_not_called()

            # 4. When status_res comes from a non-live fallback (connection_ok=False), SetPrice is skipped.
            with patch.object(probe, "rpc_call") as mock_rpc:
                price_hr, updated, err = probe.reconcile_configured_price(
                    {},
                    connection_ok=False,
                    node_json_path=node_json,
                    kubeconfig_path=kubeconf,
                )
                self.assertIsNone(price_hr)
                self.assertFalse(updated)
                self.assertEqual(err, "")
                mock_rpc.assert_not_called()

    def test_gpu_query_parsing_and_contention_rules(self) -> None:
        now = datetime(2026, 11, 4, 22, 0, tzinfo=timezone.utc)
        gpu = probe.parse_gpu_query("8, 7838, 33, 24576\n")
        self.assertEqual(
            gpu,
            {"client_gpu_utilization_pct": 8, "client_gpu_memory_used_mib": 7838, "client_gpu_temp_c": 33,
             "client_gpu_memory_total_mib": 24576},
        )
        self.assertEqual(probe.parse_gpu_query("40, 1024, 50\n")["client_gpu_memory_used_mib"], 1024)
        self.assertEqual(probe.parse_gpu_query(""), {})

        oom_line = "torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 20.00 MiB. GPU 0 has a total capacity of 23.56 GiB of which 50.38 MiB is free."
        self.assertTrue(probe.find_oom_error("Loading pipeline...\n" + oom_line).startswith("torch.OutOfMemoryError: CUDA out of memory"))
        self.assertEqual(probe.find_oom_error("all good\nFetching 18 files"), "")

        def pod(ns, name, running=True, restarts=0, reason="", exit_code=None, finished="", waiting=""):
            state = {"running": {"startedAt": "2026-11-04T21:49:00Z"}} if running else {"waiting": {"reason": waiting or "CrashLoopBackOff"}}
            cs = {"name": "c", "restartCount": restarts, "state": state}
            if restarts:
                cs["lastState"] = {"terminated": {"reason": reason, "exitCode": exit_code, "finishedAt": finished}}
            return {"metadata": {"namespace": ns, "name": name}, "status": {"containerStatuses": [cs]}}

        items = [
            pod("gpu-operator", "nvidia-device-plugin-x"),
            pod("kube-system", "kube-proxy-x"),
            pod("community", "iperf3-abc"),
            pod("community", "gpu-benchmark-abc"),  # was counted as customer work before 0.3.8
            pod("ondemand", "oda-sd-1", running=False, restarts=4, reason="Error", exit_code=1, finished="2026-11-04T21:44:00Z"),
        ]
        summary = probe.summarize_node_pods(items)
        self.assertEqual(summary["customer_running"], 0)
        self.assertEqual(summary["ondemand"][0]["restarts"], 4)
        self.assertEqual(summary["ondemand"][0]["waiting_reason"], "CrashLoopBackOff")

        # Rule 1: VRAM held outside the node while nothing of ours runs (ComfyUI holding 22.5 GB).
        gpu_live = {"client_gpu_memory_used_mib": 23040, "client_gpu_memory_total_mib": 24576}
        metrics, warnings = probe.evaluate_gpu_contention(gpu_live, 0, {"customer_running": 0, "ondemand": []}, now)
        self.assertTrue(metrics["gpu_contention"])
        self.assertEqual(metrics["gpu_memory_external_mib"], 23040)
        self.assertIn("GPU memory held by a process outside the node (22.5 GB of 24 GB)", warnings[0])

        # Rule 2: on-demand pod crash-looping with CUDA OOM in its last exited container log, VRAM attributed.
        logs = {"oda-sd-1": "Loading...\n" + oom_line}
        metrics, warnings = probe.evaluate_gpu_contention(
            {"client_gpu_memory_used_mib": 23500, "client_gpu_memory_total_mib": 24576}, 500, summary, now, last_error_lookup=lambda n: logs.get(n, "")
        )
        self.assertTrue(metrics["gpu_contention"])
        self.assertEqual(metrics["ondemand_pod_restarts"], 4)
        self.assertEqual(metrics["gpu_memory_external_mib"], 23000)
        self.assertIn("CUDA out of memory", metrics["ondemand_pod_last_error"])
        self.assertIn("Theta jobs are failing with CUDA OOM", warnings[0])

        # Healthy: our pod holds nearly all used memory; old restarts without a recent OOM do not count.
        healthy = probe.summarize_node_pods([pod("ondemand", "oda-sd-1", running=True, restarts=4, reason="Error", exit_code=1, finished="2026-11-04T10:00:00Z")])
        self.assertEqual(healthy["customer_running"], 1)
        metrics, warnings = probe.evaluate_gpu_contention(
            {"client_gpu_memory_used_mib": 7838, "client_gpu_memory_total_mib": 24576}, 7202, healthy, now, last_error_lookup=lambda n: logs.get(n, "")
        )
        self.assertFalse(metrics["gpu_contention"])
        self.assertEqual(metrics["gpu_memory_external_mib"], 636)
        self.assertEqual(metrics["ondemand_pod_restarts"], 4)
        self.assertEqual(warnings, [])

        # Without a pod inventory and without visible processes nothing is attributed, no false positive.
        metrics, warnings = probe.evaluate_gpu_contention({"client_gpu_memory_used_mib": 23040, "client_gpu_memory_total_mib": 24576}, None, None, now)
        self.assertFalse(metrics["gpu_contention"])
        self.assertNotIn("gpu_memory_external_mib", metrics)

        # Work starvation: scheduled pods but no paid job for >= 48h.
        m, w = probe.evaluate_work_starvation(1, "2026-10-28T12:00:00Z", now)
        self.assertTrue(m["work_starved"])
        self.assertGreater(m["hours_since_paid_job"], 48)
        self.assertIn("no paid job or deployment completed for", w[0])
        m, w = probe.evaluate_work_starvation(0, "2026-10-28T12:00:00Z", now)
        self.assertFalse(m["work_starved"])
        m, w = probe.evaluate_work_starvation(1, "2026-11-04T10:00:00Z", now)
        self.assertFalse(m["work_starved"])
        # Sent on every run: no paid job in the ledger is false and two nulls, not three keys left out.
        self.assertEqual(
            probe.evaluate_work_starvation(1, None, now),
            ({"work_starved": False, "last_paid_job_at": None, "hours_since_paid_job": None}, []),
        )

    def test_shutdown_budget_failed_units_and_readonly_healthcheck(self) -> None:
        """Regression for the 2026-11-02 outage: bounded graceful stop, no false restart promise,
        failed units are unhealthy, and the Docker healthcheck has no side effects."""
        import inspect

        compose = (TYPE_DIR / "compose.yaml.j2").read_text(encoding="utf-8")
        manifest = (TYPE_DIR / "manifest.yaml").read_text(encoding="utf-8")
        dockerfile = (TYPE_DIR / "Dockerfile").read_text(encoding="utf-8")
        shutdown_sh = (TYPE_DIR / "build" / "shutdown.sh").read_text(encoding="utf-8")
        shutdown_unit = (TYPE_DIR / "build" / "shutdown.service").read_text(encoding="utf-8")
        recovery_sh = (RUNTIME_DIR / "recovery.sh").read_text(encoding="utf-8")
        onboard_py = (RUNTIME_DIR / "onboard.py").read_text(encoding="utf-8")

        grace = int(compose.split("stop_grace_period:")[1].split("s")[0].strip())
        self.assertGreaterEqual(grace, 180)
        self.assertIn("start_period: {{ settings.runtime.startup_grace_seconds }}s", compose)
        self.assertIn("driver: cdi", compose)
        self.assertIn("nvidia.com/gpu=", compose)
        self.assertNotIn("driver: nvidia", compose)
        import yaml

        doc = yaml.safe_load(manifest)
        self.assertEqual(
            doc["defaults"]["runtime"]["startup_grace_seconds"], doc["telemetry"]["readiness"]["startup_grace_seconds"]
        )
        self.assertNotIn("Docker restarts it unless deliberately stopped", manifest)
        self.assertIn("pids: 16384", manifest)
        self.assertIn("shutdown.sh", manifest)
        self.assertIn("DefaultTimeoutStopSec=30s", dockerfile)
        self.assertIn("SystemMaxUse=256M", dockerfile)
        self.assertIn("/etc/logrotate.d/edgecloud", dockerfile)
        self.assertIn("multi-user.target.wants/edgecloud-shutdown.service", dockerfile)
        self.assertIn("ExecStop=/usr/local/sbin/experiment-shutdown", shutdown_unit)
        self.assertIn("After=containerd.service kubelet.service edgecloud.service", shutdown_unit)
        self.assertIn("systemctl kill -s SIGTERM kubelet.service", shutdown_sh)
        self.assertIn("stopp", shutdown_sh)
        self.assertIn("reason=service_failed", recovery_sh)
        self.assertIn("systemctl reset-failed", recovery_sh)
        self.assertNotIn('--argjson rpc "$status" --argjson node "$node"', recovery_sh)
        self.assertIn("fcntl.flock", onboard_py)
        self.assertIn("chmod(0o700)", onboard_py)

        health_src = inspect.getsource(probe.run_healthcheck)
        self.assertNotIn("sync_runtime_scripts", health_src)
        with tempfile.TemporaryDirectory() as tmp:
            node_json = Path(tmp) / "node.json"
            # The shape nfleet writes: the rendered node.json.j2 nested under "application".
            node_json.write_text(
                json.dumps({"application": {"startup_grace_seconds": 300}, "node_id": "edgecloud-0001", "settings_sha256": "x"}),
                encoding="utf-8",
            )
            self.assertEqual(probe.startup_grace_seconds(node_json), 300)
            self.assertEqual(probe.startup_grace_seconds(Path(tmp) / "missing.json"), 0)
        with patch.object(probe, "systemd_running", return_value=True), patch.object(
            probe, "container_uptime_seconds", return_value=10_000
        ), patch.object(probe, "service_active", return_value=True), patch.object(
            probe, "service_state", side_effect=lambda unit: "failed" if unit == "edgecloud" else "active"
        ):
            self.assertEqual(probe.run_healthcheck(), 1)
        with patch.object(probe, "systemd_running", return_value=True), patch.object(
            probe, "container_uptime_seconds", return_value=10_000
        ), patch.object(probe, "service_active", return_value=True), patch.object(
            probe, "service_state", return_value="active"
        ):
            self.assertEqual(probe.run_healthcheck(), 0)

        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "observations.sqlite3"
            store = Store(db)
            old = datetime(2026, 1, 1, tzinfo=timezone.utc)
            now = datetime(2026, 11, 3, tzinfo=timezone.utc)
            status = {"wallet_address": "0xabc", "machine_id": "m1", "connection_status": "complete"}
            store.save_status("0xabc:m1", iso_z(old), status)
            store.save_status("0xabc:m1", iso_z(old.replace(day=2)), status)
            store.save_status("0xabc:m1", iso_z(now), status)
            store.conn.commit()
            removed = store.maintain(now)
            rows = store.conn.execute("SELECT COUNT(*) FROM status_snapshots").fetchone()[0]
            store.close()
            self.assertEqual(removed["status_snapshots"], 2)
            self.assertEqual(rows, 1)
            stamp = Path(tmp) / "stamp"
            store = Store(db)
            self.assertTrue(probe.maybe_maintain_store(store, now, stamp=stamp))
            self.assertFalse(probe.maybe_maintain_store(store, now, stamp=stamp))
            store.close()

    def test_recovery_and_monitor_scripts_cache_and_slurpfile(self) -> None:
        limits_sh = (RUNTIME_DIR / "kubelet-limits.sh").read_text(encoding="utf-8")
        recovery_sh = (RUNTIME_DIR / "recovery.sh").read_text(encoding="utf-8")
        monitor_sh = (RUNTIME_DIR / "monitor.sh").read_text(encoding="utf-8")
        self.assertIn("nodefs.available<10Gi,imagefs.available<15Gi", limits_sh)
        self.assertIn("imageGCHighThresholdPercent:", limits_sh)
        self.assertIn("cached_rpc=$(cached_status 90)", recovery_sh)
        self.assertIn("fallback_rpc=$(cached_status 180)", recovery_sh)
        self.assertIn("reason=disk_pressure;finish", recovery_sh)
        self.assertIn(".ipam.ranges[]?[]?", recovery_sh)
        self.assertIn("age <= 90:", monitor_sh)
        self.assertIn("--slurpfile recent", monitor_sh)
        self.assertNotIn('--argjson recent "$recent"', monitor_sh)

        with tempfile.TemporaryDirectory() as tmp:
            sbin_dir = Path(tmp) / "sbin"
            sbin_dir.mkdir(parents=True)
            probe.sync_runtime_scripts(runtime_dir=RUNTIME_DIR, sbin_dir=sbin_dir)
            self.assertEqual((sbin_dir / "experiment-kubelet-limits").read_text(encoding="utf-8"), limits_sh)
            self.assertEqual((sbin_dir / "experiment-recovery").read_text(encoding="utf-8"), recovery_sh)
            self.assertEqual((sbin_dir / "experiment-monitor").read_text(encoding="utf-8"), monitor_sh)

            rec_file = Path(tmp) / "status-dp.json"
            now = datetime(2026, 10, 30, 8, 0, 0, tzinfo=timezone.utc)
            rec_file.write_text(
                json.dumps(
                    {
                        "observed_unix": int(now.timestamp()) - 10,
                        "reason": "disk_pressure",
                        "action": "none",
                        "missing_count": 0,
                        "budget_used": 0,
                        "budget_limit": 6,
                        "connection_status": "complete",
                        "gpu_detected": "complete",
                        "gpu_verified": "complete",
                        "network_test": "complete",
                        "node_ready": True,
                        "disk_pressure": True,
                        "schedulable": True,
                        "gpu_allocatable": "1",
                    }
                ),
                encoding="utf-8",
            )
            with (
                patch.object(probe, "RECOVERY_STATUS_FILE", rec_file),
                patch.object(probe, "count_customer_containers", return_value=0),
            ):
                dp_info = probe.read_recovery_and_k8s_state("11111111111111111111111111111111", now)
                self.assertTrue(dp_info["disk_pressure"])
                self.assertEqual(dp_info["recovery_reason"], "disk_pressure")


    def test_client_component_reports_installed_and_latest_release(self) -> None:
        index = (
            "Package: edgecloud\nVersion: 0.1.28\nFilename: pool/a.deb\n\n"
            "Package: other\nVersion: 9.9.9\n\n"
            "Package: edgecloud\nVersion: 0.1.30\nFilename: pool/c.deb\n\n"
            "Package: edgecloud\nVersion: 0.1.29\nFilename: pool/b.deb\n"
        )
        self.assertEqual(probe.parse_apt_versions(index), ["0.1.30", "0.1.29", "0.1.28"])
        self.assertGreater(probe.debian_version_key("1:0.1.2"), probe.debian_version_key("0.9.9"))
        self.assertGreater(probe.debian_version_key("0.1.10"), probe.debian_version_key("0.1.9"))

        now = datetime(2026, 11, 5, 1, 0, tzinfo=timezone.utc)
        calls = []

        def fetch() -> str:
            calls.append(1)
            return index

        with tempfile.TemporaryDirectory() as tmp:
            cache = Path(tmp) / "client-release.json"
            rel = probe.latest_client_release(now, cache_path=cache, fetch=fetch)
            self.assertEqual(rel["latest"], "0.1.30")
            # Cached within the TTL: no second lookup.
            probe.latest_client_release(now + timedelta(hours=1), cache_path=cache, fetch=fetch)
            self.assertEqual(len(calls), 1)

            def boom() -> str:
                raise OSError("network unreachable")

            # After the TTL a failing lookup keeps the last good release and reports the error.
            rel = probe.latest_client_release(now + timedelta(hours=7), cache_path=cache, fetch=boom)
            self.assertEqual(rel["latest"], "0.1.30")
            self.assertIn("network unreachable", rel["error"])

            comp = probe.client_component("0.1.28", rel)
            self.assertEqual(comp["name"], "client")
            self.assertEqual(comp["version"], "0.1.28")
            self.assertEqual(comp["latest"], "0.1.30")
            self.assertTrue(comp["update_available"])
            self.assertIn("network unreachable", comp["check_error"])
            self.assertFalse(probe.client_component("0.1.30", {"latest": "0.1.30"})["update_available"])
            self.assertNotIn("latest", probe.client_component("0.1.28", {}))

        class Done:
            def __init__(self, code: int, out: str) -> None:
                self.returncode, self.stdout = code, out

        self.assertEqual(probe.installed_client_version(run=lambda *a, **k: Done(0, "0.1.28\n")), "0.1.28")
        self.assertEqual(probe.installed_client_version(run=lambda *a, **k: Done(1, "")), "")

        def missing(*_a, **_k):
            raise FileNotFoundError("dpkg-query")

        self.assertEqual(probe.installed_client_version(run=missing), "")

    def test_cordon_attribution_taints_and_monitor_metrics(self) -> None:
        """Regression for 2026-11-05: every recreate left the node cordoned by our own shutdown."""
        shutdown_sh = (TYPE_DIR / "build" / "shutdown.sh").read_text(encoding="utf-8")
        recovery_sh = (RUNTIME_DIR / "recovery.sh").read_text(encoding="utf-8")
        self.assertEqual(recovery_sh, (TYPE_DIR / "build" / "recovery.sh").read_text(encoding="utf-8"))
        self.assertIn("cordoned-by-shutdown", shutdown_sh)
        self.assertIn('elif [[ "$unsched" == true ]]', shutdown_sh)
        self.assertIn("cordoned-by-shutdown", recovery_sh)
        self.assertIn("uncordon", recovery_sh)
        self.assertIn("is-system-running", recovery_sh)
        # Pre-0.3.2 cordons (no marker) are recognised from the shutdown journal line, no manual step.
        self.assertIn("-t experiment-shutdown", recovery_sh)
        self.assertIn("edgecloud shutdown: cordoned node", recovery_sh)
        self.assertIn('log "cordoned node"', shutdown_sh)

        now = datetime(2026, 11, 5, 10, 2, 44, tzinfo=timezone.utc)
        mon = {
            "observed_unix": int(now.timestamp()) - 20,
            "dns": {"ok": True, "elapsed_ms": 89},
            "https": {"ok": True, "http_code": 403, "total_seconds": 0.183892},
            "node": {
                "ready": True,
                "schedulable": False,
                "pressure": [{"type": "MemoryPressure", "status": "False"}, {"type": "PIDPressure", "status": "True"}],
                "taints": [{"effect": "NoSchedule", "key": probe.UNSCHEDULABLE_TAINT, "timeAdded": "2026-11-05T01:02:44Z"}],
            },
            "alerts": ["prolonged_unhealthy"],
        }
        with tempfile.TemporaryDirectory() as tmp:
            mon_file = Path(tmp) / "status.json"
            mon_file.write_text(json.dumps(mon), encoding="utf-8")
            self.assertIsNotNone(probe.read_fresh_monitor_status(int(now.timestamp()), mon_file))
            self.assertIsNone(probe.read_fresh_monitor_status(int(now.timestamp()) + 600, mon_file))
            self.assertIsNone(probe.read_fresh_monitor_status(int(now.timestamp()), Path(tmp) / "missing.json"))

        info = {
            "node_ready": True,
            "schedulable": False,
            "monitor": mon,
            "node_detail": {"taints": mon["node"]["taints"], "pressure": mon["node"]["pressure"]},
        }
        metrics, warnings = probe.evaluate_node_detail(info, now)
        self.assertEqual(metrics["cordoned_since"], "2026-11-05T01:02:44Z")
        self.assertEqual(metrics["cordoned_hours"], 9.0)
        self.assertEqual(metrics["node_taints"], f"{probe.UNSCHEDULABLE_TAINT}:NoSchedule")
        self.assertEqual(metrics["node_pressure"], "PIDPressure")
        self.assertTrue(metrics["node_under_pressure"])
        self.assertTrue(metrics["control_plane_ok"])
        self.assertEqual(metrics["control_plane_latency_ms"], 184)
        self.assertEqual(metrics["dns_latency_ms"], 89)
        self.assertEqual(metrics["monitor_alerts"], "prolonged_unhealthy")
        self.assertTrue(any("PIDPressure" in w for w in warnings))
        self.assertTrue(any("unschedulable (cordoned) since 2026-11-05T01:02:44Z" in w for w in warnings))

        down = dict(info, monitor=dict(mon, https={"ok": False}))
        metrics, warnings = probe.evaluate_node_detail(down, now)
        self.assertFalse(metrics["control_plane_ok"])
        self.assertTrue(any("control plane unreachable" in w for w in warnings))

        healthy = {"node_ready": True, "schedulable": True, "node_detail": {"taints": [], "pressure": []}}
        metrics, warnings = probe.evaluate_node_detail(healthy, now)
        self.assertEqual(metrics["node_taints"], "none")
        self.assertEqual(metrics["node_pressure"], "none")
        self.assertFalse(metrics["node_under_pressure"])
        # Sent on every run, null while the node accepts jobs: a key left out is repeated.
        self.assertIsNone(metrics["cordoned_since"])
        self.assertIsNone(metrics["cordoned_hours"])
        self.assertEqual(metrics["k8s_node_reported"], {"taints": [], "pressure": []})
        self.assertEqual(warnings, [])

        # Recovery already uncordoned; the monitor sample still lists the old taint.
        lifted = dict(info, schedulable=True)
        metrics, warnings = probe.evaluate_node_detail(lifted, now)
        self.assertIsNone(metrics["cordoned_since"])
        self.assertFalse(any("cordoned" in w for w in warnings))

        # Node not registered yet: not schedulable, but that is not a cordon.
        metrics, warnings = probe.evaluate_node_detail({"node_ready": False, "schedulable": False}, now)
        self.assertEqual(metrics, {"cordoned_since": None, "cordoned_hours": None})
        self.assertEqual(warnings, [])

        # A taint time that is no time is warned of and not sent.
        odd = dict(info, node_detail={"taints": [dict(mon["node"]["taints"][0], timeAdded="yesterday")], "pressure": []})
        metrics, warnings = probe.evaluate_node_detail(odd, now)
        self.assertIsNone(metrics["cordoned_since"])
        self.assertTrue(any("timeAdded is not a time" in w for w in warnings))

    def test_pod_eviction_churn_marks_degraded(self) -> None:
        """2026-11-06: Theta re-created a zero-limit deployment pod every 30 s for 18 h; kubelet evicted each
        one and the node read Ready, schedulable and busy the whole time."""
        now = datetime(2026, 11, 7, 3, 55, 0, tzinfo=timezone.utc)

        def evicted_pod(name, finished, ns="ondemand", owner="oda-x-dply-uroqj5162-79c487f4d5"):
            return {
                "metadata": {"namespace": ns, "name": name, "creationTimestamp": finished,
                             "ownerReferences": [{"kind": "ReplicaSet", "name": owner}], "labels": {"app": "x-uroqj5162"}},
                "status": {"phase": "Failed", "reason": "Evicted",
                           "message": "Pod ephemeral local storage usage exceeds the total limit of containers 0. ",
                           "containerStatuses": [{"name": "c", "restartCount": 0,
                                                  "state": {"terminated": {"exitCode": 137, "reason": "Error", "finishedAt": finished}}}]},
            }

        items = [
            evicted_pod("oda-a", "2026-11-07T03:52:40Z"),
            evicted_pod("oda-b", "2026-11-07T03:53:20Z"),
            evicted_pod("oda-c", "2026-11-07T03:54:00Z"),
            evicted_pod("oda-old", "2026-11-07T02:00:00Z"),  # outside the 30 min window
            evicted_pod("nfd-evicted", "2026-11-07T03:54:30Z", ns="gpu-operator", owner="platform"),  # platform: ignored
            {"metadata": {"namespace": "ondemand", "name": "oda-run"},
             "status": {"phase": "Running", "containerStatuses": [{"name": "c", "restartCount": 0, "state": {"running": {}}}]}},
        ]
        summary = probe.summarize_node_pods(items)
        self.assertEqual(summary["customer_running"], 1)
        self.assertEqual(sorted(e["name"] for e in summary["evicted"]), ["ondemand/oda-a", "ondemand/oda-b", "ondemand/oda-c", "ondemand/oda-old"])
        self.assertEqual(summary["evicted"][0]["owner"], "oda-x-dply-uroqj5162-79c487f4d5")
        self.assertEqual(summary["evicted"][0]["message"], "Pod ephemeral local storage usage exceeds the total limit of containers 0.")

        metrics, warnings = probe.evaluate_pod_evictions(summary, now)
        self.assertEqual(metrics["evicted_pods_30m"], 3)
        self.assertTrue(metrics["pod_eviction_churn"])
        self.assertEqual(metrics["evicting_workload"], "oda-x-dply-uroqj5162-79c487f4d5")
        self.assertEqual(metrics["last_eviction_at"], "2026-11-07T03:54:00Z")
        self.assertIn("total limit of containers 0", metrics["last_eviction_reason"])
        self.assertTrue(any("evicted 3 customer pod(s)" in w and "holds the GPU" in w for w in warnings))

        # Two evictions in the window is noise, not churn; nothing evicted reports zeros, no warning.
        metrics, warnings = probe.evaluate_pod_evictions({"evicted": summary["evicted"][:2]}, now)
        self.assertEqual(metrics["evicted_pods_30m"], 2)
        self.assertFalse(metrics["pod_eviction_churn"])
        self.assertEqual(metrics["evicting_workload"], "")
        self.assertEqual(warnings, [])
        # The details are sent on every run, empty or null when nothing was evicted.
        metrics, warnings = probe.evaluate_pod_evictions(None, now)
        self.assertEqual(
            metrics,
            {"evicted_pods_30m": 0, "pod_eviction_churn": False, "evicting_workload": "", "last_eviction_reason": "",
             "last_eviction_at": None},
        )
        self.assertEqual(warnings, [])

        # The probe mirrors the manifest: churn is a DEGRADED condition, next to contention and pressure.
        probe_src = (TYPE_DIR / "runtime" / "probe.py").read_text(encoding="utf-8")
        first_line = probe_src[probe_src.index("degraded_conditions ="):].split("\n")[0]
        self.assertIn('"pod_eviction_churn"', first_line)

        with tempfile.TemporaryDirectory() as tmp:
            stamp_dir = Path(tmp)
            # Churn starting and ending is no event: pod_eviction_churn is a state, and nfleet shows
            # its change from the samples.
            self.assertNotIn('"pod_eviction_churn_cleared"', probe_src)
            self.assertNotIn('"type": "pod_eviction_churn"', probe_src)
            # One event per uncordon after a restart (keyed by its time), then silence.
            self.assertTrue(probe.claim_probe_event("uncordon", "2026-11-06T10:10:21Z", stamp_dir))
            self.assertFalse(probe.claim_probe_event("uncordon", "2026-11-06T10:10:21Z", stamp_dir))
            self.assertTrue(probe.claim_probe_event("uncordon", "2026-11-07T01:00:00Z", stamp_dir))
            # Uncordon record written by experiment-uncordon / recovery.sh after a restart.
            rec_file = stamp_dir / "last-uncordon.json"
            self.assertEqual(probe.read_last_uncordon(now, rec_file), {})
            rec_file.write_text(json.dumps({"at": "2026-11-06T10:10:21Z", "cordoned_at": "2026-11-06T10:09:31Z",
                                            "cordoned_seconds": 50, "seconds_after_boot": 19, "by": "uncordon-service"}), encoding="utf-8")
            rec = probe.read_last_uncordon(now, rec_file)
            self.assertEqual(rec["by"], "uncordon-service")
            self.assertEqual(probe.uncordon_metrics(rec), {"last_restart_uncordon_at": "2026-11-06T10:10:21Z", "restart_cordon_seconds": 50})
            self.assertEqual(probe.uncordon_metrics({}), {})
            # The event: the declared fields, and the record as the node wrote it beside them.
            self.assertEqual(
                probe.uncordon_event(rec),
                {
                    "type": "node_uncordoned_after_restart",
                    "occurred_at": "2026-11-06T10:10:21Z",
                    "fields": {"by": "uncordon-service", "cordoned_seconds": 50, "seconds_after_boot": 19},
                    "source": rec,
                },
            )
            rec_file.write_text(json.dumps({"at": "not-a-time"}), encoding="utf-8")
            self.assertEqual(probe.read_last_uncordon(now, rec_file), {})

    FIXTURE_NOTES = {
        "working": "The line of this version of the probe for the answers of captured-edgecloud-answers.json (a real node, 17 Oct 2026): the first run on an empty ledger, so every job and deployment Theta listed is an event. The answers are captured; Theta's public addresses answer in the shapes of docs/theta-api.md; the line is printed in tests/test_edgecloud.py.",
        "held": "The same node two hours later, while Theta's public addresses do not answer: pending and the wallet's balances are held, each with the time of the answer it is held from, and nothing new is an event. Printed in tests/test_edgecloud.py.",
        "starting": "The line of a container that has just started: no RPC, no wallet, no ledger entry yet. Not captured: printed in tests/test_edgecloud.py.",
    }

    def test_probe_fixtures_are_the_lines_the_probe_prints(self) -> None:
        """tests/fixtures/probe-edgecloud-*.json are what this version prints, to the letter.

        `nfleet type pack` holds the manifest to them. After a change of the probe:
        EDGECLOUD_WRITE_FIXTURES=1 python3 tests/test_edgecloud.py
        """
        for name, line in whole_probe_lines().items():
            path = FIXTURES_DIR / f"probe-edgecloud-{name}.json"
            expected = dict(line, _note=self.FIXTURE_NOTES[name])
            if os.environ.get("EDGECLOUD_WRITE_FIXTURES") == "1":
                path.write_text(json.dumps(expected, indent=1, sort_keys=True) + "\n", encoding="utf-8")
            with self.subTest(fixture=path.name):
                self.assertEqual(json.loads(path.read_text(encoding="utf-8")), expected)

    def test_every_line_is_as_the_manifest_declares(self) -> None:
        doc = manifest_doc()
        declared = {m["name"]: m for m in doc["telemetry"]["metrics"]}
        events = {e["name"]: e for e in doc["telemetry"]["events"]}
        reserved = {"probe_warning", "error"}
        lines = whole_probe_lines()
        for name, line in lines.items():
            for key, value in line["metrics"].items():
                with self.subTest(line=name, metric=key):
                    if key in reserved:
                        continue
                    self.assertIn(key, declared)
                    self.assertFalse(key.startswith("nfleet_"))
                    spec = declared[key]
                    form = spec.get("form") or {"reading": "number", "total": "number", "state": "yes_no", "fact": "text"}[spec["nature"]]
                    if value is None:
                        continue
                    if form == "number":
                        self.assertIn(type(value), (int, float))
                        if "scale" in spec:
                            self.assertIs(type(value), int)  # the whole number of the smallest unit
                    elif form == "yes_no":
                        self.assertIs(type(value), bool)
                    elif form == "time":
                        self.assertRegex(value, RFC3339)
                    elif form == "text":
                        self.assertIs(type(value), str)
                        if isinstance(spec.get("expected"), list) or spec.get("labels"):
                            self.assertTrue(value)
                    else:
                        self.assertIn(type(value), (dict, list))
            for event in line["events"]:
                with self.subTest(line=name, event=event["type"], job=event.get("id")):
                    spec = events[event["type"]]
                    fields = {f["name"]: f for f in spec["fields"]}
                    # Only what nfleet reads is at the top of an event; Theta's record is under source.
                    self.assertLessEqual(set(event), {"type", "id", "occurred_at", "fields", "source"})
                    self.assertRegex(event["occurred_at"], RFC3339)
                    self.assertLessEqual(set(event["fields"]), set(fields))
                    for field, value in event["fields"].items():
                        form = fields[field].get("form", "number")
                        if form == "number":
                            self.assertTrue(type(value) in (int, float) or (type(value) is str and DECIMAL_TEXT.match(value)))
                        else:
                            self.assertIs(type(value), str)
                    if spec.get("deduplicate"):
                        self.assertTrue(event.get("id"))
                    if spec.get("amount"):
                        self.assertIn(spec["amount"], event["fields"])
            # A sample is far inside nfleet's limit of 64 KiB, the first run with its events too.
            self.assertLess(len(json.dumps(line, separators=(",", ":"))), 32 * 1024)

        # A working node has a value for every declared metric but the times and hours of what is
        # not the case: it is not cordoned, nothing was evicted, and nothing is held.
        working = {k for k, v in lines["working"]["metrics"].items() if v is not None}
        self.assertEqual(
            set(declared) - working,
            {"cordoned_since", "cordoned_hours", "last_eviction_at", "pending_as_of", "wallet_as_of",
             "provider_impaired_since"},
        )
        # Those six, and every other key that can clear, are still sent: null, empty or false.
        self.assertLessEqual(set(declared), set(lines["working"]["metrics"]))

    def test_the_whole_probe_sends_what_theta_reports(self) -> None:
        captured = captured_answers()
        lines = whole_probe_lines()
        working, held, starting = lines["working"]["metrics"], lines["held"]["metrics"], lines["starting"]["metrics"]

        # The price as Theta gives it; pending as Theta's decimals, the answer itself beside them.
        self.assertEqual(working["price_hr"], 1700)
        self.assertEqual(working["controller_price_hr"], 1700)
        body = captured["pending_reward_usd.body"]
        self.assertEqual(
            (working["pending_usd"], working["pending_jobs_usd"], working["pending_deployments_usd"]),
            (float(body["pending_usd"]), float(body["pending_jobs_usd"]), float(body["pending_deployments_usd"])),
        )
        self.assertEqual(working["pending_reported"]["body"], body)
        # The parts are parts of the sum as Theta gives it.
        self.assertAlmostEqual(working["pending_jobs_usd"] + working["pending_deployments_usd"], working["pending_usd"], places=9)
        # Wei as the whole number it is, past what a float holds.
        self.assertEqual(working["wallet_tfuelwei"], 2330550935528617701293)
        self.assertEqual(working["wallet_account_reported"]["coins"]["tfuelwei"], "2330550935528617701293")
        self.assertIn('"wallet_tfuelwei":2330550935528617701293', json.dumps(lines["working"], separators=(",", ":")))
        # GetStatus as it answered, without the two lists that are sent as events.
        status = {k: v for k, v in captured["edgecloud.GetStatus"].items() if k not in ("recent_jobs", "recent_deployments")}
        self.assertEqual(working["status_reported"], status)

        # The ledger: every job and deployment once, and its own sum as a check on the events.
        events = [e for e in lines["working"]["events"] if e["type"] == "job_completed"]
        self.assertEqual(len(events), working["jobs_total"] + working["deployments_total"])
        self.assertEqual(len({e["id"] for e in events}), len(events))
        from decimal import Decimal
        self.assertEqual(sum(Decimal(str(e["fields"]["reward_usd"])) for e in events), Decimal(str(working["recorded_total_usd"])))
        by_id = {e["id"]: e for e in events}
        listed = captured["edgecloud.GetJobs"]["jobs"][0]
        self.assertEqual(by_id[listed["id"]]["fields"]["reward_usd"], listed["reward_usd"])  # Theta's text, "0.007"
        self.assertEqual(by_id[listed["id"]]["source"], listed)
        self.assertEqual(by_id[listed["id"]]["occurred_at"], listed["success_time"])
        deployment = captured["edgecloud.GetStatus"]["recent_deployments"][0]
        sent = by_id[f"{deployment['id']}@2026-10-14T20:11:57Z"]
        self.assertEqual(sent["fields"], {"worker": "deployments", "service": deployment["container_image"],
                                          "status": "completed", "reward_usd": "4.911680"})
        self.assertEqual(sent["occurred_at"], "2026-10-16T01:05:29Z")
        uncordon = [e for e in lines["working"]["events"] if e["type"] == "node_uncordoned_after_restart"]
        self.assertEqual(len(uncordon), 1)

        # Two hours later Theta's addresses do not answer: the last answers are sent again, each
        # with the time it is held from, and no event is sent twice.
        self.assertEqual((held["pending_usd"], held["pending_reported"]), (working["pending_usd"], working["pending_reported"]))
        self.assertEqual(held["pending_as_of"], "2026-10-17T06:00:46Z")
        self.assertEqual((held["wallet_tfuelwei"], held["wallet_as_of"]), (working["wallet_tfuelwei"], "2026-10-17T06:00:46Z"))
        self.assertEqual(lines["held"]["events"], [])
        self.assertEqual(held["recorded_total_usd"], working["recorded_total_usd"])

        # A container that has just started: the slots are false, nothing is 0 that is not known.
        self.assertEqual((starting["gpu_contention"], starting["work_starved"], starting["active_jobs"]), (False, False, 0))
        for unknown in ("price_hr", "pending_usd", "wallet_tfuelwei", "jobs_total", "recorded_total_usd"):
            self.assertNotIn(unknown, starting)
        self.assertEqual(lines["starting"]["identity"], "")

    def test_every_word_of_the_recovery_guard_has_a_label(self) -> None:
        """recovery_reason is a state in words: the manifest names every word the guard can write
        (both copies of recovery.sh) and the probe's own word before the guard's first run."""
        by_name = {m["name"]: m for m in manifest_doc()["telemetry"]["metrics"]}
        spec = by_name["recovery_reason"]
        words = {"initializing"}
        for script in (RUNTIME_DIR / "recovery.sh", TYPE_DIR / "build" / "recovery.sh"):
            words |= set(re.findall(r"\breason=([a-z_]+)", script.read_text(encoding="utf-8")))
        self.assertGreaterEqual(len(words), 20)
        self.assertEqual(set(spec["labels"]), words)
        self.assertEqual(spec["expected"], ["healthy", "active_workload"])
        # The probe's own states in words name every word it can send.
        probe_src = (RUNTIME_DIR / "probe.py").read_text(encoding="utf-8")
        sources = set(re.findall(r'probe_source = "([a-z_]+)"', probe_src))
        self.assertEqual(sources, {"unavailable", "sqlite_fresh_cache", "live_rpc", "sqlite_cache", "recovery_cache"})
        self.assertEqual(set(by_name["probe_source"]["labels"]), sources)
        self.assertEqual(by_name["probe_source"]["expected"], ["live_rpc", "sqlite_fresh_cache"])

    def test_a_figure_theta_sends_in_another_shape_is_warned_of_and_not_zero(self) -> None:
        self.assertEqual(probe.source_number("14.449165"), 14.449165)
        self.assertEqual(probe.source_number("7"), 7)
        self.assertEqual(probe.source_number(0), 0)
        for odd in ("", "1,5", "abc", None, True, {"amount": "1"}, float("nan")):
            self.assertIsNone(probe.source_number(odd))
        self.assertEqual(probe.whole_number("1700"), 1700)
        for odd in ("17.5", "-1", 17.0, None, True, ""):
            self.assertIsNone(probe.whole_number(odd))

        metrics, warnings = probe.pending_metrics(
            {"status": "success", "body": {"pending_usd": {"amount": "1"}, "pending_jobs_usd": "0.5"}}, None
        )
        self.assertIsNone(metrics["pending_usd"])
        self.assertEqual(metrics["pending_jobs_usd"], 0.5)
        self.assertIsNone(metrics["pending_deployments_usd"])  # not in the answer: null, no warning
        self.assertEqual(len(warnings), 1)
        self.assertIn("pending_usd is not a number", warnings[0])
        # No answer at all: every key is still sent, null.
        self.assertEqual(
            probe.pending_metrics({}, None),
            ({"pending_usd": None, "pending_jobs_usd": None, "pending_deployments_usd": None, "pending_as_of": None,
              "pending_reported": None}, []),
        )

        # A price that is not a whole number of 1/10,000 USD is not read as one.
        with tempfile.TemporaryDirectory() as tmp:
            price, updated, err = probe.reconcile_configured_price(
                {"price_hr": "0.17"}, connection_ok=True, node_json_path=Path(tmp) / "none.json", kubeconfig_path=Path(tmp) / "none.conf"
            )
            self.assertEqual((price, updated, err), (None, False, ""))

        # A record whose reward the ledger cannot read reaches the operator as a warning with the app.
        with tempfile.TemporaryDirectory() as tmp:
            first = datetime(2026, 10, 17, 6, 0, 46, tzinfo=timezone.utc)
            answers = captured_answers()
            answers["edgecloud.GetStatus"]["recent_jobs"][0]["reward_usd"] = {"amount": "7000", "token_name": "usd"}
            with patch(f"{__name__}.captured_answers", lambda: copy.deepcopy(answers)):
                line = run_whole_probe(Path(tmp) / "node", first)
            self.assertIn("reward_usd is not a decimal amount", line["metrics"]["probe_warning"])
            self.assertIn("reward_usd is not a decimal amount", line["metrics"]["store_warning"])

    def test_uncordon_service_lifts_shutdown_cordon_at_boot(self) -> None:
        """0.3.9: the recovery timer uncordoned 3 min after boot; Theta thrashed deployments in that window."""
        uncordon_sh = (TYPE_DIR / "build" / "uncordon.sh").read_text(encoding="utf-8")
        unit = (TYPE_DIR / "build" / "uncordon.service").read_text(encoding="utf-8")
        dockerfile = (TYPE_DIR / "Dockerfile").read_text(encoding="utf-8")
        import yaml

        manifest = yaml.safe_load((TYPE_DIR / "manifest.yaml").read_text(encoding="utf-8"))
        self.assertIn("cordoned-by-shutdown", uncordon_sh)  # same marker contract as shutdown.sh / recovery.sh
        self.assertIn('.type=="Ready" and .status=="True"', uncordon_sh)
        self.assertIn("uncordon", uncordon_sh)
        self.assertIn("last-uncordon.json", uncordon_sh)
        self.assertIn("leaving the marker for recovery", uncordon_sh)  # recovery.sh stays the fallback
        self.assertIn("After=kubelet.service", unit)
        self.assertIn("WantedBy=multi-user.target", unit)
        self.assertIn("COPY uncordon.sh /usr/local/sbin/experiment-uncordon", dockerfile)
        self.assertIn("multi-user.target.wants/edgecloud-uncordon.service", dockerfile)
        self.assertLessEqual({"uncordon.sh", "uncordon.service"}, set(manifest["deployment"]["image"]["files"]))
        recovery_sh = (RUNTIME_DIR / "recovery.sh").read_text(encoding="utf-8")
        self.assertIn("last-uncordon.json", recovery_sh)
        self.assertIn('by:"recovery"', recovery_sh)

    def test_manifest_declares_every_new_node_metric(self) -> None:
        manifest = (TYPE_DIR / "manifest.yaml").read_text(encoding="utf-8")
        import yaml

        doc = yaml.safe_load(manifest)
        declared = {m["name"] for m in doc["telemetry"]["metrics"]}
        for name in (
            "cordoned_since",
            "cordoned_hours",
            "node_taints",
            "node_pressure",
            "node_under_pressure",
            "control_plane_ok",
            "control_plane_latency_ms",
            "dns_latency_ms",
            "monitor_alerts",
            "shard",
            "control_plane_host",
            "node_location",
            "gpu_model",
            "k8s_host_gpu_state",
            "k8s_cpu_allocatable",
            "k8s_memory_allocatable_gib",
            "k8s_storage_allocatable_gib",
            "download_speed_mbps",
            "upload_speed_mbps",
            "active_workload_pod",
            "candidate_pool_state",
            "candidate_listed",
            "controller_price_hr",
            "controller_spec_drift",
            "evicted_pods_30m",
            "pod_eviction_churn",
            "evicting_workload",
            "last_eviction_reason",
            "last_eviction_at",
            "restart_cordon_seconds",
            "last_restart_uncordon_at",
            "gpu_mounts_stale",
            "ondemand_pod_crashloop",
        ):
            self.assertIn(name, declared)
        for name in ("gpu_family", "k8s_price_usd_hr", "candidate_status", "controller_spec_registered", "controller_storage_gib",
                     "cuda_driver_version", "market_pool_nodes", "market_pool_shards", "market_same_gpu_nodes",
                     "market_same_gpu_avail_pct", "market_same_gpu_price_range"):
            self.assertNotIn(name, declared)
        # Names of versions before 0.4.0 are declared no longer: the two prices divided to USD
        # are named by `was` on the figure that replaces them, and the four GPU readings nfleet
        # itself takes on the host are not declared, so that nfleet's own are shown.
        for name in ("gpu_price_usd_hr", "controller_price_usd_hr", "tfuel_balance", "theta_balance",
                     "gpu_utilization_pct", "gpu_temp_c", "gpu_memory_used_mib", "gpu_memory_total_mib",
                     ):
            self.assertNotIn(name, declared)
        by_name = {m["name"]: m for m in doc["telemetry"]["metrics"]}
        self.assertEqual(by_name["price_hr"]["scale"], 4)
        self.assertEqual(by_name["controller_price_hr"]["scale"], 4)
        self.assertEqual(by_name["wallet_tfuelwei"]["scale"], 18)
        self.assertEqual(by_name["wallet_thetawei"]["scale"], 18)
        self.assertEqual(by_name["candidate_pool_state"]["expected"], ["listed", "rented", "relisting"])
        self.assertNotIn("expected", by_name["candidate_listed"])
        self.assertIn("candidate_pool_state", doc["telemetry"]["view"]["headline"])
        self.assertIn("candidate_pool_state", doc["telemetry"]["view"]["columns"])
        self.assertIn("columns: [schedulable,", manifest)
        # Every metric is on the Metrics tab; a place on the other tabs is the view's choice.
        self.assertEqual(doc["schema_version"], 2)
        placed = set(doc["telemetry"]["view"]["headline"]) | set(doc["telemetry"]["view"]["columns"])
        for section in doc["telemetry"]["view"]["sections"]:
            placed |= set(section.get("figures") or [])
        self.assertLessEqual(placed, declared)
        self.assertFalse(placed & {"download_speed_mbps", "upload_speed_mbps", "control_plane_host"})
        # A failing connecting check pins the app at CONNECTING; a cordoned node must read DEGRADED.
        readiness = doc["telemetry"]["readiness"]
        self.assertNotIn("schedulable", readiness["connecting_checks"])
        self.assertEqual(readiness["degraded_when"]["schedulable"], {"equals": "false"})
        self.assertEqual(readiness["degraded_when"]["node_under_pressure"], {"equals": "true"})
        self.assertEqual(readiness["degraded_when"]["control_plane_ok"], {"equals": "false"})
        self.assertEqual(readiness["degraded_when"]["pod_eviction_churn"], {"equals": "true"})
        self.assertEqual(readiness["degraded_when"]["gpu_mounts_stale"], {"equals": "true"})
        self.assertEqual(readiness["degraded_when"]["ondemand_pod_crashloop"], {"equals": "true"})
        # No paid work is Theta-side demand: it warns via probe_warning, it never marks the node DEGRADED.
        self.assertNotIn("work_starved", readiness["degraded_when"])
        probe_src = (TYPE_DIR / "runtime" / "probe.py").read_text(encoding="utf-8")
        self.assertNotIn('"work_starved"', probe_src[probe_src.index("degraded_conditions ="):].split("\n")[0])

    def test_warnings_are_sent_on_every_run_and_conditions_fill_slots(self) -> None:
        """price_warning and store_warning are in every sample, empty when there is nothing to warn about.

        nfleet-node repeats a key the probe leaves out, from the last sample, for up to 30 minutes;
        a warning that is only sent while it applies would stay that long after it cleared.
        """
        import os
        import yaml

        class QuietStore:
            def __init__(self, path) -> None:
                pass

            def latest_status(self, identity):
                return None

            def close(self) -> None:
                pass

        def broken_store(path):
            raise RuntimeError("database is locked")

        k8s_info = {
            "node_ready": True, "disk_pressure": False, "schedulable": True, "gpu_allocatable": 1, "active_jobs": 0,
            "recovery_reason": "healthy", "recovery_budget_used": 0, "recovery_fresh": False, "recovery_health": {},
        }

        def run(store, price):
            def no_rpc(*args, **kwargs):
                raise RuntimeError("rpc down")

            with patch.multiple(
                probe,
                sync_runtime_scripts=lambda: None,
                container_uptime_seconds=lambda: 600,
                systemd_running=lambda: True,
                service_active=lambda unit: True,
                keystore_wallet_address=lambda: "",
                read_machine_id=lambda: "",
                Store=store,
                rpc_call=no_rpc,
                read_recovery_and_k8s_state=lambda machine_id, now: dict(k8s_info),
                query_gpu_metrics=lambda: {},
                evaluate_node_detail=lambda info, now: ({}, []),
                evaluate_pod_evictions=lambda pods, now: ({}, []),
                read_last_uncordon=lambda now: {},
                uncordon_metrics=lambda rec: {},
                reconcile_configured_price=lambda status, connection_ok, timeout: price,
                startup_grace_seconds=lambda: 300,
                nvidia_components=lambda detail: [],
                installed_client_version=lambda: "",
                append_probe_debug_log=lambda entry: None,
                query_gpu_process_memory_mib=lambda: None,
                list_node_pods=lambda machine_id: None,
                evaluate_nvidia_mounts=lambda: ({"gpu_mounts_stale": False}, []),
            ), patch.dict(os.environ, {"NFLEET_PROBE_MODE": "check"}):
                return probe.collect_probe()["metrics"]

        # Nothing to warn about: both keys are sent, empty. No price is known, so neither price key is sent.
        quiet = run(QuietStore, (None, False, ""))
        self.assertEqual(quiet["price_warning"], "")
        self.assertEqual(quiet["store_warning"], "")
        self.assertNotIn("price_hr", quiet)
        self.assertNotIn("gpu_price_usd_hr", quiet)
        # The keys that can clear are in every sample too: the two slots false, the rest empty or null.
        for key, empty in (("gpu_contention", False), ("work_starved", False), ("ondemand_pod_last_error", ""),
                           ("gpu_memory_external_mib", None), ("last_paid_job_at", None),
                           ("hours_since_paid_job", None), ("status_reported", None)):
            self.assertIn(key, quiet)
            self.assertEqual(quiet[key], empty)

        # Both warnings apply. The price is Theta's whole number of 1/10,000 USD and nothing else:
        # the manifest's scale: 4 reads it as USD an hour.
        loud = run(broken_store, (2000, False, "SetPrice(2000) failed: timeout"))
        self.assertEqual(loud["price_warning"], "SetPrice(2000) failed: timeout")
        self.assertEqual(loud["store_warning"], "database is locked")
        self.assertEqual(loud["price_hr"], 2000)
        self.assertNotIn("gpu_price_usd_hr", loud)

        # The run after they clear sends them empty again, which is what replaces the stored warning.
        cleared = run(QuietStore, (2000, False, ""))
        self.assertEqual((cleared["price_warning"], cleared["store_warning"]), ("", ""))
        self.assertEqual(cleared["price_hr"], 2000)

        # The manifest declares both, as text, and puts the two alert conditions and the work in
        # progress in the standard slots nfleet reads them through.
        doc = yaml.safe_load((TYPE_DIR / "manifest.yaml").read_text(encoding="utf-8"))
        by_name = {m["name"]: m for m in doc["telemetry"]["metrics"]}
        for name in ("price_warning", "store_warning"):
            self.assertEqual((by_name[name]["nature"], by_name[name]["form"]), ("reading", "text"))
        slots = {m["standard"]: m for m in doc["telemetry"]["metrics"] if m.get("standard")}
        self.assertEqual(slots["gpu.contended"]["name"], "gpu_contention")
        self.assertEqual(slots["work.starved"]["name"], "work_starved")
        self.assertEqual(slots["work.active"]["name"], "active_jobs")
        self.assertEqual(slots["work.completed_total"]["name"], "jobs_total")
        for slot in ("gpu.contended", "work.starved"):
            self.assertEqual((slots[slot]["nature"], slots[slot].get("form", "yes_no")), ("state", "yes_no"))
        self.assertEqual((slots["work.active"]["nature"], slots["work.completed_total"]["nature"]), ("reading", "total"))

    def test_the_identity_is_the_wallet(self) -> None:
        """The envelope reports the node's wallet as its identity, and as wallet beside it for
        nfleet-node of before part 8a; the wallet is no metric of its own."""
        import os
        import yaml

        class QuietStore:
            def __init__(self, path) -> None:
                pass

            def latest_status(self, identity):
                return None

            def close(self) -> None:
                pass

        def no_rpc(*args, **kwargs):
            raise RuntimeError("rpc down")

        wallet = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        k8s_info = {
            "node_ready": True, "disk_pressure": False, "schedulable": True, "gpu_allocatable": 1, "active_jobs": 0,
            "recovery_reason": "healthy", "recovery_budget_used": 0, "recovery_fresh": False, "recovery_health": {},
        }
        with patch.multiple(
            probe,
            sync_runtime_scripts=lambda: None,
            container_uptime_seconds=lambda: 600,
            systemd_running=lambda: True,
            service_active=lambda unit: True,
            keystore_wallet_address=lambda: wallet,
            read_machine_id=lambda: "",
            Store=QuietStore,
            rpc_call=no_rpc,
            read_recovery_and_k8s_state=lambda machine_id, now: dict(k8s_info),
            query_gpu_metrics=lambda: {},
            evaluate_node_detail=lambda info, now: ({}, []),
            evaluate_pod_evictions=lambda pods, now: ({}, []),
            read_last_uncordon=lambda now: {},
            uncordon_metrics=lambda rec: {},
            reconcile_configured_price=lambda status, connection_ok, timeout: (None, False, ""),
            startup_grace_seconds=lambda: 300,
            nvidia_components=lambda detail: [],
            installed_client_version=lambda: "",
            append_probe_debug_log=lambda entry: None,
            fetch_wallet_chain_info=lambda address, timeout=4.0: ({}, []),
            query_gpu_process_memory_mib=lambda: None,
            list_node_pods=lambda machine_id: None,
            evaluate_nvidia_mounts=lambda: ({"gpu_mounts_stale": False}, []),
        ), patch.dict(os.environ, {"NFLEET_PROBE_MODE": "check"}):
            envelope = probe.collect_probe()
        self.assertEqual(envelope["identity"], wallet)
        self.assertNotIn("wallet", envelope)  # nfleet reads "identity" only
        self.assertNotIn("wallet_address", envelope["metrics"])

        doc = yaml.safe_load((TYPE_DIR / "manifest.yaml").read_text(encoding="utf-8"))
        self.assertEqual(doc["schema_version"], 2)
        self.assertEqual(doc["version"], "0.6.0")
        self.assertEqual(doc["requires_nfleet"], "0.2.0")
        self.assertEqual(doc["tools"]["convert"]["contract"], "archive-converter-v1")
        self.assertNotIn("profiles_dir", doc["tools"]["convert"])
        self.assertNotIn("schema_version", doc["backup"])
        self.assertNotIn("control", doc["deployment"])
        self.assertEqual(doc["identity_key"], {"source": "identity", "format": "hex_6_2"})
        identity = doc["telemetry"]["identity"]
        self.assertEqual(identity["label"], "Wallet")
        self.assertEqual(identity["link"], "https://explorer.thetatoken.org/account/{value}")
        self.assertNotIn("wallet_address", {m["name"] for m in doc["telemetry"]["metrics"]})
        for m in doc["telemetry"]["metrics"]:
            self.assertNotIn("was", m)
        for ev in doc["telemetry"]["events"]:
            self.assertNotIn("once_per_job", ev)
            for f in ev.get("fields", []):
                self.assertNotIn("was", f)
        self.assertEqual(
            {e["name"] for e in doc["telemetry"]["events"] if e.get("deduplicate")},
            {"job_completed"},
        )

    def test_node_placement_labels_and_market_candidate_pool(self) -> None:
        self.assertEqual(probe.parse_k8s_cpu("7"), 7)
        # A Kubernetes quantity in the declared unit, with every digit: nfleet rounds for display.
        self.assertEqual(probe.parse_k8s_cpu("6995m"), 6.995)
        self.assertEqual(probe.parse_k8s_gib("15260Mi"), 14.90234375)
        self.assertEqual(probe.parse_k8s_gib("246Gi"), 246.0)
        self.assertEqual(probe.parse_k8s_gib("75312500220"), 75312500220 / 1024**3)
        self.assertEqual(probe.normalize_shard("33", ""), "s33")
        self.assertEqual(probe.normalize_shard("", "controlplane.tec-s33.onthetaedgecloud.com"), "s33")

        now = datetime(2026, 11, 5, 23, 0, tzinfo=timezone.utc)
        node_obj = NODE_OBJ
        detail = probe.extract_k8s_node_detail(node_obj)
        info = {
            "node_ready": True,
            "schedulable": True,
            "control_plane_host": "controlplane.tec-s33.onthetaedgecloud.com",
            "node_detail": detail,
        }
        metrics, warnings = probe.evaluate_node_detail(info, now)
        self.assertEqual(warnings, [])
        self.assertEqual(metrics["shard"], "s33")
        self.assertEqual(metrics["control_plane_host"], "controlplane.tec-s33.onthetaedgecloud.com")
        self.assertEqual(metrics["gpu_model"], "NVIDIA-GeForce-RTX-3090")
        self.assertNotIn("cuda_driver_version", metrics)
        self.assertEqual(
            [(c["name"], c["version"]) for c in probe.nvidia_components(detail)],
            [("nvidia-driver", "595.99.02"), ("cuda", "13.2")],
        )
        self.assertEqual(metrics["node_location"], "United States / Texas")
        self.assertEqual(metrics["download_speed_mbps"], 644)
        self.assertEqual(metrics["upload_speed_mbps"], 154)
        self.assertNotIn("gpu_family", metrics)
        self.assertNotIn("k8s_price_usd_hr", metrics)
        # Theta's two labels as two figures (one text, "clear (visible_compute_clear)", before 0.4.0).
        self.assertEqual(metrics["k8s_host_gpu_state"], "clear")
        self.assertEqual(metrics["k8s_host_gpu_reason"], "visible_compute_clear")
        self.assertEqual(metrics["k8s_node_reported"], detail)
        self.assertEqual(metrics["k8s_cpu_allocatable"], 7)
        self.assertEqual(metrics["k8s_memory_allocatable_gib"], 14.90234375)
        self.assertEqual(metrics["k8s_storage_allocatable_gib"], 246.0)

        def fake_fetch(url: str) -> dict:
            if "node-spec" in url:
                return {
                    "body": [
                        {
                            "GPUModel": "NVIDIA-GeForce-RTX-3090",
                            "GPUMemory": "24576",
                            "NodeGPUCount": 1,
                            "GPURequest": "1",
                            "CPURequest": "7",
                            "MemoryRequest": "15260Mi",
                            "StorageRequest": "75312500220",
                            "PriceHr": "1500",
                        }
                    ]
                }
            return {
                "body": [
                    {
                        "node": "22222222222222222222222222222222",
                        "shard": "s31",
                        "label_nvidia_com_gpu_product": "NVIDIA-GeForce-RTX-3090",
                        "label_onthetaedgecloud_com_price_hr": 2470,
                        "availability": 99.99,
                    },
                    {
                        "node": "33333333333333333333333333333333",
                        "shard": "s31",
                        "label_nvidia_com_gpu_product": "NVIDIA-GeForce-RTX-3090",
                        "label_onthetaedgecloud_com_price_hr": 4940,
                        "availability": 99.95,
                    },
                ]
            }

        with tempfile.TemporaryDirectory() as tmp:
            cache = Path(tmp) / "market.json"
            mkt, mkt_warnings = probe.fetch_theta_market_info(
                machine_id="11111111111111111111111111111111",
                gpu_model="NVIDIA-GeForce-RTX-3090",
                shard="s33",
                active_jobs=1,
                price_hr=1300,
                k8s_storage_gib=246.0,
                cache_path=cache,
                fetch_json=fake_fetch,
            )
            self.assertFalse(mkt["candidate_listed"])
            self.assertEqual(mkt["candidate_pool_state"], "unlisted")
            self.assertEqual(mkt_warnings, ["busy + unlisted shard (s33; candidate pool on s31)"])
            for gone in ("candidate_status", "controller_spec_registered", "controller_storage_gib"):
                self.assertNotIn(gone, mkt)
            # PriceHr as Theta gives it, a whole number of 1/10,000 USD, and Theta's record beside it.
            self.assertEqual(mkt["controller_price_hr"], 1500)
            self.assertNotIn("controller_price_usd_hr", mkt)
            self.assertEqual(mkt["controller_spec_reported"]["PriceHr"], "1500")
            self.assertEqual(mkt["controller_spec_drift"], "price ($0.15 vs $0.13), storage (70.1 vs 246.0 GiB)")
            self.assertEqual((probe.price_text(850), probe.price_text(1755), probe.price_text(20000)), ("0.085", "0.1755", "2.00"))
            self.assertFalse([k for k in mkt if k.startswith("market_")])

    def test_candidate_pool_state_distinguishes_rented_deployments(self) -> None:
        """0.5.1: off-pool because of an active user-* deployment reports rented (expected), not unlisted."""
        import probe

        # summarize_node_pods marks running and Pending (non-Evicted) user-* pods as active deployments,
        # while ignoring ondemand/*, platform, Evicted, and Succeeded/Failed user-* pods.
        summary_running = probe.summarize_node_pods(
            [
                {
                    "metadata": {"namespace": "user-example", "name": "demo-deployment-abc"},
                    "status": {"phase": "Running", "containerStatuses": [{"state": {"running": {}}}]},
                },
                {
                    "metadata": {"namespace": "kube-system", "name": "coredns-1"},
                    "status": {"phase": "Running", "containerStatuses": [{"state": {"running": {}}}]},
                },
            ]
        )
        self.assertEqual(summary_running["user_deployments"], ["user-example/demo-deployment-abc"])

        summary_pending = probe.summarize_node_pods(
            [
                {
                    "metadata": {"namespace": "user-example", "name": "pulling-image-1"},
                    "status": {
                        "phase": "Pending",
                        "containerStatuses": [{"state": {"waiting": {"reason": "ContainerCreating"}}}],
                    },
                }
            ]
        )
        self.assertEqual(summary_pending["user_deployments"], ["user-example/pulling-image-1"])

        summary_inactive = probe.summarize_node_pods(
            [
                {
                    "metadata": {"namespace": "ondemand", "name": "oda-job-1"},
                    "status": {"phase": "Running", "containerStatuses": [{"state": {"running": {}}}]},
                },
                {
                    "metadata": {"namespace": "user-example", "name": "evicted-1"},
                    "status": {"phase": "Failed", "reason": "Evicted", "containerStatuses": []},
                },
                {
                    "metadata": {"namespace": "user-example", "name": "done-1"},
                    "status": {"phase": "Succeeded", "containerStatuses": []},
                },
            ]
        )
        self.assertEqual(summary_inactive["user_deployments"], [])

        machine_id = "11111111111111111111111111111111"

        def fetch_unlisted(url: str) -> dict:
            if "node-spec" in url:
                return {"body": []}
            return {"body": [{"node": "22222222222222222222222222222222", "shard": "s33"}]}

        def fetch_listed(url: str) -> dict:
            if "node-spec" in url:
                return {"body": []}
            return {"body": [{"node": machine_id, "shard": "s33"}]}

        with tempfile.TemporaryDirectory() as tmp:
            rented, warns = probe.fetch_theta_market_info(
                machine_id=machine_id,
                shard="s33",
                active_jobs=1,
                user_deployment_active=True,
                cache_path=Path(tmp) / "rented.json",
                fetch_json=fetch_unlisted,
            )
            self.assertFalse(rented["candidate_listed"])
            self.assertEqual(rented["candidate_pool_state"], "rented")
            self.assertEqual(warns, [])

            unlisted, warns = probe.fetch_theta_market_info(
                machine_id=machine_id,
                shard="s33",
                active_jobs=1,
                user_deployment_active=False,
                cache_path=Path(tmp) / "unlisted.json",
                fetch_json=fetch_unlisted,
            )
            self.assertFalse(unlisted["candidate_listed"])
            self.assertEqual(unlisted["candidate_pool_state"], "unlisted")
            self.assertEqual(warns, [])

            listed, warns = probe.fetch_theta_market_info(
                machine_id=machine_id,
                shard="s33",
                active_jobs=1,
                user_deployment_active=True,
                cache_path=Path(tmp) / "listed.json",
                fetch_json=fetch_listed,
            )
            self.assertTrue(listed["candidate_listed"])
            self.assertEqual(listed["candidate_pool_state"], "listed")
            self.assertEqual(warns, [])

            # 0.5.2: transitioning from rented -> off-pool reports relisting for <15m, re-fetches every 60s,
            # and flips to unlisted once 15m have elapsed without returning to the pool.
            calls = {"count": 0}
            pool_state_flag = {"listed": False}

            def fetch_counting(url: str) -> dict:
                if "node-spec" in url:
                    return {"body": []}
                calls["count"] += 1
                if pool_state_flag["listed"]:
                    return {"body": [{"node": machine_id, "shard": "s33"}]}
                return {"body": [{"node": "22222222222222222222222222222222", "shard": "s33"}]}

            trans_cache = Path(tmp) / "transition.json"
            # t=1000: rented (fetches once)
            r0, _ = probe.fetch_theta_market_info(
                machine_id=machine_id, shard="s33", active_jobs=1, user_deployment_active=True,
                cache_path=trans_cache, fetch_json=fetch_counting, now_ts=1000.0,
            )
            self.assertEqual(r0["candidate_pool_state"], "rented")
            self.assertEqual(calls["count"], 1)

            # t=1200: still rented within 5m cache -> cache hit, updates last_ok_at to 1200
            r1, _ = probe.fetch_theta_market_info(
                machine_id=machine_id, shard="s33", active_jobs=1, user_deployment_active=True,
                cache_path=trans_cache, fetch_json=fetch_counting, now_ts=1200.0,
            )
            self.assertEqual(r1["candidate_pool_state"], "rented")
            self.assertEqual(calls["count"], 1)

            # t=1265: deployment ended (>60s since t=1000 HTTP fetch, so re-fetches immediately), <15m since t=1200 -> relisting
            r2, _ = probe.fetch_theta_market_info(
                machine_id=machine_id, shard="s33", active_jobs=1, user_deployment_active=False,
                cache_path=trans_cache, fetch_json=fetch_counting, now_ts=1265.0,
            )
            self.assertEqual(r2["candidate_pool_state"], "relisting")
            self.assertFalse(r2["candidate_listed"])
            self.assertEqual(calls["count"], 2)

            # t=1330: 65s later, Theta re-lists the node -> re-fetches under 60s TTL and reports listed
            pool_state_flag["listed"] = True
            r3, _ = probe.fetch_theta_market_info(
                machine_id=machine_id, shard="s33", active_jobs=1, user_deployment_active=False,
                cache_path=trans_cache, fetch_json=fetch_counting, now_ts=1330.0,
            )
            self.assertEqual(r3["candidate_pool_state"], "listed")
            self.assertTrue(r3["candidate_listed"])
            self.assertEqual(calls["count"], 3)

            # t=1700: drops off pool again (<15m since t=1330) -> relisting
            pool_state_flag["listed"] = False
            r4, _ = probe.fetch_theta_market_info(
                machine_id=machine_id, shard="s33", active_jobs=1, user_deployment_active=False,
                cache_path=trans_cache, fetch_json=fetch_counting, now_ts=1700.0,
            )
            self.assertEqual(r4["candidate_pool_state"], "relisting")

            # t=2235: >15m (905s) since last_ok_at=1330 -> unlisted
            r5, _ = probe.fetch_theta_market_info(
                machine_id=machine_id, shard="s33", active_jobs=1, user_deployment_active=False,
                cache_path=trans_cache, fetch_json=fetch_counting, now_ts=2235.0,
            )
            self.assertEqual(r5["candidate_pool_state"], "unlisted")

    def test_runc_wrapper_without_pwd_and_rpc_loopback_enforcement(self) -> None:
        """0.3.10: containerd invokes runc kill/delete without PWD in env; boot/onboard enforce 127.0.0.1 RPC."""
        import os
        import subprocess
        import onboard

        wrapper_src = (TYPE_DIR / "build" / "runc-wrapper.sh").read_text(encoding="utf-8")
        self.assertIn("bundle=${PWD:-$(pwd)}", wrapper_src)
        self.assertNotIn("bundle=$PWD\n", wrapper_src)

        boot_src = (TYPE_DIR / "build" / "boot.sh").read_text(encoding="utf-8")
        self.assertIn("reconciled /root/.edgecloud/config.yaml rpc.address -> 127.0.0.1", boot_src)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            fake_real = tmp_path / "runc-real"
            fake_real.write_text('#!/bin/bash\nprintf "%s\\n" "$*"\n', encoding="utf-8")
            fake_real.chmod(0o755)
            test_wrapper = tmp_path / "runc-wrapper"
            test_wrapper.write_text(
                wrapper_src.replace("/usr/local/libexec/edgecloud-runc-real", str(fake_real)),
                encoding="utf-8",
            )
            test_wrapper.chmod(0o755)

            env_no_pwd = {k: v for k, v in os.environ.items() if k != "PWD"}
            proc = subprocess.run(
                ["/usr/bin/env", "-u", "PWD", str(test_wrapper), "kill", "sandbox-123", "9"],
                env=env_no_pwd,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertEqual(proc.stdout.strip(), "kill sandbox-123 9")

            cfg_file = tmp_path / "config.yaml"
            cfg_file.write_text(
                "tec:\n  joinTecUrl: https://network.thetaedgecloud.com/api\n  wgPort: \"51820\"\n"
                "  rpc:\n    enabled: true\n    address: 0.0.0.0\n    port: \"9545\"\n",
                encoding="utf-8",
            )
            self.assertTrue(onboard.enforce_loopback_rpc(cfg_file))
            self.assertIn("address: 127.0.0.1", cfg_file.read_text(encoding="utf-8"))
            self.assertNotIn("0.0.0.0", cfg_file.read_text(encoding="utf-8"))
            self.assertFalse(onboard.enforce_loopback_rpc(cfg_file))

    def test_stale_nvidia_mounts_and_ondemand_pod_crashloop(self) -> None:
        # 1. Healthy mountinfo and persistenced-only //deleted must not alert.
        clean_mountinfo = "\n".join(
            [
                "945 913 0:26 /nvidia-persistenced/socket//deleted /run/nvidia-persistenced/socket rw,nosuid - tmpfs tmpfs rw",
                "962 913 259:2 /usr/bin/nvidia-cuda-mps-control /usr/bin/nvidia-cuda-mps-control ro,nosuid - ext4 /dev/nvme0n1p2 rw",
                "1030 913 259:2 /usr/lib/x86_64-linux-gnu/libnvidia-ml.so.580.196.07 /usr/lib/x86_64-linux-gnu/libnvidia-ml.so.580.196.07 ro - ext4 /dev/nvme0n1p2 rw",
            ]
        )
        m, w = probe.evaluate_nvidia_mounts(clean_mountinfo)
        self.assertEqual(m, {"gpu_mounts_stale": False})
        self.assertEqual(w, [])

        # 2. Unlinked NVIDIA driver binaries/libraries (host upgraded driver without reboot) mark degraded.
        stale_mountinfo = "\n".join(
            [
                "962 913 259:2 /usr/bin/nvidia-cuda-mps-control//deleted /usr/bin/nvidia-cuda-mps-control ro,nosuid - ext4 /dev/nvme0n1p2 rw",
                "1030 913 259:2 /usr/lib/x86_64-linux-gnu/libnvidia-ml.so.580.178.04//deleted /usr/lib/x86_64-linux-gnu/libnvidia-ml.so.580.178.04 ro - ext4 /dev/nvme0n1p2 rw",
            ]
        )
        m, w = probe.evaluate_nvidia_mounts(stale_mountinfo)
        self.assertEqual(m, {"gpu_mounts_stale": True})
        self.assertEqual(len(w), 1)
        self.assertIn("2 stale //deleted mounts", w[0])
        self.assertIn("rebooted", w[0])

        # 3. Non-OOM StartError / CrashLoopBackOff on an on-demand pod marks ondemand_pod_crashloop=True.
        pods = probe.summarize_node_pods(
            [
                {
                    "metadata": {"namespace": "ondemand", "name": "oda-test-pod"},
                    "status": {
                        "containerStatuses": [
                            {
                                "restartCount": 5,
                                "state": {"waiting": {"reason": "CrashLoopBackOff", "message": "back-off 1m20s restarting failed container"}},
                                "lastState": {
                                    "terminated": {
                                        "reason": "StartError",
                                        "exitCode": 128,
                                        "finishedAt": "2026-12-04T07:49:39Z",
                                        "message": 'failed to create containerd task: error mounting "/usr/bin/nvidia-cuda-mps-control": no such file or directory',
                                    }
                                },
                            }
                        ]
                    },
                }
            ]
        )
        cm, cw = probe.evaluate_pod_crashloop(pods)
        self.assertTrue(cm["ondemand_pod_crashloop"])
        self.assertIn("nvidia-cuda-mps-control", cm["ondemand_pod_last_error"])
        self.assertEqual(len(cw), 1)
        self.assertIn("oda-test-pod", cw[0])
        self.assertIn("StartError", cw[0])

        # 4. Falls back to crictl inspect lookup when kubelet status carries no message.
        pods_no_msg = {
            "ondemand": [
                {
                    "name": "oda-silent",
                    "running": False,
                    "waiting_reason": "CrashLoopBackOff",
                    "waiting_message": "",
                    "restarts": 4,
                    "last_reason": "StartError",
                    "last_message": "",
                }
            ]
        }
        cm, cw = probe.evaluate_pod_crashloop(
            pods_no_msg,
            inspect_lookup=lambda pod: "StartError: runc create failed: missing nvidia mount",
        )
        self.assertTrue(cm["ondemand_pod_crashloop"])
        self.assertIn("missing nvidia mount", cm["ondemand_pod_last_error"])

        # 5. Transient 1-2 restarts with generic CrashLoopBackOff or running pod do not false-alert.
        cm, cw = probe.evaluate_pod_crashloop(
            {"ondemand": [{"name": "oda-transient", "running": False, "waiting_reason": "CrashLoopBackOff", "restarts": 2, "last_reason": "Error"}]}
        )
        self.assertEqual(cm, {"ondemand_pod_crashloop": False})
        self.assertEqual(cw, [])

        # 6. CUDA OOM pods stay owned by gpu_contention (no duplicate ondemand_pod_crashloop).
        cm, cw = probe.evaluate_pod_crashloop(pods, gpu_contention=True, last_oom_error="CUDA out of memory")
        self.assertEqual(cm, {"ondemand_pod_crashloop": False})
        self.assertEqual(cw, [])


def discovery_fixture() -> dict:
    return json.loads((FIXTURES_DIR / "discovery-worker.json").read_text(encoding="utf-8"))


def worker_pod(uid: str = "worker-1", *, ready: bool = True, restarts: int = 0, phase: str = "Running",
               waiting: str = "", created: str = "2026-01-10T00:00:00Z", deleting: bool = False,
               changed: str | None = None) -> dict:
    """The fixture's worker pod in another condition; a worker that is not ready exited with code 1."""
    pod = copy.deepcopy(discovery_fixture()["pod"])
    pod["metadata"].update(uid=uid, creationTimestamp=created)
    if deleting:
        pod["metadata"]["deletionTimestamp"] = created
    status = pod["status"]
    status["phase"] = phase
    status["conditions"][0].update(status="True" if ready else "False", lastTransitionTime=changed)
    container = status["containerStatuses"][0]
    container.update(ready=ready, restartCount=restarts)
    if waiting:
        container["state"] = {"waiting": {"reason": waiting, "message": "back-off restarting container in pod worker-secret-name"}}
    return pod


class ProviderHealthTests(unittest.TestCase):
    """Replays of a node that looks ready while Theta's cluster cannot use it. One step is one
    probe run, a minute apart, on a clock of its own; the state goes through JSON between steps
    as it does between two runs of the probe."""

    T0 = 1_768_003_200  # 2026-01-10T00:00:00Z

    def setUp(self) -> None:
        self.now = self.T0
        self.state: dict = {}
        self.metrics: dict = {}
        self.warnings: list[str] = []

    def step(self, pods="ready", api: str | None = "reachable", *, seconds: int = 60, starting: bool = False,
             machine: str = "m1", gpu_state: str = "clear", tunnel: dict | None = None, control_plane_ok=True) -> dict:
        self.now += seconds
        if pods == "ready":
            pods = [worker_pod(restarts=20)]
        self.state = json.loads(json.dumps(provider_health.advance(self.state, {
            "at": self.now, "machine": machine, "starting": starting,
            "workers": None if pods is None else provider_health.discovery_workers(pods),
            "api": {"result": api, "latency_ms": 120 if api == "reachable" else None} if api else None,
            "tunnel": tunnel, "gpu_state": gpu_state,
        })))
        self.metrics, self.warnings = provider_health.evaluate(self.state, self.now, control_plane_ok)
        return self.metrics

    def settle(self) -> None:
        for _ in range(3):
            self.step()
        self.assertEqual(self.metrics["provider_state"], "healthy")

    # The two failures this exists for.

    def test_one_worker_restarting_without_end_is_one_episode(self) -> None:
        """The same pod, restart count already 1594, never ready; the internal API times out."""
        self.settle()
        restarts = 1590
        self.step([worker_pod("stuck", ready=False, restarts=restarts)], "connect_timeout")
        self.assertEqual(self.metrics["provider_state"], "checking")
        self.assertEqual(self.warnings, [])  # shown in diagnostics, no warning yet
        since = None
        for minute in range(1, 30):
            restarts += minute % 2
            self.step([worker_pod("stuck", ready=False, restarts=restarts, waiting="CrashLoopBackOff")], "connect_timeout")
            if self.metrics["provider_state"] == "impaired":
                since = since or self.metrics["provider_impaired_since"]
                self.assertEqual(self.metrics["provider_impaired_since"], since)
            self.assertEqual(self.metrics["provider_state"], "impaired" if minute >= 2 else "checking")
        # The window holds 15 minutes of restarts, never the count since the pod was made.
        self.assertLessEqual(self.metrics["discovery_restarts_15m"], 8)
        self.assertEqual(self.metrics["discovery_worker_restarts"], restarts)
        message = self.warnings[0]
        self.assertTrue(message.startswith("GPU discovery unavailable for 29 min"), message)
        for part in ("Internal Kubernetes API timed out on 30 consecutive checks", "External control plane reachable",
                     "Work delivery may be affected", "Check the cluster tunnel and the shared network"):
            self.assertIn(part, message)
        self.assertNotIn("secret", message)

    def test_worker_replaced_again_and_again_is_the_same_episode(self) -> None:
        """New pods whose restart count starts at 0 each time; the kubelet cannot tell why."""
        self.settle()
        for i in range(12):
            self.step([worker_pod(f"new-{i}", ready=False, restarts=1, waiting="CrashLoopBackOff", created=iso_z(
                datetime.fromtimestamp(self.now + 10, timezone.utc)))], None)
        self.assertEqual(self.metrics["provider_state"], "impaired")
        self.assertEqual(self.metrics["discovery_replaced_15m"], 11)
        self.assertEqual(self.metrics["provider_impaired_since"], "2026-01-10T00:04:00Z")
        self.assertIn("11 failed workers were replaced", self.warnings[0])
        self.assertIn("Check the discovery worker", self.warnings[0])
        # A cause that was not observed is not named.
        self.assertNotIn("timed out", self.warnings[0])

    def test_internal_api_alone_qualifies_without_worker_data(self) -> None:
        self.settle()
        for expected in ("checking", "checking", "impaired"):
            self.step(None, "connect_timeout")
            self.assertEqual(self.metrics["provider_state"], expected)
        self.assertTrue(self.warnings[0].startswith("This node cannot reach its cluster"), self.warnings[0])

    def test_three_fast_checks_do_not_span_two_minutes(self) -> None:
        self.settle()
        for _ in range(3):
            self.step(api="connect_timeout", seconds=50)
        self.assertEqual(self.metrics["provider_state"], "checking")
        self.step(api="connect_timeout", seconds=50)
        self.assertEqual(self.metrics["provider_state"], "impaired")

    def test_unready_for_five_minutes_qualifies_without_a_restart(self) -> None:
        self.settle()
        for minute in range(6):
            self.step([worker_pod(ready=False, restarts=20)])
            self.assertEqual(self.metrics["provider_state"], "impaired" if minute == 5 else "checking")

    def test_a_fault_older_than_the_first_sample_keeps_kubernetes_time(self) -> None:
        for _ in range(6):
            self.step([worker_pod(ready=False, restarts=1594, changed="2026-01-06T21:43:05Z")], None)
        self.assertEqual(self.metrics["provider_impaired_since"], "2026-01-06T21:43:05Z")
        self.assertIn("for 3 days (since 2026-01-06 21:43 UTC)", self.warnings[0])
        self.assertEqual(self.metrics["discovery_restarts_15m"], 0)  # 1594 is the pod's whole life

    # What must stay quiet.

    def test_healthy_and_passing_conditions_never_warn(self) -> None:
        # A ready worker that restarted 20 times long ago, and a flat tunnel.
        for _ in range(20):
            self.step(tunnel={"rx_bytes": 100, "tx_bytes": 100, "tx_dropped": 1})
            self.assertEqual(self.warnings, [])
        self.assertEqual(self.metrics["provider_state"], "healthy")
        self.assertEqual(self.metrics["discovery_restarts_15m"], 0)
        # One missed check.
        self.step(api="connect_timeout")
        self.assertEqual((self.metrics["provider_state"], self.metrics["internal_api_failures"]), ("checking", 1))
        self.settle()
        # A rollout: the healthy worker goes, the new one needs a minute.
        self.step([worker_pod(restarts=20, deleting=True, ready=False), worker_pod("w2", ready=False, created="2026-01-10T00:25:00Z")])
        self.assertEqual(self.warnings, [])
        for _ in range(4):
            self.step([worker_pod("w2", created="2026-01-10T00:25:00Z")])
        self.assertEqual(self.metrics["provider_state"], "healthy")
        self.assertEqual(self.metrics["discovery_replaced_15m"], 0)
        # An API that refuses without credentials is reached.
        self.step([worker_pod("w2")], "auth_refused")
        self.assertEqual(self.metrics["provider_state"], "healthy")

    def test_boot_errors_inside_the_startup_grace_do_not_count(self) -> None:
        for restarts in range(5):
            self.step([worker_pod(ready=False, restarts=restarts)], "connect_timeout", starting=True)
        self.assertEqual(self.metrics["provider_state"], "checking")
        self.settle_on(worker_pod(restarts=4))
        self.assertEqual(self.metrics["discovery_restarts_15m"], 0)

    def settle_on(self, pod: dict) -> None:
        for _ in range(4):
            self.step([pod])
        self.assertEqual(self.metrics["provider_state"], "healthy")
        self.assertEqual(self.warnings, [])

    def test_a_count_that_starts_again_is_no_restart(self) -> None:
        self.settle()
        self.step([worker_pod(restarts=0)])
        self.step([worker_pod(restarts=1)])
        self.assertEqual(self.metrics["discovery_restarts_15m"], 1)

    def test_tls_answer_that_does_not_verify_is_no_outage(self) -> None:
        self.settle()
        for _ in range(10):
            self.step(api="tls_failure")
        self.assertNotEqual(self.metrics["provider_state"], "impaired")
        self.assertEqual(self.metrics["internal_api_state"], "tls_failure")

    # Unknown is neither a fault nor health.

    def test_unknown_is_shown_then_warned_of_and_never_degrades(self) -> None:
        self.settle()
        states = []
        for minute in range(17):
            self.step(None, None)
            states.append(self.metrics["provider_state"])
            self.assertEqual(bool(self.warnings), minute >= 15, (minute, self.warnings))
        self.assertEqual(states[:3], ["healthy", "healthy", "unknown"])
        self.assertNotIn("impaired", states)
        self.assertIn("could not be read", self.warnings[0])

    def test_absent_worker_warns_only_where_one_was_seen(self) -> None:
        for _ in range(20):
            self.step([])
        self.assertEqual((self.metrics["provider_state"], self.warnings), ("healthy", []))
        self.setUp()
        self.settle()
        for _ in range(16):
            self.step([])
        self.assertEqual(self.metrics["discovery_worker_state"], "absent")
        self.assertEqual(self.metrics["provider_state"], "unknown")
        self.assertIn("no GPU discovery worker", self.warnings[0])

    def test_gpu_state_unknown_at_theta(self) -> None:
        for _ in range(20):
            self.step(gpu_state="unknown")  # never known on this node: not supported here
        self.assertEqual(self.warnings, [])
        self.setUp()
        self.settle()
        for _ in range(16):
            self.step(gpu_state="unknown")
        self.assertEqual(self.metrics["provider_state"], "unknown")
        self.assertIn("Theta reads this node's GPU state as unknown", self.warnings[0])

    # Clearing.

    def impair(self) -> None:
        self.settle()
        for _ in range(6):
            self.step([worker_pod(ready=False, restarts=21)], "connect_timeout")
        self.assertEqual(self.metrics["provider_state"], "impaired")

    def test_clears_after_three_healthy_checks_of_every_failed_part(self) -> None:
        self.impair()
        for _ in range(5):  # the network is back, the worker is not
            self.step([worker_pod(ready=False, restarts=21)])
            self.assertEqual(self.metrics["provider_state"], "impaired")
        self.assertNotIn("timed out", self.warnings[0])
        for expected in ("impaired", "impaired", "healthy"):
            self.step([worker_pod(restarts=21)])
            self.assertEqual(self.metrics["provider_state"], expected)
        self.assertEqual(self.warnings, [])
        self.assertIsNone(self.metrics["provider_impaired_since"])

    def test_missing_data_a_gap_and_a_clock_step_do_not_clear(self) -> None:
        self.impair()
        since = self.metrics["provider_impaired_since"]
        for _ in range(5):
            self.step(None, None)
        self.assertEqual(self.metrics["provider_state"], "impaired")
        self.step(seconds=60)
        self.step(seconds=60)
        self.step(seconds=7200)  # no probe ran for two hours: two healthy checks before it do not count
        self.assertEqual((self.metrics["provider_state"], self.metrics["provider_impaired_since"]), ("impaired", since))
        self.step(seconds=-86400)
        self.assertEqual(self.metrics["provider_state"], "impaired")
        self.step()
        self.step()
        self.assertEqual(self.metrics["provider_state"], "healthy")

    def test_a_gap_and_a_clock_step_do_not_raise_a_fault(self) -> None:
        self.settle()
        for seconds in (60, 7200, 60, -3600, 60):
            self.step([worker_pod(ready=False, restarts=20)], "connect_timeout", seconds=seconds)
            self.assertEqual(self.metrics["provider_state"], "checking")

    def test_another_node_identity_starts_anew(self) -> None:
        self.impair()
        self.step(machine="m2")
        self.assertEqual(self.metrics["provider_state"], "checking")
        self.assertEqual(self.metrics["discovery_restarts_15m"], 0)

    def test_state_stays_small(self) -> None:
        for i in range(500):
            self.step([worker_pod(f"w{i}", ready=False, restarts=1, waiting="CrashLoopBackOff")], "connect_timeout")
        self.assertLess(len(json.dumps(self.state)), 8 * 1024)

    # What is sent.

    def test_figures_hold_no_name_id_or_message(self) -> None:
        self.step([worker_pod("uid-secret", ready=False, waiting="CrashLoopBackOff", restarts=3)], "connect_timeout", machine="machine-secret")
        sent = json.dumps([self.metrics, self.warnings])
        for word in ("secret", "aaaaa", "back-off", "192.0.2"):
            self.assertNotIn(word, sent)
        self.assertEqual(self.metrics["discovery_worker_reported"]["waiting_reason"], "CrashLoopBackOff")
        self.assertEqual(self.metrics["discovery_worker_reported"]["last_exit_code"], 1)

    def test_quiet_tunnel_is_evidence_beside_a_failed_check_only(self) -> None:
        self.settle()
        for i in range(8):
            self.step(api="connect_timeout", tunnel={"rx_bytes": 500, "tx_bytes": 1000 + i, "tx_dropped": i})
        self.assertIn("The cluster tunnel received nothing for 7 min", self.warnings[0])
        self.assertEqual(self.metrics["cluster_tunnel_rx_bytes"], 500)
        self.assertEqual(self.metrics["cluster_tunnel_tx_dropped"], 7)

    # The check itself.

    def test_service_target_comes_from_the_cluster_and_is_never_public(self) -> None:
        service = discovery_fixture()["service"]
        self.assertEqual(provider_health.service_target(service), {"host": "192.0.2.1", "port": 443})
        for bad in ("8.8.8.8", "127.0.0.1", "::1", "None", "", "example.com", "0.0.0.0"):
            self.assertIsNone(provider_health.service_target({"spec": dict(service["spec"], clusterIP=bad)}), bad)
        self.assertIsNone(provider_health.service_target({"spec": dict(service["spec"], ports=[])}))
        self.assertIsNone(provider_health.service_target(None))

    def test_internal_check_names_what_happened(self) -> None:
        target = {"host": "192.0.2.1", "port": 443}

        class Sock:
            def settimeout(self, value): pass
            def close(self): pass

        def check(connect=None, handshake=None, status=None, answer=None) -> str:
            class Context:
                def wrap_socket(self, sock, server_hostname):
                    if handshake:
                        raise handshake
                    return Sock()

            class Connection:
                def __init__(self, *a, **kw): self.sock = None
                def request(self, method, path, headers=None):
                    self_outer.assertFalse({k.lower() for k in headers or {}} & {"authorization", "cookie"})
                    if answer:
                        raise answer
                def getresponse(self): return type("R", (), {"status": status, "read": lambda s, n: b""})()
                def close(self): pass

            self_outer = self
            with (
                patch.object(provider_health.socket, "create_connection", side_effect=connect, return_value=Sock()),
                patch.object(provider_health.ssl, "create_default_context", return_value=Context()),
                patch.object(provider_health.http.client, "HTTPSConnection", Connection),
            ):
                return provider_health.check_internal_api(target, "ca")["result"]

        self.assertEqual(check(status=200), "reachable")
        self.assertEqual(check(status=401), "auth_refused")
        self.assertEqual(check(status=403), "auth_refused")
        self.assertEqual(check(status=503), "http_error")
        self.assertEqual(check(connect=socket.timeout()), "connect_timeout")
        self.assertEqual(check(connect=ConnectionRefusedError()), "connect_refused")
        self.assertEqual(check(connect=OSError(113, "no route")), "no_route")
        self.assertEqual(check(handshake=socket.timeout()), "tls_timeout")
        self.assertEqual(check(handshake=ssl.SSLCertVerificationError()), "tls_failure")
        self.assertEqual(check(handshake=ConnectionResetError()), "connection_reset")
        self.assertEqual(check(answer=socket.timeout()), "response_timeout")
        # Without a verified address or the cluster's CA nothing is called.
        with patch.object(provider_health.socket, "create_connection", side_effect=AssertionError("called")):
            self.assertIsNone(provider_health.check_internal_api(None, "ca"))
            self.assertIsNone(provider_health.check_internal_api(target, ""))

    # The whole probe.

    def whole(self, tmp: Path, minutes: int, mode: str = "", **kw) -> dict:
        at = datetime(2026, 10, 17, 6, 0, 46, tzinfo=timezone.utc) + timedelta(minutes=minutes)
        return run_whole_probe(tmp, at, mode=mode, **kw)

    def test_the_whole_probe_turns_degraded_and_a_check_changes_nothing(self) -> None:
        broken = {"worker": worker_pod(ready=False, restarts=7), "api": {"result": "connect_timeout", "latency_ms": None}}
        with tempfile.TemporaryDirectory() as tmp:
            node = Path(tmp) / "node"
            for minute in range(3):
                line = self.whole(node, minute)
            self.assertEqual((line["status"], line["metrics"]["provider_state"]), ("ok", "healthy"))
            self.assertTrue(all(line["checks"].values()))
            for minute in range(3, 6):
                line = self.whole(node, minute, **broken)
            self.assertEqual((line["status"], line["ready"], line["metrics"]["provider_state"]), ("degraded", False, "impaired"))
            # Every readiness check still passes and the recovery guard's word is kept as it is.
            self.assertTrue(all(line["checks"].values()))
            self.assertEqual(line["metrics"]["recovery_reason"], "active_workload")
            self.assertTrue(line["metrics"]["probe_warning"].startswith("GPU discovery unavailable"), line["metrics"]["probe_warning"])
            state_file = node / "provider-health.json"
            before = state_file.read_bytes()
            for minute in (6, 7, 8):
                line = self.whole(node, minute, mode="check")  # healthy answers, asked by the CLI
            self.assertEqual(line["metrics"]["provider_state"], "impaired")
            self.assertEqual(state_file.read_bytes(), before)
            # An unreadable state file is started anew and does not stop the probe.
            state_file.write_text("{not json", encoding="utf-8")
            line = self.whole(node, 9)
            self.assertEqual((line["status"], line["metrics"]["provider_state"]), ("ok", "checking"))
            # One that reads and has another shape costs one sample, and none of the rewards.
            state_file.write_text(json.dumps(dict(json.loads(state_file.read_text(encoding="utf-8")), failures=7)), encoding="utf-8")
            line = self.whole(node, 10)
            self.assertEqual((line["status"], line["metrics"]["provider_state"]), ("ok", "not_checked"))
            self.assertIn("start anew", line["metrics"]["probe_warning"])
            self.assertGreater(line["metrics"]["recorded_total_usd"], 0)
            self.assertEqual(self.whole(node, 11)["metrics"]["provider_state"], "checking")

    def test_docker_healthcheck_does_not_read_it(self) -> None:
        with (
            patch.object(probe, "systemd_running", return_value=True), patch.object(probe, "service_active", return_value=True),
            patch.object(probe, "service_state", return_value="active"), patch.object(probe, "container_uptime_seconds", return_value=9999),
            patch.object(probe, "startup_grace_seconds", return_value=300),
            patch.object(provider_health, "load_state", side_effect=AssertionError("read")),
        ):
            self.assertEqual(probe.run_healthcheck(), 0)

    def test_manifest_and_probe_agree_and_no_start_file_is_added(self) -> None:
        doc = manifest_doc()
        self.assertEqual(doc["telemetry"]["readiness"]["degraded_when"]["provider_state"], {"equals": "impaired"})
        declared = {m["name"]: m for m in doc["telemetry"]["metrics"]}
        self.assertLessEqual(set(provider_health.evaluate({}, self.T0, None)[0]), set(declared))
        self.assertEqual(set(declared["internal_api_state"]["labels"]), provider_health.API_RESULTS)
        self.assertEqual(set(declared["provider_state"]["labels"]), provider_health.PROVIDER_STATES)
        self.assertEqual(set(declared["discovery_worker_state"]["labels"]), provider_health.WORKER_STATES)
        # Read anew by every probe run: an update of it recreates no container.
        self.assertIn("provider_health.py", doc["deployment"]["runtime_files"])
        self.assertNotIn("provider_health.py", doc["deployment"]["start_files"])


if __name__ == "__main__":
    unittest.main()


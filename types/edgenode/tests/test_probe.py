#!/usr/bin/env python3
"""Unit tests for the edgenode runtime: encoder data path repair and probe job tracking."""
from __future__ import annotations

import json
from pathlib import Path
import socket
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import yaml

TYPE_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TYPE_DIR / "runtime"))

import probe  # noqa: E402
import start  # noqa: E402


REAL_GET_ACCOUNT = probe._get_account


def setUpModule():
    global staking_patch, account_patch
    staking_patch = patch.object(probe.staking, "collect", return_value=({"eenp_staked": None}, [], []))
    staking_patch.start()
    # The wallet's coins as the partner RPC sends them; a test that needs another answer replaces it.
    account_patch = patch.object(probe, "_get_account", lambda wallet, timeout: ("3000000000000000000", "0"))
    account_patch.start()


def tearDownModule():
    staking_patch.stop()
    account_patch.stop()

WALLET = "0x5555555555555555555555555555555555555555"
ERROR_JOB = "job_7c9qikygvgsyq007whukw1qpasu7"
SETTINGS = {
    "workers": {"core": True, "anycast": True, "encoder": True, "renderer": True, "lavita": False, "fedml": False},
    "gpu": False,
}
RUNNING = {"/usr/bin/edgelauncher", "/usr/bin/anycast", "/usr/bin/edgecore", "/usr/bin/edgeencoder", "/usr/bin/edgerenderer"}


def query_error(port, method):
    if method == "edgecore.GetStatus":
        return {"address": WALLET, "chain_id": "mainnet", "current_height": 36343664}
    if method == "edgecore.GetPeers":
        return {"peers": ["p1", "p2"]}
    if method == "edgeencoder.GetLocalStatus":
        return {"job_id": ERROR_JOB, "status": "error", "block_status": "legitimate", "progress": "0.00"}
    if method == "edgeencoder.GetStatus":
        return {"status": "ok", "encoder_state": "available", "pending_tfuel": 0, "recent_jobs": []}
    if method == "edgerenderer.GetStatus":
        return {"address": WALLET, "is_enabled": True, "status": "ok", "current_jobs": [{"id": 61471591}], "past_jobs": [], "pending_balances": []}
    raise ValueError(method)


def query_recovered(port, method):
    if method == "edgeencoder.GetLocalStatus":
        return {"job_id": "", "status": "available", "block_status": "legitimate", "progress": "0.00"}
    return query_error(port, method)


def query_transcoding(port, method):
    if method == "edgeencoder.GetLocalStatus":
        return {"job_id": "job_real_123", "status": "transcoding", "block_status": "legitimate", "progress": "0.50"}
    return query_error(port, method)


class EncoderDataPathTests(unittest.TestCase):
    def test_encoder_data_path_is_materialised_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg_dir = Path(tmp) / "mainnet"
            enc_dir = cfg_dir / "edgeencoder"
            enc_dir.mkdir(parents=True)
            enc_cfg = enc_dir / "config.yaml"
            enc_cfg.write_text("data:\n  path: \".\"\nrpc:\n  port: 17935\n")

            self.assertTrue(start.ensure_encoder_data_path(cfg_dir))
            loaded = yaml.safe_load(enc_cfg.read_text())
            self.assertEqual(loaded["data"]["path"], str(enc_dir / "data"))
            self.assertTrue((enc_dir / "data").is_dir())
            self.assertFalse(start.ensure_encoder_data_path(cfg_dir))


class ProbeCase(unittest.TestCase):
    """A node's state folder and configuration for one test."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        tmp = Path(self._tmp.name)
        self.cfg_dir = tmp / "mainnet"
        self.cfg_dir.mkdir(parents=True)
        self.state_file = tmp / "telemetry_state.json"
        self.state_file.write_text(json.dumps({
            "active_encoder_job_id": ERROR_JOB,
            "jobs": {},
            "chain_cache": {
                "wallet": WALLET.lower(),
                "fetched_at": 9999999999,
                "tfuel_balance": 0.0,
                "theta_balance": 0.0,
                "eenp_staked": False,
            },
        }))
        self._orig_config = probe.CONFIG
        self._orig_terminate = probe._terminate_encoder_process
        probe.CONFIG = self.cfg_dir
        probe._terminate_encoder_process = lambda proc=None: True

    def tearDown(self):
        probe.CONFIG = self._orig_config
        probe._terminate_encoder_process = self._orig_terminate
        self._tmp.cleanup()

    def observe(self, query):
        return probe.observe(SETTINGS, running=RUNNING, query=query, collect_extended=True, state_path=self.state_file)


class ProbeJobTrackingTests(ProbeCase):
    def test_encoder_error_then_recovery_counts_only_what_theta_lists(self):
        # Since 1.3.9 neither the encoder's "error" nor a job it stopped running is counted: only
        # Theta's recent_jobs says completed or failed (tests/test_jobs.py).
        res1 = self.observe(query_error)
        self.assertFalse(res1["checks"]["encoder_rpc"])
        self.assertFalse(res1["ready"])
        self.assertEqual(res1["metrics"]["active_jobs"], 1)
        self.assertEqual(res1["metrics"]["encoder_jobs_total"], 0)
        self.assertFalse(any(e["type"] == "job_failed" for e in res1["events"]))
        self.assertEqual(res1["metrics"]["failed_jobs_total"], 0)

        res2 = self.observe(query_recovered)
        self.assertTrue(res2["checks"]["encoder_rpc"])
        self.assertTrue(res2["ready"])
        self.assertEqual(res2["status"], "ok")
        self.assertEqual(res2["metrics"]["active_jobs"], 1)
        self.assertEqual(res2["metrics"]["encoder_jobs_total"], 0)
        self.assertFalse(any(e["type"] == "job_completed" for e in res2["events"]))

        res3 = self.observe(query_transcoding)
        self.assertEqual(res3["metrics"]["active_jobs"], 2)

        res4 = self.observe(query_recovered)
        self.assertEqual(res4["metrics"]["active_jobs"], 1)
        self.assertEqual(res4["metrics"]["encoder_jobs_total"], 0)
        self.assertFalse(any(e["type"] == "job_completed" for e in res4["events"]))

    def test_supervisor_worker_down_records_become_events_once(self):
        events_file = self.state_file.parent / start.SUPERVISOR_EVENTS.name
        events_file.write_text(json.dumps([
            {"type": "worker_down", "worker": "renderer", "binary": "/usr/bin/edgerenderer", "down_seconds": 90,
             "exit_code": 70, "occurred_at": "2026-11-09T00:39:24Z", "restart_reason": "renderer worker was down for 90s"},
            {"type": "something_else", "worker": "x"},
            "garbage",
        ]))
        res = self.observe(query_recovered)
        downs = [e for e in res["events"] if e["type"] == "worker_down"]
        self.assertEqual(len(downs), 1)
        self.assertEqual(downs[0]["worker"], "renderer")
        self.assertEqual(downs[0]["occurred_at"], "2026-11-09T00:39:24Z")
        self.assertEqual(downs[0]["exit_code"], 70)
        self.assertIn("restart_reason", downs[0])
        self.assertFalse(events_file.exists())
        # Drained once: the next probe does not repeat it, and --health never touches the file.
        self.assertFalse(any(e["type"] == "worker_down" for e in self.observe(query_recovered)["events"]))
        events_file.write_text(json.dumps([{"type": "worker_down", "worker": "core"}]))
        probe.observe(SETTINGS, running=RUNNING, query=query_recovered, collect_extended=False, state_path=self.state_file)
        self.assertTrue(events_file.exists())

    def test_first_boot_past_jobs_seed_baseline_without_emitting_live_events(self):
        # Empty state file (as on first boot of an unarchived/converted node)
        self.state_file.write_text(json.dumps({
            "chain_cache": {
                "wallet": WALLET.lower(),
                "fetched_at": 9999999999,
                "tfuel_balance": 27.67,
                "theta_balance": 0.0,
                "eenp_staked": True,
            },
        }))
        past = [render_job(8182009, T0 - 86400, 0), render_job(8288817, T0 - 80000, 0)]

        def query_boot(port, method):
            if method == "edgerenderer.GetStatus":
                return {"address": WALLET, "is_enabled": True, "status": "ok", "current_jobs": [], "past_jobs": list(past), "pending_balances": [{"token_name": "tfuel", "amount": "6774000000000000000"}]}
            return query_recovered(port, method)

        res1 = self.observe(query_boot)
        self.assertEqual(res1["metrics"]["renderer_jobs_total"], 2)
        self.assertEqual(res1["metrics"]["jobs_total"], 2)
        self.assertEqual(res1["events"], [])

        # A new job appearing after the baseline seed emits job_completed once
        past.append(render_job(8300001, int(time.time()), 1250000000000000000))
        res2 = self.observe(query_boot)
        self.assertEqual(res2["metrics"]["renderer_jobs_total"], 3)
        self.assertEqual(res2["metrics"]["jobs_total"], 3)
        self.assertEqual(len(res2["events"]), 1)
        self.assertEqual(res2["events"][0]["id"], "8300001")
        self.assertEqual(res2["events"][0]["fields"]["reward_tfuelwei"], "1250000000000000000")

    def test_encoder_job_completed_updates_reward_when_settled_later(self):
        recent = []
        live_state = {"job_id": "job_enc_001", "status": "transcoding"}

        def query_enc(port, method):
            if method == "edgeencoder.GetStatus":
                return {"status": "ok", "encoder_state": "available", "pending_tfuel": 1.0, "recent_jobs": list(recent)}
            if method == "edgeencoder.GetLocalStatus":
                return dict(live_state)
            return query_recovered(port, method)

        # Poll 1: job starts (seeds empty encoder ledger)
        res1 = self.observe(query_enc)
        self.assertEqual([e["type"] for e in res1["events"]], ["job_started"])

        # Poll 2: the encoder no longer runs it and Theta does not list it yet: nothing is counted.
        live_state["job_id"] = ""
        live_state["status"] = "success"
        res2 = self.observe(query_enc)
        self.assertEqual(res2["events"], [])
        self.assertEqual(res2["metrics"]["encoder_jobs_total"], 0)

        # Poll 3: Theta lists it, with its reward: job_completed
        recent.append({"id": "job_enc_001", "type": "encoding", "is_failed": False, "error": "", "failed_at": "",
                       "reward_tfuelwei": "114000000000000000"})
        res3 = self.observe(query_enc)
        self.assertEqual(len(res3["events"]), 1)
        self.assertEqual(res3["events"][0]["type"], "job_completed")
        self.assertEqual(res3["events"][0]["id"], "job_enc_001")
        self.assertEqual(res3["events"][0]["fields"]["reward_tfuelwei"], "114000000000000000")
        self.assertEqual(res3["metrics"]["encoder_jobs_total"], 1)


T0 = 1794297600  # 2026-11-10T08:00:00Z


def iso(ts):
    return probe.datetime.fromtimestamp(ts, probe.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.123Z")


def render_job(job_id, finished_ts, wei, **extra):
    """A past_jobs entry as edgerenderer.GetStatus returns it on 2026-11-10 (reward is an object)."""
    job = {"id": job_id, "type": "render_blender", "status": "finished", "is_finished": True, "is_failed": False,
           "is_approved": True, "reward": {"amount": str(wei), "chain_id": "361", "token_name": "tfuel"},
           "started_at": iso(finished_ts - 720), "finished_at": iso(finished_ts), "status_updated_at": iso(finished_ts),
           "error": None, "failed_at": None}
    job.update(extra)
    return job


class RendererRewardTests(unittest.TestCase):
    """Renderer jobs record their TFUEL reward exactly once, never history or balances. The reward
    is Theta's own wei: reward_tfuelwei among the event's fields, as text of digits."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        tmp = Path(self._tmp.name)
        self.cfg_dir = tmp / "mainnet"
        self.cfg_dir.mkdir(parents=True)
        self.state_file = tmp / "telemetry_state.json"
        self.chain = {"wallet": WALLET.lower(), "fetched_at": 9999999999, "tfuel_balance": 3.0,
                      "theta_balance": 0.0, "eenp_staked": True}
        self.past = []
        self.pending_wei = 0
        self.now = T0
        self._orig = (probe.CONFIG, probe._terminate_encoder_process, probe.time.time)
        probe.CONFIG = self.cfg_dir
        probe._terminate_encoder_process = lambda proc=None: True
        probe.time.time = lambda: self.now

    def tearDown(self):
        probe.CONFIG, probe._terminate_encoder_process, probe.time.time = self._orig
        self._tmp.cleanup()

    def query(self, port, method):
        if method == "edgerenderer.GetStatus":
            return {"address": WALLET, "is_enabled": True, "status": "ok", "current_time": {}, "current_jobs": [],
                    "past_jobs": list(reversed(self.past)), "supported_job_types": ["render_blender"],
                    "pending_balances": [{"token_name": "tfuel", "chain_id": "361", "amount": str(self.pending_wei),
                                          "token_address": None}]}
        return query_recovered(port, method)

    def probe_at(self, now):
        self.now = now
        return probe.observe(SETTINGS, running=RUNNING, query=self.query, collect_extended=True, state_path=self.state_file)

    def finish(self, job_id, finished_ts, wei):
        self.past.append(render_job(job_id, finished_ts, wei))
        self.pending_wei += wei

    def renders(self, res):
        return [e for e in res["events"] if (e.get("fields") or {}).get("worker") == "renderer"]

    def rewards(self, res):
        """(id, reward_tfuelwei) of every render the run sent; None for an event without the amount."""
        return [(e["id"], e["fields"].get("reward_tfuelwei")) for e in self.renders(res)]

    def seed(self, jobs=3):
        """First run on a node that already has renderer history and a pending balance."""
        self.state_file.write_text(json.dumps({"chain_cache": self.chain}))
        for i in range(jobs):
            self.finish(63000000 + i, T0 - 86400 + i * 3600, 50_000_000_000_000_000)
        return self.probe_at(T0)

    def test_first_run_with_existing_balance_counts_nothing(self):
        res = self.seed(jobs=20)
        self.assertEqual(self.renders(res), [])
        self.assertEqual(res["metrics"]["renderer_pending_tfuelwei"], 1000000000000000000)
        self.assertEqual(res["metrics"]["renderer_jobs_total"], 20)
        st = json.loads(self.state_file.read_text())
        self.assertEqual(st["jobs_seeded_at"]["renderer"], T0)
        self.assertEqual(st["jobs"]["renderer:63000000"]["reward_wei"], 50000000000000000)
        self.assertNotIn("reward_tfuel", st["jobs"]["renderer:63000000"])

    def test_pending_increase_records_the_job_reward(self):
        self.seed()
        self.finish(63124136, T0 + 600, 75_000_000_000_000_000)
        res = self.probe_at(T0 + 660)
        self.assertEqual(res["metrics"]["renderer_pending_tfuelwei"], 225000000000000000)
        (ev,) = self.renders(res)
        native = ev.pop("native")
        self.assertEqual(ev, {
            "type": "job_completed", "id": "63124136", "occurred_at": "2026-11-10T08:10:00Z",
            "fields": {"worker": "renderer", "status": "finished", "reward_tfuelwei": "75000000000000000"}})
        self.assertEqual(res["metrics"]["renderer_jobs_total"], 4)
        self.assertNotIn("probe_warning", res["metrics"])
        # Theta's job as reported: integer id, wei string, millisecond ISO times; no URLs or wallet.
        self.assertEqual(native["source"], "edgerenderer.GetStatus.past_jobs")
        self.assertEqual(native["job"]["id"], 63124136)
        self.assertEqual(native["job"]["reward"], {"amount": "75000000000000000", "chain_id": "361", "token_name": "tfuel"})
        self.assertEqual(native["job"]["finished_at"], "2026-11-10T08:10:00.123Z")
        self.assertFalse({"upload_url", "info", "assigned_to"} & set(native["job"]))
        # The amount nfleet reads is the declared field: the one number among the event's fields,
        # and no number at the top of the event.
        self.assertEqual([k for k, v in ev.items() if isinstance(v, (int, float)) and not isinstance(v, bool)], [])
        self.assertEqual([k for k, v in ev["fields"].items()
                          if (isinstance(v, (int, float)) and not isinstance(v, bool)) or (isinstance(v, str) and v.isdigit())],
                         ["reward_tfuelwei"])

    def test_two_jobs_between_runs_each_record_their_own_reward(self):
        self.seed()
        self.finish(63124136, T0 + 600, 75_000_000_000_000_000)
        self.finish(63124200, T0 + 1500, 52_000_000_000_000_000)
        res = self.probe_at(T0 + 1560)
        self.assertEqual(sorted(self.rewards(res)),
                         [("63124136", "75000000000000000"), ("63124200", "52000000000000000")])

    def test_job_listed_late_is_still_recorded(self):
        # Theta lists some renders in past_jobs ~11 minutes after finished_at (edgenode-0021, 2026-11-09 14:45).
        self.seed()
        self.finish(63101651, T0 + 600, 51_000_000_000_000_000)
        res = self.probe_at(T0 + 600 + 651)
        self.assertEqual(self.rewards(res), [("63101651", "51000000000000000")])

    def test_payout_drop_is_not_earnings_and_later_jobs_still_count(self):
        self.seed()
        self.finish(63124136, T0 + 600, 75_000_000_000_000_000)
        self.probe_at(T0 + 660)
        # Payout: pending goes to 0 and Theta may stop listing the paid jobs.
        self.pending_wei = 0
        self.past = []
        res = self.probe_at(T0 + 720)
        self.assertEqual(self.renders(res), [])
        # A 0 the wallet has not confirmed is held (edgenode 1.3.5; this test's wallet does not move).
        self.assertEqual(res["metrics"]["renderer_pending_tfuelwei"], 225000000000000000)
        self.assertEqual(res["metrics"]["renderer_pending_tfuel_held"], "zero unconfirmed")
        self.assertEqual(res["metrics"]["renderer_jobs_total"], 4)
        self.finish(63130000, T0 + 1200, 49_000_000_000_000_000)
        res = self.probe_at(T0 + 1260)
        self.assertEqual(self.rewards(res), [("63130000", "49000000000000000")])
        # A positive figure is taken as it is: the hold ends.
        self.assertEqual(res["metrics"]["renderer_pending_tfuelwei"], 49000000000000000)
        self.assertEqual(res["metrics"]["renderer_pending_tfuel_held"], "")

    def test_restart_and_pending_glitch_do_not_repeat_rewards(self):
        self.seed()
        self.finish(63124136, T0 + 600, 75_000_000_000_000_000)
        self.assertEqual(len(self.renders(self.probe_at(T0 + 660))), 1)
        # Container restart: a new probe process with the same /node-state file (which also travels with
        # backups and host moves). Pending briefly reading 0 and coming back is not a new job either.
        saved_past, saved_pending = list(self.past), self.pending_wei
        self.past, self.pending_wei = [], 0
        self.assertEqual(self.renders(self.probe_at(T0 + 720)), [])
        self.past, self.pending_wei = saved_past, saved_pending
        for t in (T0 + 780, T0 + 840, T0 + 4 * 3600):
            self.assertEqual(self.renders(self.probe_at(t)), [])

    def test_short_first_listing_does_not_replay_history_later(self):
        # The seed run saw no past_jobs (backend hiccup); history appearing afterwards is not live work.
        self.state_file.write_text(json.dumps({"chain_cache": self.chain}))
        self.probe_at(T0)
        self.past = [render_job(63000000 + i, T0 - 86400 + i * 600, 50_000_000_000_000_000) for i in range(20)]
        self.assertEqual(self.renders(self.probe_at(T0 + 60)), [])
        self.finish(63124136, T0 + 600, 75_000_000_000_000_000)
        self.assertEqual(len(self.renders(self.probe_at(T0 + 660))), 1)

    def test_upgrade_from_zero_reward_ledger_does_not_backfill(self):
        # A 1.2.1 state file: renderer jobs ledgered with reward 0 and no seed time or reward marker.
        jobs = {}
        for i in range(3):
            self.finish(63000000 + i, T0 - 3000 + i * 600, 50_000_000_000_000_000)
            jobs["renderer:%d" % (63000000 + i)] = {"job_id": str(63000000 + i), "worker": "renderer",
                                                    "ts": T0 - 3000 + i * 600, "reward_tfuel": 0.0, "status": "finished"}
        self.state_file.write_text(json.dumps({"chain_cache": self.chain, "jobs": jobs, "renderer_jobs_seeded": True}))
        res = self.probe_at(T0)
        self.assertEqual(self.renders(res), [])
        st = json.loads(self.state_file.read_text())
        # The reward is filled in as Theta's wei; the entry's older figure in TFUEL is gone.
        self.assertEqual(st["jobs"]["renderer:63000000"], {"job_id": "63000000", "worker": "renderer", "ts": T0 - 3000,
                                                           "reward_wei": 50000000000000000, "status": "finished"})
        self.assertTrue(st["renderer_rewards_parsed"])
        self.assertEqual(self.renders(self.probe_at(T0 + 60)), [])
        self.finish(63124136, T0 + 600, 75_000_000_000_000_000)
        self.assertEqual(self.rewards(self.probe_at(T0 + 660)), [("63124136", "75000000000000000")])

    def test_a_ledger_of_1_4_5_does_not_send_its_jobs_again_and_a_raised_reward_still_does(self):
        # edgenode <= 1.4.5 kept a job's reward in TFUEL rounded to 6 decimals (reward_tfuel).
        # The second reward's rounding dropped digits, the third's added some.
        rewards = {63000000: 50_000_000_000_000_000, 63000001: 51_234_467_890_123_456, 63000002: 51_234_567_890_123_456}
        jobs = {}
        for i, (job_id, wei) in enumerate(rewards.items()):
            self.finish(job_id, T0 - 3000 + i * 600, wei)
            jobs["renderer:%d" % job_id] = {"job_id": str(job_id), "worker": "renderer", "ts": T0 - 3000 + i * 600,
                                            "reward_tfuel": round(wei / 10 ** 18, 6), "status": "finished"}
        self.assertEqual([j["reward_tfuel"] for j in jobs.values()], [0.05, 0.051234, 0.051235])
        self.state_file.write_text(json.dumps({
            "chain_cache": self.chain, "jobs": jobs, "renderer_jobs_seeded": True, "renderer_rewards_parsed": True,
            "jobs_seeded_at": {"renderer": T0 - 86400}}))
        # The first run of 1.5.0: Theta lists the same jobs with the same rewards. Nothing is sent
        # again for the digits 1.4.5 did not keep, and the ledger's entries stay as they are.
        res = self.probe_at(T0)
        self.assertEqual(self.renders(res), [])
        self.assertNotIn("probe_warning", res["metrics"])
        self.assertEqual(res["metrics"]["renderer_jobs_total"], 3)
        self.assertEqual(json.loads(self.state_file.read_text())["jobs"], jobs)
        self.assertEqual(self.renders(self.probe_at(T0 + 60)), [])
        # Theta raises one job's reward: that job is sent again, same job_id, with the new wei,
        # and its entry is this version's from then on.
        self.past[1]["reward"]["amount"] = "61234467890123456"
        res = self.probe_at(T0 + 120)
        self.assertEqual(self.rewards(res), [("63000001", "61234467890123456")])
        st = json.loads(self.state_file.read_text())["jobs"]
        self.assertEqual(st["renderer:63000001"], {"job_id": "63000001", "worker": "renderer", "ts": T0 - 2400,
                                                   "reward_wei": 61234467890123456, "status": "finished"})
        self.assertEqual(st["renderer:63000000"], jobs["renderer:63000000"])
        self.assertEqual(self.renders(self.probe_at(T0 + 180)), [])
        # A rise of a single wei is then a rise: the entry holds the exact figure.
        self.past[1]["reward"]["amount"] = "61234467890123457"
        self.assertEqual(self.rewards(self.probe_at(T0 + 240)), [("63000001", "61234467890123457")])

    def test_a_reward_is_raised_only_past_what_the_ledger_has(self):
        raised = probe._ledger_reward_raised
        # An entry of this version holds the whole wei.
        self.assertTrue(raised({"reward_wei": 75_000_000_000_000_000}, 75_000_000_000_000_001))
        self.assertFalse(raised({"reward_wei": 75_000_000_000_000_000}, 75_000_000_000_000_000))
        self.assertFalse(raised({"reward_wei": 75_000_000_000_000_000}, 74_999_999_999_999_999))
        self.assertTrue(raised({"reward_wei": 0}, 1))
        # An entry of 1.4.5 is compared as 1.4.5 compared it: in TFUEL of 6 decimals.
        self.assertFalse(raised({"reward_tfuel": 0.051234}, 51_234_467_890_123_456))
        self.assertFalse(raised({"reward_tfuel": 0.051235}, 51_234_567_890_123_456))
        self.assertTrue(raised({"reward_tfuel": 0.051234}, 51_235_467_890_123_456))
        self.assertTrue(raised({"reward_tfuel": 0.0}, 1_000_000_000_000))
        self.assertFalse(raised({"reward_tfuel": 0.0}, 400_000_000_000))
        self.assertTrue(raised({"reward_tfuel": None}, 75_000_000_000_000_000))
        # The wei counts where an entry has both; an entry with neither holds 0.
        self.assertFalse(raised({"reward_wei": 75_000_000_000_000_000, "reward_tfuel": 0.0}, 75_000_000_000_000_000))
        self.assertTrue(raised({}, 75_000_000_000_000_000))
        self.assertFalse(raised({}, 0))
        # A reward the probe could not read raises nothing.
        for entry in ({"reward_wei": 0}, {"reward_tfuel": 0.0}, {}):
            self.assertFalse(raised(entry, None))

    def test_a_reward_the_probe_could_not_read_is_sent_once_theta_lists_it_in_a_known_shape(self):
        self.seed()
        odd = render_job(63124136, T0 + 600, 0)
        odd["reward"] = {"value": "75000000000000000", "unit": "wei"}
        self.past.append(odd)
        self.assertEqual(self.rewards(self.probe_at(T0 + 660)), [("63124136", None)])
        # The ledger holds 0 for it, so the reward read later is a rise.
        self.assertEqual(json.loads(self.state_file.read_text())["jobs"]["renderer:63124136"]["reward_wei"], 0)
        odd["reward"] = {"amount": "75000000000000000", "chain_id": "361", "token_name": "tfuel"}
        res = self.probe_at(T0 + 720)
        self.assertEqual(self.rewards(res), [("63124136", "75000000000000000")])
        self.assertNotIn("probe_warning", res["metrics"])
        self.assertEqual(res["metrics"]["renderer_jobs_total"], 4)  # the same job: counted once

    def test_a_reward_is_read_as_theta_s_whole_wei(self):
        warnings = []
        r = probe._reward_wei
        self.assertEqual(r("108000000000000000", "encoder job a", warnings), 108000000000000000)
        self.assertEqual(r({"amount": "76000000000000000", "chain_id": "361", "token_name": "tfuel"}, "renderer job b", warnings, wrapped=True),
                         76000000000000000)
        self.assertEqual(r("123456789012345678901", "encoder job c", warnings), 123456789012345678901)  # every digit
        # Not set by Theta yet: 0, and no warning.
        self.assertEqual((r("", "encoder job d", warnings), r(None, "encoder job e", warnings), r("", "renderer job f", warnings, wrapped=True)),
                         (0, 0, 0))
        self.assertEqual(warnings, [])
        # Not readable: no amount, and a warning that names the job.
        for val, wrapped in (("0.108", False), ("-1", False), (0.5, False), (True, False), (None, True), (0.075, True),
                             ({"amount": "1.5", "token_name": "tfuel"}, True), ({"amount": None, "token_name": "tfuel"}, True),
                             ({"amount": "5", "token_name": "tdrop"}, True)):
            warnings = []
            self.assertIsNone(r(val, "job x", warnings, wrapped=wrapped), val)
            self.assertEqual(len(warnings), 1, val)
            self.assertTrue(warnings[0].startswith("job x: "), warnings)

    def test_failed_render_and_other_tokens_earn_nothing(self):
        self.seed()
        self.past.append(render_job(63124136, T0 + 600, 75_000_000_000_000_000, is_failed=True, status="failed"))
        other = render_job(63124137, T0 + 610, 75_000_000_000_000_000)
        other["reward"]["token_name"] = "tdrop"
        self.past.append(other)
        res = self.probe_at(T0 + 660)
        # The failed render is a job_failed (no reward); the other token's job is completed
        # without an amount, which nfleet counts as one it could not read, never as 0 TFUEL.
        self.assertEqual([(e["type"], e["id"], e["fields"]) for e in self.renders(res) if e["type"] == "job_failed"],
                         [("job_failed", "63124136", {"worker": "renderer", "status": "failed"})])
        self.assertEqual([(e["id"], e["fields"]) for e in self.renders(res) if e["type"] == "job_completed"],
                         [("63124137", {"worker": "renderer", "status": "finished"})])
        self.assertEqual(json.loads(self.state_file.read_text())["jobs"]["renderer:63124137"]["reward_wei"], 0)
        self.assertEqual(res["metrics"]["failed_jobs_total"], 1)
        self.assertEqual(res["metrics"]["probe_warning"], "renderer job 63124137: reward in tdrop is not counted as TFUEL")
        tdrop = [e for e in self.renders(res) if e["id"] == "63124137"][0]
        self.assertEqual(tdrop["native"]["job"]["reward"]["token_name"], "tdrop")

    def test_unrecognized_reward_shape_warns_instead_of_reading_as_unpaid(self):
        self.seed()
        odd = render_job(63124136, T0 + 600, 0)
        odd["reward"] = {"value": "75000000000000000", "unit": "wei"}
        self.past.append(odd)
        res = self.probe_at(T0 + 660)
        (ev,) = self.renders(res)
        # No amount is sent for a reward the probe cannot read: not 0.
        self.assertEqual(ev["fields"], {"worker": "renderer", "status": "finished"})
        self.assertEqual(ev["native"]["job"]["reward"], {"value": "75000000000000000", "unit": "wei"})
        self.assertIn("renderer job 63124136: unrecognized reward", res["metrics"]["probe_warning"])
        # The warning stays while Theta lists the job, so it is seen, but the event is not repeated.
        res = self.probe_at(T0 + 720)
        self.assertEqual(self.renders(res), [])
        self.assertIn("unrecognized reward", res["metrics"]["probe_warning"])

    def test_wei_fields_always_convert_as_wei(self):
        w = probe._wei_to_tfuel
        self.assertEqual(w("75000000000000000"), 0.075)
        self.assertEqual(w(75000000000000000), 0.075)
        self.assertEqual(w(7.5e16), 0.075)
        self.assertEqual(w("0"), 0.0)
        # Below 1e12 wei used to be guessed as TFUEL: 999999999999 wei would have read as ~1e12 TFUEL.
        self.assertEqual(w("999999999999"), 0.000001)
        self.assertEqual(w("400000000000"), 0.0)
        self.assertEqual(w("123456789012345678901"), 123.456789)
        for bad in ("0.075", "7.5e16", "-1", -1, 0.5, True, None, "", "abc", [1], {"amount": "1"}):
            self.assertIsNone(w(bad), bad)

    def test_missing_or_plain_rewards_warn(self):
        self.seed()
        plain = render_job(63124136, T0 + 600, 0)
        plain["reward"] = 0.075  # not Theta's shape: unit unknown
        missing = render_job(63124137, T0 + 610, 0)
        del missing["reward"]
        self.past += [plain, missing]
        res = self.probe_at(T0 + 660)
        self.assertEqual(sorted(self.rewards(res)), [("63124136", None), ("63124137", None)])
        self.assertIn("renderer job 63124136: unrecognized reward 0.075", res["metrics"]["probe_warning"])
        self.assertIn("renderer job 63124137: unrecognized reward null", res["metrics"]["probe_warning"])

    def test_encoder_reward_needs_reward_tfuelwei(self):
        recent = [{"id": "job_a", "type": "encoding", "is_failed": False, "finish_time": iso(T0 - 30), "reward_tfuelwei": ""},
                  {"id": "job_b", "type": "encoding", "is_failed": False, "finish_time": iso(T0 - 20), "reward": "0.1"},
                  {"id": "job_c", "type": "encoding", "is_failed": False, "finish_time": iso(T0 - 10), "reward_tfuelwei": "98000000000000000"}]

        def query_enc(port, method):
            if method == "edgeencoder.GetStatus":
                return {"status": "ok", "encoder_state": "available", "pending_tfuel": 4.471, "recent_jobs": recent}
            return self.query(port, method)

        self.state_file.write_text(json.dumps({"chain_cache": self.chain}))
        self.now = T0
        res = probe.observe(SETTINGS, running=RUNNING, query=query_enc, collect_extended=True, state_path=self.state_file)
        got = {e["id"]: e["fields"].get("reward_tfuelwei") for e in res["events"] if e["type"] == "job_completed"}
        # A reward Theta has not set ("") is 0; a job without the key has no amount at all.
        self.assertEqual(got, {"job_a": "0", "job_b": None, "job_c": "98000000000000000"})
        self.assertEqual(res["metrics"]["probe_warning"], "encoder job job_b: no reward_tfuelwei")
        self.assertEqual(res["metrics"]["encoder_pending_tfuel"], 4.471)  # Theta reports this one in TFUEL

    def test_many_warnings_are_capped(self):
        self.assertEqual(probe._summarize_warnings(["a", "b", "a", "c", "d", "e"]), "a; b; c; (+2 more)")

    def test_encoder_reward_settling_late_still_updates_the_job(self):
        recent = []
        live = {"job_id": "job_enc_late", "status": "transcoding", "block_status": "legitimate", "progress": "0.5"}

        def query_enc(port, method):
            if method == "edgeencoder.GetStatus":
                return {"status": "ok", "encoder_state": "available", "pending_tfuel": 1.0, "recent_jobs": list(recent)}
            if method == "edgeencoder.GetLocalStatus":
                return dict(live)
            return self.query(port, method)

        self.state_file.write_text(json.dumps({"chain_cache": self.chain}))
        self.now = T0
        probe.observe(SETTINGS, running=RUNNING, query=query_enc, collect_extended=True, state_path=self.state_file)
        live.update(job_id="", status="available")
        self.now = T0 + 120
        res = probe.observe(SETTINGS, running=RUNNING, query=query_enc, collect_extended=True, state_path=self.state_file)
        # The encoder's word that it is done is not a completion: Theta has not listed the job.
        self.assertFalse(any(e["type"] == "job_completed" for e in res["events"]))
        # Theta lists the job with its reward 15 minutes after it finished.
        recent.append({"id": "job_enc_late", "type": "encoding", "is_failed": False, "finish_time": iso(T0 + 90),
                       "reward_tfuelwei": "114000000000000000"})
        self.now = T0 + 90 + 900
        res = probe.observe(SETTINGS, running=RUNNING, query=query_enc, collect_extended=True, state_path=self.state_file)
        done = [e for e in res["events"] if e["type"] == "job_completed"]
        self.assertEqual([(e["id"], e["fields"]) for e in done],
                         [("job_enc_late", {"worker": "encoder", "status": "completed", "reward_tfuelwei": "114000000000000000"})])
        self.assertEqual(done[0]["native"], {"source": "edgeencoder.GetStatus.recent_jobs", "job": {
            "id": "job_enc_late", "type": "encoding", "is_failed": False, "finish_time": iso(T0 + 90),
            "reward_tfuelwei": "114000000000000000"}})
        self.now += 60
        res = probe.observe(SETTINGS, running=RUNNING, query=query_enc, collect_extended=True, state_path=self.state_file)
        self.assertFalse(any(e["type"] == "job_completed" for e in res["events"]))


class IdentityAndChainDeadlineTests(unittest.TestCase):
    """The probe reports the wallet as the app's identity, and ends inside its time when the
    Theta servers that give the wallet's balances and stake do not answer."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        tmp = Path(self._tmp.name)
        self.cfg_dir = tmp / "mainnet"
        self.cfg_dir.mkdir(parents=True)
        self.state_file = tmp / "telemetry_state.json"
        # No usable cache: the probe asks the servers on this run.
        self.state_file.write_text(json.dumps({"chain_cache": {"wallet": WALLET.lower(), "fetched_at": 0}}))
        self._orig = (probe.CONFIG, probe._terminate_encoder_process, probe._get_account,
                      probe.CHAIN_DEADLINE_SECONDS)
        probe.CONFIG = self.cfg_dir
        probe._terminate_encoder_process = lambda proc=None: True
        self.release = threading.Event()

    def tearDown(self):
        self.release.set()
        (probe.CONFIG, probe._terminate_encoder_process, probe._get_account,
         probe.CHAIN_DEADLINE_SECONDS) = self._orig
        self._tmp.cleanup()

    def observe(self):
        started = time.monotonic()
        res = probe.observe(SETTINGS, running=RUNNING, query=query_recovered, collect_extended=True, state_path=self.state_file)
        return res, time.monotonic() - started

    def hang(self, wallet, timeout):
        self.release.wait(30)
        raise OSError("released")

    def test_the_identity_is_the_wallet_and_no_wallet_field_is_sent(self):
        probe._get_account = lambda wallet, timeout: ("12500000000000000000", "1000000000000000000")
        res, _ = self.observe()
        self.assertEqual(res["identity"], "0x" + WALLET.lower()[2:])
        self.assertNotIn("wallet", res)  # nfleet reads "identity" only
        self.assertEqual((res["metrics"]["node_wallet_tfuelwei"], res["metrics"]["node_wallet_thetawei"]),
                         (12500000000000000000, 1000000000000000000))
        self.assertNotIn("probe_warning", res["metrics"])

    def test_the_deadline_is_three_seconds(self):
        self.assertEqual(probe.CHAIN_DEADLINE_SECONDS, 3.0)

    def test_servers_that_do_not_answer_cost_the_deadline_and_are_named(self):
        probe.CHAIN_DEADLINE_SECONDS = 0.4
        probe._get_account = self.hang
        res, took = self.observe()
        self.assertLess(took, 2.0)
        self.assertTrue(res["ready"])
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["identity"], "0x" + WALLET.lower()[2:])
        for figure, stem in (("node_wallet_tfuelwei", "tfuel_balance"), ("node_wallet_thetawei", "theta_balance")):
            self.assertIsNone(res["metrics"][figure])
            self.assertEqual(res["metrics"][stem + "_held"], "missing")
        # A missed call is no warning (1.3.11): the balance tile says why there is no figure.
        self.assertNotIn("probe_warning", res["metrics"])
        self.assertIn("(no answer within 0.4 s); never read", res["metrics"]["balance_lookup"])
        # A run that missed a figure is not reused: the next run asks again.
        self.assertEqual(json.loads(self.state_file.read_text())["chain_cache"]["fetched_at"], 0)

    def test_a_name_lookup_that_hangs_costs_the_deadline(self):
        # The real requests, with a name lookup that never returns: urllib's own timeout does
        # not cover it.
        probe.CHAIN_DEADLINE_SECONDS = 0.4
        orig = socket.getaddrinfo

        probe._get_account = REAL_GET_ACCOUNT

        def lookup_hangs(*args, **kwargs):
            self.release.wait(30)
            raise socket.gaierror("released by the test")  # never reaches a real server
        socket.getaddrinfo = lookup_hangs
        try:
            res, took = self.observe()
        finally:
            socket.getaddrinfo = orig
        self.assertLess(took, 2.0)
        self.assertEqual(res["status"], "ok")
        self.assertIn("no answer within 0.4 s", res["metrics"]["balance_lookup"])
        self.assertNotIn("probe_warning", res["metrics"])

    def test_one_server_failing_leaves_the_other_figures(self):
        probe._get_account = lambda wallet, timeout: ("12500000000000000000", "1000000000000000000")

        def refused(wallet, timeout):
            raise OSError("connection refused")
        probe._get_account = refused
        res, _ = self.observe()
        self.assertIsNone(res["metrics"]["node_wallet_tfuelwei"])
        self.assertIsNone(res["metrics"]["eenp_staked"])
        self.assertNotIn("probe_warning", res["metrics"])
        self.assertIn("(connection refused)", res["metrics"]["balance_lookup"])
        self.assertEqual(res["status"], "ok")


PANIC = "panic: leveldb: manifest corrupted (field 'comparer'): missing [file=MANIFEST-000050]"
NO_ANYCAST = RUNNING - {"/usr/bin/anycast", "/usr/bin/edgecore"}


def query_silent(port, method):
    raise OSError("connection refused")


class SupervisorWordsTests(ProbeCase):
    """What start.py found at the start and what its supervisor does is what the probe says first
    (the node of 18-19 Nov 2026 said only that three RPCs had not answered)."""

    def supervisor(self, **state):
        (self.state_file.parent / start.SUPERVISOR_STATE.name).write_text(json.dumps(state))

    def down(self, moment=None):
        return probe.observe(SETTINGS, running=NO_ANYCAST, query=query_silent, collect_extended=True,
                             state_path=self.state_file, moment=moment or (lambda: {}))

    def test_a_worker_that_ended_is_named_with_its_own_last_words(self):
        self.supervisor(failures={"anycast": {"binary": "/bin/anycast", "exit": "exit status 2", "said": PANIC,
                                              "launcher_said": "Failed to execute command: /bin/anycast start, err: exit status 2"}})
        res = self.down()
        self.assertFalse(res["ready"])
        self.assertTrue(res["metrics"]["probe_warning"].startswith("anycast ended: " + PANIC + "; "))
        self.assertIn("the edgecore RPC", res["metrics"]["probe_warning"])

    def test_a_worker_that_runs_again_is_not_named(self):
        self.supervisor(failures={"anycast": {"said": PANIC}})
        res = self.observe(query_recovered)
        self.assertNotIn("anycast ended", res["metrics"].get("probe_warning", ""))

    def test_a_node_that_restarts_no_more_is_degraded_and_says_why_and_what_to_do(self):
        self.supervisor(holding={"worker": "anycast", "binary": "/usr/bin/anycast", "reason": PANIC, "restarts": 3,
                                 "boot_id": "boot-a", "uptime_seconds": 900.0},
                        failures={"anycast": {"said": PANIC}})
        with patch.dict(probe.os.environ, {"NFLEET_APP_ID": ""}):
            res = self.down()
        self.assertEqual(res["status"], "degraded")
        self.assertFalse(res["ready"])
        warning = res["metrics"]["probe_warning"]
        self.assertTrue(warning.startswith(
            "anycast keeps ending at start (" + PANIC + "): the node restarted its container 3 times in a row for it and "
            "restarts it no more. When the cause is mended, 'nfleet app restart <app-id>' starts the node again and its "
            "restarts are counted anew; "), warning)
        self.assertEqual(warning.count(PANIC), 1)
        # A node that never had a good probe is degraded too, not "starting" for ever.
        self.state_file.write_text("{}")
        self.assertEqual(self.down()["status"], "degraded")

    def test_damage_to_anycasts_database_that_was_not_mended_comes_first(self):
        summary = ("anycast database corrupted: MANIFEST-000194 is empty; not repaired: table 000009.ldb does not read "
                   "whole (a block fails its checksum), so the folder is left as it is")
        self.supervisor(anycast_db={"state": "damaged", "summary": summary, "notes": []},
                        failures={"anycast": {"said": PANIC}})
        res = self.down()
        self.assertEqual(res["status"], "degraded")
        self.assertTrue(res["metrics"]["probe_warning"].startswith(summary + "; anycast ended: " + PANIC))

    def test_a_repair_and_a_folder_in_order_are_no_warning(self):
        for state in ("ok", "repaired"):
            self.supervisor(anycast_db={"state": state, "summary": "anycast database repaired at start: ...", "notes": []})
            res = self.observe(query_recovered)
            self.assertNotIn("anycast database", res["metrics"].get("probe_warning", ""))

    def test_what_is_not_known_in_the_folder_is_a_warning(self):
        note = "anycast/ldb holds what nfleet does not know: notes.txt"
        self.supervisor(anycast_db={"state": "ok", "summary": "", "notes": [note]})
        self.assertIn(note, self.observe(query_recovered)["metrics"]["probe_warning"])

    def test_a_state_that_does_not_read_says_nothing(self):
        (self.state_file.parent / start.SUPERVISOR_STATE.name).write_text("[not, a, state")
        self.assertEqual(self.observe(query_recovered)["status"], "ok")
        self.supervisor(holding="yes", anycast_db=[1], failures=7)
        self.assertEqual(self.observe(query_recovered)["status"], "ok")


class SupervisorEventTimeTests(ProbeCase):
    """start.py runs in the first seconds after the host starts, when the clock of a host that
    reads its hardware clock wrongly is hours ahead (for example, 6 hours ahead for a minute after
    boot), and nfleet-node refuses an event dated more than 5 minutes ahead."""

    def events(self, records, moment):
        (self.state_file.parent / start.SUPERVISOR_EVENTS.name).write_text(json.dumps(records))
        res = probe.observe(SETTINGS, running=RUNNING, query=query_recovered, collect_extended=True,
                            state_path=self.state_file, moment=lambda: moment)
        return [e for e in res["events"] if e["type"] in probe.SUPERVISOR_EVENT_TYPES]

    def test_a_record_of_this_boot_is_dated_by_the_seconds_the_host_has_run(self):
        ahead = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 6 * 3600 - 300))
        before = int(time.time())
        event, = self.events([{"type": "anycast_db_repaired", "summary": "anycast database repaired at start: ...",
                               "native": {"found": [{"name": "MANIFEST-000100", "bytes": 0}], "action": "previous_manifest",
                                          "manifest": "MANIFEST-000098", "copy": "ldb.before-repair-20261119T062421Z", "tables": []},
                               "occurred_at": ahead, "moment": {"boot_id": "boot-a", "uptime_seconds": 31.5}}],
                             {"boot_id": "boot-a", "uptime_seconds": 331.5})
        dated = probe._parse_timestamp(event["occurred_at"], None)
        self.assertTrue(before - 301 <= dated <= int(time.time()) - 299, event["occurred_at"])
        # The time start.py read is kept beside it, as it was written.
        self.assertEqual(event["written_at"], ahead)
        self.assertEqual(event["native"]["found"], [{"name": "MANIFEST-000100", "bytes": 0}])
        self.assertEqual(event["fields"], {"restart_summary": "anycast database repaired at start: ...",
                                           "restart_by": "the start of the container"})
        # nfleet reads a number at the top of an event as an amount: there is none.
        self.assertFalse([k for k, v in event.items() if isinstance(v, (int, float)) and not isinstance(v, bool)])

    def test_a_clock_that_was_right_leaves_no_second_time_in_the_event(self):
        written = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 299))
        event, = self.events([{"type": "worker_down", "worker": "anycast", "binary": "/usr/bin/anycast", "down_seconds": 90,
                               "occurred_at": written, "moment": {"boot_id": "boot-a", "uptime_seconds": 31.5}}],
                             {"boot_id": "boot-a", "uptime_seconds": 331.5})
        self.assertNotIn("written_at", event)
        self.assertLessEqual(abs(probe._parse_timestamp(event["occurred_at"], None) - probe._parse_timestamp(written, None)), 2)

    def test_a_record_of_an_earlier_boot_keeps_its_time_unless_it_is_ahead(self):
        ahead = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 6 * 3600))
        before = int(time.time())
        late, early = self.events([
            {"type": "worker_restarts_stopped", "worker": "anycast", "binary": "/usr/bin/anycast", "worker_said": PANIC,
             "restarts": {"made": 3, "limit": 3}, "occurred_at": ahead, "moment": {"boot_id": "boot-a", "uptime_seconds": 900.0}},
            {"type": "worker_down", "worker": "anycast", "binary": "/usr/bin/anycast", "down_seconds": 90, "exit_code": 70,
             "worker_said": PANIC, "attempt": {"restart": 2, "of": 3}, "occurred_at": "2026-11-09T00:39:24Z",
             "moment": {"boot_id": "boot-a", "uptime_seconds": 600.0}},
        ], {"boot_id": "boot-b", "uptime_seconds": 50.0})
        self.assertTrue(before <= probe._parse_timestamp(late["occurred_at"], None) <= int(time.time()))
        self.assertEqual(late["written_at"], ahead)
        self.assertEqual(late["fields"], {
            "restart_summary": "did not restart the node again: the anycast worker was down again after 3 restarts in a row (" + PANIC + ")",
            "restart_by": "supervisor"})
        self.assertEqual(early["occurred_at"], "2026-11-09T00:39:24Z")
        self.assertNotIn("written_at", early)
        self.assertEqual(early["fields"], {
            "restart_summary": "restarted the node: the anycast worker was down for 90 s (" + PANIC + ")",
            "restart_by": "supervisor, restart 2 of 3 for this reason"})

    def test_every_supervisor_event_is_listed_on_the_node_page(self):
        telemetry = yaml.safe_load((TYPE_DIR / "manifest.yaml").read_text())["telemetry"]
        section = next(s for s in telemetry["view"]["sections"] if "worker_down" in s.get("events", []))
        self.assertNotIn("tab", section)  # on the node's first page, not on the earnings tab
        declared = {e["name"] for e in telemetry["events"]}
        for name in probe.SUPERVISOR_EVENT_TYPES:
            self.assertIn(name, section["events"])
            self.assertIn(name, declared)


class LauncherReleaseComponentTests(ProbeCase):
    """Cached Docker Hub release checks and standard nfleet `components` output."""

    PINNED_IMAGE = "thetalabsorg/edgelauncher_mainnet@sha256:26860ff19589e468aedfffd9cdd1dd694375590f1f1a8cb20ca829e05daee7dc"
    V144_IMAGE = "thetalabsorg/edgelauncher_mainnet@sha256:ad587ffbc52564df61fdde5e66293f9661d7f8df9161ee47ddadedbb006fe540"
    V133_IMAGE = "thetalabsorg/edgelauncher_mainnet@sha256:6587b9665e651095887826f7f71582be82e9c656d39f5a1632748b8916f8894d"

    def captured_tags(self):
        return json.loads((TYPE_DIR / "tests/fixtures/captured-dockerhub-tags.json").read_text())

    def test_captured_dockerhub_tags_resolve_digests_and_ignore_diagnostic_tags(self):
        parsed = probe.parse_launcher_tags(self.captured_tags())
        self.assertEqual(parsed["latest"], "v1.4.4")
        self.assertEqual(
            parsed["latest_digest"],
            "sha256:ad587ffbc52564df61fdde5e66293f9661d7f8df9161ee47ddadedbb006fe540",
        )
        # Pinned v1.4.0, older v1.3.3, and v1.4.4 digests map to their release tags; diagnostic tag is skipped.
        self.assertEqual(
            parsed["digests"]["sha256:26860ff19589e468aedfffd9cdd1dd694375590f1f1a8cb20ca829e05daee7dc"],
            "v1.4.0",
        )
        self.assertEqual(
            parsed["digests"]["sha256:6587b9665e651095887826f7f71582be82e9c656d39f5a1632748b8916f8894d"],
            "v1.3.3",
        )
        self.assertNotIn(
            "sha256:ba6b3e4d7bb44ec0b82dc14775b5927bb3bf532a4b78d8b2aef0aee045e6ac09",
            parsed["digests"],
        )

    def test_release_cache_ttl_error_retention_and_clock_rollback(self):
        tags = self.captured_tags()
        calls = []

        def fetch():
            calls.append(1)
            return tags

        cache = self.state_file.parent / "launcher_release.json"
        t0 = 1800000000
        rel = probe.latest_launcher_release(t0, cache, fetch=fetch)
        self.assertEqual(rel["latest"], "v1.4.4")
        self.assertEqual(rel["error"], "")
        self.assertEqual(len(calls), 1)

        # Within 6h TTL: no second lookup.
        probe.latest_launcher_release(t0 + 3600, cache, fetch=fetch)
        self.assertEqual(len(calls), 1)

        # After 6h TTL, a failed lookup keeps v1.4.4 and records check_error, retrying after 30m.
        def boom():
            raise OSError("Docker Hub unreachable")

        rel_err = probe.latest_launcher_release(t0 + 6 * 3600 + 1, cache, fetch=boom)
        self.assertEqual(rel_err["latest"], "v1.4.4")
        self.assertIn("Docker Hub unreachable", rel_err["error"])

        comp = probe.launcher_component(self.PINNED_IMAGE, rel_err)
        self.assertEqual(comp["name"], "edgelauncher")
        self.assertEqual(comp["version"], "v1.4.0")
        self.assertEqual(comp["latest"], "v1.4.4")
        self.assertTrue(comp["update_available"])
        self.assertIn("Docker Hub unreachable", comp["check_error"])

        # Within 30m retry window: does not hammer Docker Hub; after 30m, recovers cleanly.
        probe.latest_launcher_release(t0 + 6 * 3600 + 600, cache, fetch=fetch)
        self.assertEqual(len(calls), 1)
        recovered = probe.latest_launcher_release(t0 + 6 * 3600 + 1805, cache, fetch=fetch)
        self.assertEqual(len(calls), 2)
        self.assertEqual(recovered["error"], "")

        # Host wall-clock rollback (attempted_ts in the future) refreshes rather than pinning forever.
        probe.latest_launcher_release(t0, cache, fetch=fetch)
        self.assertEqual(len(calls), 3)

    def test_component_variants_and_unrecognized_upstream_shapes(self):
        rel = probe.latest_launcher_release(
            1800000000,
            self.state_file.parent / "launcher_release.json",
            fetch=self.captured_tags,
        )
        # Current latest image: update_available is False.
        cur = probe.launcher_component(self.V144_IMAGE, rel)
        self.assertEqual(cur["version"], "v1.4.4")
        self.assertEqual(cur["latest"], "v1.4.4")
        self.assertFalse(cur["update_available"])

        # Older v1.3.3 digest: resolved from Docker Hub digest map and flagged update_available.
        old = probe.launcher_component("docker.io/" + self.V133_IMAGE, rel)
        self.assertEqual(old["version"], "v1.3.3")
        self.assertTrue(old["update_available"])

        # Offline before first fetch: pinned v1.4.0 and v1.4.4 digests resolve their installed versions cleanly.
        offline = probe.launcher_component(self.PINNED_IMAGE, {})
        self.assertEqual(offline["version"], "v1.4.0")
        self.assertNotIn("latest", offline)
        offline_v144 = probe.launcher_component(self.V144_IMAGE, {})
        self.assertEqual(offline_v144["version"], "v1.4.4")
        self.assertNotIn("latest", offline_v144)

        # v1.4.4 relocates the Go edgecore binary to /opt/edge-node/original/edgecore behind a Python wrapper.
        v144_running = (RUNNING - {"/usr/bin/edgecore"}) | {"/opt/edge-node/original/edgecore"}
        res_v144 = probe.observe({**SETTINGS, "image": self.V144_IMAGE}, running=v144_running,
                                 query=query_recovered, collect_extended=False, state_path=self.state_file)
        self.assertTrue(res_v144["checks"]["core"])
        self.assertTrue(res_v144["ready"])
        self.assertEqual(res_v144["components"][0]["version"], "v1.4.4")

        # Third-party image override is reported without claiming upstream Docker Hub updates.
        custom = probe.launcher_component("ghcr.io/example/custom-edge:1.0", rel)
        self.assertEqual(custom["version"], "1.0")
        self.assertNotIn("latest", custom)

        # Malformed payloads raise ValueError rather than silently returning empty/0.
        for bad in ([], {"results": "bad"}, {"results": [{}]}, {"results": [{"name": "latest"}]}):
            with self.assertRaises(ValueError):
                probe.parse_launcher_tags(bad)

    def test_observe_emits_components_and_check_mode_never_fetches_or_writes(self):
        settings = {**SETTINGS, "image": self.PINNED_IMAGE}
        cache = self.state_file.parent / "launcher_release.json"
        calls = []

        def fetch():
            calls.append(1)
            return self.captured_tags()

        # Check / non-collector run with no cache: reports installed v1.4.0 without fetching or creating files.
        res_ro = probe.observe(settings, running=RUNNING, query=query_recovered, collect_extended=False,
                               state_path=self.state_file, release_fetch=fetch)
        self.assertEqual(calls, [])
        self.assertFalse(cache.exists())
        self.assertEqual(res_ro["components"][0]["version"], "v1.4.0")
        self.assertNotIn("latest", res_ro["components"][0])

        # Collector run populates cache and surfaces update_available=True for v1.4.0 -> v1.4.4.
        res_col = probe.observe(settings, running=RUNNING, query=query_recovered, collect_extended=True,
                                state_path=self.state_file, release_fetch=fetch)
        self.assertEqual(len(calls), 1)
        self.assertTrue(cache.is_file())
        self.assertTrue(res_col["components"][0]["update_available"])
        self.assertEqual(res_col["components"][0]["latest"], "v1.4.4")

        # Subsequent check-mode run reads cached latest without touching the network or mutating the file.
        saved_bytes = cache.read_bytes()
        with patch.dict("os.environ", {"NFLEET_PROBE_MODE": "check"}):
            res_chk = probe.observe(settings, running=RUNNING, query=query_recovered, collect_extended=True,
                                    state_path=self.state_file, release_fetch=lambda: self.fail("must not fetch"))
        self.assertEqual(cache.read_bytes(), saved_bytes)
        self.assertTrue(res_chk["components"][0]["update_available"])


if __name__ == "__main__":
    unittest.main()

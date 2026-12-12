#!/usr/bin/env python3
"""The probe sends an Edge Node's true chain state.

edgecore's answers are the captured ones (fixtures/captured-edgecore-healthy.json, a healthy node,
and captured-edgecore-stalled.json, the two nodes that showed saved peers and heights for 18 and
160 hours). Heights, peer lists and the clock are moved by the tests; no test asks a node or Theta.
"""
from __future__ import annotations

import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

TYPE_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TYPE_DIR / "runtime"))

import probe  # noqa: E402
import staking  # noqa: E402

FIXTURES = Path(__file__).parent / "fixtures"
HEALTHY = json.loads((FIXTURES / "captured-edgecore-healthy.json").read_text())
STALLED = json.loads((FIXTURES / "captured-edgecore-stalled.json").read_text())
MANIFEST = yaml.safe_load((TYPE_DIR / "manifest.yaml").read_text())
READINESS = MANIFEST["telemetry"]["readiness"]

CORE = HEALTHY["edgecore.GetStatus"]["response"]["result"]
PEERS = HEALTHY["edgecore.GetPeers"]["response"]["result"]["peers"]
WALLET = CORE["address"]
HEIGHT = int(CORE["current_height"])
THETA = int(HEALTHY["theta.GetStatus"]["response"]["result"]["latest_finalized_block_height"])
T0 = 1794816000  # 2026-11-16T08:00:00Z
MIN = 60
SETTINGS = {"workers": {"core": True, "anycast": True, "encoder": True, "renderer": True, "lavita": False, "fedml": False},
            "gpu": False}
RUNNING = {"/usr/bin/edgelauncher", "/usr/bin/anycast", "/usr/bin/edgecore", "/usr/bin/edgeencoder", "/usr/bin/edgerenderer"}


def app_state(result, within_startup_grace=False):
    """The state nfleet gives a probe result under this type's readiness rules: the order of
    EvaluateReadiness in nfleet's internal/apptypes/telemetry_readiness.go, for the rules this
    manifest uses (starting_checks, connecting_checks, connecting_metrics with min)."""
    checks, metrics, raw_ready = result["checks"], result["metrics"], result["ready"]
    for name in READINESS["starting_checks"]:
        if (name in checks and not checks[name]) or (name not in checks and not raw_ready):
            return "starting" if within_startup_grace or result["status"] == "starting" else "degraded"
    for name in READINESS["connecting_checks"]:
        if (name in checks and not checks[name]) or (name not in checks and not raw_ready):
            return "connecting"
    if metrics or not raw_ready:
        for name, rule in READINESS["connecting_metrics"].items():
            value = metrics.get(name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or value < rule["min"]:
                return "connecting"
    if not all(checks.values()):
        return "connecting"
    return "ok"


class Unanswered(OSError):
    pass


class ChainStateCase(unittest.TestCase):
    """A node whose workers answer as captured, on a clock the test moves."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        tmp = Path(self._tmp.name)
        cfg = tmp / "mainnet"
        cfg.mkdir()
        self.state_file = tmp / "telemetry_state.json"
        self.state_file.write_text("{}")
        self.now = T0
        self.height = HEIGHT        # edgecore's current_height
        self.peers = list(PEERS)    # edgecore's peer list
        self.theta = None           # Theta's latest finalized height; None: the lookup brought none
        self.down = set()           # RPC methods that give no answer
        self.core_extra = {}
        self.peers_answer = None    # a whole edgecore.GetPeers result, to replace the list
        self._patches = [
            patch.object(probe, "CONFIG", cfg),
            patch.object(probe, "_terminate_encoder_process", lambda proc=None: True),
            # The wallet's coins as the partner RPC sends them, so no test asks the real one.
            patch.object(probe, "_get_account", lambda wallet, timeout: ("3000000000000000000", "0")),
            patch.object(probe.time, "time", lambda: self.now),
            patch.object(probe.staking, "collect", self.collect),
        ]
        for p in self._patches:
            p.start()

    def tearDown(self):
        for p in self._patches:
            p.stop()
        self._tmp.cleanup()

    def collect(self, holder, state, budget):
        figures = dict(staking.EMPTY)
        figures["theta_finalized_height"] = self.theta
        return figures, [], []

    def query(self, port, method):
        if method in self.down:
            raise Unanswered("connection refused")
        if method == "edgecore.GetStatus":
            # As edgecore sends it: the height is a decimal string.
            answer = dict(copy.deepcopy(CORE), current_height=str(self.height), current_time=str(self.now))
            answer.update(self.core_extra)
            return answer
        if method == "edgecore.GetPeers":
            return copy.deepcopy(self.peers_answer) if self.peers_answer is not None else {"peers": list(self.peers)}
        if method == "edgeencoder.GetLocalStatus":
            return {"job_id": "", "status": "available", "block_status": "legitimate", "progress": "0.00"}
        if method == "edgeencoder.GetStatus":
            return {"status": "ok", "encoder_state": "available", "pending_tfuel": 4.471, "recent_jobs": []}
        if method == "edgerenderer.GetStatus":
            return {"address": WALLET, "is_enabled": True, "status": "ok", "current_jobs": [], "past_jobs": [],
                    "pending_balances": [{"token_name": "tfuel", "chain_id": "361", "amount": "250000000000000000"}]}
        raise ValueError(method)

    def probe_at(self, now, collect=True):
        self.now = now
        return probe.observe(SETTINGS, running=RUNNING, query=self.query, collect_extended=collect,
                             state_path=self.state_file)

    def minutes(self, first, last, advance=0):
        """A collector run every minute from T0+first to T0+last; the height moves `advance`
        blocks a minute (9 on a healthy node). Returns the last result."""
        res = None
        for m in range(first, last + 1):
            self.height += advance
            if self.theta is not None:
                self.theta += 9
            res = self.probe_at(T0 + m * MIN)
        return res

    def saved(self):
        return json.loads(self.state_file.read_text())

    def stall(self, node):
        """edgecore answers what the stalled node answered: no peers, and its height."""
        self.peers = STALLED[node]["edgecore.GetPeers"]["result"]["peers"]
        self.height = int(STALLED[node]["edgecore.GetStatus"]["result"]["current_height"])


class HealthyNodeTests(ChainStateCase):
    def test_a_healthy_node_reports_its_own_answers_and_is_ok(self):
        self.theta = THETA
        res = self.probe_at(T0)
        m = res["metrics"]
        self.assertEqual((m["block_height"], m["peer_count"], m["chain_id"]), (HEIGHT, 24, "mainnet"))
        self.assertEqual(m["theta_finalized_height"], THETA)
        self.assertEqual(m["blocks_behind"], 0)  # captured: edgecore 30707314, Theta's finalized 30707314
        self.assertEqual(m["block_height_since"], "2026-11-16T08:00:00Z")
        self.assertIsNone(m["no_peers_since"])
        self.assertNotIn("probe_warning", m)
        self.assertEqual((res["ready"], res["status"], app_state(res)), (True, "ok", "ok"))
        self.assertEqual((res["checks"]["chain_synced"], res["checks"]["chain_progress"]), (True, True))

    def test_the_workers_own_answers_of_the_run_are_sent_beside_the_figures(self):
        self.theta = THETA
        m = self.probe_at(T0)["metrics"]
        # edgecore's and the encoder's own status, unchanged.
        self.assertEqual(m["core_reported"], self.query(17888, "edgecore.GetStatus"))
        self.assertEqual(m["core_reported"]["current_height"], str(HEIGHT))  # the decimal string edgecore sends
        self.assertEqual(m["encoder_local_reported"], self.query(17935, "edgeencoder.GetLocalStatus"))
        # GetStatus of the two workers without their job lists, whose number is under left_out.
        self.assertEqual(m["encoder_reported"], {"status": "ok", "encoder_state": "available", "pending_tfuel": 4.471,
                                                 "left_out": {"recent_jobs": 0}})
        self.assertEqual(m["renderer_reported"], {
            "address": WALLET, "is_enabled": True, "status": "ok",
            "pending_balances": [{"token_name": "tfuel", "chain_id": "361", "amount": "250000000000000000"}],
            "left_out": {"current_jobs": 0, "past_jobs": 0}})
        for name in ("core_reported", "encoder_local_reported", "encoder_reported", "renderer_reported"):
            self.assertEqual(self.metrics_declared()[name]["form"], "payload", name)

    def metrics_declared(self):
        return {m["name"]: m for m in MANIFEST["telemetry"]["metrics"]}

    def test_an_answer_is_this_runs_only_when_the_worker_gave_it_now(self):
        own = probe._own_answer
        answer = {"address": WALLET, "chain_id": "mainnet"}
        self.assertIs(own("core", answer, {}), answer)
        self.assertIs(own("core", answer, {"peers": T0}), answer)   # another answer was the saved one
        self.assertIsNone(own("core", answer, {"core": T0 - 60}))    # a saved answer stands in
        for nothing in ({}, None, [], "ok"):
            self.assertIsNone(own("core", nothing, {}))

    def test_a_node_ahead_of_the_partner_server_is_0_behind(self):
        self.theta = HEIGHT - 1  # the first capture: edgecore 30707314, finalized 36707313
        self.assertEqual(self.probe_at(T0)["metrics"]["blocks_behind"], 0)

    def test_theta_height_not_known_is_unknown_and_changes_no_state(self):
        res = self.minutes(0, 40, advance=9)
        self.assertIsNone(res["metrics"]["blocks_behind"])
        self.assertIsNone(res["metrics"]["theta_finalized_height"])
        self.assertNotIn("chain_synced", res["checks"])
        self.assertNotIn("probe_warning", res["metrics"])
        self.assertEqual((res["ready"], app_state(res)), (True, "ok"))


class SavedAnswersExpireTests(ChainStateCase):
    """Finding of 15-16 Nov 2026: a run that used the saved values saved them again as new, so they
    never ended. They end 15 minutes after the worker last answered itself."""

    def test_saved_answers_end_15_minutes_after_edgecores_last_own_answer(self):
        self.probe_at(T0)
        self.down = {"edgecore.GetStatus", "edgecore.GetPeers"}
        for m in range(1, 16):  # a run every minute; each one uses the saved answers
            res = self.probe_at(T0 + m * MIN)
            self.assertTrue(res["checks"]["core_rpc"], m)
            self.assertEqual((res["metrics"]["block_height"], res["metrics"]["peer_count"]), (HEIGHT, 24), m)
            self.assertEqual((res["ready"], res["status"], app_state(res)), (True, "ok", "ok"), m)
            self.assertNotIn("probe_warning", res["metrics"], m)
            # The saved answer stands in for the checks and the figures; it is not this run's answer.
            self.assertIsNone(res["metrics"]["core_reported"], m)
            self.assertIs(res["metrics"]["core_rpc"], True, m)
            # Not renewed: the saved answers keep the time edgecore gave them.
            saved = self.saved()
            self.assertEqual((saved["answers"]["core"]["ts"], saved["answers"]["peers"]["ts"]), (T0, T0), m)
            self.assertEqual(saved["last_probe"]["ts"], T0, m)

        res = self.probe_at(T0 + 16 * MIN)
        self.assertFalse(res["checks"]["core_rpc"])
        self.assertFalse(res["metrics"]["core_rpc"])
        self.assertIsNone(res["metrics"]["block_height"])      # no height: not the saved one, not 0
        self.assertIsNone(res["metrics"]["peer_count"])
        self.assertIsNone(res["metrics"]["chain_id"])
        self.assertIsNone(res["metrics"]["block_height_since"])
        self.assertEqual((res["ready"], res["status"], app_state(res)), (False, "degraded", "degraded"))
        self.assertEqual(res["metrics"]["probe_warning"], "the edgecore RPC has not answered since 08:00 UTC")
        # It stays so, however many runs follow.
        res = self.minutes(17, 200)
        self.assertFalse(res["checks"]["core_rpc"])
        self.assertIsNone(res["metrics"]["peer_count"])

    def test_the_encoder_and_the_renderer_end_too_and_their_pending_is_held(self):
        res = self.probe_at(T0)
        self.assertEqual(res["metrics"]["pending_tfuelwei"], 4721000000000000000)
        self.down = {"edgeencoder.GetLocalStatus", "edgeencoder.GetStatus", "edgerenderer.GetStatus"}
        res = self.minutes(1, 15)
        self.assertTrue(res["checks"]["encoder_rpc"] and res["checks"]["renderer_rpc"])
        self.assertEqual((res["metrics"]["encoder_pending_tfuel"], res["metrics"]["renderer_pending_tfuelwei"]),
                         (4.471, 250000000000000000))
        self.assertEqual((res["metrics"]["encoder_status"], res["metrics"]["renderer_status"]), ("available", "ok"))
        self.assertEqual(app_state(res), "ok")

        res = self.probe_at(T0 + 16 * MIN)
        self.assertFalse(res["checks"]["encoder_rpc"] or res["checks"]["renderer_rpc"])
        self.assertFalse(res["metrics"]["encoder_rpc"] or res["metrics"]["renderer_rpc"])
        self.assertEqual((res["metrics"]["encoder_status"], res["metrics"]["renderer_status"]), (None, None))
        # No answer is no reading: the last confirmed pending figures are sent, as of when they
        # were confirmed, never 0 (edgenode 1.3.5).
        m = res["metrics"]
        self.assertEqual((m["encoder_pending_tfuel"], m["renderer_pending_tfuelwei"], m["pending_tfuelwei"]),
                         (4.471, 250000000000000000, 4721000000000000000))
        # The as_of and held keys keep the names they had before 1.5.0.
        for name in ("encoder_pending_tfuel", "renderer_pending_tfuel", "pending_tfuel"):
            self.assertEqual((m[name + "_held"], m[name + "_as_of"]), ("missing", probe._utc_text(T0)), name)
        # Neither worker answered in this run: no answer of theirs is sent as this run's.
        self.assertEqual((m["encoder_local_reported"], m["encoder_reported"], m["renderer_reported"]), (None, None, None))
        self.assertEqual(app_state(res), "connecting")
        self.assertEqual(res["metrics"]["probe_warning"],
                         "the edgeencoder RPC has not answered since 08:00 UTC; the edgerenderer RPC has not answered since 08:00 UTC")
        self.assertEqual(res["metrics"]["peer_count"], 24)  # edgecore still answers for itself

    def test_the_wallet_ends_with_the_answers_that_carried_it(self):
        self.probe_at(T0)
        self.down = {"edgecore.GetStatus", "edgecore.GetPeers", "edgerenderer.GetStatus"}
        self.assertEqual(self.minutes(1, 15)["identity"], WALLET.lower())
        res = self.probe_at(T0 + 16 * MIN)
        self.assertEqual(res["identity"], "")  # nfleet keeps the app's identity; the probe invents none
        self.assertFalse(res["checks"]["shared_identity"])

    def test_a_worker_that_answers_again_starts_a_new_15_minutes(self):
        self.probe_at(T0)
        self.down = {"edgecore.GetStatus", "edgecore.GetPeers"}
        self.minutes(1, 10)
        self.down = set()
        self.height += 90
        self.probe_at(T0 + 11 * MIN)
        self.down = {"edgecore.GetStatus", "edgecore.GetPeers"}
        res = self.probe_at(T0 + 26 * MIN)
        self.assertTrue(res["checks"]["core_rpc"])
        self.assertEqual(res["metrics"]["block_height"], HEIGHT + 90)
        self.assertFalse(self.probe_at(T0 + 27 * MIN)["checks"]["core_rpc"])

    def test_the_saved_values_of_edgenode_1_3_2_are_not_used(self):
        # A state file as 1.3.2 left it on a stalled node: last_probe renewed a minute ago.
        state = self.saved()
        state["last_probe"] = {
            "ts": T0 - 60, "wallet": WALLET.lower(), "checks": {"core": True, "core_rpc": True},
            "core_rpc": True, "encoder_rpc": True, "renderer_rpc": True, "block_height": 36625790, "peer_count": 17,
            "chain_id": "mainnet", "core_res": {"address": WALLET, "chain_id": "mainnet", "current_height": "36625790"},
            "encoder_pending_tfuel": 1.5, "renderer_pending_tfuel": 2.5, "renderer_status": "ok"}
        self.state_file.write_text(json.dumps(state))
        self.stall("edgenode-0022")
        res = self.probe_at(T0)
        self.assertEqual((res["metrics"]["block_height"], res["metrics"]["peer_count"]), (0, 0))
        self.down = {"edgecore.GetStatus", "edgecore.GetPeers"}
        self.state_file.write_text(json.dumps(state))
        res = self.probe_at(T0)
        self.assertFalse(res["checks"]["core_rpc"])
        self.assertIsNone(res["metrics"]["block_height"])

    def test_an_answer_that_fails_the_check_ends_the_saved_one(self):
        self.probe_at(T0)
        self.core_extra = {"chain_id": "privatenet"}  # edgecore answers, and the answer is not mainnet
        res = self.probe_at(T0 + MIN)
        self.assertFalse(res["checks"]["core_rpc"])
        self.assertEqual(res["metrics"]["chain_id"], "privatenet")
        self.down = {"edgecore.GetStatus", "edgecore.GetPeers"}
        res = self.probe_at(T0 + 2 * MIN)  # the good answer of two minutes ago does not come back
        self.assertFalse(res["checks"]["core_rpc"])
        self.assertIsNone(res["metrics"]["block_height"])

    def test_a_saved_answer_from_a_clock_that_ran_ahead_is_not_used(self):
        self.probe_at(T0 + 6 * 3600)  # the host booted with its clock six hours ahead
        self.down = {"edgecore.GetStatus", "edgecore.GetPeers"}
        res = self.probe_at(T0)
        self.assertFalse(res["checks"]["core_rpc"])


class StuckNodeTests(ChainStateCase):
    def test_no_peers_is_sent_at_once_and_the_node_is_connecting(self):
        self.theta = THETA
        self.minutes(0, 5, advance=9)
        self.stall("edgenode-0009")  # {"peers": []} and a height that does not move
        self.theta = self.height + 3
        res = self.probe_at(T0 + 6 * MIN)
        m = res["metrics"]
        self.assertEqual(m["peer_count"], 0)  # what edgecore says, not the 24 of a minute ago
        self.assertEqual(m["block_height"], 36697373)
        self.assertEqual(m["no_peers_since"], "2026-11-16T08:06:00Z")
        self.assertEqual((res["ready"], res["status"], app_state(res)), (False, "connecting", "connecting"))
        self.assertEqual(m["probe_warning"], "edgecore has had no peers since 08:06 UTC")
        self.assertTrue(res["checks"]["chain_progress"])

    def test_a_node_stuck_for_more_than_30_minutes_is_degraded_with_a_reason(self):
        self.theta = THETA
        self.minutes(0, 5, advance=9)
        self.stall("edgenode-0009")
        self.theta = self.height
        res = self.minutes(6, 36)  # 30 minutes without peers: still connecting
        self.assertEqual((res["status"], app_state(res)), ("connecting", "connecting"))
        self.assertTrue(res["checks"]["chain_progress"])
        self.assertFalse(res["checks"]["chain_synced"])  # Theta moved on 279 blocks

        res = self.minutes(37, 37)
        self.assertFalse(res["checks"]["chain_progress"])
        self.assertEqual((res["ready"], res["status"], app_state(res)), (False, "degraded", "degraded"))
        self.assertEqual(res["metrics"]["blocks_behind"], 288)
        self.assertEqual(res["metrics"]["block_height_since"], "2026-11-16T08:06:00Z")
        self.assertEqual(res["metrics"]["probe_warning"],
                         "edgecore has had no peers since 08:06 UTC; "
                         "edgecore is 288 blocks behind Theta's latest finalized block 36,697,661; "
                         "edgecore's block height 36,697,373 has not moved since 08:06 UTC")
        # Within the startup grace of a container that was just started, nfleet says STARTING.
        self.assertEqual(app_state(res, within_startup_grace=True), "starting")

        # 18 hours on, as measured on edgenode-0009: the same reason, with its day.
        self.now = T0 + 18 * 3600
        self.assertEqual(probe._since(T0 + 6 * MIN, self.now + 86400), "16 Nov 08:06 UTC")

    def test_peers_and_a_moving_height_end_it(self):
        self.theta = THETA
        self.minutes(0, 5, advance=9)
        self.stall("edgenode-0009")
        self.theta = self.height
        self.minutes(6, 60)
        # Measured: with peers again, a node made up 9,706 blocks within one minute.
        self.peers = list(PEERS[:5])
        self.height = self.theta + 9
        res = self.minutes(61, 61)
        self.assertEqual((res["ready"], res["status"], app_state(res)), (True, "ok", "ok"))
        self.assertEqual((res["metrics"]["peer_count"], res["metrics"]["blocks_behind"]), (5, 0))
        self.assertIsNone(res["metrics"]["no_peers_since"])
        self.assertNotIn("probe_warning", res["metrics"])

    def test_height_0_is_sent_as_0_and_the_node_is_not_ready(self):
        # edgenode-0022: {"current_height": "0"} and {"peers": []} while the probe sent block 36,625,790.
        self.stall("edgenode-0022")
        res = self.probe_at(T0)
        self.assertEqual((res["metrics"]["block_height"], res["metrics"]["peer_count"]), (0, 0))
        self.assertIsNone(res["metrics"]["blocks_behind"])  # Theta's height was not there in this run
        self.assertFalse(res["checks"]["chain_synced"])     # height 0 needs no comparison
        self.assertEqual(app_state(res), "connecting")
        self.assertEqual(res["metrics"]["probe_warning"],
                         "edgecore has had no peers since 08:00 UTC; edgecore reports block height 0")
        self.theta = THETA
        res = self.minutes(1, 31)
        self.assertEqual(res["metrics"]["blocks_behind"], THETA + 31 * 9)
        self.assertEqual(app_state(res), "degraded")
        self.assertEqual(res["metrics"]["probe_warning"],
                         "edgecore has had no peers since 08:00 UTC; edgecore reports block height 0; "
                         "edgecore's block height 0 has not moved since 08:00 UTC")

    def test_behind_with_peers_is_connecting_until_it_has_caught_up(self):
        self.theta = HEIGHT + 100
        res = self.probe_at(T0)
        self.assertEqual((res["metrics"]["blocks_behind"], app_state(res)), (100, "ok"))  # the limit itself is ready
        self.theta = HEIGHT + 500
        res = self.probe_at(T0 + MIN)
        self.assertEqual(res["metrics"]["blocks_behind"], 500)
        self.assertFalse(res["checks"]["chain_synced"])
        self.assertEqual((res["ready"], res["status"], app_state(res)), (False, "connecting", "connecting"))
        self.assertEqual(res["metrics"]["probe_warning"],
                         "edgecore is 500 blocks behind Theta's latest finalized block 30,707,814")
        self.height = self.theta
        res = self.probe_at(T0 + 2 * MIN)
        self.assertEqual((res["metrics"]["blocks_behind"], app_state(res)), (0, "ok"))
        self.assertNotIn("probe_warning", res["metrics"])

    def test_behind_for_more_than_30_minutes_is_degraded_even_while_the_height_moves(self):
        self.theta = HEIGHT + 5000
        res = self.minutes(0, 30, advance=9)  # moving as fast as Theta, never closing the gap
        self.assertEqual(app_state(res), "connecting")
        res = self.minutes(31, 31, advance=9)
        self.assertEqual(app_state(res), "degraded")
        self.assertEqual(res["metrics"]["blocks_behind"], 5000)

    def test_a_behind_node_stays_connecting_while_theta_gives_no_height(self):
        self.theta = HEIGHT + 500
        self.probe_at(T0)
        self.theta = None  # 2 of 150 runs measured: the partner server gave no status
        for m in range(1, 16):
            res = self.probe_at(T0 + m * MIN)
            self.assertIsNone(res["metrics"]["blocks_behind"], m)
            self.assertEqual(app_state(res), "connecting", m)
        self.assertEqual(res["metrics"]["probe_warning"],
                         "edgecore was more than 100 blocks behind Theta when last compared, at 08:00 UTC; "
                         "edgecore's block height 30,707,314 has not moved since 08:00 UTC")
        # After 15 minutes without a comparison it is not known, and an unknown changes nothing.
        self.height += 9
        res = self.probe_at(T0 + 16 * MIN)
        self.assertNotIn("chain_synced", res["checks"])
        self.assertEqual(app_state(res), "ok")

    def test_a_height_that_stands_still_is_degraded_after_30_minutes_without_theta(self):
        self.minutes(0, 5, advance=9)
        res = self.minutes(6, 35)  # peers are there, the height is not moving, Theta's height is not known
        self.assertEqual(app_state(res), "ok")
        res = self.minutes(36, 36)
        self.assertEqual(app_state(res), "degraded")
        self.assertEqual(res["metrics"]["probe_warning"],
                         "edgecore's block height %s has not moved since 08:05 UTC" % format(HEIGHT + 54, ","))

    def test_a_pause_of_theta_itself_is_not_the_nodes_stall(self):
        self.theta = HEIGHT
        res = None
        for m in range(0, 45):  # neither the node nor Theta moves
            res = self.probe_at(T0 + m * MIN)
        self.assertEqual((res["metrics"]["blocks_behind"], app_state(res)), (0, "ok"))
        self.assertNotIn("probe_warning", res["metrics"])

    def test_the_clocks_start_again_after_a_time_the_probe_did_not_watch(self):
        self.stall("edgenode-0009")
        res = self.minutes(0, 40)
        self.assertEqual(app_state(res), "degraded")
        # The container was paused for two hours: the first run after it knows nothing of them.
        res = self.probe_at(T0 + 160 * MIN)
        self.assertEqual(res["metrics"]["no_peers_since"], "2026-11-16T10:40:00Z")
        self.assertEqual(res["metrics"]["block_height_since"], "2026-11-16T10:40:00Z")
        self.assertEqual(app_state(res), "connecting")
        # A restart of a few minutes does not hide a stall that goes on (edgenode-0022 stayed
        # stalled through a recreate).
        res = self.probe_at(T0 + 164 * MIN)
        self.assertEqual(res["metrics"]["no_peers_since"], "2026-11-16T10:40:00Z")

    def test_a_stall_is_not_counted_while_edgecore_gives_no_answer(self):
        self.probe_at(T0)
        self.down = {"edgecore.GetStatus", "edgecore.GetPeers"}
        res = self.minutes(1, 14)
        self.assertTrue(res["checks"]["chain_progress"])
        self.down = set()
        res = self.probe_at(T0 + 15 * MIN)  # the same height as 15 minutes ago: now that is known
        self.assertEqual(res["metrics"]["block_height_since"], "2026-11-16T08:00:00Z")
        self.assertEqual(app_state(res), "ok")


class RpcBlipTests(ChainStateCase):
    def test_a_one_minute_rpc_blip_does_not_change_the_state(self):
        self.theta = THETA
        before = self.minutes(0, 5, advance=9)
        self.assertEqual(app_state(before), "ok")
        self.down = {"edgecore.GetStatus", "edgecore.GetPeers", "edgeencoder.GetLocalStatus",
                     "edgeencoder.GetStatus", "edgerenderer.GetStatus"}
        blip = self.probe_at(T0 + 6 * MIN)
        self.assertEqual((blip["ready"], blip["status"], app_state(blip)), (True, "ok", "ok"))
        self.assertEqual(blip["checks"], before["checks"])
        self.assertEqual(blip["identity"], before["identity"])
        self.assertEqual(blip["events"], [])
        self.assertNotIn("probe_warning", blip["metrics"])  # a warning would turn a HEALTHY app to WARNING
        for name in ("block_height", "peer_count", "chain_id", "pending_tfuelwei", "encoder_status", "renderer_status",
                     "core_rpc", "encoder_rpc", "renderer_rpc", "block_height_since", "no_peers_since"):
            self.assertEqual(blip["metrics"][name], before["metrics"][name], name)
        # The comparison with Theta needs edgecore's own height of this run: not made, not guessed.
        self.assertIsNone(blip["metrics"]["blocks_behind"])

        self.down = set()
        after = self.minutes(7, 7, advance=18)
        self.assertEqual((after["ready"], app_state(after)), (True, "ok"))
        self.assertEqual(after["metrics"]["blocks_behind"], 0)

    def test_a_blip_of_the_peer_list_alone_keeps_the_last_count(self):
        self.probe_at(T0)
        self.down = {"edgecore.GetPeers"}
        res = self.probe_at(T0 + MIN)
        self.assertEqual((res["metrics"]["peer_count"], app_state(res)), (24, "ok"))
        res = self.minutes(2, 16)
        self.assertIsNone(res["metrics"]["peer_count"])
        self.assertEqual(app_state(res), "connecting")
        self.assertEqual(res["metrics"]["probe_warning"], "edgecore.GetPeers has not answered since 08:00 UTC")

    def test_a_blip_on_a_node_without_peers_keeps_it_not_ready(self):
        self.stall("edgenode-0009")
        self.probe_at(T0)
        self.down = {"edgecore.GetStatus", "edgecore.GetPeers"}
        res = self.probe_at(T0 + MIN)
        self.assertEqual((res["metrics"]["peer_count"], app_state(res)), (0, "connecting"))
        self.assertEqual(res["metrics"]["no_peers_since"], "2026-11-16T08:00:00Z")


class UnknownShapeTests(ChainStateCase):
    def test_a_height_in_a_shape_the_probe_does_not_know_is_a_warning_never_0(self):
        for odd in ({"height": "30707314"}, "0x2301a32", "30707314.0", -1, 3.5, True, None, ""):
            with self.subTest(odd=odd):
                self.core_extra = {"current_height": odd}
                res = self.probe_at(self.now + MIN)
                self.assertIsNone(res["metrics"]["block_height"])
                self.assertIsNone(res["metrics"]["blocks_behind"])
                self.assertIn("edgecore.GetStatus: unrecognized current_height " + json.dumps(odd),
                              res["metrics"]["probe_warning"])
                self.assertTrue(res["checks"]["core_rpc"])
        self.assertEqual(probe._block_height("30707314"), 30707314)
        self.assertEqual(probe._block_height(30707314), 30707314)
        self.assertEqual(probe._block_height("0"), 0)

    def test_a_peer_list_in_a_shape_the_probe_does_not_know_is_a_warning_never_0(self):
        self.probe_at(T0)
        for odd in ({"peers": None}, {"peers": 24}, {"peer_count": 24}, {}):
            with self.subTest(odd=odd):
                self.peers_answer = odd
                res = self.probe_at(self.now + MIN)
                self.assertIsNone(res["metrics"]["peer_count"])  # not 0, and not the saved 24: edgecore answered
                self.assertIn("edgecore.GetPeers: unrecognized answer", res["metrics"]["probe_warning"])
                self.assertEqual(app_state(res), "connecting")
                self.assertIsNone(res["metrics"]["no_peers_since"])


class HealthAndCheckModeTests(ChainStateCase):
    def test_docker_health_and_check_mode_look_at_the_local_workers_only(self):
        self.stall("edgenode-0009")
        res = self.minutes(0, 40)
        self.assertEqual(app_state(res), "degraded")
        saved = self.state_file.read_text()
        health = self.probe_at(T0 + 44 * MIN, collect=False)  # past the 180 s of the fast path
        self.assertEqual((health["ready"], health["status"]), (True, "ok"))
        self.assertNotIn("chain_progress", health["checks"])
        self.assertNotIn("chain_synced", health["checks"])
        self.assertEqual(health["metrics"], {"encoder_status": "available", "encoder_job_id": "", "encoder_progress": "0.00"})
        self.assertEqual(self.state_file.read_text(), saved)
        with patch.dict(probe.os.environ, {"NFLEET_PROBE_MODE": "check"}):
            check = self.probe_at(T0 + 44 * MIN)
        self.assertNotIn("chain_progress", check["checks"])
        self.assertEqual(self.state_file.read_text(), saved)

    def test_health_uses_a_saved_answer_for_15_minutes_and_writes_nothing(self):
        self.probe_at(T0)
        saved = self.state_file.read_text()
        self.down = {"edgecore.GetStatus"}
        self.assertTrue(self.probe_at(T0 + 10 * MIN, collect=False)["ready"])
        self.assertFalse(self.probe_at(T0 + 16 * MIN, collect=False)["ready"])
        self.assertEqual(self.state_file.read_text(), saved)


class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.telemetry = MANIFEST["telemetry"]
        self.metrics = {m["name"]: m for m in self.telemetry["metrics"]}

    def test_every_metric_the_collector_sends_is_declared(self):
        case = HealthyNodeTests("test_a_healthy_node_reports_its_own_answers_and_is_ok")
        case.setUp()
        try:
            case.theta = THETA
            sent = set(case.probe_at(T0)["metrics"])
            case.stall("edgenode-0022")
            sent |= set(case.probe_at(T0 + MIN)["metrics"])
        finally:
            case.tearDown()
        self.assertIn("probe_warning", sent)
        # probe_warning is nfleet's own key; a type does not declare it.
        self.assertEqual(sent - set(self.metrics) - {"probe_warning"}, set())
        for name in ("blocks_behind", "theta_finalized_height", "block_height_since", "no_peers_since"):
            self.assertIn(name, sent)

    def test_the_readiness_rules_name_what_the_probe_sends(self):
        self.assertEqual(READINESS["starting_checks"], ["launcher", "core", "core_rpc", "chain_progress"])
        self.assertEqual(READINESS["connecting_checks"], ["anycast", "shared_identity", "chain_synced"])
        self.assertEqual(READINESS["connecting_metrics"], {"peer_count": {"min": 1}})

    def test_the_view_shows_blocks_behind_and_the_lowest_peer_count(self):
        # Across the type's nodes: the fewest peers and the node furthest behind.
        self.assertEqual(self.metrics["peer_count"]["across"], "lowest")
        self.assertEqual(self.metrics["blocks_behind"]["across"], "highest")
        self.assertEqual(self.metrics["blocks_behind"]["label"], "Blocks behind")
        view = self.telemetry["view"]
        # The table with one row per node begins with the two, and so does the headline.
        self.assertEqual(view["columns"][:2], ["peer_count", "blocks_behind"])
        self.assertEqual(view["headline"][:2], ["peer_count", "blocks_behind"])
        chain = next(s for s in view["sections"] if s["id"] == "chain")
        self.assertEqual(chain["figures"], ["blocks_behind", "peer_count", "block_height", "block_height_since"])
        self.assertNotIn("tab", chain)  # on Overview

    def test_the_limits_are_the_ones_the_manifest_states(self):
        self.assertEqual((probe.BRIDGE_SECONDS, probe.BEHIND_BLOCKS, probe.STALL_SECONDS), (900, 100, 1800))


if __name__ == "__main__":
    unittest.main()

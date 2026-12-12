#!/usr/bin/env python3
"""A figure a worker or Theta does not give is sent as its last confirmed value, never as 0
(edgenode 1.3.5): the wallet balances, the encoder's and the renderer's pending TFUEL and their
total. A pending figure that drops to 0 is held until the wallet shows the payout or a day has
passed. Since 1.5.0 each figure is the source's own value: the wallet's coins and the renderer's
pending in wei, the encoder's pending as the number in TFUEL it answers; the <stem>_as_of and
<stem>_held keys keep the names they had before."""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal
import json
import re
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

TYPE_DIR = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures"
sys.path.insert(0, str(TYPE_DIR / "runtime"))

import probe  # noqa: E402

WALLET = "0x2222222222222222222222222222222222222222"
SETTINGS = {
    "workers": {"core": True, "anycast": True, "encoder": True, "renderer": True, "lavita": False, "fedml": False},
    "gpu": False,
}
RUNNING = {"/usr/bin/edgelauncher", "/usr/bin/anycast", "/usr/bin/edgecore", "/usr/bin/edgeencoder", "/usr/bin/edgerenderer"}
CAPTURED = json.loads((FIXTURES / "captured-pending.json").read_text())
HISTORY = json.loads((FIXTURES / "captured-pending-history.json").read_text())["windows"]
T0 = 1794816000  # 2026-11-16T08:00:00Z
MIN, HOUR = 60, 3600
TFUEL = 10 ** 18


def wei(tfuel):
    return int(Decimal(str(tfuel)) * TFUEL)


# The as_of and held keys of a figure that got a new name in 1.5.0 keep the older stem.
STEM = {"node_wallet_tfuelwei": "tfuel_balance", "node_wallet_thetawei": "theta_balance",
        "pending_tfuelwei": "pending_tfuel", "renderer_pending_tfuelwei": "renderer_pending_tfuel"}
# Keys of 1.4.5 that 1.5.0 no longer sends: the figure itself is now the source's value.
GONE = ("tfuel_balance", "theta_balance", "wallet_tfuelwei", "wallet_thetawei", "pending_tfuel",
        "renderer_pending_tfuel", "encoder_pending_reported", "renderer_pending_balances")


def empty_block(height, stamp):
    """A finalized block with its own first transaction only, as theta.GetBlockByHeight gives one
    (captured 9 Dec 2026, block 30892241, cut to what the payout search reads)."""
    return {"chain_id": "mainnet", "height": str(height), "timestamp": str(stamp), "status": 4,
            "hash": "0x" + "%064x" % height,
            "transactions": [{"hash": "0x" + "%064x" % (height + 1), "type": 0, "receipt": None, "balance_changes": None,
                              "raw": {"proposer": {"address": "0x" + "a" * 40}, "outputs": [], "block_height": str(height - 1)}}]}


def ts(text):
    return int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp())


class Node:
    """One edgenode whose workers answer as captured on edgenode-0007 on 16 Nov 2026, with the
    pending figures, the wallet and the clock under the test's control."""

    def __init__(self, test):
        tmp = Path(test._tmp.name)
        (tmp / "mainnet").mkdir(exist_ok=True)
        self.state_file = tmp / "telemetry_state.json"
        self.now = T0
        self.encoder = json.loads(json.dumps(CAPTURED["edgeencoder.GetStatus"]["result"]))
        self.encoder["recent_jobs"] = []
        self.renderer = json.loads(json.dumps(CAPTURED["edgerenderer.GetStatus"]["result"]))
        self.renderer["past_jobs"] = []
        self.down = set()             # RPC methods that give no answer
        self.holds = []               # the pending_hold_* events of every run so far
        self.coins = ("5420000000000000000", "0")  # what theta.GetAccount sends; None: no answer
        self.height = None            # the chain's height the probe keeps with a wallet reading; None: not known
        self.blocks = {}              # height -> theta.GetBlockByHeight's result, or an Exception
        self.blocks_asked = []        # (now, height) of every block the payout search asked for
        self.blocks_down = False      # Theta gives no block at all
        self.payouts = []             # the payout events of every run so far
        for p in (patch.object(probe, "CONFIG", tmp / "mainnet"),
                  patch.object(probe, "_terminate_encoder_process", lambda proc=None: True),
                  patch.object(probe, "_get_account", self.account),
                  patch.object(probe, "_chain_height", lambda metrics: self.height),
                  patch.object(probe, "_payout_block", self.block),
                  patch.object(probe.time, "time", lambda: self.now),
                  patch.object(probe.staking, "collect", lambda wallet, state, budget: ({}, [], []))):
            p.start()
            test.addCleanup(p.stop)

    def account(self, wallet, timeout):
        if self.coins is None:
            raise OSError("no answer within 3 s")
        if isinstance(self.coins, Exception):
            raise self.coins
        return self.coins

    def block(self, height):
        """A block for the payout search: the one the test gave for that height, else a finalized
        block that pays nobody."""
        self.blocks_asked.append((self.now, height))
        if self.blocks_down:
            raise probe.payouts.Later("no answer within 3 s")
        block = self.blocks.get(height, empty_block(height, self.now))
        if isinstance(block, Exception):
            raise block
        return json.loads(json.dumps(block))

    def query(self, port, method):
        if method in self.down:
            raise OSError("timed out")
        if method == "edgecore.GetStatus":
            return {"address": WALLET, "chain_id": "mainnet", "current_height": "36707368"}
        if method == "edgecore.GetPeers":
            return {"peers": ["0x%040d" % i for i in range(24)]}
        if method == "edgeencoder.GetLocalStatus":
            return {"job_id": "", "status": "available", "block_status": "legitimate", "progress": "0.00"}
        if method == "edgeencoder.GetStatus":
            return json.loads(json.dumps(self.encoder))
        if method == "edgerenderer.GetStatus":
            return json.loads(json.dumps(self.renderer))
        raise ValueError(method)

    def set_pending(self, encoder=None, renderer=None):
        """Pending as the workers send it: encoder TFUEL as a JSON number, renderer wei; a value of
        0 for the renderer is the empty list it then sends."""
        if encoder is not None:
            self.encoder["pending_tfuel"] = encoder
        if renderer is not None:
            self.renderer["pending_balances"] = [] if renderer == 0 else [
                {"token_name": "tfuel", "chain_id": "361", "amount": str(renderer), "token_address": None}]

    def probe_at(self, now):
        self.now = now
        res = probe.observe(SETTINGS, running=RUNNING, query=self.query, collect_extended=True,
                            state_path=self.state_file)
        self.holds.extend(e for e in res["events"] if e["type"].startswith("pending_hold_"))
        self.payouts.extend(e for e in res["events"] if e["type"] == "payout")
        self.result = res
        return res["metrics"]


class Base(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.node = Node(self)

    def assertCurrent(self, m, name, value):
        # Sent on every run, empty when current: nfleet-node repeats a key a run leaves out.
        stem = STEM.get(name, name)
        self.assertEqual((m[name], m[stem + "_as_of"], m[stem + "_held"]), (value, None, ""), name)
        self.assertIs(type(m[name]), type(value), name)

    def assertHeld(self, m, name, value, since, why):
        stem = STEM.get(name, name)
        self.assertEqual((m[name], m.get(stem + "_as_of"), m.get(stem + "_held")),
                         (value, probe._utc_text(since), why), name)
        self.assertIs(type(m[name]), type(value), name)


class CapturedShapeTests(Base):
    def test_the_captured_answers_are_read_as_they_are_sent(self):
        m = self.node.probe_at(T0)
        # edgeencoder sends TFUEL as a JSON number: 16.855 is 16.855 TFUEL, whatever its size.
        self.assertCurrent(m, "encoder_pending_tfuel", 16.855)
        # edgerenderer sends a list of amounts in wei: the figure is their sum, the list is beside it.
        self.assertCurrent(m, "renderer_pending_tfuelwei", 2757000000000000000)
        self.assertEqual(m["renderer_pending_reported"], CAPTURED["edgerenderer.GetStatus"]["result"]["pending_balances"])
        self.assertCurrent(m, "pending_tfuelwei", 19612000000000000000)
        # theta.GetAccount sends the coins in wei: they are the figures.
        self.assertCurrent(m, "node_wallet_tfuelwei", 5420000000000000000)
        self.assertCurrent(m, "node_wallet_thetawei", 0)
        self.assertEqual([k for k in GONE if k in m], [])
        self.assertNotIn("probe_warning", m)

    def test_no_unit_is_guessed_from_the_size(self):
        self.assertFalse(hasattr(probe, "_parse_amount_tfuel"))
        self.node.set_pending(encoder=2000000000000)
        self.assertEqual(self.node.probe_at(T0)["encoder_pending_tfuel"], 2000000000000.0)
        reading, _ = probe._encoder_pending_reading({"pending_tfuel": 16.991})
        self.assertEqual(reading, {"wei": 16991000000000000000, "native": "16.991"})

    def test_native_wallet_amounts_are_kept_exactly(self):
        self.node.coins = ("676676123456789012345678", "1000000000000000001")
        m = self.node.probe_at(T0)
        self.assertCurrent(m, "node_wallet_tfuelwei", 676676123456789012345678)
        self.assertCurrent(m, "node_wallet_thetawei", 1000000000000000001)
        # Every digit is in the line the probe prints: a JSON number, not a float and not a text.
        self.assertIn('"node_wallet_tfuelwei": 676676123456789012345678,', json.dumps(self.node.result, sort_keys=True))


class FigureShapeTests(Base):
    """How a figure and its two keys are put into the line (1.5.0): the figure under its new
    name, <stem>_as_of and <stem>_held under the name it had before."""

    def test_a_figure_keeps_the_as_of_and_held_keys_of_its_older_name(self):
        m = {}
        probe._put_figure(m, "node_wallet_tfuelwei", 5420000000000000000, "", T0, "tfuel_balance")
        self.assertEqual(m, {"node_wallet_tfuelwei": 5420000000000000000, "tfuel_balance_as_of": None, "tfuel_balance_held": ""})
        m = {}
        probe._put_figure(m, "node_wallet_tfuelwei", 5420000000000000000, "missing", T0, "tfuel_balance")
        self.assertEqual(m, {"node_wallet_tfuelwei": 5420000000000000000, "tfuel_balance_as_of": "2026-11-16T08:00:00Z",
                             "tfuel_balance_held": "missing"})
        # No figure at all: no time it is as of, and the reason it is missing.
        m = {}
        probe._put_figure(m, "pending_tfuelwei", None, "missing", None, "pending_tfuel")
        self.assertEqual(m, {"pending_tfuelwei": None, "pending_tfuel_as_of": None, "pending_tfuel_held": "missing"})
        # A figure that kept its name builds the two keys from it, as before.
        m = {}
        probe._put_figure(m, "encoder_pending_tfuel", 16.855, "zero unconfirmed", T0)
        self.assertEqual(m, {"encoder_pending_tfuel": 16.855, "encoder_pending_tfuel_as_of": "2026-11-16T08:00:00Z",
                             "encoder_pending_tfuel_held": "zero unconfirmed"})

    def test_each_workers_pending_is_sent_under_one_name_and_the_manifest_declares_it(self):
        self.assertEqual(probe.PENDING_FIGURE, {"encoder": "encoder_pending_tfuel", "renderer": "renderer_pending_tfuelwei"})
        import yaml
        metrics = {m["name"]: m for m in yaml.safe_load((TYPE_DIR / "manifest.yaml").read_text())["telemetry"]["metrics"]}
        for part, name in probe.PENDING_FIGURE.items():
            self.assertEqual(metrics[name]["as_of"], part + "_pending_tfuel_as_of", name)
            self.assertEqual(metrics[name]["part_of"], "pending_tfuelwei", name)
            self.assertIn(part + "_pending_tfuel_held", metrics)
        # The encoder's is the number in TFUEL it answers; the renderer's wei.
        self.assertNotIn("scale", metrics["encoder_pending_tfuel"])
        self.assertEqual(metrics["renderer_pending_tfuelwei"]["scale"], 18)
        m = self.node.probe_at(T0)
        self.assertEqual({k for k in m if "pending" in k and k not in metrics}, set())

    def test_what_a_worker_answered_is_given_back_as_the_json_value_it_was(self):
        r = probe._reported
        self.assertEqual(r({"native": "16.855"}, (int, float)), 16.855)
        self.assertIs(type(r({"native": "0"}, (int, float))), int)
        self.assertEqual(r({"native": "2000000000000"}, (int, float)), 2000000000000)
        balances = CAPTURED["edgerenderer.GetStatus"]["result"]["pending_balances"]
        self.assertEqual(r({"native": json.dumps(balances, separators=(",", ":"))}, list), balances)
        self.assertEqual(r({"native": "[]"}, list), [])
        # Not of the kind asked for, not JSON, or no answer kept: None, never a guess.
        for fig, kind in (({"native": "[]"}, (int, float)), ({"native": "16.855"}, list), ({"native": "true"}, (int, float)),
                          ({"native": '"16.855"'}, (int, float)), ({"native": "16,855"}, (int, float)), ({"native": None}, list),
                          ({"native": 16.855}, (int, float)), ({"wei": 1}, list), (None, list)):
            self.assertIsNone(r(fig, kind), fig)

    def test_the_wallets_coins_are_the_figures_as_whole_wei(self):
        cached = {"wallet": WALLET.lower(), "fetched_at": T0, "tfuelwei": "676676123456789012345678", "thetawei": "1000000000000000001"}
        self.assertEqual(probe._wallet_figures(cached, "", "read 08:00 UTC"), {
            "balance_lookup": "read 08:00 UTC",
            "node_wallet_tfuelwei": 676676123456789012345678, "tfuel_balance_as_of": None, "tfuel_balance_held": "",
            "node_wallet_thetawei": 1000000000000000001, "theta_balance_as_of": None, "theta_balance_held": ""})
        self.assertEqual(probe._wallet_figures(cached, "missing", "lookup failed"), {
            "balance_lookup": "lookup failed",
            "node_wallet_tfuelwei": 676676123456789012345678, "tfuel_balance_as_of": "2026-11-16T08:00:00Z", "tfuel_balance_held": "missing",
            "node_wallet_thetawei": 1000000000000000001, "theta_balance_as_of": "2026-11-16T08:00:00Z", "theta_balance_held": "missing"})
        none = {"balance_lookup": None,
                "node_wallet_tfuelwei": None, "tfuel_balance_as_of": None, "tfuel_balance_held": "missing",
                "node_wallet_thetawei": None, "theta_balance_as_of": None, "theta_balance_held": "missing"}
        self.assertEqual(probe._wallet_figures(None, "missing", None), none)
        self.assertEqual(probe._no_wallet_figures(), none)

    def test_a_ledger_of_1_4_5_is_held_as_this_versions_figures(self):
        # What 1.4.5 kept: the wallet's coins as Theta's texts, each pending figure in wei with the
        # worker's answer as JSON text. Theta and both workers' GetStatus give no answer.
        balances = CAPTURED["edgerenderer.GetStatus"]["result"]["pending_balances"]
        self.node.state_file.write_text(json.dumps({
            "chain_cache": {"wallet": "0x" + WALLET.lower()[2:], "fetched_at": T0 - 120, "tfuelwei": "5420000000000000000", "thetawei": "0"},
            "pending": {"encoder": {"wei": 16855000000000000000, "native": "16.855", "ts": T0 - 60},
                        "renderer": {"wei": 2757000000000000000, "native": json.dumps(balances, separators=(",", ":")), "ts": T0 - 60}}}))
        self.node.coins = None
        self.node.down = {"edgeencoder.GetStatus", "edgerenderer.GetStatus"}
        m = self.node.probe_at(T0)
        self.assertHeld(m, "node_wallet_tfuelwei", 5420000000000000000, T0 - 120, "missing")
        self.assertHeld(m, "node_wallet_thetawei", 0, T0 - 120, "missing")
        self.assertHeld(m, "encoder_pending_tfuel", 16.855, T0 - 60, "missing")
        self.assertHeld(m, "renderer_pending_tfuelwei", 2757000000000000000, T0 - 60, "missing")
        self.assertEqual(m["renderer_pending_reported"], balances)
        self.assertHeld(m, "pending_tfuelwei", 19612000000000000000, T0 - 60, "missing")
        self.assertEqual([k for k in GONE if k in m], [])

    def test_a_pending_figure_of_a_ledger_that_kept_no_answer_is_the_wei_it_kept(self):
        self.node.state_file.write_text(json.dumps({
            "pending": {"encoder": {"wei": 16855000000000000000, "ts": T0 - 60},
                        "renderer": {"wei": 2757000000000000000, "ts": T0 - 60}}}))
        self.node.down = {"edgeencoder.GetStatus", "edgerenderer.GetStatus"}
        m = self.node.probe_at(T0)
        # The encoder's figure is in TFUEL: the wei the ledger kept, as TFUEL. No list beside the renderer's.
        self.assertHeld(m, "encoder_pending_tfuel", 16.855, T0 - 60, "missing")
        self.assertHeld(m, "renderer_pending_tfuelwei", 2757000000000000000, T0 - 60, "missing")
        self.assertIsNone(m["renderer_pending_reported"])


class WalletTests(Base):
    def test_a_wallet_the_rpc_does_not_give_is_held_from_its_last_confirmation(self):
        self.node.probe_at(T0)
        self.node.coins = None
        m = self.node.probe_at(T0 + 2 * MIN)
        self.assertHeld(m, "node_wallet_tfuelwei", 5420000000000000000, T0, "missing")
        self.assertHeld(m, "node_wallet_thetawei", 0, T0, "missing")
        # A missed call is shown on the balance tiles, not as a warning (1.3.11).
        self.assertNotIn("probe_warning", m)
        self.assertEqual(m["balance_lookup"], "lookup failed at 08:02 UTC (no answer within 3 s); balance as of 08:00 UTC")
        # Still held, from the same time; the next run asks again.
        self.assertHeld(self.node.probe_at(T0 + 3 * MIN), "node_wallet_tfuelwei", 5420000000000000000, T0, "missing")
        self.node.coins = ("6420000000000000000", "0")
        m = self.node.probe_at(T0 + 4 * MIN)
        self.assertCurrent(m, "node_wallet_tfuelwei", 6420000000000000000)
        self.assertEqual(m["balance_lookup"], "read 08:04 UTC")
        # Between reads (at most once a minute) it says when the balance was read.
        self.assertEqual(self.node.probe_at(T0 + 4 * MIN + 30)["balance_lookup"], "read 08:04 UTC")

    def test_a_wallet_never_confirmed_has_no_figure(self):
        self.node.coins = None
        m = self.node.probe_at(T0)
        for name in ("node_wallet_tfuelwei", "node_wallet_thetawei"):
            self.assertEqual((m[name], m[STEM[name] + "_as_of"], m[STEM[name] + "_held"]), (None, None, "missing"), name)
        self.assertNotIn("probe_warning", m)
        self.assertEqual(m["balance_lookup"], "lookup failed at 08:00 UTC (no answer within 3 s); never read")

    def test_coins_in_a_shape_the_probe_does_not_know_are_a_warning_never_0(self):
        self.node.probe_at(T0)
        for coins in ({"tfuelwei": 5.42, "thetawei": "0"}, {"thetawei": "0"}, None):
            payload = {"jsonrpc": "2.0", "id": 1, "result": {"coins": coins}}
            with self.subTest(coins=coins), patch.object(probe.urllib.request, "urlopen", fake_urlopen(payload)):
                with self.assertRaises(ValueError) as err:
                    probe.REAL_GET_ACCOUNT(WALLET, 1)
                self.assertIn("unrecognized coins", str(err.exception))
        self.node.coins = ValueError("unrecognized coins {\"thetawei\": \"0\"}")
        m = self.node.probe_at(T0 + 2 * MIN)
        self.assertHeld(m, "node_wallet_tfuelwei", 5420000000000000000, T0, "missing")
        self.assertIn("unrecognized coins", m["probe_warning"])
        # The warning names the figures in words and says from when they are held.
        self.assertIn("the node wallet's balances held from 08:00 UTC: the Theta partner RPC: unrecognized coins", m["probe_warning"])

    def test_a_refusal_or_an_error_page_is_a_failed_lookup_not_a_warning(self):
        payload = {"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "rate limited"}}
        with patch.object(probe.urllib.request, "urlopen", fake_urlopen(payload)):
            with self.assertRaises(probe.staking.Retry):
                probe.REAL_GET_ACCOUNT(WALLET, 1)
        for exc, kind in ((json.JSONDecodeError("Expecting value", "<html>", 0), "failed"),
                          (probe.staking.Retry("theta.GetAccount: rate limited"), "failed"),
                          (OSError("HTTP Error 403: Forbidden"), "failed"),
                          (ValueError("unrecognized coins null"), "unrecognized"),
                          (KeyError("coins"), "unrecognized")):
            self.node.coins = exc
            self.assertEqual(probe._account_answer(WALLET, 1)[0], kind, exc)
        self.node.coins = ("5420000000000000000", "0")
        self.node.probe_at(T0)
        self.node.coins = probe.staking.Retry("theta.GetAccount: rate limited")
        m = self.node.probe_at(T0 + MIN)
        self.assertNotIn("probe_warning", m)
        self.assertHeld(m, "node_wallet_tfuelwei", 5420000000000000000, T0, "missing")

    def test_theta_silent_for_fifteen_minutes_is_one_steady_warning(self):
        # Simulated Theta outage: every call to Theta times out for hours
        # and their nodes recorded no job. The staking status gives no answer either in this
        # harness (staking.collect sends no theta_finalized_height).
        self.node.probe_at(T0)
        self.node.coins = OSError("<urlopen error timed out>")
        for minute in range(1, 15):
            self.assertNotIn("probe_warning", self.node.probe_at(T0 + minute * MIN), minute)
        silent = "Theta's servers have not answered since 08:00 UTC: <urlopen error timed out>"
        for minute in range(15, 91):  # every minute, as the collector runs
            m = self.node.probe_at(T0 + minute * MIN)
            parts = m.get("probe_warning", "").split("; ")
            # The same warning on every run (edgecore's height standing still in this harness
            # is the chain watch's own warning); the missed balance itself is none.
            self.assertEqual(silent in parts, minute >= 16, minute)
            self.assertFalse([w for w in parts if "balance" in w], minute)
            self.assertHeld(m, "node_wallet_tfuelwei", 5420000000000000000, T0, "missing")
        self.node.coins = ("5420000000000000000", "0")
        m = self.node.probe_at(T0 + 91 * MIN)
        self.assertNotIn("Theta's servers", m.get("probe_warning", ""))
        self.assertCurrent(m, "node_wallet_tfuelwei", 5420000000000000000)

    def test_a_status_that_answers_means_theta_answers(self):
        self.node.probe_at(T0)
        self.node.coins = OSError("timed out")
        with patch.object(probe.staking, "collect", lambda wallet, state, budget: ({"theta_finalized_height": 36707368}, [], [])):
            for minute in range(1, 30):
                m = self.node.probe_at(T0 + minute * MIN)
        self.assertNotIn("probe_warning", m)

    def test_runs_that_were_not_observed_start_the_silence_clock_again(self):
        self.node.probe_at(T0)
        self.node.coins = OSError("timed out")
        for minute in range(1, 11):
            self.node.probe_at(T0 + minute * MIN)
        # The container was paused for an hour: what happened meanwhile was not observed.
        for minute in range(70, 84):
            m = self.node.probe_at(T0 + minute * MIN)
        self.assertNotIn("probe_warning", m)
        m = self.node.probe_at(T0 + 85 * MIN)
        self.assertIn("Theta's servers have not answered since 08:00 UTC: timed out", m["probe_warning"].split("; "))

    def test_an_account_the_chain_has_never_seen_holds_nothing(self):
        payload = {"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "Account with address 0x... is not found"}}
        with patch.object(probe.urllib.request, "urlopen", fake_urlopen(payload)):
            self.assertEqual(probe.REAL_GET_ACCOUNT(WALLET, 1), ("0", "0"))

    def test_a_cache_from_a_clock_ahead_of_now_is_not_reused(self):
        self.node.state_file.write_text(json.dumps({"chain_cache": {
            "wallet": "0x" + WALLET.lower()[2:], "fetched_at": T0 + HOUR, "tfuelwei": "1", "thetawei": "0"}}))
        self.assertCurrent(self.node.probe_at(T0), "node_wallet_tfuelwei", 5420000000000000000)


class _Response:
    def __init__(self, payload):
        self.data = json.dumps(payload).encode()

    def read(self, n):
        return self.data

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def fake_urlopen(payload):
    return lambda req, timeout: _Response(payload)


probe.REAL_GET_ACCOUNT = probe._get_account


class MissingPendingTests(Base):
    def test_an_encoder_that_does_not_answer_sends_its_last_confirmed_pending(self):
        self.node.probe_at(T0)
        self.node.down = {"edgeencoder.GetStatus"}
        m = self.node.probe_at(T0 + 20 * MIN)  # well past the 15 minutes a saved answer once stood
        # Held: the number the encoder answered when the figure was confirmed; this run has no answer.
        self.assertHeld(m, "encoder_pending_tfuel", 16.855, T0, "missing")
        self.assertIsNone(m["encoder_reported"])
        self.assertHeld(m, "pending_tfuelwei", 19612000000000000000, T0, "missing")
        self.assertNotIn("probe_warning", m)  # a held figure does not turn a HEALTHY node WARNING

    def test_a_renderer_that_does_not_answer_sends_its_last_confirmed_pending(self):
        self.node.probe_at(T0)
        self.node.down = {"edgerenderer.GetStatus"}
        # Within 15 minutes the renderer's saved answer stands in for its checks; it is no reading.
        m = self.node.probe_at(T0 + 5 * MIN)
        self.assertHeld(m, "renderer_pending_tfuelwei", 2757000000000000000, T0, "missing")
        # The list beside a held figure is the one it was confirmed with; the saved answer
        # standing in is not this run's, so the renderer's answer of the run is empty.
        self.assertEqual(m["renderer_pending_reported"], CAPTURED["edgerenderer.GetStatus"]["result"]["pending_balances"])
        self.assertIsNone(m["renderer_reported"])
        self.assertIs(m["renderer_rpc"], True)
        m = self.node.probe_at(T0 + 30 * MIN)
        self.assertHeld(m, "renderer_pending_tfuelwei", 2757000000000000000, T0, "missing")
        self.assertHeld(m, "pending_tfuelwei", 19612000000000000000, T0, "missing")
        self.assertIsNone(m["renderer_reported"])
        self.assertIs(m["renderer_rpc"], False)

    def test_pending_in_a_shape_the_probe_does_not_know_is_a_warning_and_held(self):
        self.node.probe_at(T0)
        for value, words in (("16.855", 'unrecognized pending_tfuel "16.855"'), (None, "unrecognized pending_tfuel null"),
                             (True, "unrecognized pending_tfuel true"), (-1, "unrecognized pending_tfuel -1")):
            with self.subTest(value=value):
                self.node.encoder["pending_tfuel"] = value
                m = self.node.probe_at(T0 + MIN)
                self.assertHeld(m, "encoder_pending_tfuel", 16.855, T0, "missing")
                self.assertIn("edgeencoder.GetStatus: " + words, m["probe_warning"])
        del self.node.encoder["pending_tfuel"]
        m = self.node.probe_at(T0 + 2 * MIN)
        self.assertHeld(m, "encoder_pending_tfuel", 16.855, T0, "missing")
        self.assertIn("edgeencoder.GetStatus sent no pending_tfuel", m["probe_warning"])

    def test_renderer_balances_in_a_shape_the_probe_does_not_know_are_a_warning_and_held(self):
        self.node.probe_at(T0)
        for balances in (None, {"amount": "1"}, [{"token_name": "tfuel", "amount": 0.5}], [{"amount": "1"}], ["1"]):
            with self.subTest(balances=balances):
                self.node.renderer["pending_balances"] = balances
                m = self.node.probe_at(T0 + MIN)
                self.assertHeld(m, "renderer_pending_tfuelwei", 2757000000000000000, T0, "missing")
                self.assertIn("edgerenderer.GetStatus: unrecognized pending", m["probe_warning"])
                # The answer the probe could not read is sent as the renderer gave it.
                self.assertEqual(m["renderer_reported"]["pending_balances"], balances)
        self.node.renderer.pop("pending_balances")
        self.assertHeld(self.node.probe_at(T0 + 2 * MIN), "renderer_pending_tfuelwei", 2757000000000000000, T0, "missing")

    def test_another_token_is_named_and_not_counted_as_tfuel(self):
        self.node.renderer["pending_balances"].append({"token_name": "tdrop", "chain_id": "361", "amount": "5", "token_address": "0xabc"})
        m = self.node.probe_at(T0)
        self.assertCurrent(m, "renderer_pending_tfuelwei", 2757000000000000000)
        self.assertIn("renderer pending balance in tdrop is not counted as TFUEL", m["probe_warning"])
        # The other token's amount is still in the list sent beside the figure.
        self.assertEqual(m["renderer_pending_reported"], self.node.renderer["pending_balances"])

    def test_a_worker_with_no_figure_ever_makes_the_total_unknown_not_0(self):
        self.node.down = {"edgeencoder.GetStatus"}
        m = self.node.probe_at(T0)
        self.assertIsNone(m["encoder_pending_tfuel"])
        self.assertIsNone(m["pending_tfuelwei"])
        self.assertEqual((m["pending_tfuel_as_of"], m["pending_tfuel_held"]), (None, "missing"))
        self.assertCurrent(m, "renderer_pending_tfuelwei", 2757000000000000000)


class ZeroTests(Base):
    def test_a_0_the_wallet_does_not_confirm_is_held_for_a_day_then_taken(self):
        self.node.probe_at(T0)
        self.node.set_pending(renderer=0)
        m = self.node.probe_at(T0 + MIN)
        self.assertHeld(m, "renderer_pending_tfuelwei", 2757000000000000000, T0, "zero unconfirmed")
        self.assertHeld(m, "pending_tfuelwei", 19612000000000000000, T0, "zero unconfirmed")
        # Beside the held figure is the list it was confirmed with; the run's own answer has the empty one.
        self.assertEqual(m["renderer_pending_reported"], CAPTURED["edgerenderer.GetStatus"]["result"]["pending_balances"])
        self.assertEqual(m["renderer_reported"]["pending_balances"], [])
        self.assertNotIn("probe_warning", m)
        self.assertHeld(self.node.probe_at(T0 + MIN + probe.ZERO_HOLD_SECONDS - 1), "renderer_pending_tfuelwei", 2757000000000000000, T0, "zero unconfirmed")
        m = self.node.probe_at(T0 + MIN + probe.ZERO_HOLD_SECONDS)
        self.assertCurrent(m, "renderer_pending_tfuelwei", 0)
        self.assertEqual(m["renderer_pending_reported"], [])
        self.assertCurrent(m, "pending_tfuelwei", 16855000000000000000)

    def test_a_0_that_comes_back_to_a_positive_figure_ends_the_hold(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.assertHeld(self.node.probe_at(T0 + MIN), "encoder_pending_tfuel", 16.855, T0, "zero unconfirmed")
        self.node.set_pending(encoder=16.9)
        self.assertCurrent(self.node.probe_at(T0 + 2 * MIN), "encoder_pending_tfuel", 16.9)
        self.assertNotIn("zero_since", json.loads(self.node.state_file.read_text())["pending"]["encoder"])

    def test_a_0_from_0_or_a_first_reading_of_0_is_current(self):
        self.node.set_pending(encoder=0, renderer=0)
        m = self.node.probe_at(T0)
        self.assertCurrent(m, "encoder_pending_tfuel", 0)
        self.assertCurrent(m, "renderer_pending_tfuelwei", 0)
        self.assertCurrent(self.node.probe_at(T0 + MIN), "pending_tfuelwei", 0)

    def test_the_wallet_rising_by_the_held_amount_confirms_the_0(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        # 47 minutes later the wallet shows the payout, to the 3 decimals the encoder reports.
        self.node.coins = (str(5420000000000000000 + wei(16.855)), "0")
        m = self.node.probe_at(T0 + 48 * MIN)
        self.assertCurrent(m, "encoder_pending_tfuel", 0)
        self.assertCurrent(m, "node_wallet_tfuelwei", 22275000000000000000)

    def test_a_rise_smaller_than_the_held_amount_confirms_nothing(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.coins = (str(5420000000000000000 + wei(10)), "0")
        self.assertHeld(self.node.probe_at(T0 + 2 * MIN), "encoder_pending_tfuel", 16.855, T0, "zero unconfirmed")

    def test_a_rise_pays_the_worker_whose_pending_it_equals_and_no_other(self):
        # Until 1.3.15 one rise had to cover every part held at 0 together; since 1.4.0 a part is
        # paid only by a rise of its own amount (payouts.py).
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0, renderer=0)
        self.node.coins = (str(5420000000000000000 + wei(16.855)), "0")  # the encoder's payout only
        m = self.node.probe_at(T0 + 2 * MIN)
        self.assertCurrent(m, "encoder_pending_tfuel", 0)
        self.assertHeld(m, "renderer_pending_tfuelwei", 2757000000000000000, T0, "zero unconfirmed")
        self.node.set_pending(renderer=wei(2.757))
        self.assertCurrent(self.node.probe_at(T0 + 3 * MIN), "renderer_pending_tfuelwei", 2757000000000000000)
        self.assertEqual([e["fields"]["payout_worker"] for e in self.node.payouts], ["encoder"])

    def test_a_rise_confirms_one_payout_only(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.coins = (str(5420000000000000000 + wei(16.855)), "0")
        self.assertCurrent(self.node.probe_at(T0 + 2 * MIN), "encoder_pending_tfuel", 0)
        # A renderer dip 10 minutes later is not confirmed by the encoder's payout.
        self.node.set_pending(renderer=0)
        self.assertHeld(self.node.probe_at(T0 + 12 * MIN), "renderer_pending_tfuelwei", 2757000000000000000, T0 + 2 * MIN, "zero unconfirmed")

    def test_a_0_without_any_wallet_figure_is_held(self):
        self.node.coins = None
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.assertHeld(self.node.probe_at(T0 + 2 * MIN), "encoder_pending_tfuel", 16.855, T0, "zero unconfirmed")

    def test_a_reading_that_is_missing_during_a_hold_keeps_the_hold(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        self.node.down = {"edgeencoder.GetStatus"}
        self.assertHeld(self.node.probe_at(T0 + 2 * MIN), "encoder_pending_tfuel", 16.855, T0, "missing")
        self.node.down = set()
        # The 0 is still timed from its first reading.
        self.assertCurrent(self.node.probe_at(T0 + MIN + probe.ZERO_HOLD_SECONDS), "encoder_pending_tfuel", 0)


class HoldEventTests(Base):
    """A hold at 0 sends pending_hold_started with the worker's answer as it was sent, and
    pending_hold_ended with how it ended, so the next dip records what Theta sends during one."""

    def outcomes(self):
        return [(e["type"], e["native"]["worker"], e["fields"]["hold_outcome"]) for e in self.node.holds]

    def test_a_dip_that_comes_back_sends_one_start_and_one_end(self):
        self.node.probe_at(T0)
        self.node.set_pending(renderer=0)
        for i in range(1, 5):
            self.node.probe_at(T0 + i * MIN)
        self.node.down = {"edgerenderer.GetStatus"}
        self.node.probe_at(T0 + 5 * MIN)  # no answer during the hold: no event
        self.node.down = set()
        self.node.set_pending(renderer=wei(2.757))
        self.node.probe_at(T0 + 6 * MIN + 30)
        self.assertEqual(self.outcomes(), [("pending_hold_started", "renderer", "held"),
                                           ("pending_hold_ended", "renderer", "came back")])
        start, end = self.node.holds
        self.assertEqual(start["fields"]["hold_summary"],
                         "renderer pending read 0 after 2.757 TFUEL; held until the wallet shows a payout or 24 h")
        self.assertEqual(end["fields"]["hold_summary"],
                         "renderer pending came back to 2.757 TFUEL after 5 min at 0 (held 2.757 TFUEL): not paid")
        # The answer during the dip, as the renderer sent it, without its job lists.
        answer = start["native"]["answer"]
        self.assertEqual(answer["pending_balances"], [])
        self.assertEqual(answer["left_out"], {"current_jobs": 0, "past_jobs": 0})
        self.assertEqual((start["native"]["held_wei"], start["native"]["reading_wei"], start["native"]["reading_reported"]),
                         ("2757000000000000000", "0", "[]"))
        self.assertEqual(start["native"]["zero_since"], probe._utc_text(T0 + MIN))

    def test_a_payout_ends_the_hold_as_paid(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        self.node.coins = (str(5420000000000000000 + wei(16.855)), "0")
        self.node.probe_at(T0 + 48 * MIN)
        self.assertEqual(self.outcomes(), [("pending_hold_started", "encoder", "held"),
                                           ("pending_hold_ended", "encoder", "paid")])
        self.assertEqual(self.node.holds[0]["native"]["answer"]["pending_tfuel"], 0)
        self.assertEqual(self.node.holds[1]["fields"]["hold_summary"],
                         "encoder pending of 16.855 TFUEL paid: the wallet rose by it, 47 min after it read 0")

    def test_a_payout_seen_at_the_first_0_sends_only_the_end(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.coins = (str(5420000000000000000 + wei(16.855)), "0")
        self.node.probe_at(T0 + MIN)
        self.assertEqual(self.outcomes(), [("pending_hold_ended", "encoder", "paid")])

    def test_a_0_held_for_a_day_is_taken(self):
        self.node.probe_at(T0)
        self.node.set_pending(renderer=0)
        self.node.probe_at(T0 + MIN)
        self.node.probe_at(T0 + MIN + probe.ZERO_HOLD_SECONDS)
        self.assertEqual(self.outcomes(), [("pending_hold_started", "renderer", "held"),
                                           ("pending_hold_ended", "renderer", "taken after 24 h")])
        self.assertEqual(self.node.holds[1]["fields"]["hold_summary"],
                         "renderer pending read 0 for 24 h 0 min and the wallet did not show 2.757 TFUEL: taken as 0")

    def test_no_hold_no_event(self):
        self.node.set_pending(encoder=0, renderer=0)
        self.node.probe_at(T0)
        self.node.probe_at(T0 + MIN)
        self.node.down = {"edgeencoder.GetStatus"}
        self.node.probe_at(T0 + 2 * MIN)
        self.assertEqual(self.node.holds, [])

    def test_no_figure_is_a_top_level_number(self):
        # nfleet makes a reward row of every positive top-level number of an event.
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        self.node.set_pending(encoder=16.855)
        self.node.probe_at(T0 + 2 * MIN)
        self.assertEqual(len(self.node.holds), 2)
        for e in self.node.holds:
            self.assertEqual(sorted(e), ["fields", "native", "occurred_at", "type"])
            self.assertLess(len(json.dumps(e)), 16 << 10)

    def test_an_answer_over_the_limit_is_left_out(self):
        big = {"status": "ok", "pending_balances": [], "notes": "x" * (probe.ANSWER_MAX_BYTES + 1)}
        self.assertEqual(probe._answer_for_event(big), {"left_out": "answer over 4096 bytes"})
        self.assertIsNone(probe._answer_for_event(None))

    def test_edgenode_0008_renderer_dip_13_nov_sends_one_start_and_one_end(self):
        RecordedHistoryTests.replay(self, 2)
        self.assertEqual(self.outcomes(), [("pending_hold_started", "renderer", "held"),
                                           ("pending_hold_ended", "renderer", "came back")])

    def test_edgenode_0021_payout_1_nov_ends_as_paid(self):
        RecordedHistoryTests.replay(self, 1)
        self.assertEqual(self.outcomes()[-1], ("pending_hold_ended", "encoder", "paid"))


def agent_stores(prev, sample):
    """What nfleet-node stores for a run: every key the run left out is repeated from the last
    stored sample (internal/nodeagent/store.go, for up to 30 minutes)."""
    return dict(prev, **sample)


HELD_KEYS = sorted(re.findall(r"name: (\w+_(?:as_of|held))\b", (TYPE_DIR / "manifest.yaml").read_text()))


class RepeatedKeyTests(Base):
    """edgenode 1.3.5 left <figure>_as_of and <figure>_held out of a run once the figure was
    confirmed again, so nfleet-node repeated "held" for 30 minutes after a single 3 s partner RPC
    miss (edgenode-0009, 0020, 0007, 0008 on 16 Nov 2026). Every such key is sent on every run."""

    def test_the_manifest_declares_a_held_pair_for_each_held_figure(self):
        # The wallet balances and the pending figures (1.3.5), the staking lookups (1.3.10).
        self.assertEqual(len(HELD_KEYS), 16)

    def test_a_wallet_held_for_one_run_is_current_in_the_next_stored_sample(self):
        stored = agent_stores({}, self.node.probe_at(T0))
        self.node.coins = None
        stored = agent_stores(stored, self.node.probe_at(T0 + 2 * MIN))
        self.assertHeld(stored, "node_wallet_tfuelwei", 5420000000000000000, T0, "missing")
        self.node.coins = ("5420000000000000000", "0")
        stored = agent_stores(stored, self.node.probe_at(T0 + 3 * MIN))
        self.assertCurrent(stored, "node_wallet_tfuelwei", 5420000000000000000)
        self.assertCurrent(stored, "node_wallet_thetawei", 0)

    def test_a_pending_figure_held_for_one_run_is_current_in_the_next_stored_sample(self):
        stored = agent_stores({}, self.node.probe_at(T0))
        self.node.down = {"edgeencoder.GetStatus"}
        stored = agent_stores(stored, self.node.probe_at(T0 + MIN))
        self.assertHeld(stored, "encoder_pending_tfuel", 16.855, T0, "missing")
        self.assertHeld(stored, "pending_tfuelwei", 19612000000000000000, T0, "missing")
        self.node.down = set()
        stored = agent_stores(stored, self.node.probe_at(T0 + 2 * MIN))
        self.assertCurrent(stored, "encoder_pending_tfuel", 16.855)
        self.assertCurrent(stored, "pending_tfuelwei", 19612000000000000000)

    def test_every_held_pair_is_in_every_run(self):
        runs = [self.node.probe_at(T0)]
        self.node.coins = None
        self.node.down = {"edgeencoder.GetStatus", "edgerenderer.GetStatus"}
        runs.append(self.node.probe_at(T0 + MIN))
        self.node.down = {"edgecore.GetStatus", "edgerenderer.GetStatus"}
        runs.append(self.node.probe_at(T0 + 20 * MIN))
        for i, m in enumerate(runs):
            with self.subTest(run=i):
                self.assertEqual([k for k in HELD_KEYS if k not in m], [])

    def test_a_run_in_which_no_worker_names_the_wallet_holds_its_last_coins(self):
        self.node.probe_at(T0)
        # edgecore and edgerenderer silent for longer than their saved answers stand in.
        self.node.down = {"edgecore.GetStatus", "edgerenderer.GetStatus"}
        m = self.node.probe_at(T0 + 20 * MIN)
        self.assertHeld(m, "node_wallet_tfuelwei", 5420000000000000000, T0, "missing")
        self.assertHeld(m, "node_wallet_thetawei", 0, T0, "missing")
        self.assertEqual(m["balance_lookup"], "not asked: no worker named the wallet; balance as of 08:00 UTC")
        self.assertHeld(m, "renderer_pending_tfuelwei", 2757000000000000000, T0, "missing")

    def test_a_run_without_a_wallet_and_no_saved_coins_sends_no_figure(self):
        self.node.down = {"edgecore.GetStatus", "edgerenderer.GetStatus"}
        m = self.node.probe_at(T0)
        for name in ("node_wallet_tfuelwei", "node_wallet_thetawei"):
            self.assertEqual((m[name], m[STEM[name] + "_as_of"], m[STEM[name] + "_held"]), (None, None, "missing"), name)
        self.assertIsNone(m["balance_lookup"])

    def test_a_worker_that_is_switched_off_sends_its_keys_empty(self):
        settings = json.loads(json.dumps(SETTINGS))
        settings["workers"]["renderer"] = False
        self.node.now = T0
        m = probe.observe(settings, running=RUNNING - {"/usr/bin/edgerenderer"}, query=self.node.query,
                          collect_extended=True, state_path=self.node.state_file)["metrics"]
        self.assertEqual((m["renderer_pending_tfuelwei"], m["renderer_pending_tfuel_as_of"], m["renderer_pending_tfuel_held"],
                          m["renderer_pending_reported"]), (None, None, "", None))
        self.assertCurrent(m, "pending_tfuelwei", 16855000000000000000)
        # A worker that is switched off has no RPC to answer and no answer: no value, not "no".
        self.assertEqual((m["renderer_rpc"], m["renderer_reported"]), (None, None))
        self.assertEqual((m["core_rpc"], m["encoder_rpc"]), (True, True))


class RecordedHistoryTests(Base):
    """The windows of the fleet's telemetry.db in captured-pending-history.json, replayed: each
    sample's figures are what the workers and Theta sent (a 0 is the worker's answer of 0)."""

    def replay(self, index):
        window = HISTORY[index]
        out = []
        for at, enc, ren, bal in window["samples"]:
            # A figure the sample does not have is a worker that gave no answer.
            self.node.down = {m for m, v in (("edgeencoder.GetStatus", enc), ("edgerenderer.GetStatus", ren)) if v is None}
            self.node.set_pending(encoder=enc, renderer=wei(ren) if ren is not None else None)
            self.node.coins = (str(wei(bal)), "0") if bal is not None else None
            out.append((at, self.node.probe_at(ts(at))))
        return window, out

    def test_edgenode_0021_payout_1_nov_is_confirmed_when_the_wallet_rises(self):
        window, runs = self.replay(1)
        self.assertEqual(window["app"], "edgenode-0021")
        last_positive = max(ts(at) for at, enc, _, _ in window["samples"] if enc)
        for at, m in runs:
            if ts(at) <= last_positive:
                self.assertCurrent(m, "encoder_pending_tfuel", 6.999)
            elif m["node_wallet_tfuelwei"] < wei(8.947):
                self.assertHeld(m, "encoder_pending_tfuel", 6.999, last_positive, "zero unconfirmed")
            else:
                self.assertCurrent(m, "encoder_pending_tfuel", 0.0)  # the history's 0 is a decimal
        held = [at for at, m in runs if m.get("encoder_pending_tfuel_held")]
        self.assertTrue(held and held[0].startswith("2026-11-01T00:46") and held[-1] < "2026-11-01T01:35", held)
        self.assertEqual(runs[-1][1]["encoder_pending_tfuel"], 0.0)

    def test_edgenode_0016_payout_1_nov_the_wallet_rose_first(self):
        window, runs = self.replay(0)
        self.assertEqual(window["app"], "edgenode-0016")
        zeros = [m for at, m in runs if at >= "2026-11-01T00:48" and at < "2026-11-01T01:31"]
        self.assertTrue(zeros)
        for m in zeros:
            self.assertCurrent(m, "encoder_pending_tfuel", 0.0)

    def test_edgenode_0008_renderer_dip_13_nov_is_held_throughout(self):
        # Through the hours without figures and the 219 probes of 0: 2.781, never 0 and never empty.
        window, runs = self.replay(2)
        self.assertEqual(window["app"], "edgenode-0008")
        sent = {m["renderer_pending_tfuelwei"] for at, m in runs}
        self.assertEqual(sent, {2781000000000000000})
        held = [m for at, m in runs if m.get("renderer_pending_tfuel_held") == "zero unconfirmed"]
        self.assertGreaterEqual(len(held), 200)
        self.assertEqual(runs[-1][1]["renderer_pending_tfuel_held"], "")

    def test_edgenode_0016_single_probe_encoder_dip_13_nov_is_held(self):
        window, runs = self.replay(3)
        self.assertEqual({m["encoder_pending_tfuel"] for at, m in runs}, {7.084})
        self.assertEqual(sum(1 for at, m in runs if m.get("encoder_pending_tfuel_held")), 1)


if __name__ == "__main__":
    unittest.main()

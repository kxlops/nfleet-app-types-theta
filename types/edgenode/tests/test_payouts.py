#!/usr/bin/env python3
"""A payout is read from Theta's ledger (edgenode 1.5.1, runtime/payouts.py): a rise of the node
wallet is looked for in the blocks of its time, on the two blocks captured on 9 Dec 2026
(captured-payout-block-call.json, the renderer's contract call of 8 Dec; captured-payout-block-send.json,
the encoder's send of 1 Dec). A rise the blocks do not explain is left to the older rule, tested
here on a node that keeps no block height: a drop of a worker's pending that the node wallet shows
as a rise of the same amount (edgenode 1.4.0), never a drop alone. Replayed on the fleet's 1 Nov
2026 encoder payouts and 16 Nov unpaid renderer drop (captured-pending-history.json), on the 26
payouts of 20 Oct to 8 Dec 2026 (captured-payout-history.json: the 14 renderer payouts of 8 Dec
whose wallet rose up to 153 minutes before the pending fell, six of them with a render's reward
between the two)."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_held_figures import (FIXTURES, HISTORY, MIN, HOUR, T0, TYPE_DIR, WALLET, Base, RecordedHistoryTests,  # noqa: E402
                                empty_block, ts, wei)

import payouts  # noqa: E402
import probe  # noqa: E402

CALL = json.loads((FIXTURES / "captured-payout-block-call.json").read_text())["response"]["result"]
SEND = json.loads((FIXTURES / "captured-payout-block-send.json").read_text())["response"]["result"]
NODE_0020 = "0x5555555555555555555555555555555555555555"  # the wallet both captured blocks pay
RENDERER_PAID = 12851000000000000000  # what the captured call pays it, in wei
ENCODER_PAID = 19894000000000000000   # what the captured send pays it
MINE = WALLET.lower()                 # the harness node's wallet
H = 30978131                          # the chain's height at the harness node's first reading
PAID = json.loads((FIXTURES / "captured-payout-history.json").read_text())["windows"]
RENDER = json.loads((FIXTURES / "captured-jobs.json").read_text())["edgerenderer.GetStatus"]["result"]["past_jobs"][0]
BASE = 5420000000000000000  # the harness wallet's balance in wei


def paying(block, height, stamp, amount=None, wallet=MINE, payer=None, contract=None):
    """A captured block as if it stood at height with block time stamp and paid wallet what it
    paid edgenode-0020, or amount (wei); payer and contract put another address where Theta's
    payout wallet and payout contract stand."""
    text = json.dumps(block).replace(NODE_0020, wallet)
    if payer:
        text = text.replace(payouts.ENCODER_PAYER, payer)
    if contract:
        text = text.replace(payouts.RENDERER_CONTRACT, contract)
    block = json.loads(text)
    block["height"], block["timestamp"] = str(height), str(stamp)
    if amount is not None:
        for tx in block["transactions"]:
            for out in tx["raw"].get("outputs") or []:
                if out["address"] == wallet:
                    out["coins"]["tfuelwei"] = str(amount)
            for entry in (tx.get("balance_changes") or {}).get("BalanceChanges") or []:
                if entry["address"] == wallet and not entry["is_negative"]:
                    entry["delta"] = amount
    return block


def coinbase(height, stamp, wallet, amount):
    """A finalized block whose own first transaction pays wallet a staking reward."""
    block = empty_block(height, stamp)
    block["transactions"][0]["raw"]["outputs"] = [{"address": wallet, "coins": {"thetawei": "0", "tfuelwei": str(amount)}}]
    return block


def window(app):
    return next(i for i, w in enumerate(HISTORY) if w["app"] == app)


class Replay(Base):
    def replay(self, app):
        return RecordedHistoryTests.replay(self, window(app))

    def stored(self):
        """The payout events as nfleet keeps them: one per id, the last one sent."""
        return list({e["id"]: e for e in self.node.payouts}.values())


class RecordedPayoutTests(Replay):
    """The five encoder payouts of 1 Nov 2026 each make one payout event of the amount the
    wallet rose by, whether the wallet rose before or after the drop, and whether the pending
    fell to 0 or to the reward of a job that landed in the same minute. The amount is the rise
    in wei, as text of digits (payout_tfuelwei)."""

    CASES = {
        "edgenode-0016": ("7365000000000000000", "the pending before the drop", "2026-11-01T00:48:25Z"),
        "edgenode-0021": ("6999000000000000000", "the pending before the drop", "2026-11-01T00:46:14Z"),
        "edgenode-0020": ("7306000000000000000", "the pending before the drop", "2026-11-01T00:45:13Z"),
        "edgenode-0022": ("7081000000000000000", "the pending before the drop", "2026-11-01T00:43:10Z"),
        "edgenode-0023": ("6211000000000000000", "the pending before the drop", "2026-11-01T00:50:08Z"),
    }

    def test_each_payout_of_1_nov_is_one_event_of_the_wallets_rise(self):
        for app, (amount, matched, fell) in self.CASES.items():
            with self.subTest(app=app):
                self.setUp()
                self.replay(app)
                self.assertEqual(len(self.stored()), 1, self.node.payouts)
                ev = self.stored()[0]
                self.assertEqual((ev["fields"]["payout_tfuelwei"], ev["fields"]["payout_worker"]), (amount, "encoder"))
                self.assertNotIn("payout_tfuel", ev["fields"])
                self.assertEqual((ev["native"]["matched"], ev["occurred_at"]), (matched, fell))
                self.assertEqual(ev["native"]["wallet_rise_wei"], amount)
                self.assertEqual(int(ev["native"]["wallet_after_tfuelwei"]) - int(ev["native"]["wallet_before_tfuelwei"]), int(amount))

    def test_edgenode_0016_the_wallet_rose_two_minutes_before_the_drop(self):
        self.replay("edgenode-0016")
        native = self.node.payouts[0]["native"]
        self.assertEqual((native["wallet_before_last_read_at"], native["wallet_after_first_read_at"], native["pending_fell_at"]),
                         ("2026-11-01T00:45:24Z", "2026-11-01T00:46:24Z", "2026-11-01T00:48:25Z"))
        self.assertIn("first seen 2 min before the pending fell", self.node.payouts[0]["fields"]["payout_summary"])

    def test_edgenode_0020_a_drop_to_0_2_is_paid_by_the_pending_before_it(self):
        self.replay("edgenode-0020")
        native = self.node.payouts[0]["native"]
        self.assertEqual((native["pending_before_wei"], native["pending_before_reported"]), (str(wei("7.306")), "7.306"))
        self.assertEqual((native["pending_after_wei"], native["pending_after_reported"]), (str(wei("0.2")), "0.2"))
        self.assertIn("first seen 47 min after the pending fell", self.node.payouts[0]["fields"]["payout_summary"])

    def test_edgenode_0017_a_drop_the_wallet_never_shows_is_no_payout(self):
        _, runs = self.replay("edgenode-0017")
        self.assertEqual(self.node.payouts, [])
        # Forgotten once the wallet was read after its window (06:40 + 2 h).
        self.assertEqual(json.loads(self.node.state_file.read_text())["payouts"]["drops"], [])

    def test_renderer_dips_and_a_one_probe_encoder_dip_are_no_payout(self):
        for app, i in (("edgenode-0008", 2), ("edgenode-0016", 3)):
            with self.subTest(app=app):
                self.setUp()
                RecordedHistoryTests.replay(self, i)
                self.assertEqual(self.node.payouts, [])
                self.assertEqual(json.loads(self.node.state_file.read_text())["payouts"]["drops"], [])

    def test_the_payout_ends_a_hold_at_0_as_paid(self):
        self.replay("edgenode-0021")
        self.assertEqual([(e["type"], e["fields"]["hold_outcome"]) for e in self.node.holds],
                         [("pending_hold_started", "held"), ("pending_hold_ended", "paid")])


class CapturedPayoutTests(Base):
    """The payouts in captured-payout-history.json, each window replayed run by run as the node's
    workers and Theta answered: every one is one payout event of what the wallet rose by."""

    def setUp(self):
        super().setUp()
        # A run's time here is when nfleet-node stored the sample, a little after the probe's own
        # clock: two runs 59 seconds apart both asked Theta for the balance on the node (the second
        # sample holds the new one). So the balance is asked for in every run of a replay, not
        # only when the last answer is a minute old.
        cache = probe._wallet_cache
        asked = patch.object(probe, "_wallet_cache", lambda state, wallet, now: (
            lambda c: dict(c, fetched_at=min(c["fetched_at"], now - 60)) if c else c)(cache(state, wallet, now)))
        asked.start()
        self.addCleanup(asked.stop)

    def replay(self, window):
        listed = {"encoder": [], "renderer": []}
        for run in window["runs"]:
            at, enc, ren, bal = run[:4]
            for worker, job in (run[4] if len(run) > 4 else []):
                listed[worker].append(job)
            self.node.encoder["recent_jobs"] = list(listed["encoder"])
            self.node.renderer["past_jobs"] = list(listed["renderer"])
            # A figure the run does not have is a worker, or Theta, that gave no answer.
            self.node.down = {m for m, v in (("edgeencoder.GetStatus", enc), ("edgerenderer.GetStatus", ren)) if v is None}
            self.node.set_pending(encoder=enc, renderer=int(ren) if ren is not None else None)
            self.node.coins = (bal, "0") if bal is not None else None
            self.node.probe_at(ts(at))
        return list({e["id"]: e for e in self.node.payouts}.values())

    def test_the_fixture_holds_the_26_payouts(self):
        days = [w["expect"]["pending_fell"][:10] for w in PAID]
        self.assertEqual((days.count("2026-12-08"), days.count("2026-12-01"), len(PAID)), (14, 10, 26))
        self.assertEqual(sum(int(w["expect"]["payout_tfuelwei"]) for w in PAID if w["expect"]["pending_fell"] >= "2026-12-08"),
                         wei("143.968"))
        self.assertEqual(sum(1 for w in PAID if "rewards_between_wei" in w["expect"]), 6)

    def test_each_captured_payout_is_one_event_of_the_wallets_rise(self):
        for window in PAID:
            expect = window["expect"]
            with self.subTest(app=window["app"], fell=expect["pending_fell"]):
                self.setUp()
                stored = self.replay(window)
                self.assertEqual(len(stored), 1, stored)
                ev = stored[0]
                self.assertEqual((ev["fields"]["payout_worker"], ev["fields"]["payout_tfuelwei"], ev["occurred_at"]),
                                 (expect["worker"], expect["payout_tfuelwei"], expect["pending_fell"]))
                native = ev["native"]
                self.assertEqual((native["wallet_rise_wei"], native["wallet_after_first_read_at"]),
                                 (expect["payout_tfuelwei"], expect["wallet_rose_first_read"]))
                self.assertEqual((native["pending_before_wei"], native["pending_after_wei"]),
                                 (expect["pending_before_wei"], expect["pending_after_wei"]))
                # What stands between the fall and the rise is named, to the wei, or is not there.
                self.assertEqual(native.get("rewards_between_wei"), expect.get("rewards_between_wei"))
                fall = int(native["pending_before_wei"]) - int(native["pending_after_wei"])
                self.assertEqual(fall + sum(int(r) for r in native.get("rewards_between_wei", [])),
                                 int(expect["payout_tfuelwei"]) if expect["pending_after_wei"] != "0" else fall)

    def test_how_each_of_the_14_of_8_dec_was_matched(self):
        how = {}
        for window in PAID:
            if window["expect"]["pending_fell"].startswith("2026-12-08"):
                self.setUp()
                how[window["app"]] = self.replay(window)[0]["native"]["matched"]
        with_a_reward = "the drop and the reward of a job that reached the pending with it"
        self.assertEqual({app for app, text in how.items() if text == with_a_reward},
                         {"edgenode-0005", "edgenode-0006", "edgenode-0008", "edgenode-0009", "edgenode-0021", "edgenode-0022"})
        self.assertEqual({text for text in how.values()}, {"the drop", with_a_reward})

    def test_the_rule_of_1_4_5_recorded_two_of_the_14(self):
        # An hour before the fall and no reward between: what the nodes recorded on 8 Dec 2026.
        recorded = []
        with patch.object(payouts, "BEFORE_SECONDS", 3600), patch.object(payouts, "_rewards_between", lambda *a: None):
            for window in PAID:
                if window["expect"]["pending_fell"].startswith("2026-12-08"):
                    self.setUp()
                    if self.replay(window):
                        recorded.append(window["app"])
        self.assertEqual(recorded, ["edgenode-0003", "edgenode-0020"])


class RewardBetweenTests(Base):
    """A reward that reaches the pending in the reading that shows the payout: the fall is the
    rise less that reward, to the wei, and the job is listed in that run or shortly after."""

    def render(self, job_id, reward):
        job = json.loads(json.dumps(RENDER))
        job.update(id=job_id, finished_at=probe._utc_text(self.node.now).replace("Z", ".000Z"),
                   status_updated_at=probe._utc_text(self.node.now).replace("Z", ".000Z"))
        job["reward"] = dict(job["reward"], amount=str(wei(reward)))
        self.node.renderer["past_jobs"] = self.node.renderer["past_jobs"] + [job]

    def paid_part(self, listed_after=None, reward="0.048", fall_to="1.702"):
        """Pending 12.545, the wallet rises by 10.891, and the pending then reads fall_to; a
        render of `reward` is listed listed_after seconds after that reading (None: never)."""
        self.node.set_pending(encoder=0, renderer=wei("12.545"))
        self.node.probe_at(T0)
        self.node.coins = (str(BASE + wei("10.891")), "0")
        self.node.probe_at(T0 + MIN)
        self.node.set_pending(renderer=wei(fall_to))
        self.node.now = T0 + 9 * MIN
        if listed_after == 0:
            self.render(700001, reward)
        self.node.probe_at(T0 + 9 * MIN)
        if listed_after:
            self.node.now = T0 + 9 * MIN + listed_after
            self.render(700001, reward)
            self.node.probe_at(T0 + 9 * MIN + listed_after)
        return list({e["id"]: e for e in self.node.payouts}.values())

    def test_a_reward_listed_in_the_run_of_the_fall(self):
        (ev,) = self.paid_part(listed_after=0)
        self.assertEqual((ev["fields"]["payout_tfuelwei"], ev["fields"]["payout_worker"]), (str(wei("10.891")), "renderer"))
        self.assertEqual(ev["native"]["rewards_between_wei"], [str(wei("0.048"))])
        self.assertEqual(ev["occurred_at"], probe._utc_text(T0 + 9 * MIN))

    def test_a_reward_listed_up_to_15_minutes_after_the_fall_more_is_not(self):
        for after, paid in ((MIN, True), (15 * MIN, True), (16 * MIN, False)):
            with self.subTest(after=after):
                self.setUp()
                self.assertEqual(len(self.paid_part(listed_after=after)), 1 if paid else 0)

    def test_a_fall_short_of_the_rise_without_a_reward_is_no_payout(self):
        self.assertEqual(self.paid_part(), [])

    def test_a_reward_of_another_amount_is_no_payout(self):
        for reward in ("0.047", "0.049", "0.096"):
            with self.subTest(reward=reward):
                self.setUp()
                self.assertEqual(self.paid_part(listed_after=0, reward=reward), [])

    def test_two_rewards_make_up_the_difference_together(self):
        self.node.set_pending(encoder=0, renderer=wei("12.545"))
        self.node.probe_at(T0)
        self.node.coins = (str(BASE + wei("10.891")), "0")
        self.node.probe_at(T0 + MIN)
        self.node.set_pending(renderer=wei("1.777"))   # 12.545 - 10.891 + 0.048 + 0.075
        self.node.now = T0 + 9 * MIN
        self.render(700001, "0.048")
        self.render(700002, "0.075")
        self.render(700003, "0.051")                    # a third one that is not part of it
        self.node.probe_at(T0 + 9 * MIN)
        self.assertEqual(sorted(self.node.payouts[0]["native"]["rewards_between_wei"]), sorted([str(wei("0.048")), str(wei("0.075"))]))
        self.assertEqual(self.node.payouts[0]["native"]["matched"], "the drop and the reward of 2 jobs that reached the pending with it")

    def test_a_reward_listed_before_the_reading_before_the_fall_does_not_count(self):
        self.node.set_pending(encoder=0, renderer=wei("12.497"))
        self.node.probe_at(T0)
        self.node.now = T0 + MIN
        self.render(700001, "0.048")                    # listed, and in the pending, before the fall
        self.node.set_pending(renderer=wei("12.545"))
        self.node.probe_at(T0 + MIN)
        self.node.coins = (str(BASE + wei("10.891")), "0")
        self.node.probe_at(T0 + 2 * MIN)
        self.node.set_pending(renderer=wei("1.702"))    # short of the rise by 0.048
        self.node.probe_at(T0 + 9 * MIN)
        self.assertEqual(self.node.payouts, [])

    def test_the_rewards_kept_are_bounded(self):
        book = {"jobs": []}
        for i in range(payouts.MAX_JOBS + 50):
            payouts.note_jobs(book, [("encoder", 10 ** 15)], T0 + i)
        self.assertEqual(len(book["jobs"]), payouts.MAX_JOBS)
        payouts.note_jobs(book, [("renderer", 0), ("renderer", None), (None, 5)], T0 + payouts.KEEP_SECONDS + payouts.MAX_JOBS + 60)
        self.assertEqual(book["jobs"], [])


class DropAloneTests(Base):
    def test_a_drop_alone_is_no_payout(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        for i in range(1, 200):
            self.node.probe_at(T0 + i * MIN)
        self.assertEqual(self.node.payouts, [])

    def test_a_rise_of_another_amount_is_no_payout(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        for rise in ("16.853", "16.857", "33.71", "10"):
            self.node.coins = (str(BASE + wei(rise)), "0")
            self.node.probe_at(T0 + 10 * MIN)
            self.node.coins = (str(BASE), "0")
            self.node.probe_at(T0 + 11 * MIN)
        self.assertEqual(self.node.payouts, [])

    def test_a_rise_within_the_encoders_3_decimals_is_the_payout(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        self.node.coins = (str(BASE + wei("16.8554")), "0")
        self.node.probe_at(T0 + 50 * MIN)
        self.assertEqual([e["fields"]["payout_tfuelwei"] for e in self.node.payouts], ["16855400000000000000"])

    def test_a_rise_after_the_window_is_no_payout(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        for i in range(1, 2 * 60 + 3):
            self.node.probe_at(T0 + i * MIN)
        self.node.coins = (str(BASE + wei(16.855)), "0")
        self.node.probe_at(T0 + 2 * HOUR + 3 * MIN)
        self.assertEqual(self.node.payouts, [])

    def test_a_rise_a_day_before_the_drop_is_the_payout_more_is_not(self):
        # An hour until 1.4.5; on 8 Dec 2026 the wallet rose up to 153 minutes before the fall.
        for before, paid in ((59 * MIN, True), (153 * MIN, True), (24 * HOUR - 2 * MIN, True), (24 * HOUR + 2 * MIN, False)):
            with self.subTest(before=before):
                self.setUp()
                self.node.probe_at(T0)
                self.node.coins = (str(BASE + wei(16.855)), "0")
                self.node.probe_at(T0 + MIN)
                self.node.set_pending(encoder=0)
                self.node.probe_at(T0 + MIN + before)
                self.assertEqual(len(self.node.payouts), 1 if paid else 0)

    def test_a_balance_not_read_for_hours_still_matches_when_its_span_touches_the_window(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        self.node.coins = None  # Theta's servers refuse the wallet for 8 hours
        for i in range(2, 8 * 60, 15):
            self.node.probe_at(T0 + i * MIN)
        self.node.coins = (str(BASE + wei(16.855)), "0")
        self.node.probe_at(T0 + 8 * HOUR)
        self.assertEqual(len(self.node.payouts), 1)
        self.assertEqual(self.node.payouts[0]["native"]["wallet_before_last_read_at"], probe._utc_text(T0 + MIN))

    def test_a_pending_that_comes_back_withdraws_the_drop(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        self.node.set_pending(encoder=16.855)
        self.node.probe_at(T0 + 2 * MIN)
        self.node.coins = (str(BASE + wei(16.855)), "0")  # a transfer of the same amount
        self.node.probe_at(T0 + 20 * MIN)
        self.assertEqual(self.node.payouts, [])

    def test_one_rise_pays_one_drop(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        self.node.coins = (str(BASE + wei(16.855)), "0")
        self.node.probe_at(T0 + 5 * MIN)
        self.node.set_pending(encoder=16.855)
        self.node.probe_at(T0 + 6 * MIN)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + 7 * MIN)
        self.assertEqual(len(self.node.payouts), 1)

    def test_both_workers_paid_by_one_rise_are_two_events(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0, renderer=0)
        self.node.probe_at(T0 + MIN)
        self.node.coins = (str(BASE + wei(16.855) + wei(2.757)), "0")
        m = self.node.probe_at(T0 + 40 * MIN)
        self.assertEqual(sorted((e["fields"]["payout_worker"], e["fields"]["payout_tfuelwei"]) for e in self.node.payouts),
                         [("encoder", "16855000000000000000"), ("renderer", "2757000000000000000")])
        self.assertEqual({e["native"]["matched"] for e in self.node.payouts}, {"the pending of both workers before their drops"})
        self.assertEqual((m["encoder_pending_tfuel_held"], m["renderer_pending_tfuel_held"]), ("", ""))

    def test_a_rise_of_the_drop_itself_is_the_payout(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=6.855)
        self.node.probe_at(T0 + MIN)
        self.node.coins = (str(BASE + wei(10)), "0")
        self.node.probe_at(T0 + 30 * MIN)
        self.assertEqual([(e["fields"]["payout_tfuelwei"], e["native"]["matched"]) for e in self.node.payouts],
                         [("10000000000000000000", "the drop")])

    def test_a_hold_begun_before_1_4_0_is_paid_by_its_payout(self):
        # 1.3.15 held the encoder at 0 and kept no payout ledger.
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        state = json.loads(self.node.state_file.read_text())
        del state["payouts"]
        state["wallet_history"]["points"] = [p[:2] for p in state["wallet_history"]["points"]]
        self.node.state_file.write_text(json.dumps(state))
        self.node.coins = (str(BASE + wei(16.855)), "0")
        m = self.node.probe_at(T0 + 40 * MIN)
        self.assertEqual([e["fields"]["payout_tfuelwei"] for e in self.node.payouts], ["16855000000000000000"])
        self.assertEqual(self.node.payouts[0]["occurred_at"], probe._utc_text(T0 + MIN))
        self.assertEqual(m["encoder_pending_tfuel_held"], "")


class EventShapeTests(Base):
    def paid(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        self.node.coins = (str(BASE + wei(16.855)), "0")
        self.node.probe_at(T0 + 48 * MIN)
        return self.node.payouts[0]

    def test_no_figure_is_a_top_level_number(self):
        # The amount is the declared field, the wallet's rise in wei as text of digits; no figure
        # is at the top of the event, and none is a JSON number that could lose a digit.
        ev = self.paid()
        self.assertEqual(sorted(ev), ["fields", "id", "native", "occurred_at", "type"])
        for value in list(ev["fields"].values()) + list(ev["native"].values()):
            self.assertNotIsInstance(value, (int, float))
        self.assertEqual(ev["id"], "payout:encoder:%d" % (T0 + MIN))
        self.assertEqual(ev["fields"], {
            "payout_tfuelwei": "16855000000000000000", "payout_worker": "encoder",
            "payout_summary": "encoder pending of 16.855 TFUEL paid: the node wallet rose by 16.855 TFUEL, "
                              "first seen 47 min after the pending fell",
            "payout_tx": "", "payout_tx_lookup": "not searched: no block height at the wallet's readings"})

    def test_the_wallet_and_the_pending_are_kept_as_reported(self):
        native = self.paid()["native"]
        self.assertEqual(native["wallet_before_tfuelwei"], str(BASE))
        self.assertEqual(native["wallet_after_tfuelwei"], str(BASE + wei(16.855)))
        self.assertEqual((native["pending_before_reported"], native["pending_after_reported"]), ("16.855", "0"))
        self.assertEqual(native["worker"], "encoder")

    def test_the_manifest_lists_payout_deduplicate_with_its_fields(self):
        import yaml
        manifest = yaml.safe_load((TYPE_DIR / "manifest.yaml").read_text())
        self.assertIn("payouts.py", manifest["deployment"]["runtime_files"])
        declared = next(e for e in manifest["telemetry"]["events"] if e["name"] == "payout")
        # Deduplicated: the event sent again with its check replaces the first one.
        self.assertIs(declared["deduplicate"], True)
        # The amount its list adds up is the wallet's rise in wei, shown as TFUEL.
        self.assertEqual(declared["amount"], "payout_tfuelwei")
        fields = {f["name"]: f for f in declared["fields"]}
        self.assertEqual(list(fields), ["payout_tfuelwei", "payout_worker", "payout_summary", "payout_tx", "payout_tx_lookup"])
        self.assertEqual((fields["payout_tfuelwei"]["word"], fields["payout_tfuelwei"]["scale"]),
                         ("TFUEL", 18))
        # The event sends exactly the declared fields.
        self.assertEqual(set(self.paid()["fields"]), set(fields))
        section = next(s for s in manifest["telemetry"]["view"]["sections"] if s["id"] == "payouts")
        self.assertEqual((section["events"], section["tab"]), (["payout"], "earnings"))
        # It is what pays the compute income out, for the earnings check.
        self.assertEqual([i["paid_by"] for i in manifest["telemetry"]["income"]], ["payout"])


class LedgerBlockTests(unittest.TestCase):
    """What a block pays a wallet, read from the two blocks captured on 9 Dec 2026 as
    theta.GetBlockByHeight of the partner RPC gave them (cut as the fixtures' README says)."""

    def test_the_captured_contract_call_pays_the_wallet_its_balance_change(self):
        (credit,) = payouts.credits(CALL, NODE_0020, 30978130)
        self.assertEqual((credit["kind"], credit["wei"], credit["height"], credit["time"]),
                         ("call", 12851000000000000000, 30978130, 1796689335))
        self.assertEqual(credit["tx"], "0x3333333333333333333333333333333333333333333333333333333333333333")
        self.assertEqual((credit["from"], credit["to"]), (["0x9999999999999999999999999999999999999999"], payouts.RENDERER_CONTRACT))
        # The wallet's own entry, as the block sent it: the amount is a JSON number of wei.
        self.assertEqual(credit["as_reported"], [{"address": NODE_0020, "token_type": 1, "is_negative": False,
                                                  "delta": 12851000000000000000}])
        self.assertEqual(payouts.worker_of(credit), "renderer")
        self.assertEqual(payouts.credits(CALL, "0x" + "1" * 40, 30978130), [])

    def test_the_captured_send_pays_the_wallet_its_output(self):
        (credit,) = payouts.credits(SEND, NODE_0020, 30892241)
        self.assertEqual((credit["kind"], credit["wei"], credit["time"]), ("send", 19894000000000000000, 1796089073))
        self.assertEqual(credit["tx"], "0x6666666666666666666666666666666666666666666666666666666666666666")
        self.assertEqual((credit["from"], credit["to"]), ([payouts.ENCODER_PAYER], ""))
        self.assertEqual(credit["as_reported"], [{"address": NODE_0020, "coins": {"thetawei": "0", "tfuelwei": "19894000000000000000"}}])
        self.assertEqual(payouts.worker_of(credit), "encoder")
        self.assertEqual(payouts.credits(SEND, "0x" + "1" * 40, 30892241), [])

    def test_the_address_is_read_in_any_case_of_letters(self):
        self.assertEqual(len(payouts.credits(CALL, NODE_0020.upper().replace("0X", "0x"), 30978130)), 1)

    def test_who_pays_decides_the_worker(self):
        (send,) = payouts.credits(paying(SEND, 7, T0, payer="0x" + "b" * 40, wallet=NODE_0020), NODE_0020, 7)
        (call,) = payouts.credits(paying(CALL, 7, T0, contract="0x" + "c" * 40, wallet=NODE_0020), NODE_0020, 7)
        self.assertEqual((payouts.worker_of(send), payouts.worker_of(call)), (None, None))

    def test_a_staking_reward_is_a_credit_of_its_own_kind(self):
        (credit,) = payouts.credits(coinbase(7, T0, MINE, wei(5.81)), MINE, 7)
        self.assertEqual((credit["kind"], credit["wei"], payouts.worker_of(credit)), ("coinbase", wei(5.81), None))

    def test_a_block_that_is_not_finalized_is_asked_for_again(self):
        with self.assertRaises(payouts.Later):
            payouts.credits(dict(empty_block(7, T0), status=2), MINE, 7)

    def test_a_block_in_another_shape_is_named_never_read_as_no_payment(self):
        def changed(block, path, value):
            block = json.loads(json.dumps(block))
            node = block
            for key in path[:-1]:
                node = node[key]
            node[path[-1]] = value
            return block
        mine = next(i for i, e in enumerate(CALL["transactions"][1]["balance_changes"]["BalanceChanges"]) if e["address"] == NODE_0020)
        entry = ("transactions", 1, "balance_changes", "BalanceChanges", mine)
        out = next(i for i, o in enumerate(SEND["transactions"][1]["raw"]["outputs"]) if o["address"] == NODE_0020)
        cases = {
            "no transactions": (changed(CALL, ("transactions",), None), 30978130),
            "another chain": (changed(CALL, ("chain_id",), "testnet"), 30978130),
            "another height": (CALL, 30978131),
            "a status that is no number": (changed(CALL, ("status",), "finalized"), 30978130),
            "a time that is no text of digits": (changed(CALL, ("timestamp",), 1796689335), 30978130),
            "a transaction without a hash": (changed(CALL, ("transactions", 1, "hash"), None), 30978130),
            "a type that is no number": (changed(CALL, ("transactions", 1, "type"), "7"), 30978130),
            "balance changes that are no list": (changed(CALL, ("transactions", 1, "balance_changes", "BalanceChanges"), {}), 30978130),
            "a delta as text": (changed(CALL, entry + ("delta",), "12851000000000000000"), 30978130),
            "a delta as a decimal": (changed(CALL, entry + ("delta",), 1.2851e19), 30978130),
            "a delta below 0": (changed(CALL, entry + ("delta",), -1), 30978130),
            "a sign that is no true or false": (changed(CALL, entry + ("is_negative",), 0), 30978130),
            "a token type that is no number": (changed(CALL, entry + ("token_type",), "tfuel"), 30978130),
            "a call without its contract": (changed(CALL, ("transactions", 1, "raw", "to"), None), 30978130),
            "outputs that are no list": (changed(SEND, ("transactions", 1, "raw", "outputs"), None), 30892241),
            "an output amount as a number": (changed(SEND, ("transactions", 1, "raw", "outputs", out, "coins", "tfuelwei"), 19.894), 30892241),
            "an output without an address": (changed(SEND, ("transactions", 1, "raw", "outputs", 0, "address"), None), 30892241),
            "a send without inputs": (changed(SEND, ("transactions", 1, "raw", "inputs"), None), 30892241),
        }
        for name, (block, height) in cases.items():
            with self.subTest(name), self.assertRaises(ValueError) as raised:
                payouts.credits(block, NODE_0020, height)
            self.assertTrue(str(raised.exception).startswith("payout search: unrecognized "), name)

    def test_another_token_is_kept_and_not_counted_as_tfuel(self):
        block = json.loads(json.dumps(CALL))
        entry = next(e for e in block["transactions"][1]["balance_changes"]["BalanceChanges"] if e["address"] == NODE_0020)
        entry["token_type"] = 0
        self.assertEqual(payouts.credits(block, NODE_0020, 30978130), [])

    def test_a_call_without_balance_changes_pays_nothing(self):
        for value in (None, {"BalanceChanges": None}, {"BalanceChanges": []}):
            block = json.loads(json.dumps(CALL))
            block["transactions"][1]["balance_changes"] = value
            with self.subTest(value=value):
                self.assertEqual(payouts.credits(block, NODE_0020, 30978130), [])


class LedgerPayoutTests(Base):
    """A rise of the wallet is looked for in the blocks of its time; what Theta's payout wallet or
    contract pays there is the payout, and the fall of the worker's pending is its check."""

    def setUp(self):
        super().setUp()
        self.node.height = H

    def rise(self, amount, at=MIN, height=H + 9):
        self.node.coins = (str(BASE + amount), "0")
        self.node.height = height
        return self.node.probe_at(T0 + at)

    def stored(self):
        return list({e["id"]: e for e in self.node.payouts}.values())

    def asked(self, at=None):
        return [h for t, h in self.node.blocks_asked if at is None or t == T0 + at]

    def test_a_rise_found_in_a_contract_call_is_a_renderer_payout_at_once(self):
        self.node.probe_at(T0)
        self.node.blocks[H - 1] = paying(CALL, H - 1, T0 + 20)
        self.rise(RENDERER_PAID)
        (ev,) = self.node.payouts
        tx = "0x3333333333333333333333333333333333333333333333333333333333333333"
        self.assertEqual(sorted(ev), ["fields", "id", "native", "occurred_at", "type"])
        self.assertEqual((ev["type"], ev["id"], ev["occurred_at"]), ("payout", "payout:" + tx, payouts._utc(T0 + 20)))
        self.assertEqual(ev["fields"], {
            "payout_tfuelwei": "12851000000000000000", "payout_worker": "renderer",
            "payout_summary": "renderer paid 12.851 TFUEL in block %d: a call to Theta's payout contract" % (H - 1),
            "payout_tx": tx, "payout_tx_lookup": "read from block %d" % (H - 1)})
        native = ev["native"]
        self.assertEqual((native["matched"], native["source"], native["height"], native["timestamp"], native["kind"]),
                         ("the ledger", "theta.GetBlockByHeight", str(H - 1), str(T0 + 20), "call"))
        self.assertEqual((native["from"], native["contract"]), (["0x9999999999999999999999999999999999999999"], payouts.RENDERER_CONTRACT))
        # The block's own entry for the wallet, with the amount as the JSON number it was sent as.
        self.assertEqual(native["as_reported"], [{"address": MINE, "token_type": 1, "is_negative": False, "delta": RENDERER_PAID}])
        self.assertEqual((native["wallet_before_tfuelwei"], native["wallet_after_tfuelwei"], native["wallet_rise_wei"]),
                         (str(BASE), str(BASE + RENDERER_PAID), str(RENDERER_PAID)))
        # No figure of the event is a number at its top or among its fields.
        for value in list(ev["fields"].values()) + [v for k, v in native.items() if k != "as_reported"]:
            self.assertNotIsInstance(value, (int, float))
        # The search began 3 blocks before the height at the last reading of the old balance and
        # stopped when the rise was made up.
        self.assertEqual(self.asked(), [H - 3, H - 2, H - 1])
        # Nothing more is asked or sent in the runs that follow.
        self.node.probe_at(T0 + 2 * MIN)
        self.node.probe_at(T0 + 3 * MIN)
        self.assertEqual((len(self.node.payouts), len(self.asked())), (1, 3))

    def test_a_rise_found_in_a_send_from_the_payout_wallet_is_an_encoder_payout(self):
        self.node.probe_at(T0)
        self.node.blocks[H + 1] = paying(SEND, H + 1, T0 + 30)
        self.rise(ENCODER_PAID)
        # Four blocks a run: the fifth, which pays, is read in the next one.
        self.assertEqual((self.node.payouts, self.asked()), ([], [H - 3, H - 2, H - 1, H]))
        self.node.probe_at(T0 + 2 * MIN)
        (ev,) = self.node.payouts
        tx = "0x6666666666666666666666666666666666666666666666666666666666666666"
        self.assertEqual(ev["fields"], {
            "payout_tfuelwei": "19894000000000000000", "payout_worker": "encoder",
            "payout_summary": "encoder paid 19.894 TFUEL in block %d: a send from Theta's payout wallet" % (H + 1),
            "payout_tx": tx, "payout_tx_lookup": "read from block %d" % (H + 1)})
        self.assertEqual(ev["native"]["as_reported"], [{"address": MINE, "coins": {"thetawei": "0", "tfuelwei": "19894000000000000000"}}])
        self.assertEqual((ev["native"]["from"], "contract" in ev["native"]), ([payouts.ENCODER_PAYER], False))

    def test_the_fall_of_the_pending_is_the_check_and_adds_no_payout(self):
        # 8 Dec 2026, edgenode-0020: the wallet rose by 12.851 TFUEL and the renderer showed its
        # pending 12.851 lower only later.
        self.node.set_pending(renderer=wei(14.887))
        self.node.probe_at(T0)
        self.node.blocks[H - 1] = paying(CALL, H - 1, T0 + 20)
        self.rise(RENDERER_PAID)
        self.node.set_pending(renderer=wei(2.036))
        self.node.probe_at(T0 + 150 * MIN)
        first, again = self.node.payouts
        self.assertEqual((again["id"], again["occurred_at"], again["fields"]["payout_tfuelwei"]),
                         (first["id"], first["occurred_at"], first["fields"]["payout_tfuelwei"]))
        self.assertEqual(again["fields"]["payout_summary"], first["fields"]["payout_summary"]
                         + "; its pending fell from 14.887 to 2.036 TFUEL, seen 2 h 29 min after the payment")
        self.assertEqual((again["native"]["pending_before_wei"], again["native"]["pending_after_wei"], again["native"]["pending_fell_at"]),
                         (str(wei(14.887)), str(wei(2.036)), payouts._utc(T0 + 150 * MIN)))
        self.assertEqual(set(again["fields"]), set(first["fields"]))
        self.assertEqual(len(self.stored()), 1)
        # The fall is used: the older rule makes no second payout of it, now or later.
        for minute in range(151, 156):
            self.node.probe_at(T0 + minute * MIN)
        self.assertEqual(len(self.node.payouts), 2)
        state = json.loads(self.node.state_file.read_text())["payouts"]
        self.assertEqual((state["drops"], state["waiting"], state["searches"]), ([], [], []))

    def test_a_fall_smaller_by_a_reward_is_still_the_check(self):
        # Six of the 14 payouts of 8 Dec: a render's reward reached the pending with the payout.
        self.node.set_pending(renderer=wei(14.887))
        self.node.probe_at(T0)
        self.node.blocks[H - 1] = paying(CALL, H - 1, T0 + 20)
        self.rise(RENDERER_PAID)
        self.node.set_pending(renderer=wei(2.036) + wei(0.077))
        self.node.probe_at(T0 + 10 * MIN)
        self.assertEqual(len(self.node.payouts), 2)
        self.assertTrue(self.node.payouts[1]["fields"]["payout_summary"].endswith("fell from 14.887 to 2.113 TFUEL, seen 9 min after the payment"))

    def test_a_pending_that_reads_0_for_a_while_is_not_the_check(self):
        # A fall larger than the payout is Theta's pause, not the payout's fall: it stays open.
        self.node.set_pending(renderer=wei(14.887))
        self.node.probe_at(T0)
        self.node.blocks[H - 1] = paying(CALL, H - 1, T0 + 20)
        self.rise(RENDERER_PAID)
        self.node.set_pending(renderer=0)
        m = self.node.probe_at(T0 + 10 * MIN)
        self.assertEqual(len(self.node.payouts), 1)
        self.assertHeld(m, "renderer_pending_tfuelwei", wei(14.887), T0 + MIN, "zero unconfirmed")

    def test_a_fall_seen_before_the_payment_is_paired_when_the_ledger_shows_it(self):
        # 1 Dec 2026: the encoder's pending fell at 00:36 UTC and the send came at 01:37.
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        m = self.node.probe_at(T0 + MIN)
        self.assertHeld(m, "encoder_pending_tfuel", 16.855, T0, "zero unconfirmed")
        self.node.height = H + 520
        self.node.probe_at(T0 + 60 * MIN)
        self.node.blocks[H + 519] = paying(SEND, H + 519, T0 + 60 * MIN + 20, wei(16.855))
        m = self.rise(wei(16.855), at=61 * MIN, height=H + 529)
        # Found and paired in the same run: sent once, with its check, and the 0 is confirmed.
        (ev,) = self.node.payouts
        self.assertEqual((ev["fields"]["payout_worker"], ev["fields"]["payout_tfuelwei"]), ("encoder", str(wei(16.855))))
        self.assertEqual(ev["fields"]["payout_summary"],
                         "encoder paid 16.855 TFUEL in block %d: a send from Theta's payout wallet; "
                         "its pending fell from 16.855 to 0 TFUEL, seen 59 min before the payment" % (H + 519))
        self.assertCurrent(m, "encoder_pending_tfuel", 0)
        self.assertEqual(self.asked(), [H + 517, H + 518, H + 519])

    def test_a_block_further_on_is_found_a_few_runs_later_and_the_rule_waits(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)  # a fall the older rule would match with the rise at once
        self.node.probe_at(T0 + MIN)
        self.node.blocks[H + 6] = paying(SEND, H + 6, T0 + 80, wei(16.855))
        self.rise(wei(16.855), at=2 * MIN)
        self.assertEqual((self.node.payouts, self.asked(2 * MIN)), ([], [H - 3, H - 2, H - 1, H]))
        self.node.probe_at(T0 + 3 * MIN)
        self.assertEqual((self.node.payouts, self.asked(3 * MIN)), ([], [H + 1, H + 2, H + 3, H + 4]))
        self.node.probe_at(T0 + 4 * MIN)
        self.assertEqual(self.asked(4 * MIN), [H + 5, H + 6])
        (ev,) = self.node.payouts
        self.assertEqual((ev["id"], ev["fields"]["payout_tx_lookup"]),
                         ("payout:0x6666666666666666666666666666666666666666666666666666666666666666", "read from block %d" % (H + 6)))

    def test_a_rise_the_blocks_do_not_show_is_left_to_the_older_rule(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.height = H + 9
        self.node.probe_at(T0 + MIN)
        self.rise(wei(16.855), at=2 * MIN, height=H + 18)
        for minute in range(3, 7):
            self.assertEqual(self.node.payouts, [])
            self.node.probe_at(T0 + minute * MIN)
        # 10 blocks before the height at the last old reading to the height at the first new one.
        self.assertEqual(sorted(self.asked()), list(range(H - 1, H + 19)))
        (ev,) = self.node.payouts
        self.assertEqual(ev["id"], "payout:encoder:%d" % (T0 + MIN))
        self.assertEqual((ev["fields"]["payout_tx"], ev["fields"]["payout_tx_lookup"]),
                         ("", "not found in blocks %d to %d" % (H - 1, H + 18)))
        self.assertEqual(ev["native"]["matched"], "the pending before the drop")

    def test_theta_giving_no_block_is_asked_once_a_run_and_given_up_after_30_runs(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        self.node.blocks_down = True
        self.rise(wei(16.855), at=2 * MIN)
        for minute in range(3, 32):
            self.assertEqual(self.node.payouts, [])
            self.node.probe_at(T0 + minute * MIN)
        self.assertEqual(self.asked(), [H - 3] * 30)
        (ev,) = self.node.payouts
        self.assertEqual(ev["fields"]["payout_tx_lookup"], "not found: Theta gave no block in 30 runs (no answer within 3 s)")
        self.assertNotIn("payout", self.node.result["metrics"].get("probe_warning") or "")
        self.node.probe_at(T0 + 32 * MIN)
        self.assertEqual(len(self.asked()), 30)

    def test_a_search_goes_on_where_it_stopped_when_theta_answers_again(self):
        self.node.probe_at(T0)
        self.node.blocks_down = True
        self.rise(RENDERER_PAID)
        self.node.probe_at(T0 + 2 * MIN)
        self.assertEqual((self.node.payouts, self.asked()), ([], [H - 3, H - 3]))
        self.node.blocks_down = False
        self.node.blocks[H - 2] = paying(CALL, H - 2, T0 + 20)
        self.node.probe_at(T0 + 3 * MIN)
        self.assertEqual(self.asked(3 * MIN), [H - 3, H - 2])
        self.assertEqual(len(self.node.payouts), 1)

    def test_a_payment_from_an_address_theta_is_not_known_to_pay_from_is_for_the_rule(self):
        other = "0x" + "b" * 40
        block = paying(SEND, H - 1, T0 + 20, wei(16.855), payer=other)
        # Without a fall of a worker's pending it is no payout: somebody sent the wallet TFUEL.
        self.node.probe_at(T0)
        self.node.blocks[H - 1] = block
        self.rise(wei(16.855))
        for minute in range(2, 8):
            self.node.probe_at(T0 + minute * MIN)
        self.assertEqual(self.node.payouts, [])
        # With the fall the older rule makes it one, and names the transaction the search found.
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + 8 * MIN)
        (ev,) = self.node.payouts
        self.assertEqual(ev["id"], "payout:encoder:%d" % (T0 + 8 * MIN))
        self.assertEqual(ev["fields"]["payout_tx"], "0x6666666666666666666666666666666666666666666666666666666666666666")
        self.assertEqual(ev["fields"]["payout_tx_lookup"],
                         "in blocks %d to %d the wallet is paid from %s, where Theta is not known to pay from" % (H - 10, H + 9, other))
        self.assertEqual(ev["native"]["payout_tx"], ev["fields"]["payout_tx"])

    def test_a_staking_reward_to_the_node_wallet_is_no_payout(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)  # even with a fall of the same amount beside it
        self.node.probe_at(T0 + MIN)
        self.node.blocks[H] = coinbase(H, T0 + 70, MINE, wei(16.855))
        self.rise(wei(16.855), at=2 * MIN)
        for minute in range(3, 10):
            self.node.probe_at(T0 + minute * MIN)
        self.assertEqual(self.node.payouts, [])
        self.assertEqual(self.asked(), [H - 3, H - 2, H - 1, H])

    def test_two_readings_far_apart_are_not_searched(self):
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        self.rise(wei(16.855), at=30 * MIN, height=H + 200)
        (ev,) = self.node.payouts
        self.assertEqual(ev["fields"]["payout_tx_lookup"], "not searched: 200 blocks between the wallet's two readings")
        self.assertEqual(self.asked(), [])

    def test_a_reading_without_a_height_is_not_searched(self):
        self.node.height = None
        self.node.probe_at(T0)
        self.node.set_pending(encoder=0)
        self.node.probe_at(T0 + MIN)
        self.rise(wei(16.855), at=2 * MIN, height=None)
        (ev,) = self.node.payouts
        self.assertEqual(ev["fields"]["payout_tx_lookup"], "not searched: no block height at the wallet's readings")
        self.assertEqual(self.asked(), [])

    def test_a_block_in_a_shape_the_search_does_not_know_is_a_warning_and_the_rule_decides(self):
        self.node.set_pending(renderer=wei(14.887))
        self.node.probe_at(T0)
        self.node.set_pending(renderer=wei(2.036))
        self.node.probe_at(T0 + MIN)
        bad = paying(CALL, H - 3, T0 + 70)
        next(e for e in bad["transactions"][1]["balance_changes"]["BalanceChanges"] if e["address"] == MINE)["delta"] = "12851000000000000000"
        self.node.blocks[H - 3] = bad
        m = self.rise(RENDERER_PAID, at=2 * MIN)
        self.assertIn("payout search: unrecognized balance change", m["probe_warning"])
        (ev,) = self.node.payouts
        self.assertEqual(ev["id"], "payout:renderer:%d" % (T0 + MIN))
        self.assertTrue(ev["fields"]["payout_tx_lookup"].startswith("not found: payout search: unrecognized balance change"))
        # The warning is of that run only.
        self.assertNotIn("payout search", self.node.probe_at(T0 + 3 * MIN).get("probe_warning") or "")

    def test_two_payments_between_two_readings_are_two_payouts(self):
        self.node.probe_at(T0)
        self.node.blocks[H - 2] = paying(SEND, H - 2, T0 + 10)
        self.node.blocks[H] = paying(CALL, H, T0 + 30)
        self.rise(ENCODER_PAID + RENDERER_PAID)
        self.assertEqual(sorted((e["fields"]["payout_worker"], e["fields"]["payout_tfuelwei"]) for e in self.node.payouts),
                         [("encoder", str(ENCODER_PAID)), ("renderer", str(RENDERER_PAID))])
        self.assertEqual(self.asked(), [H - 3, H - 2, H - 1, H])

    def test_the_heights_kept_are_those_of_the_readings_that_begin_or_end_a_balance(self):
        for minute in range(5):
            self.node.height = H + 9 * minute
            self.node.probe_at(T0 + minute * MIN)
        self.rise(RENDERER_PAID, at=5 * MIN, height=H + 45)
        history = json.loads(self.node.state_file.read_text())["wallet_history"]
        self.assertEqual(history["heights"], {str(T0): H, str(T0 + 4 * MIN): H + 36, str(T0 + 5 * MIN): H + 45})

    def test_the_events_fields_are_the_declared_ones(self):
        import yaml
        manifest = yaml.safe_load((TYPE_DIR / "manifest.yaml").read_text())
        declared = [f["name"] for f in next(e for e in manifest["telemetry"]["events"] if e["name"] == "payout")["fields"]]
        self.node.set_pending(renderer=wei(14.887))
        self.node.probe_at(T0)
        self.node.blocks[H - 1] = paying(CALL, H - 1, T0 + 20)
        self.rise(RENDERER_PAID)
        self.node.set_pending(renderer=wei(2.036))
        self.node.probe_at(T0 + 10 * MIN)
        # The same fields the first time and with the check (their order in the JSON means nothing).
        self.assertEqual(len(self.node.payouts), 2)
        for ev in self.node.payouts:
            self.assertEqual(sorted(ev["fields"]), sorted(declared))

    def test_the_probe_no_longer_asks_the_explorer_for_a_wallets_transactions(self):
        for name in ("payouts.py", "probe.py"):
            self.assertNotIn("accounttx", (TYPE_DIR / "runtime" / name).read_text(), name)


class QueuedByAnOlderVersionTests(Base):
    """edgenode <= 1.5.0 kept a payout's event in its ledger until the Explorer showed the
    transaction, and <= 1.4.5 sent the amount as TFUEL text (payout_tfuel). 1.5.1 asks the
    Explorer nothing: an event still waiting is sent once more, in this version's shape, saying
    so, and nfleet keeps one shape for a payout."""

    def test_tfuel_text_and_wei_are_each_others_reverse(self):
        for text, amount in (("7.365", 7365000000000000000), ("16.8554", 16855400000000000000), ("10", 10 ** 19),
                             ("0", 0), ("0.000000000000000001", 1), ("676676.123456789012345678", 676676123456789012345678)):
            with self.subTest(text=text):
                self.assertEqual(payouts.wei_of_text(text), amount)
                self.assertEqual(payouts.tfuel_text(amount), text)
        # Anything that is not an exact TFUEL decimal text is no amount, never 0.
        for bad in ("", "7,365", "7.", ".5", "-1", "1e3", " 1", "0.0000000000000000001", 7.365, 7, None, True, ["1"]):
            with self.subTest(bad=bad):
                self.assertIsNone(payouts.wei_of_text(bad))

    def old_event(self):
        return {"type": "payout", "occurred_at": "2026-11-01T00:48:25Z", "job_id": "payout:encoder:1793494105",
                "fields": {"payout_tfuel": "7.365", "payout_worker": "encoder", "payout_summary": "encoder pending of 7.365 TFUEL paid",
                           "payout_tx": "", "payout_tx_lookup": "looking up"},
                "native": {"worker": "encoder", "wallet_rise_wei": "7365000000000000000"}}

    def test_an_event_of_1_4_5_is_given_its_amount_in_wei(self):
        old = self.old_event()
        kept = json.loads(json.dumps(old))
        now = payouts.event_now(old)
        self.assertEqual(now["fields"], {"payout_tfuelwei": "7365000000000000000", "payout_worker": "encoder",
                                         "payout_summary": "encoder pending of 7.365 TFUEL paid",
                                         "payout_tx": "", "payout_tx_lookup": "looking up"})
        self.assertEqual(list(now["fields"])[0], "payout_tfuelwei")
        self.assertEqual(now["id"], kept["job_id"])
        self.assertEqual({k: v for k, v in now.items() if k not in ("fields", "id")},
                         {k: v for k, v in kept.items() if k not in ("fields", "job_id")})
        self.assertEqual(old, kept)  # the ledger's own entry is not changed

    def test_an_event_of_this_version_and_an_amount_that_is_no_text_are_left_as_they_are(self):
        new = self.old_event()
        new["id"] = new.pop("job_id")
        new["fields"] = {"payout_tfuelwei": "7365000000000000000", "payout_worker": "encoder"}
        self.assertEqual(payouts.event_now(new), new)
        self.assertIsNot(payouts.event_now(new), new)
        for amount in (7.365, "7,365", None):
            odd = self.old_event()
            odd["fields"]["payout_tfuel"] = amount
            expected = dict(odd, id=odd["job_id"])
            del expected["job_id"]
            with self.subTest(amount=amount):
                self.assertEqual(payouts.event_now(odd), expected)  # sent as the ledger has it: nfleet marks it

    def test_a_payout_still_waiting_for_the_explorer_is_sent_once_more_and_closed(self):
        self.node.probe_at(T0)
        # The ledger as 1.4.5 left it: one event waiting for its lookup, the amount as TFUEL text.
        state = json.loads(self.node.state_file.read_text())
        state["payouts"]["lookups"] = [{"event": self.old_event(), "wallet": MINE, "rise": "7365000000000000000",
                                        "from": T0 - 120, "to": T0 - 60, "tries": 2, "next_at": T0 + 300}]
        self.node.state_file.write_text(json.dumps(state))
        self.node.probe_at(T0 + MIN)
        (again,) = self.node.payouts
        self.assertEqual((again["id"], again["occurred_at"]), ("payout:encoder:1793494105", "2026-11-01T00:48:25Z"))
        self.assertEqual(list(again["fields"]), ["payout_tfuelwei", "payout_worker", "payout_summary", "payout_tx", "payout_tx_lookup"])
        self.assertEqual((again["fields"]["payout_tfuelwei"], again["fields"]["payout_tx"]), ("7365000000000000000", ""))
        self.assertTrue(again["fields"]["payout_tx_lookup"].startswith("not looked up: since edgenode 1.5.1"))
        self.assertEqual(json.loads(self.node.state_file.read_text())["payouts"]["lookups"], [])
        self.node.probe_at(T0 + 2 * MIN)
        self.assertEqual(len(self.node.payouts), 1)


class ManifestCoverageTests(unittest.TestCase):
    def test_every_runtime_file_exists(self):
        import yaml
        manifest = yaml.safe_load((TYPE_DIR / "manifest.yaml").read_text())
        for name in manifest["deployment"]["runtime_files"]:
            self.assertTrue((TYPE_DIR / "runtime" / name).is_file(), name)


if __name__ == "__main__":
    unittest.main()

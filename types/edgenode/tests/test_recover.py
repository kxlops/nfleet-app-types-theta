#!/usr/bin/env python3
"""A node whose edgecore has lost its peers restarts itself, and an operator can restart it.

edgecore's answers are the captured ones of test_chain_state.py (a healthy node, and the two
nodes that stood without peers for 18 and 160 hours); the workers' idle answers, the encoder's
statuses and what a restart does are in fixtures/captured-reconnect.json, captured 16 Nov 2026.
The clock is moved by the tests. No test asks a node or Theta, and none restarts anything: the
restart is a function the test gives, which only counts its calls.
"""
from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

TYPE_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TYPE_DIR / "runtime"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import probe  # noqa: E402
import recover  # noqa: E402
import test_chain_state as base  # noqa: E402

CAPTURED = json.loads((Path(__file__).parent / "fixtures" / "captured-reconnect.json").read_text())
ENCODER_IDLE = CAPTURED["idle_answers"]["edgeencoder.GetLocalStatus"]
RENDERER_IDLE = CAPTURED["idle_answers"]["edgerenderer.GetStatus"]
MANIFEST = base.MANIFEST
T0, MIN, HOUR = base.T0, 60, 3600
NO_PEERS_20 = ("no_peers", T0, 20 * MIN)


class DecisionTests(unittest.TestCase):
    """recover.decide alone: when a restart is made, and when it is not."""

    def decide(self, ledger, minute, fault=NO_PEERS_20, in_order=False, jobs=0, unknown="", online=True,
               enabled=True, age=5 * HOUR, staked=False):
        return recover.decide(ledger, T0 + minute * MIN, fault, in_order, jobs, unknown, online, enabled, age,
                              staked=staked)

    def stalled(self, since_minute, minute, kind="no_peers"):
        return (kind, T0 + since_minute * MIN, (minute - since_minute) * MIN)

    def test_the_limits_are_the_ones_the_manifest_and_the_readme_state(self):
        self.assertEqual(recover.RECOVER_AFTER_SECONDS, 20 * MIN)
        self.assertEqual(recover.STAKED_JOB_WAIT_SECONDS, 10 * MIN)
        self.assertEqual(recover.RETRY_WAIT_SECONDS, (30 * MIN, 1 * HOUR, 2 * HOUR, 4 * HOUR))
        self.assertEqual(recover.MAX_ATTEMPTS, 5)
        self.assertEqual(recover.TAIL_RETRY_WAIT_SECONDS, 12 * HOUR)
        self.assertEqual(recover.IN_ORDER_SECONDS, 30 * MIN)
        # The waits grow, and none is shorter than the time a restart gets to show that it helped.
        waits = recover.RETRY_WAIT_SECONDS
        self.assertTrue(all(b > a for a, b in zip(waits, waits[1:])))
        self.assertGreaterEqual(waits[0], recover.RECOVER_AFTER_SECONDS)
        self.assertGreater(recover.TAIL_RETRY_WAIT_SECONDS, waits[-1])

    def test_no_restart_before_20_minutes_and_one_at_20(self):
        ledger = {}
        for minute in range(0, 20):
            out = self.decide(ledger, minute, fault=self.stalled(0, minute))
            self.assertFalse(out["restart"], minute)
            self.assertEqual((out["status"], out["attempts"]), ("", 0))
        out = self.decide(ledger, 20, fault=self.stalled(0, 20))
        self.assertTrue(out["restart"])
        self.assertFalse(out["job_preempted"])
        self.assertFalse(out["tail_retry"])
        self.assertEqual(out["reason"], "edgecore had no peers for 20 min")
        self.assertEqual(out["status"], "restarting the node now: edgecore had no peers for 20 min (automatic restart 1 of 5)")
        self.assertEqual(ledger, {"attempts": 1, "first_attempt_at": T0 + 20 * MIN, "last_attempt_at": T0 + 20 * MIN})

    def test_the_wait_grows_through_five_rapid_tries_then_slow_12h_tail(self):
        ledger, made, tail_flags = {}, [], []
        status_after_5 = None
        for minute in range(0, 3 * 24 * 60):
            out = self.decide(ledger, minute, fault=self.stalled(0, minute))
            if out["restart"]:
                made.append(minute)
                tail_flags.append(out["tail_retry"])
            if minute == 600:
                status_after_5 = out
        # 5 rapid tries: 20 min after peers went, then +30m, +1h, +2h, +4h (470);
        # then bounded 12h (720 min) slow tail retries at 1190, 1910, 2630, 3350, 4070.
        self.assertEqual(made[:5], [20, 50, 110, 230, 470])
        self.assertEqual([b - a for a, b in zip(made[:5], made[1:5])], [30, 60, 120, 240])
        self.assertEqual(made[5:], [1190, 1910, 2630, 3350, 4070])
        self.assertEqual(tail_flags[:5], [False] * 5)
        self.assertEqual(tail_flags[5:], [True] * 5)
        self.assertEqual(status_after_5["attempts"], 5)
        self.assertTrue(status_after_5["warn"])
        self.assertEqual(
            status_after_5["status"],
            "the node restarted itself 5 times since 08:20 UTC, the last time at 15:50 UTC, "
            "and edgecore is still not in order; the next slow automatic retry is due at 17 Nov 03:50 UTC "
            "(or run 'reconnect' now)",
        )

    def test_tail_retry_requires_online_and_enabled(self):
        ledger = {}
        for minute in range(0, 500):
            self.decide(ledger, minute, fault=self.stalled(0, minute))
        self.assertEqual(ledger["attempts"], 5)
        # Offline across the 12h mark: no tail retry while Theta does not answer.
        for minute in range(500, 1500):
            out = self.decide(ledger, minute, fault=self.stalled(0, minute), online=False)
            self.assertFalse(out["restart"], minute)
        self.assertEqual(ledger["attempts"], 5)
        self.assertIn("Theta's servers gave no answer", out["status"])
        # Disabled: no tail retry even when online.
        out_off = self.decide(ledger, 1500, fault=self.stalled(0, 1500), online=True, enabled=False)
        self.assertFalse(out_off["restart"])
        self.assertEqual(ledger["attempts"], 5)
        # Re-enabled and online: slow retry 6 fires now.
        out_on = self.decide(ledger, 1501, fault=self.stalled(0, 1501), online=True, enabled=True)
        self.assertTrue(out_on["restart"])
        self.assertTrue(out_on["tail_retry"])
        self.assertEqual(out_on["attempts"], 6)
        self.assertIn("automatic slow retry 6", out_on["status"])

    def test_staked_node_caps_job_deferral_at_10_minutes(self):
        # 1. Short job (finishes after 4 min of deferral): restarts cleanly without preemption.
        ledger = {}
        for minute in range(20, 24):
            out = self.decide(ledger, minute, fault=self.stalled(0, minute), jobs=1, staked=True)
            self.assertFalse(out["restart"], minute)
            self.assertTrue(out["warn"])
            self.assertIn("staked node restarts at 08:30 UTC if still running", out["status"])
        out_done = self.decide(ledger, 24, fault=self.stalled(0, 24), jobs=0, staked=True)
        self.assertTrue(out_done["restart"])
        self.assertFalse(out_done["job_preempted"])
        self.assertNotIn("job_wait_since", ledger)

        # 2. Long CPU Blender job: defers 10 min (minutes 20..29), preempts at minute 30.
        ledger = {}
        for minute in range(20, 30):
            out = self.decide(ledger, minute, fault=self.stalled(0, minute), jobs=1, staked=True)
            self.assertFalse(out["restart"], minute)
            self.assertFalse(out["job_preempted"])
        out_pre = self.decide(ledger, 30, fault=self.stalled(0, 30), jobs=1, staked=True)
        self.assertTrue(out_pre["restart"])
        self.assertTrue(out_pre["job_preempted"])
        self.assertEqual(out_pre["attempts"], 1)
        self.assertNotIn("job_wait_since", ledger)

        # 3. Unknown job state (jobs=None) still waits even on a staked node.
        ledger = {}
        for minute in range(20, 90):
            out = self.decide(ledger, minute, fault=self.stalled(0, minute), jobs=None,
                              unknown="edgeencoder gave no answer", staked=True)
            self.assertFalse(out["restart"], minute)

        # 4. Offline while a job runs: never preempts while offline; gives 10 min once online returns.
        ledger = {}
        for minute in range(20, 200):
            out = self.decide(ledger, minute, fault=self.stalled(0, minute), jobs=1, online=False, staked=True)
            self.assertFalse(out["restart"], minute)
        for minute in range(200, 210):
            out = self.decide(ledger, minute, fault=self.stalled(0, minute), jobs=1, online=True, staked=True)
            self.assertFalse(out["restart"], minute)
        out_after_wan = self.decide(ledger, 210, fault=self.stalled(0, 210), jobs=1, online=True, staked=True)
        self.assertTrue(out_after_wan["restart"])
        self.assertTrue(out_after_wan["job_preempted"])

    def test_between_two_restarts_it_says_when_the_next_is_due(self):
        ledger = {}
        self.decide(ledger, 20)
        out = self.decide(ledger, 35, fault=self.stalled(0, 35))
        self.assertEqual((out["restart"], out["warn"]), (False, True))
        self.assertEqual(out["status"], "the node restarted itself once, the last time at 08:20 UTC; "
                                        "the next automatic restart (2 of 5) is due at 08:50 UTC")

    def test_never_while_a_job_is_running(self):
        ledger = {}
        for minute in range(20, 20 + 24 * 60):
            out = self.decide(ledger, minute, fault=self.stalled(0, minute), jobs=1)
            self.assertFalse(out["restart"], minute)
        self.assertEqual(out["status"], "automatic restart 1 of 5 is due and waits: a job is running")
        self.assertTrue(out["warn"])
        self.assertEqual(ledger, {})  # a restart that was not made is not counted
        out = self.decide(ledger, 2000, fault=self.stalled(0, 2000), jobs=2)
        self.assertEqual(out["status"], "automatic restart 1 of 5 is due and waits: 2 jobs are running")
        # The job ends: the restart is made in that run.
        self.assertTrue(self.decide(ledger, 2001, fault=self.stalled(0, 2001), jobs=0)["restart"])

    def test_a_job_also_holds_back_the_second_restart_when_its_wait_is_over(self):
        ledger = {}
        self.assertTrue(self.decide(ledger, 20)["restart"])
        self.assertFalse(self.decide(ledger, 50, fault=self.stalled(0, 50), jobs=1)["restart"])
        self.assertFalse(self.decide(ledger, 75, fault=self.stalled(0, 75), jobs=1)["restart"])
        out = self.decide(ledger, 76, fault=self.stalled(0, 76))
        self.assertTrue(out["restart"])
        # The third waits an hour from the second as it was made, not from when it was due.
        self.assertFalse(self.decide(ledger, 135, fault=self.stalled(0, 135))["restart"])
        self.assertTrue(self.decide(ledger, 136, fault=self.stalled(0, 136))["restart"])

    def test_not_known_whether_a_job_runs_is_not_no_job(self):
        ledger = {}
        out = self.decide(ledger, 30, jobs=None, unknown="edgeencoder gave no answer")
        self.assertFalse(out["restart"])
        self.assertEqual(out["status"], "automatic restart 1 of 5 is due and waits: "
                                        "whether a job is running is not known (edgeencoder gave no answer)")
        self.assertEqual(ledger, {})

    def test_no_restart_while_thetas_servers_do_not_answer(self):
        # An outage of the network is not mended by a restart, and must not use up the five.
        ledger = {}
        for minute in range(20, 20 + 12 * 60):
            out = self.decide(ledger, minute, fault=self.stalled(0, minute), online=False)
            self.assertFalse(out["restart"], minute)
        self.assertIn("Theta's servers gave no answer in this run either", out["status"])
        self.assertEqual(ledger, {})
        # The network is back and edgecore still has no peers: now it restarts, as the first of five.
        out = self.decide(ledger, 741, fault=self.stalled(0, 741))
        self.assertTrue(out["restart"])
        self.assertEqual(out["reason"], "edgecore had no peers for 12 h 21 min")
        self.assertEqual(out["attempts"], 1)

    def test_a_container_that_just_started_gets_its_20_minutes(self):
        # Someone restarted the node 5 minutes ago (nfleet, an operator, Docker): no restart on top.
        ledger = {}
        out = self.decide(ledger, 40, fault=self.stalled(0, 40), age=5 * MIN)
        self.assertFalse(out["restart"])
        self.assertEqual(out["status"], "the container started 5 min ago; automatic restart 1 of 5 is due at 08:55 UTC "
                                        "if edgecore is still not in order")
        self.assertFalse(self.decide(ledger, 54, fault=self.stalled(0, 54), age=19 * MIN + 59)["restart"])
        self.assertTrue(self.decide(ledger, 55, fault=self.stalled(0, 55), age=20 * MIN)["restart"])
        # An age that is not known is not an age of 0, and not a go-ahead.
        out = self.decide({}, 40, fault=self.stalled(0, 40), age=None)
        self.assertFalse(out["restart"])
        self.assertIn("how long the container has run is not known", out["status"])

    def test_switched_off_makes_no_restart_and_says_so(self):
        ledger = {}
        self.assertEqual(self.decide(ledger, 10, fault=self.stalled(0, 10), enabled=False)["status"], "")
        out = self.decide(ledger, 600, fault=self.stalled(0, 600), enabled=False)
        self.assertEqual((out["restart"], out["warn"]), (False, True))
        self.assertIn("automatic restart is switched off for this node", out["status"])
        self.assertEqual(ledger, {})

    def test_a_height_that_stands_still_is_a_reason_too(self):
        out = self.decide({}, 25, fault=self.stalled(0, 25, kind="height"))
        self.assertTrue(out["restart"])
        self.assertEqual(out["reason"], "edgecore's block height had not moved for 25 min")

    def test_in_order_for_30_minutes_counts_the_restarts_anew(self):
        ledger = {}
        self.assertTrue(self.decide(ledger, 20)["restart"])
        out = self.decide(ledger, 21, fault=None, in_order=True)
        self.assertEqual((out["attempts"], out["warn"]), (1, False))
        self.assertEqual(out["status"], "in order again since 08:21 UTC after one automatic restart")
        self.assertEqual(self.decide(ledger, 50, fault=None, in_order=True)["attempts"], 1)
        out = self.decide(ledger, 51, fault=None, in_order=True)
        self.assertEqual((out["attempts"], out["status"]), (0, ""))
        # The next loss of peers is the first restart of five again.
        out = self.decide(ledger, 100, fault=self.stalled(80, 100))
        self.assertEqual((out["restart"], out["attempts"]), (True, 1))

    def test_peers_that_come_back_for_a_few_minutes_do_not_start_a_new_series(self):
        # After every restart the node has peers for 10 minutes and then loses them again:
        # brief recoveries (< 30 min) never reset back into a rapid 20-minute restart loop;
        # after 5 rapid tries, restarts stay bounded at 12 hours apart.
        ledger, made, lost = {}, [], 0
        for minute in range(0, 4 * 24 * 60):
            up = bool(made) and minute - made[-1] <= 10
            if up:
                lost = minute + 1
                self.decide(ledger, minute, fault=None, in_order=True)
                continue
            if self.decide(ledger, minute, fault=self.stalled(lost, minute))["restart"]:
                made.append(minute)
        self.assertGreaterEqual(len(made), 5)
        # Attempt 1 at 20, up minutes 21..30, lost at 31 -> 20 min fault due at 51 (+31), then +60, +120, +240.
        self.assertEqual([b - a for a, b in zip(made[:5], made[1:5])], [31, 60, 120, 240])
        # Every tail retry after the 5th is spaced by at least 12 hours (720 min).
        for a, b in zip(made[4:], made[5:]):
            self.assertGreaterEqual(b - a, 12 * 60)

    def test_a_run_that_does_not_know_keeps_both_clocks(self):
        ledger = {}
        self.decide(ledger, 20)
        self.decide(ledger, 21, fault=None, in_order=True)
        self.decide(ledger, 30, fault=None, in_order=None)  # edgecore gave no answer in this run
        self.assertEqual(ledger["in_order_since"], T0 + 21 * MIN)
        self.assertEqual(ledger["attempts"], 1)
        # Known not to be in order (behind Theta, say): the 30 minutes start again.
        self.decide(ledger, 31, fault=None, in_order=False)
        self.assertNotIn("in_order_since", ledger)

    def test_a_ledger_it_cannot_read_is_not_believed(self):
        for broken in ({"attempts": 3}, {"attempts": 3, "last_attempt_at": "yesterday"},
                       {"attempts": 3, "last_attempt_at": T0 + 99 * HOUR},  # ahead of now: the clock was set back
                       {"attempts": True, "last_attempt_at": T0}, {"attempts": "5", "last_attempt_at": T0}):
            ledger = dict(broken)
            out = self.decide(ledger, 20)
            self.assertEqual((out["restart"], out["attempts"]), (True, 1), broken)

    def test_times_on_another_day_carry_their_day(self):
        self.assertEqual(recover._at(T0, T0 + 5), "08:00 UTC")
        self.assertEqual(recover._at(T0, T0 + 24 * HOUR), "16 Nov 08:00 UTC")
        self.assertEqual([recover.span(s) for s in (59, 60, 1259, 3600, 6660, 28200)],
                         ["0 min", "1 min", "20 min", "1 h", "1 h 51 min", "7 h 50 min"])


class RunningJobsTests(unittest.TestCase):
    """probe.running_jobs: what the workers say of their jobs, from their captured answers."""

    def test_the_captured_idle_answers_are_no_job(self):
        self.assertEqual(ENCODER_IDLE["status"], "success")
        self.assertEqual(RENDERER_IDLE["current_jobs"], [])
        self.assertEqual(probe.running_jobs(ENCODER_IDLE, RENDERER_IDLE), (0, ""))

    def test_every_status_the_fleet_has_reported_is_known(self):
        for status in CAPTURED["encoder_statuses_seen"]["samples"]:
            if status == "":
                continue
            jobs, why = probe.running_jobs(dict(ENCODER_IDLE, status=status), RENDERER_IDLE)
            self.assertEqual(why, "", status)
            self.assertEqual(jobs, 1 if status in ("transcoding", "uploading", "downloading") else 0, status)

    def test_a_render_job_counts(self):
        # Synthetic: one entry with the keys docs/theta-api.md names for current_jobs.
        job = {"id": 63124136, "type": "render_blender", "start_timestamp": 1794816000, "max_runtime": 3600}
        self.assertEqual(probe.running_jobs(ENCODER_IDLE, dict(RENDERER_IDLE, current_jobs=[job])), (1, ""))
        self.assertEqual(probe.running_jobs(dict(ENCODER_IDLE, status="transcoding"),
                                            dict(RENDERER_IDLE, current_jobs=[job])), (2, ""))

    def test_what_it_does_not_know_is_not_0(self):
        for encoder, renderer, why in (
                (None, RENDERER_IDLE, "edgeencoder gave no answer"),
                (ENCODER_IDLE, None, "edgerenderer gave no answer"),
                (dict(ENCODER_IDLE, status="queued"), RENDERER_IDLE,
                 'edgeencoder reports a status this probe does not know: "queued"'),
                (dict(ENCODER_IDLE, status=""), RENDERER_IDLE, 'edgeencoder reports a status this probe does not know: ""'),
                (dict(ENCODER_IDLE, status=3), RENDERER_IDLE, "edgeencoder reports a status this probe does not know: 3"),
                (ENCODER_IDLE, dict(RENDERER_IDLE, current_jobs=None), "edgerenderer.GetStatus: unrecognized current_jobs null"),
                (ENCODER_IDLE, dict(RENDERER_IDLE, current_jobs={"n": 1}),
                 'edgerenderer.GetStatus: unrecognized current_jobs {"n": 1}'),
                (ENCODER_IDLE, {k: v for k, v in RENDERER_IDLE.items() if k != "current_jobs"},
                 "edgerenderer.GetStatus: unrecognized current_jobs null")):
            self.assertEqual(probe.running_jobs(encoder, renderer), (None, why))

    def test_a_worker_that_is_switched_off_runs_none(self):
        self.assertEqual(probe.running_jobs(False, False), (0, ""))
        self.assertEqual(probe.running_jobs(False, RENDERER_IDLE), (0, ""))


class RecoveryCase(base.ChainStateCase):
    """A node as in test_chain_state.py, probed by the collector as main() runs it: with a
    restart, which here only counts, and a container age the test sets."""

    def setUp(self):
        # These tests make thousands of probe runs, each of which saves its ledger: the ledger
        # is kept in memory (/dev/shm) where there is one.
        self._shm = patch.object(tempfile, "tempdir", "/dev/shm") if os.access("/dev/shm", os.W_OK) else None
        if self._shm:
            self._shm.start()
        try:
            super().setUp()
        finally:
            if self._shm:
                self._shm.stop()
        # The wallet's balances come from the saved figures; a test that loses them (an unreadable
        # ledger) must not ask Theta's server for them either.
        self._patches.append(patch.object(probe, "_get_account", lambda wallet, timeout: ("3000000000000000000", "0")))
        self._patches[-1].start()
        self.restarts = []            # the time of every restart the probe asked for
        self.restart_error = None
        self.age = 5 * HOUR
        self.encoder_status = None    # another status than the captured idle one
        self.render_jobs = None       # another current_jobs than the captured empty list
        self.staked_tfuelwei = None   # active stake figure returned by staking.collect, in wei
        self.proc_dir = None          # optional synthetic /proc directory for peer cache tests
        self.seed_discover = None     # optional mock seed discovery for seed assist tests
        self.state_dir = self.state_file.parent

    def collect(self, holder, state, budget):
        figures, payments, warnings = super().collect(holder, state, budget)
        if self.staked_tfuelwei is not None:
            figures["staked_tfuelwei"] = self.staked_tfuelwei
            figures["stake_known"] = True
            figures["eenp_staked"] = self.staked_tfuelwei > 0
        return figures, payments, warnings

    def restart(self, delay=None):
        if self.restart_error is not None:
            raise self.restart_error
        self.restarts.append(self.now)

    def query(self, port, method):
        answer = super().query(port, method)
        if method == "edgeencoder.GetLocalStatus":
            answer = dict(ENCODER_IDLE)
            if self.encoder_status is not None:
                answer["status"] = self.encoder_status
        if method == "edgerenderer.GetStatus" and self.render_jobs is not None:
            answer["current_jobs"] = self.render_jobs
        return answer

    def probe_at(self, now, collect=True):
        self.now = now
        kwargs = {}
        if self.proc_dir is not None:
            kwargs["proc"] = self.proc_dir
        if self.seed_discover is not None:
            kwargs["seed_discover"] = self.seed_discover
        return probe.observe(base.SETTINGS, running=base.RUNNING, query=self.query, collect_extended=collect,
                             state_path=self.state_file, restart=self.restart, node_age=lambda: self.age, **kwargs)

    def lose_peers(self):
        """Six healthy minutes, then edgecore answers what edgenode-0009 answered: no peers and
        a height that does not move. The first run without peers is minute 6."""
        self.theta = base.THETA
        self.minutes(0, 5, advance=9)
        self.stall("edgenode-0009")
        self.theta = self.height

    def restart_events(self, res):
        return [e for e in res["events"] if e["type"] == "core_reconnect"]

    def command(self, name, app_id="edgenode-0009"):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = recover.main(argv=["recover.py", name], env={"NFLEET_APP_ID": app_id}, state_dir=self.state_dir,
                                query=self.query, restart=self.restart, now=self.now, settings=base.SETTINGS)
        return code, out.getvalue()


class AutomaticRestartTests(RecoveryCase):
    def test_a_healthy_node_restarts_nothing_and_says_it_is_on(self):
        self.theta = base.THETA
        res = self.minutes(0, 120, advance=9)
        self.assertEqual(self.restarts, [])
        m = res["metrics"]
        self.assertEqual((m["auto_reconnect"], m["reconnect_attempts"], m["reconnect_status"]), ("on", 0, ""))
        self.assertNotIn("probe_warning", m)
        self.assertEqual(base.app_state(res), "ok")

    def test_after_20_minutes_without_peers_the_node_restarts_with_an_event(self):
        self.lose_peers()
        res = self.minutes(6, 25)
        self.assertEqual(self.restarts, [])
        self.assertEqual(res["metrics"]["reconnect_status"], "")
        self.assertEqual(base.app_state(res), "connecting")

        res = self.minutes(26, 26)
        self.assertEqual(self.restarts, [T0 + 26 * MIN])
        events = self.restart_events(res)
        self.assertEqual(len(events), 1)
        ev = events[0]
        self.assertEqual(ev["occurred_at"], "2026-11-16T08:26:00Z")
        self.assertEqual(ev["fields"], {"restart_summary": "restarted the node: edgecore had no peers for 20 min",
                                        "restart_by": "automatic, restart 1 of 5"})
        self.assertEqual(ev["restart_reason"], "restarted the node to reconnect edgecore: "
                                               "edgecore had no peers for 20 min (automatic, restart 1 of 5)")
        self.assertEqual(ev["native"], {
            "fault": "no_peers", "fault_since": "2026-11-16T08:06:00Z", "fault_seconds": 1200,
            "peer_count": 0, "block_height": 36697373, "blocks_behind": res["metrics"]["blocks_behind"],
            "attempt": 1, "max_attempts": 5})
        # nfleet reads every positive number at the top level of an event as an amount.
        for key, value in ev.items():
            self.assertIsInstance(value, (str, dict), key)
        self.assertEqual(res["metrics"]["reconnect_attempts"], 1)
        self.assertEqual(res["metrics"]["reconnect_status"],
                         "restarting the node now: edgecore had no peers for 20 min (automatic restart 1 of 5)")
        # The restart is on record before it is asked for.
        self.assertEqual(self.saved()["recovery"]["attempts"], 1)

    def test_a_restart_that_helped_is_the_end_of_it(self):
        self.lose_peers()
        self.minutes(6, 26)
        self.age = 0
        self.peers = list(base.PEERS[:11])   # measured on the test node: 11 peers 15 seconds after the start
        self.height = self.theta + 9
        res = None
        for minute in range(27, 90):
            self.age += MIN
            res = self.minutes(minute, minute, advance=9)
            self.assertEqual(self.restart_events(res), [])
            if minute == 27:
                self.assertEqual(base.app_state(res), "ok")
                self.assertEqual(res["metrics"]["reconnect_status"], "in order again since 08:27 UTC after one automatic restart")
                self.assertNotIn("probe_warning", res["metrics"])
        self.assertEqual(self.restarts, [T0 + 26 * MIN])
        self.assertEqual((res["metrics"]["reconnect_attempts"], res["metrics"]["reconnect_status"]), (0, ""))

    def test_restarts_that_do_not_help_come_less_often_and_enter_12h_tail(self):
        self.lose_peers()
        res = self.minutes(6, 40)
        self.assertEqual(base.app_state(res), "degraded")
        self.assertEqual(res["metrics"]["probe_warning"].split("; ")[-2:],
                         ["the node restarted itself once, the last time at 08:26 UTC",
                          "the next automatic restart (2 of 5) is due at 08:56 UTC"])
        res_after_5 = self.minutes(41, 600)
        self.assertEqual([(t - T0) // MIN for t in self.restarts], [26, 56, 116, 236, 476])
        self.assertEqual(base.app_state(res_after_5), "degraded")
        self.assertFalse(res_after_5["checks"]["chain_progress"])
        m5 = res_after_5["metrics"]
        self.assertEqual(m5["reconnect_attempts"], 5)
        self.assertEqual(
            m5["reconnect_status"],
            "the node restarted itself 5 times since 08:26 UTC, the last time at 15:56 UTC, "
            "and edgecore is still not in order; the next slow automatic retry is due at 17 Nov 03:56 UTC "
            "(or run 'reconnect' now)",
        )
        self.assertTrue(m5["probe_warning"].endswith(m5["reconnect_status"]))

        # Slow tail retry 6 fires 12 hours (720 min) after attempt 5 (476 + 720 = 1196).
        res_tail = self.minutes(601, 1196)
        self.assertEqual([(t - T0) // MIN for t in self.restarts], [26, 56, 116, 236, 476, 1196])
        ev_tail = self.restart_events(res_tail)[0]
        self.assertEqual(ev_tail["fields"]["restart_by"], "automatic, slow retry 6")
        self.assertTrue(ev_tail["native"]["tail_retry"])
        self.assertEqual(ev_tail["native"]["attempt"], 6)

        res_24h = self.minutes(1197, 24 * 60)
        self.assertEqual(len(self.restarts), 6)
        self.assertEqual(base.app_state(res_24h), "degraded")
        m24 = res_24h["metrics"]
        self.assertEqual(m24["reconnect_attempts"], 6)
        self.assertEqual(self.now, T0 + 24 * HOUR)   # a day on: the times carry their day
        self.assertTrue(m24["probe_warning"].startswith("edgecore has had no peers since 16 Nov 08:06 UTC; "), m24["probe_warning"])
        self.assertTrue(m24["probe_warning"].endswith(m24["reconnect_status"]))

    def test_staked_node_preempts_long_render_job_after_10_minutes_while_unstaked_waits(self):
        # 1. Staked node (500,000 TFUEL) with a multi-hour Blender render: defers 10 min, then preempts.
        self.staked_tfuelwei = 500000 * 10 ** 18
        self.lose_peers()
        self.render_jobs = [{"id": 63679909, "type": "render_blender", "start_timestamp": 1794816000, "max_runtime": 28800}]
        res_wait = self.minutes(6, 35)
        self.assertEqual(self.restarts, [])
        self.assertIn("staked node restarts at 08:36 UTC if still running", res_wait["metrics"]["reconnect_status"])
        self.assertIn("staked node restarts at 08:36 UTC if still running", res_wait["metrics"]["probe_warning"])

        res_go = self.minutes(36, 36)
        self.assertEqual(self.restarts, [T0 + 36 * MIN])
        ev = self.restart_events(res_go)[0]
        self.assertTrue(ev["native"]["job_preempted"])
        self.assertEqual(ev["native"]["active_jobs_preempted"], 1)
        for key, value in ev.items():
            self.assertIsInstance(value, (str, dict), key)

        # 2. Explicitly unstaked node (staked_tfuelwei == 0): keeps waiting indefinitely.
        self.tearDown()
        self.setUp()
        self.staked_tfuelwei = 0
        self.lose_peers()
        self.render_jobs = [{"id": 63679909, "type": "render_blender", "start_timestamp": 1794816000, "max_runtime": 28800}]
        res_unstaked = self.minutes(6, 300)
        self.assertEqual(self.restarts, [])
        self.assertEqual(res_unstaked["metrics"]["reconnect_status"],
                         "automatic restart 1 of 5 is due and waits: a job is running")

    def test_peers_back_for_30_minutes_after_it_gave_up_and_it_tries_again(self):
        self.lose_peers()
        self.minutes(6, 600)
        self.assertEqual(len(self.restarts), 5)
        self.peers = list(base.PEERS)
        self.height = self.theta + 9
        res = self.minutes(601, 640, advance=9)
        self.assertEqual((base.app_state(res), res["metrics"]["reconnect_attempts"]), ("ok", 0))
        self.peers = []                      # the height last moved at minute 640, the peers went at 641
        self.minutes(641, 659)
        self.assertEqual(len(self.restarts), 5)
        res = self.minutes(660, 660)
        self.assertEqual(len(self.restarts), 6)
        self.assertEqual(self.restart_events(res)[0]["fields"]["restart_summary"],
                         "restarted the node: edgecore's block height had not moved for 20 min")
        self.assertEqual(self.restart_events(res)[0]["fields"]["restart_by"], "automatic, restart 1 of 5")

    def test_never_while_a_job_is_running(self):
        self.lose_peers()
        self.encoder_status = "transcoding"   # a status the fleet's encoders have reported
        res = self.minutes(6, 300)
        self.assertEqual(self.restarts, [])
        self.assertEqual(res["metrics"]["active_jobs"], 1)
        self.assertEqual(res["metrics"]["reconnect_status"], "automatic restart 1 of 5 is due and waits: a job is running")
        self.assertIn("automatic restart 1 of 5 is due and waits: a job is running", res["metrics"]["probe_warning"])
        self.assertEqual(res["metrics"]["reconnect_attempts"], 0)

        self.encoder_status = "uploading"
        self.minutes(301, 310)
        self.encoder_status = None
        self.render_jobs = [{"id": 63124136, "type": "render_blender", "start_timestamp": 1794816000, "max_runtime": 3600}]
        self.minutes(311, 320)
        self.assertEqual(self.restarts, [])

        self.render_jobs = None               # the job has ended: the restart is made in that run
        res = self.minutes(321, 321)
        self.assertEqual(self.restarts, [T0 + 321 * MIN])
        self.assertEqual(self.restart_events(res)[0]["fields"]["restart_summary"],
                         "restarted the node: edgecore had no peers for 5 h 15 min")

    def test_a_job_state_it_does_not_know_is_not_no_job(self):
        self.lose_peers()
        self.encoder_status = "queued"
        res = self.minutes(6, 60)
        self.assertEqual(self.restarts, [])
        self.assertIn('whether a job is running is not known (edgeencoder reports a status this probe does not know: "queued")',
                      res["metrics"]["probe_warning"])
        self.encoder_status = None
        self.render_jobs = "none"
        res = self.minutes(61, 70)
        self.assertEqual(self.restarts, [])
        self.assertIn('edgerenderer.GetStatus: unrecognized current_jobs "none"', res["metrics"]["reconnect_status"])

    def test_a_worker_that_gives_no_answer_is_not_no_job(self):
        self.lose_peers()
        self.minutes(6, 20)
        # The encoder stops answering: for 15 minutes its saved answer (idle) stands in for the
        # app's state, and is not taken as its word that no job runs.
        self.down = {"edgeencoder.GetLocalStatus", "edgeencoder.GetStatus"}
        res = self.minutes(21, 30)
        self.assertEqual(self.restarts, [])
        self.assertIn("whether a job is running is not known (edgeencoder gave no answer)", res["metrics"]["probe_warning"])
        res = self.minutes(31, 90)   # the saved answer has ended
        self.assertEqual(self.restarts, [])
        self.assertIn("edgeencoder gave no answer", res["metrics"]["reconnect_status"])
        self.down = set()
        self.minutes(91, 91)
        self.assertEqual(self.restarts, [T0 + 91 * MIN])

    def test_no_restart_while_thetas_servers_give_no_answer(self):
        self.lose_peers()
        self.minutes(6, 10)
        theta, self.theta = self.theta, None   # the network is down: no peers, and no answer from Theta
        res = self.minutes(11, 700)
        self.assertEqual(self.restarts, [])
        self.assertEqual(res["metrics"]["reconnect_attempts"], 0)
        self.assertIn("Theta's servers gave no answer in this run either, so the network may be down",
                      res["metrics"]["probe_warning"])
        self.assertEqual(base.app_state(res), "degraded")
        self.theta = theta + 700 * 9           # the network is back, and edgecore has not reconnected
        res = self.minutes(701, 701)
        self.assertEqual(self.restarts, [T0 + 701 * MIN])
        self.assertEqual(self.restart_events(res)[0]["fields"]["restart_by"], "automatic, restart 1 of 5")

    def test_a_height_that_stands_still_with_peers_restarts_too(self):
        self.theta = base.THETA
        self.minutes(0, 5, advance=9)
        res = self.minutes(6, 24)            # peers, and a height that stays where it was at minute 5 while Theta goes on
        self.assertEqual(self.restarts, [])
        self.assertGreater(res["metrics"]["peer_count"], 0)
        res = self.minutes(25, 25)
        self.assertEqual(self.restarts, [T0 + 25 * MIN])
        self.assertEqual(self.restart_events(res)[0]["fields"]["restart_summary"],
                         "restarted the node: edgecore's block height had not moved for 20 min")

    def test_a_pause_of_theta_itself_restarts_nothing(self):
        self.theta = base.THETA
        self.minutes(0, 5, advance=9)
        self.theta = None
        for minute in range(6, 200):          # Theta stands still, and the node is level with it
            self.theta = self.height
            res = self.probe_at(T0 + minute * MIN)
        self.assertEqual(self.restarts, [])
        self.assertEqual(base.app_state(res), "ok")

    def test_a_container_that_was_just_started_is_not_restarted_on_top(self):
        self.lose_peers()
        self.minutes(6, 24)
        self.age = 60                         # an operator restarted the app with nfleet a minute ago
        for minute in range(25, 44):
            res = self.minutes(minute, minute)
            self.age += MIN
        self.assertEqual(self.restarts, [])
        self.assertIn("the container started 19 min ago; automatic restart 1 of 5 is due at 08:44 UTC",
                      res["metrics"]["probe_warning"])
        self.minutes(44, 44)
        self.assertEqual(self.restarts, [T0 + 44 * MIN])

    def test_health_and_check_mode_restart_nothing(self):
        self.lose_peers()
        self.minutes(6, 25)
        with patch.dict(probe.os.environ, {"NFLEET_PROBE_MODE": "check"}):
            res = self.probe_at(T0 + 26 * MIN)
            self.assertEqual((self.restarts, res["events"]), ([], []))
        res = self.probe_at(T0 + 26 * MIN, collect=False)
        self.assertEqual((self.restarts, res["events"]), ([], []))
        self.assertNotIn("reconnect_attempts", res["metrics"])
        # main() gives the restart to a collector run only.
        seen = []

        def observe(settings, **kwargs):
            seen.append(kwargs)
            return {"ready": True, "status": "ok", "identity": "", "checks": {}, "metrics": {}, "events": []}

        with patch.object(probe, "observe", observe), patch.object(probe, "application", lambda: base.SETTINGS), \
                patch.object(probe, "STATE_FILE", self.state_file), contextlib.redirect_stdout(io.StringIO()):
            with patch.object(probe.sys, "argv", ["probe.py"]):
                probe.main()
            with patch.object(probe.sys, "argv", ["probe.py", "--health"]):
                probe.main()
            with patch.object(probe.sys, "argv", ["probe.py"]), patch.dict(probe.os.environ, {"NFLEET_PROBE_MODE": "check"}):
                probe.main()
        self.assertEqual([k["restart"] for k in seen], [recover.restart_soon, None, None])
        self.assertEqual([k["collect_extended"] for k in seen], [True, False, False])

    def test_a_restart_that_is_not_on_record_is_not_made(self):
        self.lose_peers()
        self.minutes(6, 25)
        with patch.object(probe, "_save_state", lambda state, path=None: False):
            res = self.minutes(26, 26)
        self.assertEqual(self.restarts, [])
        self.assertEqual(self.restart_events(res), [])
        self.assertIn("the automatic restart was not made: the telemetry ledger could not be saved",
                      res["metrics"]["probe_warning"])
        # The ledger can be written again: the restart is made, as the first.
        res = self.minutes(27, 27)
        self.assertEqual(self.restarts, [T0 + 27 * MIN])
        self.assertEqual(self.restart_events(res)[0]["fields"]["restart_by"], "automatic, restart 1 of 5")

    def test_a_restart_that_cannot_be_started_is_not_reported_as_made(self):
        self.lose_peers()
        self.minutes(6, 25)
        self.restart_error = OSError("Resource temporarily unavailable")
        res = self.minutes(26, 26)
        self.assertEqual(self.restart_events(res), [])
        self.assertEqual(res["metrics"]["reconnect_status"], "the automatic restart was not made: Resource temporarily unavailable")
        self.assertIn(res["metrics"]["reconnect_status"], res["metrics"]["probe_warning"])
        # It counts as a try, so a restart that cannot be started is not tried every minute.
        self.restart_error = None
        self.minutes(27, 55)
        self.assertEqual(self.restarts, [])
        self.minutes(56, 56)
        self.assertEqual(self.restarts, [T0 + 56 * MIN])

    def test_an_unreadable_ledger_restarts_nothing(self):
        self.state_file.write_text("{not json")
        self.stall("edgenode-0009")
        self.theta = self.height
        self.minutes(0, 120)
        self.assertEqual(self.restarts, [])

    def test_the_supervisors_restart_is_in_the_same_list(self):
        (self.state_dir / "supervisor_events.json").write_text(json.dumps([{
            "type": "worker_down", "worker": "core", "binary": "/usr/bin/edgecore", "down_seconds": 90,
            "exit_code": 70, "occurred_at": "2026-11-16T07:59:00Z",
            "restart_reason": "core worker (/usr/bin/edgecore) was down for 90s; the vendor launcher does not respawn it, so the container restarted"}]))
        self.theta = base.THETA
        res = self.probe_at(T0)
        ev = [e for e in res["events"] if e["type"] == "worker_down"][0]
        self.assertEqual(ev["fields"], {"restart_summary": "restarted the node: the core worker was down for 90 s",
                                        "restart_by": "supervisor"})
        self.assertEqual((ev["down_seconds"], ev["exit_code"]), (90, 70))


class OperatorCommandTests(RecoveryCase):
    def test_reconnect_restarts_the_node_and_the_next_probe_reports_it(self):
        self.lose_peers()
        self.minutes(6, 10)
        self.now = T0 + 10 * MIN + 30
        code, out = self.command("reconnect")
        self.assertEqual(code, 0)
        self.assertEqual(self.restarts, [self.now])
        self.assertIn("edgecore has 0 peers and is at block height 36,697,373.", out)
        self.assertIn("No job is running. edgenode-0009 restarts now", out)

        self.restarts.clear()
        self.age = 30
        res = self.minutes(11, 11)
        events = self.restart_events(res)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["occurred_at"], "2026-11-16T08:10:30Z")
        self.assertEqual(events[0]["fields"], {"restart_summary": "restarted the node: edgecore had no peers",
                                               "restart_by": "operator"})
        self.assertEqual(events[0]["restart_reason"], "restarted the node to reconnect edgecore: edgecore had no peers (operator)")
        self.assertEqual(events[0]["native"], {"peer_count": 0, "block_height": 36697373})
        self.assertEqual(self.restarts, [])
        # Reported once.
        self.assertEqual(self.restart_events(self.minutes(12, 12)), [])
        self.assertFalse((self.state_dir / recover.REQUESTS_FILE).exists())

    def test_reconnect_is_refused_while_a_job_is_running(self):
        self.lose_peers()
        self.minutes(6, 10)
        self.encoder_status = "transcoding"
        code, out = self.command("reconnect")
        self.assertEqual(code, 1)
        self.assertEqual(self.restarts, [])
        self.assertIn("Nothing was restarted: a job is running, and a restart would end it.", out)
        self.assertIn("'nfleet app restart edgenode-0009'", out)
        self.assertFalse((self.state_dir / recover.REQUESTS_FILE).exists())

        self.encoder_status = "queued"
        code, out = self.command("reconnect")
        self.assertEqual((code, self.restarts), (1, []))
        self.assertIn("whether a job is running is not known", out)

    def test_reconnect_on_a_healthy_node_says_what_it_sees_and_restarts(self):
        self.theta = base.THETA
        self.minutes(0, 3, advance=9)
        code, out = self.command("reconnect")
        self.assertEqual(code, 0)
        self.assertIn("edgecore has %d peers and is at block height" % len(base.PEERS), out)
        self.assertEqual(len(self.restarts), 1)

    def test_reconnect_after_the_node_gave_up_lets_it_try_again(self):
        self.lose_peers()
        res = self.minutes(6, 600)
        self.assertEqual((len(self.restarts), res["metrics"]["reconnect_attempts"]), (5, 5))
        self.assertEqual(self.command("reconnect")[0], 0)
        self.assertEqual(len(self.restarts), 6)
        self.age = 30
        for minute in range(601, 621):       # the container the operator restarted gets its 20 minutes
            res = self.minutes(minute, minute)
            self.age += MIN
        self.assertEqual(len(self.restarts), 6)
        self.assertEqual(res["metrics"]["reconnect_attempts"], 0)
        self.assertIn("the container started 19 min ago; automatic restart 1 of 5 is due at 18:20 UTC",
                      res["metrics"]["probe_warning"])
        res = self.minutes(621, 621)
        self.assertEqual(len(self.restarts), 7)
        self.assertEqual(self.restart_events(res)[0]["fields"]["restart_by"], "automatic, restart 1 of 5")

    def test_auto_reconnect_off_and_on(self):
        self.lose_peers()
        self.minutes(6, 10)
        code, out = self.command("auto-reconnect-off")
        self.assertEqual(code, 0)
        self.assertIn("Automatic restart is now off for edgenode-0009", out)
        self.assertEqual(json.loads((self.state_dir / recover.SWITCH_FILE).read_text()),
                         {"app_id": "edgenode-0009", "set_at": "2026-11-16T08:10:00Z"})
        res = self.minutes(11, 400)
        self.assertEqual(self.restarts, [])
        self.assertEqual(res["metrics"]["auto_reconnect"], "off")
        self.assertIn("automatic restart is switched off for this node (operator command auto-reconnect-off)",
                      res["metrics"]["probe_warning"])
        self.assertEqual(base.app_state(res), "degraded")
        # Off twice is off.
        self.assertEqual(self.command("auto-reconnect-off")[0], 0)

        code, out = self.command("auto-reconnect-on")
        self.assertEqual(code, 0)
        self.assertIn("Automatic restart is on again for edgenode-0009", out)
        self.assertFalse((self.state_dir / recover.SWITCH_FILE).exists())
        res = self.minutes(401, 401)
        self.assertEqual(res["metrics"]["auto_reconnect"], "on")
        self.assertEqual(self.restarts, [T0 + 401 * MIN])
        self.assertEqual(self.command("auto-reconnect-on")[1].count("on (it was not off)"), 1)

    def test_auto_reconnect_on_counts_the_restarts_anew(self):
        self.lose_peers()
        self.minutes(6, 600)
        self.assertEqual(len(self.restarts), 5)
        self.assertEqual(self.command("auto-reconnect-on")[0], 0)
        res = self.minutes(601, 601)
        self.assertEqual(len(self.restarts), 6)
        self.assertEqual(self.restart_events(res)[0]["fields"]["restart_by"], "automatic, restart 1 of 5")

    def test_a_name_that_is_no_command(self):
        for argv in (["recover.py"], ["recover.py", "restart"], ["recover.py", "reconnect", "now"]):
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = recover.main(argv=argv, env={}, state_dir=self.state_dir, restart=self.restart)
            self.assertEqual(code, 2)
            self.assertIn("expected one of reconnect, auto-reconnect-off, auto-reconnect-on", err.getvalue())
        self.assertEqual(self.restarts, [])

    def test_a_state_folder_that_cannot_be_written(self):
        missing = self.state_dir / "gone"
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            code = recover.main(argv=["recover.py", "auto-reconnect-off"], env={}, state_dir=missing, restart=self.restart, now=T0)
        self.assertEqual(code, 1)
        self.assertIn("Nothing was restarted.", err.getvalue())

    def test_requests_this_code_does_not_know_are_left_out(self):
        (self.state_dir / recover.REQUESTS_FILE).write_text(json.dumps([
            {"kind": "reconnect", "at": T0, "reason": "edgecore had no peers"},
            {"kind": "format-disk", "at": T0}, {"kind": "reconnect", "at": "now"}, "reconnect", 7]))
        self.assertEqual([r["kind"] for r in recover.drain_requests(self.state_dir)], ["reconnect"])
        (self.state_dir / recover.REQUESTS_FILE).write_text("{not json")
        self.assertEqual(recover.drain_requests(self.state_dir), [])


class RestartTests(unittest.TestCase):
    def test_the_restart_is_a_stop_signal_to_pid_1_from_a_process_of_its_own(self):
        calls = []
        recover.restart_soon(popen=lambda argv, **kwargs: calls.append((argv, kwargs)))
        (argv, kwargs), = calls
        self.assertEqual(argv[:2], [sys.executable, "-c"])
        self.assertEqual(argv[2], "import os, signal, time; time.sleep(5); os.kill(1, signal.SIGTERM)")
        # Its own session and no pipe of the probe: it outlives the probe run that started it,
        # and that run ends without waiting for it.
        self.assertTrue(kwargs["start_new_session"])
        self.assertEqual({kwargs[k] for k in ("stdin", "stdout", "stderr")}, {recover.subprocess.DEVNULL})

    def test_the_container_age_is_read_from_proc(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            (proc / "1").mkdir()
            ticks = recover.os.sysconf("SC_CLK_TCK")
            # As /proc/1/stat reads in the node's container: tini, with a name in brackets.
            (proc / "1" / "stat").write_text("1 (tini) S 0 1 1 0 -1 4194560 300 0 0 0 1 2 0 0 20 0 1 0 %d 2400000 100 "
                                             "18446744073709551615 1 1 0 0 0 0 0 0 0 0 0 0 17 3 0 0 0 0 0\n" % (1000 * ticks))
            (proc / "uptime").write_text("1560.44 70000.12\n")
            self.assertEqual(recover.node_age(proc), 560)
            (proc / "uptime").write_text("no figure\n")
            self.assertIsNone(recover.node_age(proc))
            (proc / "uptime").unlink()
            self.assertIsNone(recover.node_age(proc))

    def test_inject_p2p_seeds_preserves_yaml_and_handles_edge_cases(self):
        stock = (
            "# Theta Edge Node privatenet configuration\n"
            "genesis:\n"
            "  chainID: \"mainnet\"\n"
            "p2p:\n"
            "  port: 40011\n"
            "  bootstrapSeeds: 34.72.110.87:16888,34.82.100.2:16888\n"
            "  minNumPeers: 24\n"
            "  maxInitiallyAttemptedPeers: 48\n"
            "rpc:\n"
            "  port: 17888\n"
        )
        updated = recover._inject_p2p_seeds(stock, ["18.217.234.19:21000", "3.16.9.73:21000"])
        self.assertIsNotNone(updated)
        doc = yaml.safe_load(updated)
        self.assertEqual(doc["p2p"]["seeds"], "18.217.234.19:21000,3.16.9.73:21000")
        self.assertEqual(doc["p2p"]["bootstrapSeeds"], "34.72.110.87:16888,34.82.100.2:16888")
        self.assertEqual(doc["p2p"]["maxInitiallyAttemptedPeers"], 128)
        self.assertEqual(doc["rpc"]["port"], 17888)
        self.assertIn("# Theta Edge Node privatenet configuration\n", updated)

        # Already higher maxInitiallyAttemptedPeers is preserved; existing seeds replaced cleanly.
        high = "p2p:\n  seeds: 1.1.1.1:21000\n  maxInitiallyAttemptedPeers: 256\n"
        doc_high = yaml.safe_load(recover._inject_p2p_seeds(high, ["3.20.109.241:21000"]))
        self.assertEqual(doc_high["p2p"]["seeds"], "3.20.109.241:21000")
        self.assertEqual(doc_high["p2p"]["maxInitiallyAttemptedPeers"], 256)

        # Missing maxInitiallyAttemptedPeers is added inside p2p.
        minimal = "p2p:\n  port: 40011\n  bootstrapSeeds: 34.72.110.87:16888\n"
        doc_min = yaml.safe_load(recover._inject_p2p_seeds(minimal, ["35.184.232.41:21000"]))
        self.assertEqual(doc_min["p2p"]["seeds"], "35.184.232.41:21000")
        self.assertEqual(doc_min["p2p"]["maxInitiallyAttemptedPeers"], 128)

        # Missing p2p section or empty seeds returns None.
        self.assertIsNone(recover._inject_p2p_seeds("rpc:\n  port: 17888\n", ["3.16.9.73:21000"]))
        self.assertIsNone(recover._inject_p2p_seeds(stock, []))

    def test_read_established_peers_parses_proc_net_tcp_and_filters(self):
        def _hex_ep(ip_str, port):
            octets = [int(x) for x in ip_str.split(".")]
            hex_ip = "".join(f"{b:02X}" for b in reversed(octets))
            return f"{hex_ip}:{port:04X}"

        def _row(sl, lip, lport, rip, rport, state, inode):
            return (f"  {sl}: {_hex_ep(lip, lport)} {_hex_ep(rip, rport)} {state} "
                    f"00000000:00000000 00:00000000 00000000 1000 0 {inode} 1 0")

        tcp_lines = [
            "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode",
            _row(0, "172.21.0.2", 57556, "3.20.109.241", 21000, "01", 1001),     # valid edgecore P2P
            _row(1, "172.21.0.2", 50106, "8.8.8.8", 40011, "01", 1002),     # valid edgecore P2P
            _row(2, "127.0.0.1", 50954, "127.0.0.1", 17935, "01", 1003),         # loopback -> excluded
            _row(3, "172.21.0.2", 43786, "1.1.1.1", 443, "01", 1004),      # :443 -> excluded
            _row(4, "172.21.0.2", 43787, "1.1.1.1", 80, "01", 1005),       # :80 -> excluded
            _row(5, "172.21.0.2", 43788, "10.0.0.14", 21000, "01", 1006),      # RFC1918 -> excluded
            _row(6, "172.21.0.2", 43789, "172.21.46.242", 13000, "01", 1007),    # RFC1918 -> excluded
            _row(7, "172.21.0.2", 43790, "192.168.1.5", 40011, "01", 1008),      # RFC1918 -> excluded
            _row(8, "172.21.0.2", 40011, "8.8.4.4", 55555, "01", 1009),   # inbound on local 40011 -> excluded
            _row(9, "172.21.0.2", 50109, "8.8.4.4", 10488, "02", 1010),   # SYN_SENT -> excluded
            _row(10, "172.21.0.2", 50110, "208.67.220.220", 6666, "01", 2001),   # anycast socket
        ]
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            (proc / "net").mkdir()
            (proc / "net" / "tcp").write_text("\n".join(tcp_lines) + "\n")
            # Without PID dirs (minimal fixture): filters loopback, RFC1918, :80, :443, inbound, SYN_SENT.
            peers = recover.read_established_peers(proc)
            self.assertEqual(peers, ["3.20.109.241:21000", "8.8.8.8:40011", "208.67.220.220:6666"])

            # With PID dirs: strictly scopes to /usr/bin/edgecore's own socket inodes (excludes anycast :6666).
            for pid, exe, inodes in (("29", "/usr/bin/edgecore", ["1001", "1002", "1003", "1004"]),
                                     ("21", "/usr/bin/anycast", ["2001"])):
                (proc / pid / "fd").mkdir(parents=True)
                os.symlink(exe, proc / pid / "exe")
                for idx, ino in enumerate(inodes):
                    os.symlink(f"socket:[{ino}]", proc / pid / "fd" / str(idx))
            scoped = recover.read_established_peers(proc)
            self.assertEqual(scoped, ["3.20.109.241:21000", "8.8.8.8:40011"])

            # v1.4.4 relocated binary path /opt/edge-node/original/edgecore is scoped identically.
            (proc / "29" / "exe").unlink()
            os.symlink("/opt/edge-node/original/edgecore", proc / "29" / "exe")
            self.assertEqual(recover.read_established_peers(proc), ["3.20.109.241:21000", "8.8.8.8:40011"])

            # Bounded cap and save/load round-trip (empty write never wipes existing cache).
            self.assertEqual(recover.read_established_peers(proc, limit=1), ["3.20.109.241:21000"])
            self.assertTrue(recover.save_good_peers(proc, scoped + ["10.0.0.1:21000"], T0))
            self.assertEqual(recover.load_good_peers(proc), ["3.20.109.241:21000", "8.8.8.8:40011"])
            self.assertFalse(recover.save_good_peers(proc, [], T0 + 1000))
            self.assertEqual(recover.load_good_peers(proc), ["3.20.109.241:21000", "8.8.8.8:40011"])

    def test_discover_reachable_seeds_prioritizes_official_cached_and_rpc_and_filters_private_ips(self):
        rpc_map = {
            "34.72.110.87:16888": ["10.0.0.14:21000", "172.21.46.242:13000", "9.9.9.9:40011"],
            "34.82.100.2:16888": ["35.184.232.41:21000", "8.8.4.4:10488", "1.0.0.1:34112"],
            "3.140.71.3:16888": None,  # timeout
        }
        reachable = {
            "18.217.234.19:21000",  # official
            "35.184.232.41:21000",  # official (also in RPC — deduplicated)
            "8.8.8.8:40011",   # cached good peer
            "8.8.4.4:10488", # bootstrap RPC public peer
            "10.0.0.14:21000",    # RFC1918 — must never be selected
        }
        res = recover.discover_reachable_seeds(
            bootstrap_seeds=list(rpc_map),
            cached_peers=["8.8.8.8:40011", "208.67.222.222:15864", "127.0.0.1:40011"],
            rpc_fetcher=lambda seed, timeout: rpc_map.get(seed),
            tcp_checker=lambda addr, timeout: addr in reachable,
        )
        self.assertEqual(
            res["seeds"],
            ["18.217.234.19:21000", "35.184.232.41:21000", "8.8.8.8:40011", "8.8.4.4:10488"],
        )
        self.assertEqual(res["sources"]["official"], ["18.217.234.19:21000", "35.184.232.41:21000"])
        self.assertEqual(res["sources"]["cached"], ["8.8.8.8:40011"])
        self.assertEqual(res["sources"]["bootstrap_rpc"], ["8.8.4.4:10488"])
        self.assertEqual(res["probed"]["bootstrap_rpcs_queried"], 3)
        self.assertEqual(res["probed"]["bootstrap_rpcs_answered"], 2)


class SeedAssistTests(RecoveryCase):
    STOCK_CFG = (
        "# Theta Edge Node privatenet configuration\n"
        "genesis:\n"
        "  chainID: \"mainnet\"\n"
        "p2p:\n"
        "  port: 40011\n"
        "  bootstrapSeeds: 34.72.110.87:16888,34.82.100.2:16888,34.71.142.231:16888,3.140.71.3:16888,52.14.127.89:16888\n"
        "  minNumPeers: 24\n"
        "  maxNumPeers: 96\n"
        "  maxInitiallyAttemptedPeers: 48\n"
        "rpc:\n"
        "  port: 17888\n"
    )

    def setUp(self):
        super().setUp()
        self.cfg_root = self.state_dir / "mainnet"
        (self.cfg_root / "edgecore").mkdir(parents=True)
        self.edgecore_cfg = self.cfg_root / "edgecore" / "config.yaml"
        self.edgecore_cfg.write_text(self.STOCK_CFG)
        os.chmod(self.edgecore_cfg, 0o644)
        self.backup_cfg = self.state_dir / recover.CONFIG_BACKUP_FILE
        self.discovered_sets = [
            ["18.217.234.19:21000", "3.16.9.73:21000"],
        ]
        self.discover_calls = []
        self.cfg_seen_at_restart = []
        self.seed_discover = self._fake_discover

    def _fake_discover(self, bootstrap_seeds, cached_peers, extra_seeds):
        self.discover_calls.append((list(bootstrap_seeds), list(cached_peers), list(extra_seeds)))
        idx = min(len(self.discover_calls) - 1, len(self.discovered_sets) - 1)
        seeds = list(self.discovered_sets[idx])
        return {
            "seeds": seeds,
            "sources": {"official": seeds, "cached": [], "bootstrap_rpc": []},
            "probed": {"official": 6, "cached": len(cached_peers), "bootstrap_rpc": 0,
                       "bootstrap_rpcs_queried": len(bootstrap_seeds), "bootstrap_rpcs_answered": 0},
        }

    def restart(self, delay=None):
        # Capture config on disk at the moment restart is invoked to prove zero SIGTERM race.
        self.cfg_seen_at_restart.append(self.edgecore_cfg.read_text())
        super().restart(delay)

    def probe_at(self, now, collect=True):
        self.now = now
        kwargs = {"config_path": self.cfg_root, "seed_discover": self.seed_discover}
        if self.proc_dir is not None:
            kwargs["proc"] = self.proc_dir
        return probe.observe(base.SETTINGS, running=base.RUNNING, query=self.query, collect_extended=collect,
                             state_path=self.state_file, restart=self.restart, node_age=lambda: self.age, **kwargs)

    def command(self, name, app_id="edgenode-0009"):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = recover.main(argv=["recover.py", name], env={"NFLEET_APP_ID": app_id}, state_dir=self.state_dir,
                                query=self.query, restart=self.restart, now=self.now, settings=base.SETTINGS,
                                config_path=self.cfg_root, discover=self.seed_discover)
        return code, out.getvalue()

    def test_zero_peer_seed_assist_preserves_original_across_retries_and_auto_reverts(self):
        self.discovered_sets = [
            ["18.217.234.19:21000", "3.16.9.73:21000"],
            ["3.20.109.241:21000", "35.184.232.41:21000"],
            ["35.230.172.8:21000"],
        ]
        self.lose_peers()

        # Attempt 1: saves untouched stock backup and injects verified p2p.seeds BEFORE restart().
        res1 = self.minutes(6, 26)
        ev1 = self.restart_events(res1)[0]
        sa1 = ev1["native"]["seed_assist"]
        self.assertTrue(sa1["applied"])
        self.assertFalse(sa1["backup_preserved"])
        self.assertEqual(sa1["seeds"], ["18.217.234.19:21000", "3.16.9.73:21000"])
        self.assertEqual(sa1["max_initially_attempted_peers"], 128)
        self.assertTrue(self.backup_cfg.is_file())
        self.assertEqual(self.backup_cfg.read_text(), self.STOCK_CFG)
        self.assertIn("  seeds: 18.217.234.19:21000,3.16.9.73:21000\n", self.cfg_seen_at_restart[-1])
        self.assertIn("  maxInitiallyAttemptedPeers: 128\n", self.cfg_seen_at_restart[-1])
        self.assertIn("34.72.110.87:16888,34.82.100.2:16888", self.edgecore_cfg.read_text())

        # Attempt 2: updates p2p.seeds to fresh verified set while NEVER overwriting the stock backup.
        res2 = self.minutes(27, 56)
        ev2 = self.restart_events(res2)[0]
        sa2 = ev2["native"]["seed_assist"]
        self.assertTrue(sa2["applied"])
        self.assertTrue(sa2["backup_preserved"])
        self.assertEqual(sa2["seeds"], ["3.20.109.241:21000", "35.184.232.41:21000"])
        self.assertEqual(self.backup_cfg.read_text(), self.STOCK_CFG)
        self.assertIn("  seeds: 3.20.109.241:21000,35.184.232.41:21000\n", self.edgecore_cfg.read_text())

        # Attempt 3: failed restart() rolls back the Attempt 3 edit and keeps the stock backup intact.
        before_fail = self.edgecore_cfg.read_text()
        self.restart_error = OSError("Resource temporarily unavailable")
        res3 = self.minutes(57, 116)
        self.assertEqual(self.restart_events(res3), [])
        self.assertEqual(self.edgecore_cfg.read_text(), before_fail)
        self.assertEqual(self.backup_cfg.read_text(), self.STOCK_CFG)

        # Peering recovers (height synced, peer_count >= 1): auto-reverts byte-for-byte to stock!
        self.restart_error = None
        self.peers = list(base.PEERS[:5])
        self.height = self.theta + 9
        res_ok = self.minutes(117, 117, advance=9)
        self.assertEqual(self.edgecore_cfg.read_text(), self.STOCK_CFG)
        self.assertFalse(self.backup_cfg.exists())
        restored_evs = [e for e in res_ok["events"] if e["type"] == recover.RESTORE_EVENT]
        self.assertEqual(len(restored_evs), 1)
        self.assertNotIn("restart_reason", restored_evs[0])
        for key, value in restored_evs[0].items():
            self.assertIsInstance(value, (str, dict), key)
        self.assertEqual(restored_evs[0]["native"]["peer_count"], 5)

        # Subsequent healthy run emits no duplicate restore event.
        res_next = self.minutes(118, 118, advance=9)
        self.assertEqual([e for e in res_next["events"] if e["type"] == recover.RESTORE_EVENT], [])

    def test_height_fault_with_zero_peers_triggers_seed_assist_on_attempt_1(self):
        # Exact edgenode-0008 incident shape: block height freezes at minute 6 while peers are
        # still connected, then peers drop to 0 at minute 15 -> fault[0] is 'height', peer_count is 0.
        self.theta = base.THETA
        self.minutes(0, 5, advance=9)
        # Height stops moving at minute 6 while peers stay up through minute 14.
        self.minutes(6, 14)
        self.peers = []
        res = self.minutes(15, 25)
        ev = self.restart_events(res)[0]
        self.assertEqual(ev["native"]["fault"], "height")
        self.assertEqual(ev["native"]["peer_count"], 0)
        self.assertTrue(ev["native"]["seed_assist"]["applied"])
        self.assertIn("  seeds: 18.217.234.19:21000,3.16.9.73:21000\n", self.edgecore_cfg.read_text())
        self.assertEqual(self.backup_cfg.read_text(), self.STOCK_CFG)

    def test_height_fault_with_peers_leaves_config_stock(self):
        self.theta = base.THETA
        self.minutes(0, 5, advance=9)
        res = self.minutes(6, 25)
        ev = self.restart_events(res)[0]
        self.assertEqual(ev["native"]["fault"], "height")
        self.assertGreater(ev["native"]["peer_count"], 0)
        self.assertNotIn("seed_assist", ev["native"])
        self.assertEqual(self.edgecore_cfg.read_text(), self.STOCK_CFG)
        self.assertFalse(self.backup_cfg.exists())

    def test_no_reachable_peers_leaves_config_untouched_and_still_restarts(self):
        self.discovered_sets = [[]]
        self.lose_peers()
        res = self.minutes(6, 26)
        ev = self.restart_events(res)[0]
        self.assertFalse(ev["native"]["seed_assist"]["applied"])
        self.assertEqual(ev["native"]["seed_assist"]["reason"], "no_reachable_peers")
        self.assertEqual(self.edgecore_cfg.read_text(), self.STOCK_CFG)
        self.assertFalse(self.backup_cfg.exists())

    def test_passive_healthy_peer_cache_snapshots_only_when_peered_and_synced(self):
        proc = self.state_dir / "fake_proc"
        (proc / "net").mkdir(parents=True)
        # 3.20.109.241:21000 in little-endian hex
        (proc / "net" / "tcp").write_text(
            "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
            "   0: 020015AC:E0D4 F16D1403:5208 01 00000000:00000000 00:00000000 00000000  1000 0 999 1 0\n"
        )
        self.proc_dir = proc
        self.theta = base.THETA
        # Unsynced (height 0): must not snapshot.
        self.height = 0
        self.probe_at(T0)
        self.assertFalse((self.state_dir / recover.GOOD_PEERS_FILE).exists())

        # Fewer than 10 peers: must not snapshot.
        self.height = base.HEIGHT
        self.peers = list(base.PEERS[:9])
        self.probe_at(T0 + MIN)
        self.assertFalse((self.state_dir / recover.GOOD_PEERS_FILE).exists())

        # Healthy (>= 10 peers and synced): snapshots to /node-state/good_peers.json.
        self.peers = list(base.PEERS)
        self.probe_at(T0 + 2 * MIN)
        self.assertEqual(recover.load_good_peers(self.state_dir), ["3.20.109.241:21000"])

    def test_operator_reconnect_applies_seed_assist_only_when_zero_peers_and_reverts(self):
        # Healthy peered node: operator reconnect leaves edgecore/config.yaml stock.
        self.theta = base.THETA
        self.minutes(0, 3, advance=9)
        code, out = self.command("reconnect")
        self.assertEqual(code, 0)
        self.assertNotIn("p2p.seeds", out)
        self.assertEqual(self.edgecore_cfg.read_text(), self.STOCK_CFG)
        self.assertFalse(self.backup_cfg.exists())
        res_peered = self.minutes(4, 4, advance=9)
        self.assertNotIn("seed_assist", self.restart_events(res_peered)[0]["native"])

        # 0-peer node with failed restart(): rolls back config and deletes newly created backup.
        self.stall("edgenode-0009")
        self.theta = self.height
        self.minutes(5, 8)
        self.now = T0 + 8 * MIN + 10
        self.restart_error = OSError("cannot fork")
        code, out = self.command("reconnect")
        self.assertEqual(code, 1)
        self.assertEqual(self.edgecore_cfg.read_text(), self.STOCK_CFG)
        self.assertFalse(self.backup_cfg.exists())

        # 0-peer node succeeding: injects p2p.seeds before restart(2), saves stock backup, records native.
        self.restart_error = None
        self.now = T0 + 8 * MIN + 15
        code, out = self.command("reconnect")
        self.assertEqual(code, 0)
        self.assertIn("Temporarily added 2 live-verified peer(s) to p2p.seeds", out)
        self.assertIn("  seeds: 18.217.234.19:21000,3.16.9.73:21000\n", self.cfg_seen_at_restart[-1])
        self.assertEqual(self.backup_cfg.read_text(), self.STOCK_CFG)

        # Next probe sees recovery -> emits operator reconnect event AND restores stock config!
        self.peers = list(base.PEERS[:12])
        self.height = self.theta + 9
        res_zero = self.minutes(9, 9, advance=9)
        ev = self.restart_events(res_zero)[0]
        self.assertTrue(ev["native"]["seed_assist"]["applied"])
        self.assertEqual(ev["native"]["seed_assist"]["seeds"], ["18.217.234.19:21000", "3.16.9.73:21000"])
        self.assertEqual(self.edgecore_cfg.read_text(), self.STOCK_CFG)
        self.assertFalse(self.backup_cfg.exists())
        self.assertEqual(len([e for e in res_zero["events"] if e["type"] == recover.RESTORE_EVENT]), 1)


class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.telemetry = MANIFEST["telemetry"]
        self.metrics = {m["name"]: m for m in self.telemetry["metrics"]}

    def test_the_operator_commands_run_recover_py(self):
        commands = MANIFEST["operator_commands"]
        self.assertEqual(sorted(commands), sorted(recover.COMMANDS))
        for name, entry in commands.items():
            self.assertEqual(entry["cmd"], ["python3", "/managed/recover.py", name])
            self.assertTrue(entry["description"].strip())

    def test_recover_py_is_a_runtime_file_and_no_start_file(self):
        # A start file recreates every container when it changes: start.py and what it looks at
        # anycast's database with before the launcher. Neither knows anything of recover.py.
        deployment = MANIFEST["deployment"]
        self.assertIn("recover.py", deployment["runtime_files"])
        self.assertEqual(deployment["start_files"], ["start.py", "anycast_db.py"])
        self.assertNotIn("recover", (TYPE_DIR / "runtime" / "anycast_db.py").read_text())
        start_py = (TYPE_DIR / "runtime" / "start.py").read_text()
        self.assertNotIn("import recover", start_py)
        self.assertNotIn("recover.py", start_py)
        for name in deployment["runtime_files"]:
            self.assertTrue((TYPE_DIR / "runtime" / name).is_file(), name)

    def test_every_metric_the_collector_sends_is_declared(self):
        case = AutomaticRestartTests("test_after_20_minutes_without_peers_the_node_restarts_with_an_event")
        case.setUp()
        try:
            case.lose_peers()
            sent = set(case.minutes(6, 30)["metrics"])
        finally:
            case.tearDown()
        self.assertEqual(sent - set(self.metrics) - {"probe_warning"}, set())
        for name in ("auto_reconnect", "reconnect_attempts", "reconnect_status"):
            self.assertIn(name, sent)

    def test_the_node_page_lists_the_restarts_with_their_reason(self):
        section = next(s for s in self.telemetry["view"]["sections"] if "core_reconnect" in s.get("events", []))
        self.assertEqual(section["events"], [recover.EVENT, recover.RESTORE_EVENT, "worker_down",
                                             "worker_restarts_stopped", "anycast_db_repaired"])
        self.assertNotIn("tab", section)  # on the node's Overview
        events = {e["name"]: e for e in self.telemetry["events"]}
        ev = recover.event("edgecore had no peers for 20 min", "automatic, restart 1 of 5", T0)
        rev = recover.restore_event(T0, 12, 36757325)
        self.assertEqual(list(ev["fields"]), ["restart_summary", "restart_by"])
        self.assertEqual(list(rev["fields"]), list(ev["fields"]))
        self.assertNotIn("restart_reason", rev)
        # Each of the five declares the two fields its list shows, as text, and none is once per
        # job: every restart is a row of its own.
        for name in section["events"]:
            self.assertEqual([f["name"] for f in events[name]["fields"]], list(ev["fields"]), name)
            for field in events[name]["fields"]:
                self.assertEqual(field["form"], "text", name)
            self.assertNotIn("deduplicate", events[name], name)
            self.assertNotIn("amount", events[name], name)
        # A field is the event's own, not a metric.
        self.assertFalse(set(ev["fields"]) & set(self.metrics))
        self.assertEqual(section["figures"], ["auto_reconnect", "reconnect_attempts", "reconnect_status"])

    def test_what_was_measured_is_what_the_code_says(self):
        measured = CAPTURED["test_node"]
        # The launcher did not start edgecore again, so only a restart of the container gives a
        # new edgecore that the launcher owns; and the restart from inside came back by itself.
        self.assertFalse(measured["edgecore_ended_alone"]["launcher_started_it_again"])
        self.assertGreater(measured["edgecore_started_by_hand"]["peers_after_seconds"]["peers"], 0)
        self.assertEqual(measured["restart_from_inside"]["exit_code"], 0)
        self.assertEqual(measured["restart_from_inside"]["docker_restart_count_after"], 1)
        self.assertGreater(measured["restart_from_inside"]["peers_after_start"]["peers"], 0)


if __name__ == "__main__":
    unittest.main()

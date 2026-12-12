#!/usr/bin/env python3
"""How the probe counts jobs: only as Theta lists them (edgenode 1.3.9).

Every answer starts from tests/fixtures/captured-jobs.json, edgeencoder.GetStatus and
edgerenderer.GetStatus of edgenode-0007 on 16 Nov 2026 with recent_jobs and past_jobs as Theta sent
them. No failed job had been listed by then, so a failed job is a captured one with is_failed,
error and failed_at set.
"""
from __future__ import annotations

import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

TYPE_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TYPE_DIR / "runtime"))

import probe  # noqa: E402

CAPTURED = json.loads((Path(__file__).parent / "fixtures" / "captured-jobs.json").read_text())
ENCODER = CAPTURED["edgeencoder.GetStatus"]["result"]
RENDERER = CAPTURED["edgerenderer.GetStatus"]["result"]
WALLET = ENCODER["address"]
T0 = 1794801773  # 2026-11-16T04:02:53Z, when the answers were captured
SETTINGS = {
    "workers": {"core": True, "anycast": True, "encoder": True, "renderer": True, "lavita": False, "fedml": False},
    "gpu": False,
}
RUNNING = {"/usr/bin/edgelauncher", "/usr/bin/anycast", "/usr/bin/edgecore", "/usr/bin/edgeencoder", "/usr/bin/edgerenderer"}
IDLE = {"job_id": "", "status": "success", "block_status": "legitimate", "progress": "100.00"}


def iso(ts):
    return probe.datetime.fromtimestamp(ts, probe.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + "042Z"


def encoder_job(job_id, finished_ts, **changes):
    """The newest captured encoder job with another id and times."""
    job = copy.deepcopy(ENCODER["recent_jobs"][0])
    job.update(id=job_id, create_time=iso(finished_ts - 70), start_time=iso(finished_ts - 70), finish_time=iso(finished_ts))
    job.update(changes)
    return job


def render(job_id, finished_ts, **changes):
    """The newest captured render with another id and times."""
    job = copy.deepcopy(RENDERER["past_jobs"][0])
    job.update(id=job_id, started_at=iso(finished_ts - 750), finished_at=iso(finished_ts), status_updated_at=iso(finished_ts))
    job.update(changes)
    return job


class JobCountingTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        tmp = Path(self._tmp.name)
        (tmp / "mainnet").mkdir()
        self.state_file = tmp / "telemetry_state.json"
        self.recent = copy.deepcopy(ENCODER["recent_jobs"])
        self.past = copy.deepcopy(RENDERER["past_jobs"])
        self.local_status = dict(IDLE)
        self.encoder_answers = True
        self.local_status_answers = True
        self.now = T0
        self.terminated = 0
        patches = [
            patch.object(probe, "CONFIG", tmp / "mainnet"),
            patch.object(probe, "_terminate_encoder_process", self.terminate),
            patch.object(probe.time, "time", lambda: self.now),
            patch.object(probe.staking, "collect", return_value=({"eenp_staked": None}, [], [])),
            patch.object(probe, "_get_account", lambda wallet, timeout: ("3000000000000000000", "0")),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        self.addCleanup(self._tmp.cleanup)

    def terminate(self, proc=None):
        self.terminated += 1
        return True

    def query(self, port, method):
        if method == "edgecore.GetStatus":
            return {"address": WALLET, "chain_id": "mainnet", "current_height": "36707314"}
        if method == "edgecore.GetPeers":
            return {"peers": ["p1", "p2"]}
        if method == "edgeencoder.GetLocalStatus":
            if not self.local_status_answers:
                raise OSError("timed out")
            return dict(self.local_status)
        if method == "edgeencoder.GetStatus":
            if not self.encoder_answers:
                raise OSError("timed out")
            return dict(ENCODER, recent_jobs=copy.deepcopy(self.recent))
        if method == "edgerenderer.GetStatus":
            return dict(RENDERER, past_jobs=copy.deepcopy(self.past))
        raise ValueError(method)

    def run_at(self, now):
        self.now = now
        return probe.observe(SETTINGS, running=RUNNING, query=self.query, collect_extended=True, state_path=self.state_file)

    def jobs(self, res, *types):
        return [e for e in res["events"] if e["type"] in types]

    def counts(self, res):
        m = res["metrics"]
        return (m["encoder_jobs_total"], m["renderer_jobs_total"], m["jobs_total"], m["failed_jobs_total"], m["unlisted_jobs_total"])

    def seed(self):
        res = self.run_at(T0)
        self.assertEqual(self.counts(res), (25, 20, 45, 0, 0))
        return res

    def run_job(self, job_id, start, end, status="transcoding"):
        """The encoder runs job_id from start (one run) and no longer at end (one run)."""
        self.local_status = {"job_id": job_id, "status": status, "block_status": "legitimate", "progress": "40.00"}
        started = self.run_at(start)
        self.local_status = dict(IDLE)
        return started, self.run_at(end)

    # -- the captured lists ----------------------------------------------------------------------

    def test_the_captured_lists_are_history_and_raise_no_warning(self):
        res = self.seed()
        self.assertEqual(self.jobs(res, "job_completed", "job_failed", "job_ended_unlisted"), [])
        self.assertNotIn("probe_warning", res["metrics"])

    def test_a_listed_encoder_job_is_completed_with_theta_s_fields(self):
        self.seed()
        self.recent.insert(0, encoder_job("job_new1", T0 + 300))
        res = self.run_at(T0 + 360)
        (ev,) = self.jobs(res, "job_completed")
        # What the event's list shows is in fields; the reward is Theta's own wei, as text of digits.
        self.assertEqual(sorted(ev), ["fields", "id", "native", "occurred_at", "type"])
        self.assertEqual(ev["id"], "job_new1")
        self.assertEqual(ev["fields"], {"worker": "encoder", "status": "completed", "reward_tfuelwei": "108000000000000000"})
        # Every key Theta sends for a job is kept, error and failed_at included.
        self.assertEqual(ev["native"], {"source": "edgeencoder.GetStatus.recent_jobs", "job": self.recent[0]})
        self.assertEqual(self.counts(res), (26, 20, 46, 0, 0))

    # -- failed, as Theta lists it ---------------------------------------------------------------

    def test_an_encoder_job_theta_lists_as_failed_is_failed_not_completed(self):
        self.seed()
        failed = encoder_job("job_bad1", T0 + 300, is_failed=True, error="upload failed: 403", failed_at=iso(T0 + 290),
                             finish_time="", reward_tfuelwei="0")
        self.recent.insert(0, failed)
        res = self.run_at(T0 + 360)
        self.assertEqual(self.jobs(res, "job_completed"), [])
        (ev,) = self.jobs(res, "job_failed")
        self.assertEqual((ev["id"], ev["fields"]["worker"], ev["fields"]["status"], ev["occurred_at"]),
                         ("job_bad1", "encoder", "failed", probe._utc_text(T0 + 290)))
        self.assertEqual(ev["native"]["job"]["error"], "upload failed: 403")
        self.assertEqual(ev["native"]["job"]["failed_at"], iso(T0 + 290))
        self.assertEqual(ev["native"]["job"]["is_failed"], True)
        # No amount: a failed job has no reward among its fields, and no number at the top.
        self.assertEqual(ev["fields"], {"worker": "encoder", "status": "failed"})
        self.assertEqual([k for k, v in ev.items() if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0], [])
        self.assertEqual(self.counts(res), (25, 20, 45, 1, 0))
        # Once: the next run lists it again and sends nothing.
        res = self.run_at(T0 + 420)
        self.assertEqual(self.jobs(res, "job_failed", "job_completed"), [])
        self.assertEqual(self.counts(res), (25, 20, 45, 1, 0))

    def test_a_render_theta_lists_as_failed_is_failed(self):
        # The manifest of 1.3.8 and earlier said renderer failures are not reported: past_jobs has is_failed.
        self.seed()
        self.past.insert(0, render(63600001, T0 + 300, is_failed=True, is_finished=False, status="failed",
                                   error="blender exited 1", failed_at=iso(T0 + 300), finished_at=None))
        res = self.run_at(T0 + 360)
        self.assertEqual(self.jobs(res, "job_completed"), [])
        (ev,) = self.jobs(res, "job_failed")
        self.assertEqual((ev["id"], ev["fields"]["worker"]), ("63600001", "renderer"))
        self.assertEqual((ev["native"]["job"]["error"], ev["native"]["job"]["failed_at"]), ("blender exited 1", iso(T0 + 300)))
        self.assertEqual(ev["fields"], {"worker": "renderer", "status": "failed"})
        self.assertEqual(self.counts(res), (25, 20, 45, 1, 0))

    def test_a_long_error_is_cut_and_its_length_kept(self):
        self.seed()
        self.recent.insert(0, encoder_job("job_bad2", T0 + 300, is_failed=True, error="x" * 5000, failed_at=iso(T0 + 300)))
        (ev,) = self.jobs(self.run_at(T0 + 360), "job_failed")
        self.assertEqual((len(ev["native"]["job"]["error"]), ev["native"]["error_chars"]), (probe.JOB_ERROR_MAX_CHARS, 5000))

    def test_a_job_in_a_shape_the_probe_does_not_know_is_a_warning_and_not_counted(self):
        self.seed()
        no_flag = encoder_job("job_odd1", T0 + 300)
        del no_flag["is_failed"]
        text_flag = encoder_job("job_odd2", T0 + 310, is_failed="false")
        self.recent[:0] = [no_flag, text_flag, {"type": "encoding"}]
        res = self.run_at(T0 + 360)
        self.assertEqual(self.jobs(res, "job_completed", "job_failed"), [])
        self.assertEqual(self.counts(res), (25, 20, 45, 0, 0))
        self.assertEqual(res["metrics"]["probe_warning"], 'encoder job job_odd1: unrecognized is_failed null; '
                         'encoder job job_odd2: unrecognized is_failed "false"; '
                         'edgeencoder.GetStatus: unrecognized recent job {"type": "encoding"}')

    def test_a_render_neither_finished_nor_failed_is_a_warning_and_counts_once_finished(self):
        self.seed()
        self.past.insert(0, render(63600002, T0 + 300, is_finished=False, status="running", finished_at=None))
        res = self.run_at(T0 + 360)
        self.assertEqual(self.jobs(res, "job_completed", "job_failed"), [])
        self.assertEqual(res["metrics"]["probe_warning"], "renderer job 63600002 is listed neither finished nor failed (is_finished false)")
        self.past[0] = render(63600002, T0 + 400)
        res = self.run_at(T0 + 420)
        self.assertEqual([e["id"] for e in self.jobs(res, "job_completed")], ["63600002"])
        self.assertNotIn("probe_warning", res["metrics"])
        self.assertEqual(self.counts(res), (25, 21, 46, 0, 0))

    def test_a_job_list_in_another_shape_is_a_warning(self):
        self.seed()
        self.recent = {"jobs": []}
        res = self.run_at(T0 + 60)
        self.assertIn("edgeencoder.GetStatus: unrecognized recent_jobs", res["metrics"]["probe_warning"])
        self.assertEqual(self.counts(res), (25, 20, 45, 0, 0))

    # -- a job the encoder ran that Theta does not list ------------------------------------------

    def test_a_job_that_vanished_is_not_completed_and_is_unlisted_after_the_wait(self):
        # edgenode-0008, 15 Nov 22:01: job_q5v2nhwia5a5wdh8kr0d4ecq63t2 seen transcoding, then gone,
        # never in recent_jobs; 1.3.8 sent job_completed with reward 0 and no native record.
        self.seed()
        started, ended = self.run_job("job_q5v2nhwia5a5wdh8kr0d4ecq63t2", T0 + 60, T0 + 120)
        self.assertEqual([e["type"] for e in started["events"]], ["job_started"])
        self.assertEqual(started["events"][0]["fields"], {"worker": "encoder", "encoder_state": "transcoding", "previous_job": ""})
        self.assertEqual(ended["events"], [])
        self.assertEqual(self.counts(ended), (25, 20, 45, 0, 0))
        res = self.run_at(T0 + 120 + probe.UNLISTED_AFTER_SECONDS - 60)
        self.assertEqual(res["events"], [])
        res = self.run_at(T0 + 120 + probe.UNLISTED_AFTER_SECONDS)
        (ev,) = self.jobs(res, "job_ended_unlisted")
        self.assertEqual((ev["id"], ev["occurred_at"]), ("job_q5v2nhwia5a5wdh8kr0d4ecq63t2", probe._utc_text(T0 + 120)))
        # Neither completed nor failed: the worker and the encoder's last word, and no reward.
        self.assertEqual(ev["fields"], {"worker": "encoder", "last_status": "transcoding"})
        self.assertEqual(ev["native"]["last_answer"], {"job_id": "job_q5v2nhwia5a5wdh8kr0d4ecq63t2", "status": "transcoding", "progress": "40.00"})
        self.assertEqual(ev["native"]["ended_with"], {"job_id": "", "status": "success", "progress": "100.00"})
        self.assertEqual(ev["native"]["checked"], {
            "source": "edgeencoder.GetStatus.recent_jobs", "jobs_listed": 25,
            "oldest_create_time": "2026-11-15T08:13:51.069Z", "newest_create_time": "2026-11-15T22:20:14.052Z"})
        self.assertEqual(sorted(ev), ["fields", "id", "native", "occurred_at", "type"])
        self.assertEqual(self.counts(res), (25, 20, 45, 0, 1))
        self.assertEqual(self.run_at(T0 + 120 + probe.UNLISTED_AFTER_SECONDS + 60)["events"], [])

    def test_a_job_theta_lists_within_the_wait_is_only_completed(self):
        self.seed()
        self.run_job("job_quick", T0 + 60, T0 + 120, status="uploading")
        self.recent.insert(0, encoder_job("job_quick", T0 + 110))
        res = self.run_at(T0 + 600)
        self.assertEqual([e["type"] for e in res["events"]], ["job_completed"])
        res = self.run_at(T0 + 120 + probe.UNLISTED_AFTER_SECONDS + 60)
        self.assertEqual(res["events"], [])
        self.assertEqual(self.counts(res), (26, 20, 46, 0, 0))

    def test_a_job_listed_in_the_run_that_sees_it_end_never_waits(self):
        self.seed()
        self.local_status = {"job_id": "job_same", "status": "uploading", "block_status": "legitimate", "progress": "90.00"}
        self.run_at(T0 + 60)
        self.local_status = dict(IDLE)
        self.recent.insert(0, encoder_job("job_same", T0 + 100))
        res = self.run_at(T0 + 120)
        self.assertEqual([e["type"] for e in res["events"]], ["job_completed"])
        self.assertEqual(json.loads(self.state_file.read_text())["jobs_ended"], {})

    def test_a_job_listed_in_a_shape_the_probe_does_not_know_is_not_unlisted(self):
        self.seed()
        self.run_job("job_odd3", T0 + 60, T0 + 120)
        self.recent.insert(0, encoder_job("job_odd3", T0 + 100, is_failed=None))
        res = self.run_at(T0 + 120 + probe.UNLISTED_AFTER_SECONDS + 60)
        self.assertEqual(res["events"], [])
        self.assertIn("encoder job job_odd3: unrecognized is_failed null", res["metrics"]["probe_warning"])
        self.assertEqual(self.counts(res), (25, 20, 45, 0, 0))

    def test_a_job_theta_lists_after_it_was_unlisted_becomes_completed(self):
        self.seed()
        self.run_job("job_late", T0 + 60, T0 + 120)
        self.assertEqual(len(self.jobs(self.run_at(T0 + 120 + probe.UNLISTED_AFTER_SECONDS), "job_ended_unlisted")), 1)
        self.recent.insert(0, encoder_job("job_late", T0 + 100))
        res = self.run_at(T0 + 4000)
        (ev,) = self.jobs(res, "job_completed")
        self.assertEqual((ev["id"], ev["fields"]["reward_tfuelwei"], ev["fields"]["ended_unlisted_at"]),
                         ("job_late", "108000000000000000", probe._utc_text(T0 + 120)))
        # Completed now; it stays counted as unlisted, as counters only go up.
        self.assertEqual(self.counts(res), (26, 20, 46, 0, 1))
        self.assertEqual(json.loads(self.state_file.read_text())["unlisted_jobs"]["encoder:job_late"]["listed_at"], T0 + 4000)

    def test_a_job_theta_lists_as_failed_after_it_was_unlisted_becomes_failed(self):
        self.seed()
        self.run_job("job_late_bad", T0 + 60, T0 + 120)
        self.run_at(T0 + 120 + probe.UNLISTED_AFTER_SECONDS)
        self.recent.insert(0, encoder_job("job_late_bad", T0 + 100, is_failed=True, error="timeout", failed_at=iso(T0 + 100)))
        res = self.run_at(T0 + 4000)
        (ev,) = self.jobs(res, "job_failed")
        self.assertEqual(ev["fields"], {"worker": "encoder", "status": "failed", "ended_unlisted_at": probe._utc_text(T0 + 120)})
        self.assertEqual(self.counts(res), (25, 20, 45, 1, 1))

    def test_no_answer_from_the_encoder_ends_no_job(self):
        self.seed()
        self.local_status = {"job_id": "job_busy", "status": "transcoding", "block_status": "legitimate", "progress": "10.00"}
        self.run_at(T0 + 60)
        self.local_status_answers = False
        for t in (T0 + 120, T0 + 1200):  # a saved answer, then none at all
            self.assertEqual(self.run_at(t)["events"], [])
        self.local_status_answers = True
        res = self.run_at(T0 + 1260)
        self.assertEqual(res["events"], [])  # still the same job: no second job_started
        self.assertEqual(json.loads(self.state_file.read_text())["jobs_ended"], {})

    def test_a_job_is_unlisted_only_in_a_run_that_read_theta_s_list(self):
        self.seed()
        self.run_job("job_gap", T0 + 60, T0 + 120)
        self.encoder_answers = False
        res = self.run_at(T0 + 120 + probe.UNLISTED_AFTER_SECONDS + 600)
        self.assertEqual(self.jobs(res, "job_ended_unlisted"), [])
        self.encoder_answers = True
        res = self.run_at(T0 + 120 + probe.UNLISTED_AFTER_SECONDS + 660)
        self.assertEqual(len(self.jobs(res, "job_ended_unlisted")), 1)

    def test_an_encoder_error_ends_the_job_and_theta_says_whether_it_failed(self):
        # edgenode-0007, 11 Nov 02:19: the encoder answered "error" for job_u9ang00yeepkhcgbxdwa699xfe7h;
        # 1.3.8 sent job_failed, and Theta never listed the job.
        self.seed()
        self.local_status = {"job_id": "job_u9ang00yeepkhcgbxdwa699xfe7h", "status": "downloading", "block_status": "legitimate", "progress": "0.00"}
        self.run_at(T0 + 60)
        self.local_status = dict(self.local_status, status="error")
        res = self.run_at(T0 + 180)
        self.assertEqual(self.jobs(res, "job_failed", "job_completed"), [])
        self.assertEqual(self.terminated, 1)
        res = self.run_at(T0 + 180 + probe.UNLISTED_AFTER_SECONDS)
        (ev,) = self.jobs(res, "job_ended_unlisted")
        self.assertEqual(ev["native"]["ended_with"]["status"], "error")
        self.assertEqual(self.counts(res), (25, 20, 45, 0, 1))

    def test_the_captured_lists_in_a_ledger_of_1_4_5_are_not_sent_again(self):
        # edgenode <= 1.4.5 kept each job's reward in TFUEL rounded to 6 decimals (reward_tfuel);
        # 1.5.0 keeps Theta's wei (reward_wei). The 45 captured jobs as 1.4.5 had them in its ledger:
        self.seed()
        state = json.loads(self.state_file.read_text())
        self.assertEqual(state["jobs"]["encoder:" + ENCODER["recent_jobs"][0]["id"]]["reward_wei"], 108000000000000000)
        self.assertEqual(state["jobs"]["renderer:%d" % RENDERER["past_jobs"][0]["id"]]["reward_wei"], 76000000000000000)
        for entry in state["jobs"].values():
            entry["reward_tfuel"] = round(entry.pop("reward_wei") / 10 ** 18, 6)
        old = json.loads(json.dumps(state["jobs"]))
        self.state_file.write_text(json.dumps(state))
        # The first run of 1.5.0 on it: no job is sent again, and nothing is counted twice.
        res = self.run_at(T0 + 60)
        self.assertEqual(self.jobs(res, "job_completed", "job_failed", "job_ended_unlisted"), [])
        self.assertNotIn("probe_warning", res["metrics"])
        self.assertEqual(self.counts(res), (25, 20, 45, 0, 0))
        self.assertEqual(json.loads(self.state_file.read_text())["jobs"], old)
        # A job Theta lists after it is new, in this version's shape, beside the older entries.
        self.recent.insert(0, encoder_job("job_new2", T0 + 300))
        res = self.run_at(T0 + 360)
        (ev,) = self.jobs(res, "job_completed")
        self.assertEqual(ev["fields"], {"worker": "encoder", "status": "completed", "reward_tfuelwei": "108000000000000000"})
        self.assertEqual(json.loads(self.state_file.read_text())["jobs"]["encoder:job_new2"]["reward_wei"], 108000000000000000)
        self.assertEqual(self.counts(res), (26, 20, 46, 0, 0))

    def test_failed_jobs_counted_by_1_3_8_stay_counted(self):
        self.state_file.write_text(json.dumps({"failed_encoder_jobs": {"job_u9ang00yeepkhcgbxdwa699xfe7h": T0 - 400000}}))
        res = self.run_at(T0)
        self.assertEqual(self.counts(res), (25, 20, 45, 1, 0))
        st = json.loads(self.state_file.read_text())
        self.assertNotIn("failed_encoder_jobs", st)
        self.assertEqual(self.counts(self.run_at(T0 + 60)), (25, 20, 45, 1, 0))


if __name__ == "__main__":
    unittest.main()

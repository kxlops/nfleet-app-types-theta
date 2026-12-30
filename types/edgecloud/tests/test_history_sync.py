#!/usr/bin/env python3
"""Bounded history reads using native-shaped pages and an isolated observation store."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "runtime"))
from observation_store import Store, iso_z, parse_z
import observation_sync as sync


class BoundedHistoryTests(unittest.TestCase):
    now = datetime(2026, 10, 17, 6, 0, 0, tzinfo=timezone.utc)

    def test_captured_empty_zero_page_advances_coverage_without_erasing_records(self):
        payload = json.loads((Path(__file__).parent / 'fixtures/captured-empty-jobs-page.json').read_text())
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / 'observations.sqlite3')
            begin = self.now - timedelta(days=1)
            store.save_checkpoint('node-a', 'jobs', begin, begin, iso_z(begin))
            store.upsert_records('node-a', 'jobs', [self.job(1, begin)], iso_z(begin))
            calls = []
            def fetch(kind, start, end, page, size):
                calls.append(page)
                return payload
            with patch.object(sync.time, 'monotonic', return_value=0):
                batch = sync.sync_kind(store, 'node-a', 'jobs', self.now, iso_z(self.now), [], fetch, deadline=10)
            self.assertTrue(batch['complete'])
            self.assertEqual(calls, [0])
            self.assertEqual(store.checkpoint('node-a', 'jobs'), (begin, self.now))
            self.assertEqual(store.summary('node-a', 'jobs')['count'], 1)
            store.close()

    def test_empty_nonfinal_page_requires_the_captured_zero_page_metadata(self):
        payload = json.loads((Path(__file__).parent / 'fixtures/captured-empty-jobs-page.json').read_text())
        mutations = ({'max_page': 0}, {'max_page': None}, {'page': 1}, {'page': False}, {'first': False},
                     {'total': 1}, {'jobs': [self.job(1, self.now)]})
        for mutation in mutations:
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                sync.collect_interval(lambda *args: dict(payload, **mutation), 'jobs',
                                      self.now - timedelta(hours=1), self.now)

    def job(self, number, at):
        return {"id": f"infr_rqst_test_{number}", "reward_usd": "0.007",
                "service_name": "Test workload", "success_time": iso_z(at)}

    def fetcher(self, jobs, calls):
        def fetch(kind, start, end, page, size):
            calls.append((start, end, page))
            selected = [j for j in jobs if start <= parse_z(j["success_time"]) <= end]
            return {"total": len(selected), "last": (page + 1) * size >= len(selected),
                    kind: selected[page * size:(page + 1) * size]}
        return fetch

    def test_catchup_is_bounded_and_boundary_records_are_not_counted_twice(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "observations.sqlite3")
            start = self.now - timedelta(days=4)
            store.save_checkpoint("node-a", "jobs", start, start, iso_z(start))
            store.conn.commit()
            jobs = [self.job(i, start + timedelta(days=i)) for i in range(5)]
            calls = []
            with patch.object(sync.time, "monotonic", return_value=0):
                result = sync.sync_kind(store, "node-a", "jobs", self.now, iso_z(self.now), [],
                                        self.fetcher(jobs, calls), deadline=10)
            self.assertTrue(result["complete"])
            self.assertLessEqual(len(calls), sync.MAX_HISTORY_CALLS)
            self.assertLessEqual(result["windows"], sync.MAX_HISTORY_WINDOWS)
            self.assertTrue(all(end - begin <= timedelta(days=1) for begin, end, _ in calls))
            self.assertEqual(store.summary("node-a", "jobs")["count"], 5)
            self.assertEqual(store.checkpoint("node-a", "jobs"), (start, self.now))
            store.close()

    def test_budget_stop_keeps_a_completed_prefix_and_retry_resumes_from_it(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "observations.sqlite3")
            start = self.now - timedelta(days=3)
            store.save_checkpoint("node-a", "jobs", start, start, iso_z(start))
            jobs = [self.job(i, start + timedelta(hours=12 * i)) for i in range(7)]
            clock = [0]
            base = self.fetcher(jobs, [])
            def slow(*args):
                answer = base(*args)
                clock[0] += 1
                return answer
            with patch.object(sync.time, "monotonic", side_effect=lambda: clock[0]):
                result = sync.sync_kind(store, "node-a", "jobs", self.now, iso_z(self.now), [], slow, deadline=1)
            self.assertTrue(result["budget_exhausted"])
            self.assertEqual(result["windows"], 1)
            middle = store.checkpoint("node-a", "jobs")[1]
            self.assertGreater(middle, start)
            self.assertLess(middle, self.now)
            store.close()
            store = Store(Path(tmp) / "observations.sqlite3")
            with patch.object(sync.time, "monotonic", return_value=0):
                result = sync.sync_kind(store, "node-a", "jobs", self.now, iso_z(self.now), [],
                                        self.fetcher(jobs, []), deadline=10)
            self.assertTrue(result["complete"])
            self.assertEqual(store.summary("node-a", "jobs")["count"], 7)
            store.close()

    def test_jobs_repeat_first_page_at_full_size_and_check_distinct_ids(self):
        jobs = [self.job(i, self.now - timedelta(minutes=i)) for i in range(3)]
        for bad in ("", "wrong_id", "duplicate", "total_changed", "wrong_interval", "early_last"):
            with self.subTest(bad=bad):
                calls = []
                def fetch(kind, start, end, page, size):
                    calls.append((page, size))
                    # The client has repeated page zero even on a page-two request.
                    items = list(jobs[:size])
                    result = {"jobs": items, "page": 0, "size": size, "total": 3, "first": True,
                              "last": size == 3, "start": iso_z(start), "end": iso_z(end)}
                    if size == 3:
                        if bad == "wrong_id":
                            items[0] = self.job(4, self.now)
                        if bad == "duplicate":
                            items[2] = items[0]
                        if bad == "total_changed":
                            result["total"] = 4
                        if bad == "wrong_interval":
                            result["end"] = iso_z(start)
                    elif bad == "early_last":
                        result["last"] = True
                    return result
                if bad:
                    with self.assertRaises((ValueError, sync.HistoryWindowTooLarge)):
                        sync.collect_interval(fetch, "jobs", self.now - timedelta(hours=1), self.now, page_size=2)
                else:
                    rows, _ = sync.collect_interval(fetch, "jobs", self.now - timedelta(hours=1), self.now, page_size=2)
                    self.assertEqual(rows, jobs)
                    self.assertEqual(calls, [(0, 2), (0, 3)])

    def test_interrupted_pagination_does_not_certify_the_window(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "observations.sqlite3")
            start = self.now - timedelta(days=1)
            store.save_checkpoint("node-a", "jobs", start, start, iso_z(start))
            jobs = [self.job(i, start + timedelta(minutes=30 * i)) for i in range(30)]
            base = self.fetcher(jobs, [])
            def broken(kind, low, high, page, size):
                if size > 25:
                    raise TimeoutError("timed out")
                return base(kind, low, high, page, size)
            with patch.object(sync.time, "monotonic", return_value=0), self.assertRaises(TimeoutError):
                sync.sync_kind(store, "node-a", "jobs", self.now, iso_z(self.now), [], broken, deadline=10)
            self.assertEqual(store.checkpoint("node-a", "jobs")[1], start)
            with patch.object(sync.time, "monotonic", return_value=0):
                result = sync.sync_kind(store, "node-a", "jobs", self.now, iso_z(self.now), [], base, deadline=10)
            self.assertTrue(result["complete"])
            self.assertEqual(store.summary("node-a", "jobs")["count"], 30)
            store.close()

    def test_dense_pages_shrink_the_window_within_the_call_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "observations.sqlite3")
            start = self.now - timedelta(days=1)
            store.save_checkpoint("node-a", "jobs", start, start, iso_z(start))
            jobs = [self.job(i, start + timedelta(minutes=6 * i)) for i in range(240)]
            calls = []
            with patch.object(sync.time, "monotonic", return_value=0):
                result = sync.sync_kind(store, "node-a", "jobs", self.now, iso_z(self.now), [],
                                        self.fetcher(jobs, calls), deadline=10)
            self.assertTrue(result["complete"])
            self.assertLess(result["window_seconds"], 86400)
            self.assertLessEqual(len(calls), 24)
            self.assertEqual(store.summary("node-a", "jobs")["count"], 240)
            store.close()

    def test_retry_policy_is_persistent_and_old_outcome_writes_still_work(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "observations.sqlite3"
            store = Store(path)
            store.save_history_policy("node-a", "jobs", 3600, iso_z(self.now))
            store.record_source_outcome("node-a", "jobs", iso_z(self.now - timedelta(minutes=2)), "http_5xx", 503)
            store.record_source_outcome("node-a", "jobs", iso_z(self.now - timedelta(minutes=1)), incomplete=True)
            self.assertEqual(store.source_outcome("node-a", "jobs")["failure_count"], 1)
            store.close()
            store = Store(path)
            self.assertEqual(store.history_policy("node-a", "jobs")["window_seconds"], 3600)
            self.assertEqual(store.history_policy("node-b", "jobs")["next_attempt_at"], None)
            # The prior runtime's positional INSERT remains valid: its table was not widened.
            store.conn.execute("INSERT OR REPLACE INTO source_outcomes VALUES (?,?,?,?,?,?,?)",
                               ("node-a", "status", iso_z(self.now), iso_z(self.now), "", None, 0))
            store.conn.commit()
            store.close()

    def test_recent_day_refresh_resumes_its_cursor_without_regressing_coverage(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "observations.sqlite3"
            store = Store(path)
            begin, through = self.now - timedelta(days=5), self.now - timedelta(minutes=5)
            store.save_checkpoint("node-a", "jobs", begin, through, iso_z(through))
            jobs = [self.job(i, self.now - timedelta(hours=i)) for i in range(25)]
            clock = [0]
            base = self.fetcher(jobs, [])
            def slow(*args):
                answer = base(*args)
                clock[0] += 1
                return answer
            with patch.object(sync.time, "monotonic", side_effect=lambda: clock[0]):
                result = sync.sync_kind(store, "node-a", "jobs", self.now, iso_z(self.now), [],
                                        slow, deadline=1, window_seconds=3600)
            self.assertEqual(store.checkpoint("node-a", "jobs")[1], through)
            self.assertIsNotNone(result["cursor_at"])
            store.save_history_policy("node-a", "jobs", 3600, iso_z(self.now + timedelta(minutes=5)),
                                       result["cursor_at"], result["target_at"])
            store.close()
            store = Store(path)
            policy = store.history_policy("node-a", "jobs")
            calls = []
            later = self.now + timedelta(minutes=5)
            with patch.object(sync.time, "monotonic", return_value=0):
                resumed = sync.sync_kind(store, "node-a", "jobs", later, iso_z(later), [],
                    self.fetcher(jobs, calls), deadline=10, window_seconds=3600,
                    cursor_at=policy["cursor_at"], target_at=policy["target_at"])
            self.assertEqual(calls[0][0], parse_z(policy["cursor_at"]))
            self.assertTrue(resumed["complete"])
            self.assertEqual(store.checkpoint("node-a", "jobs")[1], later)
            self.assertEqual(store.summary("node-a", "jobs")["count"], 25)
            store.close()


if __name__ == "__main__":
    unittest.main()

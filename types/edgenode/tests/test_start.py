#!/usr/bin/env python3
"""Exercise the real startup entry point: retained passwords and worker supervision."""
import importlib.util
import io
from pathlib import Path
import json
import shutil
import signal
import sys
import tempfile
import unittest
from unittest.mock import patch


TYPE_DIR = Path(__file__).resolve().parents[1]
FIXTURES = TYPE_DIR / 'tests' / 'fixtures'
# start.py imports anycast_db.py from its own folder, as in the container (/managed).
sys.path.insert(0, str(TYPE_DIR / 'runtime'))
START_SCRIPTS = (
    TYPE_DIR / 'runtime/start.py',
)
SETTINGS = {
    'workers': {'core': True, 'anycast': True, 'encoder': True, 'renderer': True,
                'lavita': False, 'fedml': False},
    'gpu': False,
    'startup_grace_seconds': '120',
}
ALL = {'/usr/bin/edgelauncher', '/usr/bin/anycast', '/usr/bin/edgecore',
       '/usr/bin/edgeencoder', '/usr/bin/edgerenderer'}


def load(script=START_SCRIPTS[0]):
    spec = importlib.util.spec_from_file_location('edge_start', script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeLauncher:
    """Stands in for subprocess.Popen(['/bin/start.sh'])."""

    def __init__(self, exits_at=None, code=0):
        self.exits_at = exits_at
        self.code = code
        self.returncode = None
        self.signals = []
        self.clock = None

    def poll(self):
        if self.exits_at is not None and self.clock() >= self.exits_at:
            self.returncode = self.code
        return self.returncode

    def terminate(self):
        self.signals.append(signal.SIGTERM)
        self.returncode = -int(signal.SIGTERM)

    def kill(self):
        self.signals.append(signal.SIGKILL)
        self.returncode = -int(signal.SIGKILL)

    def wait(self, timeout=None):
        return self.returncode

    def send_signal(self, signum):
        self.signals.append(signum)


class Timeline:
    """Deterministic clock: sleep() advances time and serves the next /proc snapshot."""

    def __init__(self, snapshots):
        self.now = 1000.0
        self.snapshots = list(snapshots)
        self.polls = 0

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds

    def running(self):
        self.polls += 1
        if len(self.snapshots) > 1:
            return self.snapshots.pop(0)
        return self.snapshots[0]


MOMENT = {'boot_id': 'boot-a', 'uptime_seconds': 40.0}


def run(module, snapshots, exits_at=None, code=0, grace=120, events_path=None, **more):
    timeline = Timeline(snapshots)
    child = FakeLauncher(exits_at=None if exits_at is None else timeline.now + exits_at, code=code)
    child.clock = timeline.clock
    expected = module.expected_workers(SETTINGS)
    if events_path is None:
        events_path = Path(tempfile.mkdtemp()) / 'supervisor_events.json'
    with patch.object(module, 'log'):
        result = module.supervise(child, expected, running=timeline.running, startup_grace=grace,
                                  clock=timeline.clock, sleep=timeline.sleep, events_path=events_path,
                                  moment=lambda: dict(MOMENT), **more)
    return result, child, timeline


class StartupPasswordTests(unittest.TestCase):
    def test_retained_password_reaches_vendor_unchanged(self):
        for script in START_SCRIPTS:
            for password in ('a' * 64, 'Retained_' + 'aB9-_' * 6 + 'XyZ!',
                             'a short password!', 'pässword with spaces'):
                with self.subTest(script=script, password_format=len(password)):
                    module = load(script)
                    with patch.object(module.Path, 'read_text', return_value=password + '\n'), \
                         patch.object(module, 'application', return_value=SETTINGS), \
                         patch.object(module, 'prepare'), \
                         patch.object(module, 'begin', return_value={}) as begin, \
                         patch.object(module.threading, 'Thread') as thread, \
                         patch.object(module.signal, 'signal'), \
                         patch.object(module, 'supervise', return_value=0) as supervise, \
                         patch.object(module.subprocess, 'Popen') as launch:
                        self.assertEqual(module.main(), 0)
                    self.assertEqual(launch.call_args.args[0], ['/bin/start.sh'])
                    # The launcher's output comes through start.py, one stream, and the state
                    # of this start is the one the supervisor works on.
                    self.assertEqual(launch.call_args.kwargs['stdout'], module.subprocess.PIPE)
                    self.assertEqual(launch.call_args.kwargs['stderr'], module.subprocess.STDOUT)
                    self.assertEqual(thread.call_args.kwargs['args'][0], launch.return_value.stdout)
                    begin.assert_called_once_with()
                    self.assertIs(supervise.call_args.kwargs['state'], begin.return_value)
                    self.assertEqual(launch.call_args.kwargs['env']['PASSWORD'], password)
                    self.assertEqual(launch.call_args.kwargs['env']['DO_NOT_OVERWRITE_EDGE_LAUNCHER_CONFIGS'], 'true')
                    self.assertEqual(supervise.call_args.kwargs['startup_grace'], 120)
                    self.assertEqual(set(supervise.call_args.args[1]), {'launcher', 'anycast', 'core', 'encoder', 'renderer'})

    def test_empty_or_nul_password_never_starts_vendor(self):
        for script in START_SCRIPTS:
            for password in ('', ' \n\t', 'invalid\x00password'):
                with self.subTest(script=script, password_format=len(password)):
                    module = load(script)
                    with patch.object(module.Path, 'read_text', return_value=password), \
                         patch.object(module, 'prepare') as prepare, \
                         patch.object(module.subprocess, 'Popen') as launch:
                        with self.assertRaises(ValueError):
                            module.main()
                        prepare.assert_not_called()
                        launch.assert_not_called()


class SupervisorTests(unittest.TestCase):
    def setUp(self):
        self.module = load()

    def test_expected_workers_follow_enabled_workers(self):
        settings = {'workers': dict(SETTINGS['workers'], renderer=False)}
        self.assertEqual(set(self.module.expected_workers(settings)), {'launcher', 'anycast', 'core', 'encoder'})

    def test_launcher_exit_code_passes_through_while_workers_are_healthy(self):
        result, child, timeline = run(self.module, [ALL], exits_at=100, code=3)
        self.assertEqual(result, 3)
        self.assertEqual(child.signals, [])
        self.assertGreaterEqual(timeline.polls, 6)

    def test_v144_relocated_edgecore_binary_is_recognized_by_supervisor(self):
        v144_all = (ALL - {'/usr/bin/edgecore'}) | {'/opt/edge-node/original/edgecore'}
        result, child, timeline = run(self.module, [v144_all], exits_at=100, code=0)
        self.assertEqual(result, 0)
        self.assertEqual(child.signals, [])
        self.assertGreaterEqual(timeline.polls, 6)

    def test_worker_that_dies_after_being_seen_restarts_the_container(self):
        snapshots = [ALL, ALL] + [ALL - {'/usr/bin/edgecore'}]
        events_path = Path(tempfile.mkdtemp()) / 'supervisor_events.json'
        result, child, timeline = run(self.module, snapshots, events_path=events_path)
        self.assertEqual(result, self.module.WORKER_DOWN_EXIT_CODE)
        self.assertEqual(child.signals, [signal.SIGTERM])
        records = json.loads(events_path.read_text())
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]['type'], 'worker_down')
        self.assertEqual(records[0]['worker'], 'core')
        self.assertEqual(records[0]['exit_code'], self.module.WORKER_DOWN_EXIT_CODE)
        self.assertGreaterEqual(records[0]['down_seconds'], 90)
        self.assertIn('core worker', records[0]['restart_reason'])
        self.assertRegex(records[0]['occurred_at'], r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$')
        # Two healthy polls (30s) + 90s of absence, at a 15s cadence.
        self.assertAlmostEqual(timeline.now - 1000.0, 30 + 90, delta=15)

    def test_brief_absence_within_the_launcher_watchdog_window_is_tolerated(self):
        gone = ALL - {'/usr/bin/edgeencoder'}
        snapshots = [ALL, gone, gone, gone, gone, ALL]  # absent for 60s, then respawned
        result, child, timeline = run(self.module, snapshots, exits_at=400, code=0)
        self.assertEqual(result, 0)
        self.assertEqual(child.signals, [])

    def test_worker_never_seen_is_only_enforced_after_startup_grace(self):
        snapshots = [ALL - {'/usr/bin/edgerenderer'}]
        result, child, timeline = run(self.module, snapshots, grace=120)
        self.assertEqual(result, self.module.WORKER_DOWN_EXIT_CODE)
        elapsed = timeline.now - 1000.0
        self.assertGreaterEqual(elapsed, 120 + 90 - 15)
        self.assertLess(elapsed, 120 + 90 + 30)

    def test_record_worker_down_appends_and_survives_unwritable_path(self):
        path = Path(tempfile.mkdtemp()) / 'supervisor_events.json'
        self.module.record_worker_down('core', '/usr/bin/edgecore', 91.7, path=path, now=0)
        self.module.record_worker_down('renderer', '/usr/bin/edgerenderer', 95, path=path, now=60)
        records = json.loads(path.read_text())
        self.assertEqual([r['worker'] for r in records], ['core', 'renderer'])
        self.assertEqual(records[0]['occurred_at'], '1970-01-01T00:00:00Z')
        self.assertEqual(records[0]['down_seconds'], 91)
        with patch.object(self.module, 'log') as log:
            rec = self.module.record_worker_down('core', '/usr/bin/edgecore', 90, path=Path('/proc/nfleet-nope/x.json'))
        self.assertEqual(rec['worker'], 'core')
        log.assert_called_once()

    def test_stop_escalates_to_kill_when_launcher_ignores_sigterm(self):
        class Stubborn(FakeLauncher):
            def wait(self, timeout=None):
                if timeout is not None and self.signals == [signal.SIGTERM]:
                    raise self.module_subprocess.TimeoutExpired('/bin/start.sh', timeout)
                return self.returncode

        child = Stubborn()
        child.module_subprocess = self.module.subprocess
        child.clock = lambda: 0
        self.module.stop(child, timeout=1)
        self.assertEqual(child.signals, [signal.SIGTERM, signal.SIGKILL])


NO_ANYCAST = ALL - {'/usr/bin/anycast'}
PANIC = "panic: leveldb: manifest corrupted (field 'comparer'): missing [file=MANIFEST-000050]"


class LauncherOutputTests(unittest.TestCase):
    """The reason a worker ended, read from the launcher's output as captured on 19 Nov 2026."""

    def setUp(self):
        self.module = load()
        self.captured = (FIXTURES / 'captured-anycast-panic.log').read_bytes()

    def test_the_captured_panic_is_the_reason_anycast_ended(self):
        told = []
        output = self.module.LauncherOutput(on_failure=lambda worker, failure: told.append((worker, failure)))
        for line in self.captured.splitlines(keepends=True):
            output.feed(line)
        self.assertEqual(output.reason('anycast'), PANIC)
        self.assertEqual([worker for worker, _ in told], ['anycast'])
        failure = told[0][1]
        self.assertEqual(failure['binary'], '/bin/anycast')
        self.assertEqual(failure['exit'], 'exit status 2')
        self.assertEqual(failure['launcher_said'], 'Failed to execute command: /bin/anycast start '
                         '--config=/edgelauncher/data/mainnet/anycast, err: exit status 2')
        # Nothing said why another worker ended, so nothing is made up for it.
        self.assertEqual(output.reason('core'), '')

    def test_without_last_words_the_launchers_line_is_the_reason(self):
        output = self.module.LauncherOutput()
        output.feed(b'[2026-11-19 03:04:21] ERROR [launcher] Failed to execute command: /bin/edgecore start, err: signal: killed\n')
        self.assertEqual(output.reason('core'), 'Failed to execute command: /bin/edgecore start, err: signal: killed')

    def test_a_panic_is_not_given_to_a_later_failure_of_another_worker(self):
        output = self.module.LauncherOutput()
        for line in self.captured.splitlines(keepends=True):
            output.feed(line)
        output.feed(b'[2026-11-19 03:09:00] ERROR [launcher] Failed to execute command: /bin/edgerenderer start, err: exit status 1\n')
        self.assertNotIn('panic', output.reason('renderer'))
        self.assertEqual(output.reason('anycast'), PANIC)

    def test_the_output_is_passed_on_byte_for_byte(self):
        output = self.module.LauncherOutput()
        sink = io.BytesIO()
        output.pump(io.BytesIO(self.captured + b'a last line without its end'), sink)
        self.assertEqual(sink.getvalue(), self.captured + b'a last line without its end')
        self.assertEqual(output.reason('anycast'), PANIC)

    def test_a_sink_that_fails_does_not_stop_the_reading(self):
        class Closed:
            def write(self, _):
                raise OSError('closed')

            def flush(self):
                pass

        output = self.module.LauncherOutput()
        output.pump(io.BytesIO(self.captured), Closed())
        self.assertEqual(output.reason('anycast'), PANIC)

    def test_reasons_that_differ_only_in_an_address_are_the_same_reason(self):
        key = self.module.reason_key
        self.assertEqual(key('fatal error: unexpected signal at 0xc0005bfd28'), key('fatal error: unexpected signal at 0xc00043d470'))
        self.assertNotEqual(key(PANIC), key(PANIC.replace('000050', '000052')))


class SameReasonTests(unittest.TestCase):
    """After SAME_REASON_RESTARTS restarts in a row for one worker and reason, no more."""

    def setUp(self):
        self.module = load()
        self.folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
        self.state_path = self.folder / 'supervisor_state.json'
        self.events_path = self.folder / 'supervisor_events.json'

    def down(self, state, reason=PANIC, exits_at=None, snapshots=None):
        return run(self.module, snapshots or [NO_ANYCAST], grace=120, events_path=self.events_path, exits_at=exits_at,
                   reason_of=lambda name: reason if name == 'anycast' else '', state=state, state_path=self.state_path)

    def next_start(self):
        """What begin() takes over when the supervisor ended the last container."""
        with patch.object(self.module, 'log'):
            return self.module.begin(state_path=self.state_path, anycast_dir=self.folder / 'no-anycast',
                                     events_path=self.events_path, moment=lambda: dict(MOMENT))

    def test_three_restarts_for_the_same_reason_then_the_container_stays_up(self):
        state = {}
        for restart in (1, 2, 3):
            result, child, _ = self.down(state)
            self.assertEqual(result, self.module.WORKER_DOWN_EXIT_CODE)
            saved = json.loads(self.state_path.read_text())
            self.assertEqual(saved['series'], {'worker': 'anycast', 'reason': PANIC, 'restarts': restart, 'pending': True})
            state = self.next_start()
            self.assertEqual(state['series']['restarts'], restart)
            self.assertFalse(state['series']['pending'])
        # The fourth time anycast is down for the same reason the launcher is left running; the
        # supervisor goes on waiting and passes the launcher's own exit on.
        result, child, timeline = self.down(state, exits_at=3600)
        self.assertEqual(result, 0)
        self.assertEqual(child.signals, [])
        saved = json.loads(self.state_path.read_text())
        self.assertNotIn('series', saved)
        self.assertEqual(saved['holding']['worker'], 'anycast')
        self.assertEqual(saved['holding']['reason'], PANIC)
        self.assertEqual(saved['holding']['restarts'], 3)
        self.assertEqual(saved['holding']['boot_id'], 'boot-a')
        events = json.loads(self.events_path.read_text())
        self.assertEqual([e['type'] for e in events], ['worker_down'] * 3 + ['worker_restarts_stopped'])
        self.assertEqual([e['attempt'] for e in events[:3]], [{'restart': n, 'of': 3} for n in (1, 2, 3)])
        self.assertEqual({e['worker_said'] for e in events}, {PANIC})
        self.assertEqual(events[3]['restarts'], {'made': 3, 'limit': 3})
        for event in events:
            self.assertEqual(event['moment'], MOMENT)
        # A start by anyone but the supervisor (nfleet, an operator, the host) counts anew.
        self.assertNotIn('series', self.next_start())
        self.assertNotIn('holding', json.loads(self.state_path.read_text()))

    def test_another_reason_starts_the_count_anew(self):
        self.down({'series': {'worker': 'anycast', 'reason': PANIC, 'restarts': 3, 'pending': False}}, reason='panic: something else')
        saved = json.loads(self.state_path.read_text())
        self.assertEqual(saved['series']['restarts'], 1)
        self.assertEqual(saved['series']['reason'], 'panic: something else')

    def test_a_worker_that_leaves_no_reason_is_counted_too(self):
        state = {'series': {'worker': 'anycast', 'reason': '', 'restarts': 3, 'pending': False}}
        result, child, _ = self.down(state, reason='', exits_at=3600)
        self.assertEqual(result, 0)
        self.assertEqual(json.loads(self.state_path.read_text())['holding']['reason'], '')

    def test_a_series_that_was_not_the_supervisors_own_exit_is_not_taken_over(self):
        self.state_path.write_text(json.dumps({'series': {'worker': 'anycast', 'reason': PANIC, 'restarts': 2, 'pending': False},
                                               'holding': {'worker': 'anycast'}, 'failures': {'anycast': {}}}))
        state = self.next_start()
        self.assertEqual(set(state), {'started'})
        self.assertEqual(state['started']['boot_id'], 'boot-a')

    def test_ten_minutes_with_every_worker_up_ends_the_series(self):
        state = {'series': {'worker': 'anycast', 'reason': PANIC, 'restarts': 2, 'pending': False}}
        result, _, _ = run(self.module, [ALL], exits_at=self.module.HEALTHY_SECONDS + 60, events_path=self.events_path,
                           state=state, state_path=self.state_path)
        self.assertEqual(result, 0)
        self.assertNotIn('series', state)
        self.assertNotIn('series', json.loads(self.state_path.read_text()))

    def test_less_than_ten_minutes_up_keeps_the_series(self):
        state = {'series': {'worker': 'anycast', 'reason': PANIC, 'restarts': 2, 'pending': False}}
        run(self.module, [ALL], exits_at=self.module.HEALTHY_SECONDS - 60, events_path=self.events_path,
            state=state, state_path=self.state_path)
        self.assertEqual(state['series']['restarts'], 2)

    def test_a_state_that_cannot_be_written_changes_nothing_else(self):
        blocked = self.folder / 'a-file'
        blocked.write_text('')
        with patch.object(self.module, 'log'):
            self.assertFalse(self.module.save_state({'a': 1}, blocked / 'state.json'))
        result, _, _ = run(self.module, [NO_ANYCAST], events_path=self.events_path, state={}, state_path=blocked / 'state.json')
        self.assertEqual(result, self.module.WORKER_DOWN_EXIT_CODE)


class BeginTests(unittest.TestCase):
    """Before the launcher: anycast's database is looked at, and mended when a power cut emptied
    its MANIFEST (see fixtures/README.md)."""

    def setUp(self):
        self.module = load()
        self.folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
        self.state_path = self.folder / 'state' / 'supervisor_state.json'
        self.events_path = self.folder / 'state' / 'supervisor_events.json'
        self.anycast = self.folder / 'anycast'
        self.anycast.mkdir()

    def begin(self, **more):
        with patch.object(self.module, 'log') as log:
            state = self.module.begin(state_path=self.state_path, anycast_dir=self.anycast, events_path=self.events_path,
                                      moment=lambda: dict(MOMENT), now=1795047861, **more)
        return state, [call.args[0] for call in log.call_args_list]

    def test_a_node_without_a_database_yet_starts_with_nothing_said(self):
        state, logged = self.begin()
        self.assertEqual(set(state), {'started'})
        self.assertEqual(state['started'], dict(MOMENT, written_at='2026-11-19T00:24:21Z'))
        self.assertEqual(logged, [])
        self.assertFalse(self.events_path.exists())
        self.assertEqual(json.loads(self.state_path.read_text()), state)

    def test_the_empty_manifest_of_edgenode_0008_is_mended_and_recorded(self):
        shutil.copytree(FIXTURES / 'anycast-ldb-edgenode-0008', self.anycast / 'ldb')
        state, logged = self.begin()
        self.assertEqual(state['anycast_db']['state'], 'repaired')
        self.assertIn('MANIFEST-000100 is empty', state['anycast_db']['summary'])
        self.assertEqual(logged, [state['anycast_db']['summary']])
        self.assertEqual((self.anycast / 'ldb' / 'CURRENT').read_text(), 'MANIFEST-000098\n')
        event, = json.loads(self.events_path.read_text())
        self.assertEqual(event['type'], 'anycast_db_repaired')
        self.assertEqual(event['summary'], state['anycast_db']['summary'])
        self.assertEqual(event['moment'], MOMENT)
        native = event['native']
        self.assertEqual(native['action'], 'previous_manifest')
        self.assertEqual(native['manifest'], 'MANIFEST-000098')
        # The folder as it was found, names and sizes: what was captured on the host.
        captured = json.loads((FIXTURES / 'captured-anycast-ldb-listing.json').read_text())['edgenode-0008']['files']
        self.assertEqual({f['name']: f['bytes'] for f in native['found'] if f['name'] != 'LOG'},
                         {f['name']: f['bytes'] for f in captured if f['name'] != 'LOG'})
        # The next start finds it in order, says nothing and records nothing.
        self.events_path.unlink()
        state, logged = self.begin()
        self.assertEqual(state['anycast_db'], {'state': 'ok', 'summary': '', 'notes': []})
        self.assertEqual(logged, [])
        self.assertFalse(self.events_path.exists())

    def test_a_fault_in_the_check_never_keeps_the_node_from_starting(self):
        def broken(_folder, now=None):
            raise RuntimeError('a fault of the check itself')

        state, logged = self.begin(check=broken)
        self.assertEqual(state['anycast_db']['state'], 'unrecognized')
        self.assertIn('RuntimeError: a fault of the check itself', state['anycast_db']['summary'])
        self.assertEqual(logged, [state['anycast_db']['summary']])


if __name__ == '__main__':
    unittest.main()

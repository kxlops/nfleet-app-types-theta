"""Adapt fresh settings, start the vendor launcher, and keep its workers honest.

The vendor launcher owns its workers and their job recovery. Existing configuration,
wallets and worker data are never repaired or rewritten by this adapter.

The launcher's own watchdog respawns only edgeencoder; a crashed edgecore, edgerenderer
or anycast stays down until the container restarts. Docker restarts the container only
when PID 1 exits, so this script stays resident as the launcher's parent and exits
non-zero once a worker that should be running has been absent for WORKER_MISSING_SECONDS.

Three things were added after 18 Nov 2026, when a power cut during startup left three nodes
restarting every 3.5 minutes with nothing that named the cause (README, "Power cut during
startup"):

  - before the launcher starts, anycast's database is looked at and, when a power cut has left
    its MANIFEST empty, mended without losing anything in it (anycast_db.py);
  - the launcher's output passes through this script, unchanged, so that the reason a worker
    ended (its panic line, the launcher's "Failed to execute command" line) is known;
  - after SAME_REASON_RESTARTS restarts in a row for the same worker and reason the container
    is not restarted again: it stays up, and the probe says why and what an operator can do.

What the probe needs to know is in SUPERVISOR_STATE; only this script writes it.
"""
import collections
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time

import yaml

import anycast_db


CONFIG = Path('/edgelauncher/data/mainnet')
WORKERS = {'encoder': 'edgeEncoder', 'renderer': 'edgeRenderer',
           'lavita': 'lavita', 'fedml': 'fedml'}
# Starting in edgelauncher_mainnet v1.4.4, /usr/bin/edgecore is a Python supervisor wrapper
# that spawns the relocated Go binary at /opt/edge-node/original/edgecore.
CORE_BINARIES = frozenset({'/usr/bin/edgecore', '/bin/edgecore', '/opt/edge-node/original/edgecore'})
WORKER_BINARIES = {'launcher': '/usr/bin/edgelauncher', 'anycast': '/usr/bin/anycast',
                   'core': '/usr/bin/edgecore', 'encoder': '/usr/bin/edgeencoder',
                   'renderer': '/usr/bin/edgerenderer'}
# Longer than the launcher's 60-second encoder watchdog so a deliberate encoder respawn
# (probe.py sends SIGTERM on a wedged job) is never mistaken for a dead worker.
WORKER_MISSING_SECONDS = 90
SUPERVISE_INTERVAL_SECONDS = 15
STOP_TIMEOUT_SECONDS = 10
WORKER_DOWN_EXIT_CODE = 70
# Written by supervise() right before it restarts the container; probe.py drains it into a
# `worker_down` telemetry event so the controller can show why the container restarted.
SUPERVISOR_EVENTS = Path('/node-state/supervisor_events.json')
# What this start found and what the supervisor is doing, for probe.py to say: `started` (when,
# on the host's own count of seconds), `anycast_db` (what anycast_db.check() found), `failures`
# (why a worker ended, as its output said), `series` (the restarts in a row so far) and
# `holding` (the container is not restarted any more, and why).
SUPERVISOR_STATE = Path('/node-state/supervisor_state.json')
# Restarts in a row for the same worker and the same reason before the container stays up as it
# is. On 18-19 Nov 2026 three nodes restarted 46 times each in under three hours for one reason
# that no restart could mend; every restart also opens each worker's database once more, and a
# power cut in those seconds is what had damaged them.
SAME_REASON_RESTARTS = 3
# The restarts are counted anew once every worker has run for this long, and whenever the
# container is started by anyone but this supervisor (nfleet, an operator, the host starting).
HEALTHY_SECONDS = 600
OUTPUT_LINES_KEPT = 200
OUTPUT_LINE_BYTES = 65536
REASON_CHARS = 300


def application(path=Path('/nfleet-node.json')):
    payload = json.loads(path.read_text())
    return payload['application'] if isinstance(payload, dict) and 'application' in payload else payload


def processes(proc=Path('/proc')):
    """Resolved executables of every live (non-zombie) process in this PID namespace."""
    names = set()
    for directory in proc.glob('[0-9]*'):
        try:
            if directory.joinpath('stat').read_text().split(') ', 1)[1].startswith('Z '):
                continue
            names.add(str(directory.joinpath('exe').resolve(strict=True)))
        except (OSError, IndexError):
            continue
    return names


def binary_alive(binary, alive):
    if binary in CORE_BINARIES:
        return bool(CORE_BINARIES & alive)
    return binary in alive


def expected_workers(settings):
    expected = {name: WORKER_BINARIES[name] for name in ('launcher', 'anycast', 'core')}
    for worker in ('encoder', 'renderer'):
        if settings['workers'].get(worker):
            expected[worker] = WORKER_BINARIES[worker]
    return expected


def ensure_encoder_data_path(config_path=CONFIG):
    encoder_dir = config_path / 'edgeencoder'
    data_dir = encoder_dir / 'data'
    data_dir.mkdir(parents=True, exist_ok=True)
    enc_cfg_file = encoder_dir / 'config.yaml'
    if not enc_cfg_file.is_file():
        return False
    enc_cfg = yaml.safe_load(enc_cfg_file.read_text())
    if not isinstance(enc_cfg, dict):
        return False
    target_path = str(data_dir)
    data_section = enc_cfg.get('data')
    current_path = data_section.get('path') if isinstance(data_section, dict) else None
    if current_path not in (None, '', '.', './'):
        return False
    enc_cfg.setdefault('data', {})['path'] = target_path
    fd, temporary = tempfile.mkstemp(prefix='.nfleet-encoder-config-', dir=encoder_dir)
    try:
        with os.fdopen(fd, 'w') as handle:
            yaml.safe_dump(enc_cfg, handle, sort_keys=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, enc_cfg_file)
    finally:
        Path(temporary).unlink(missing_ok=True)
    return True


def prepare(settings, config_path=CONFIG, initialize=None):
    workers = settings['workers']
    if (set(workers) != {'core', 'anycast', *WORKERS}
            or not workers['core'] or not workers['anycast']
            or workers['lavita'] or workers['fedml'] or settings['gpu']):
        raise ValueError('Unsupported Edge native worker/GPU configuration')
    config_file = config_path / 'config.yaml'
    fresh = not config_file.exists()
    if fresh:
        if any(config_path.iterdir()):
            raise ValueError('Missing Edge configuration in nonempty data; inspect without repair')
        if initialize is None:
            initialize = lambda: subprocess.run(
                ['python3', '/opt/edge-node/initialize.py', str(config_path)], check=True)
        initialize()
    config = yaml.safe_load(config_file.read_text())
    if not isinstance(config, dict):
        raise ValueError('Invalid retained Edge configuration')
    if fresh:
        for worker, section in WORKERS.items():
            config.setdefault(section, {})['enabled'] = workers[worker]
        # The vendor initializer intentionally omits this stanza under its
        # preserve-config switch; configure the renderer explicitly for fresh data.
        config['edgeRenderer'].update(binaryPath='/bin/edgerenderer',
                                      configPath=str(config_path / 'edgerenderer'))
        fd, temporary = tempfile.mkstemp(prefix='.nfleet-config-', dir=config_path)
        try:
            with os.fdopen(fd, 'w') as handle:
                yaml.safe_dump(config, handle, sort_keys=False)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, config_file)
        finally:
            Path(temporary).unlink(missing_ok=True)
    if not fresh:
        identity = config_path / 'anycast' / 'key'
        if identity.is_symlink() or not identity.is_file() or not identity.stat().st_size:
            raise ValueError('Missing retained Edge identity; inspect without regeneration')
    for worker, section in WORKERS.items():
        if config.get(section, {}).get('enabled', False) != workers[worker]:
            raise ValueError('Retained Edge worker configuration differs; inspect without repair')
    if workers.get('encoder'):
        ensure_encoder_data_path(config_path)


def log(message):
    print(f'[nfleet] {message}', flush=True)


def boot_moment(proc=Path('/proc')):
    """This moment on the host's own count of seconds since it started, and which start of the
    host that is. A record that carries it can be dated without the wall clock: on a host whose
    hardware clock is read wrongly, the wall clock is hours ahead for the first minute after
    every boot (measured: 6.0 h for 62 to 65 s), which is when this script runs."""
    try:
        return {'boot_id': proc.joinpath('sys/kernel/random/boot_id').read_text().strip(),
                'uptime_seconds': float(proc.joinpath('uptime').read_text().split()[0])}
    except (OSError, ValueError, IndexError):
        return {}


def record_event(record, path=SUPERVISOR_EVENTS, now=None, moment=boot_moment):
    """Append a record for probe.py to send as an event. `occurred_at` is the wall clock as it
    read; `moment` is what probe.py dates the event by when the host has not started since."""
    now = time.time() if now is None else now
    record = dict(record, occurred_at=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(now)), moment=moment())
    try:
        existing = json.loads(path.read_text()) if path.is_file() else []
        if not isinstance(existing, list):
            existing = []
        existing.append(record)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps(existing, sort_keys=True))
        tmp.replace(path)
    except (OSError, ValueError):
        log('could not record the %s event; continuing' % record.get('type'))
    return record


def record_worker_down(name, binary, down_seconds, path=SUPERVISOR_EVENTS, now=None, reason='',
                       attempt=None, moment=boot_moment):
    """Append a worker_down record for probe.py to emit after the container restarts."""
    record = {
        'type': 'worker_down',
        'worker': name,
        'binary': binary,
        'down_seconds': int(down_seconds),
        'exit_code': WORKER_DOWN_EXIT_CODE,
        'restart_reason': f'{name} worker ({binary}) was down for {int(down_seconds)}s; '
                          'the vendor launcher does not respawn it, so the container restarted',
    }
    if reason:
        record['worker_said'] = reason
    if attempt:
        record['attempt'] = {'restart': attempt, 'of': SAME_REASON_RESTARTS}
    return record_event(record, path=path, now=now, moment=moment)


_state_lock = threading.Lock()


def load_state(path=SUPERVISOR_STATE):
    try:
        state = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}
    return state if isinstance(state, dict) else {}


def save_state(state, path=SUPERVISOR_STATE):
    """Write the supervisor's state whole or not at all. A state that cannot be written is told
    in the log and changes nothing else: the node starts and is supervised all the same."""
    if path is None:
        return False
    path = Path(path)
    with _state_lock:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix('.tmp')
            with tmp.open('w') as handle:
                json.dump(state, handle, sort_keys=True)
                handle.flush()
                os.fsync(handle.fileno())
            tmp.replace(path)
            return True
        except (OSError, ValueError, TypeError, RuntimeError):
            # RuntimeError: the reader of the launcher's output added a failure while this wrote;
            # the next write has it.
            log('could not write %s; continuing' % path.name)
            return False


def begin(state_path=SUPERVISOR_STATE, anycast_dir=CONFIG / 'anycast', events_path=SUPERVISOR_EVENTS,
          check=anycast_db.check, moment=boot_moment, now=None):
    """What a start of the container does before the launcher: take over the count of restarts
    in a row when the supervisor itself ended the last container (else it starts anew), look at
    anycast's database and mend it when it can, and write the state for probe.py."""
    now = time.time() if now is None else now
    previous = load_state(state_path) if state_path is not None else {}
    state = {'started': dict(moment(), written_at=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(now)))}
    series = previous.get('series')
    if isinstance(series, dict) and series.get('pending') is True:
        state['series'] = dict(series, pending=False)
    try:
        found = check(anycast_dir, now=now)
    except Exception as exc:  # noqa: BLE001 - a fault in the check never keeps the node from starting
        found = {'state': 'unrecognized', 'notes': [],
                 'summary': 'anycast database could not be checked (%s: %s); left as it is' % (type(exc).__name__, exc)}
    if found['state'] != 'absent':
        state['anycast_db'] = {key: found[key] for key in ('state', 'summary', 'notes')}
    for line in [found['summary']] + list(found['notes']):
        if line:
            log(line)
    if found['state'] == 'repaired':
        record_event({'type': 'anycast_db_repaired', 'summary': found['summary'],
                      'native': {key: found[key] for key in ('found', 'action', 'manifest', 'copy', 'tables')}},
                     path=events_path, now=now, moment=moment)
    save_state(state, state_path)
    return state


_FAILED_COMMAND = re.compile(r'Failed to execute command: (\S+).*?, err: (.+?)\s*$')
_LAST_WORDS = ('panic: ', 'fatal error: ')
_WORKER_OF_BINARY = {'anycast': 'anycast', 'edgecore': 'core', 'edgeencoder': 'encoder', 'edgerenderer': 'renderer'}


class LauncherOutput:
    """Passes the launcher's output on as it comes and remembers why a worker ended.

    The shapes are from the container log of 19 Nov 2026 (tests/fixtures/captured-anycast-panic.log):
    a worker that ends writes its own last words (`panic: leveldb: manifest corrupted ...`), then
    the launcher writes `ERROR [launcher] Failed to execute command: /bin/anycast start ..., err:
    exit status 2`. The reason kept for the worker is its panic line when there is one in the
    lines since the last such failure, else the launcher's line; both are kept as written.
    """

    def __init__(self, on_failure=None):
        self.recent = collections.deque(maxlen=OUTPUT_LINES_KEPT)
        self.failures = {}
        self.on_failure = on_failure

    def feed(self, raw):
        line = raw.decode('utf-8', 'replace').rstrip('\r\n')
        match = _FAILED_COMMAND.search(line)
        if not match:
            self.recent.append(line[:REASON_CHARS])
            return None
        binary = match.group(1)
        said = next((text for text in reversed(self.recent) if text.startswith(_LAST_WORDS)), '')
        self.recent.clear()
        failure = {'binary': binary, 'exit': match.group(2)[:REASON_CHARS], 'said': said,
                   'launcher_said': line[line.find('Failed to execute command'):][:REASON_CHARS]}
        worker = _WORKER_OF_BINARY.get(binary.rsplit('/', 1)[-1], binary)
        self.failures[worker] = failure
        if self.on_failure is not None:
            self.on_failure(worker, failure)
        return worker

    def pump(self, stream, sink):
        """Copy every line from the launcher to the container's output until the launcher's side
        closes. A line that cannot be written on is still read, so the launcher never waits."""
        for raw in iter(lambda: stream.readline(OUTPUT_LINE_BYTES), b''):
            try:
                sink.write(raw)
                sink.flush()
            except (OSError, ValueError):
                pass
            try:
                self.feed(raw)
            except Exception:  # noqa: BLE001 - reading a reason never stops the output
                pass

    def reason(self, worker):
        """Why `worker` last ended, in its own or the launcher's words; '' when nothing said so."""
        failure = self.failures.get(worker)
        if not failure:
            return ''
        return failure['said'] or failure['launcher_said']


def reason_key(reason):
    """A reason without what differs from one run to the next (addresses), to compare two runs."""
    return re.sub(r'0x[0-9a-fA-F]+', '0x..', reason or '')


def stop(child, timeout=STOP_TIMEOUT_SECONDS):
    """Ask the launcher to stop its workers; force it only if it ignores SIGTERM."""
    if child.poll() is not None:
        return child.returncode
    child.terminate()
    try:
        return child.wait(timeout)
    except subprocess.TimeoutExpired:
        child.kill()
        return child.wait()


def supervise(child, expected, running=processes, startup_grace=120,
              missing_limit=WORKER_MISSING_SECONDS, interval=SUPERVISE_INTERVAL_SECONDS,
              clock=time.monotonic, sleep=time.sleep, events_path=SUPERVISOR_EVENTS,
              reason_of=None, state=None, state_path=None, same_reason_limit=SAME_REASON_RESTARTS,
              healthy_after=HEALTHY_SECONDS, moment=boot_moment):
    """Wait on the launcher and return the container's exit code.

    A worker counts as down once it has been observed running, or once startup_grace has
    passed without it ever appearing. When it stays down for missing_limit seconds the
    launcher is stopped and WORKER_DOWN_EXIT_CODE is returned so Docker's restart policy
    brings every worker back. The launcher's own exit code is passed through unchanged.

    `state` is the supervisor's state of this start (begin()); `reason_of(worker)` says why a
    worker ended. After same_reason_limit restarts in a row for the same worker and reason the
    container is not restarted again: `holding` is written to the state and this goes on
    waiting on the launcher. The restarts are counted anew once every worker has run for
    healthy_after seconds.
    """
    state = {} if state is None else state
    started = clock()
    seen = set()
    missing_since = {}
    holding = isinstance(state.get('holding'), dict)
    all_up_since = None
    while True:
        code = child.poll()
        if code is not None:
            return code
        now = clock()
        alive = running()
        if all(binary_alive(binary, alive) for binary in expected.values()):
            all_up_since = now if all_up_since is None else all_up_since
            if now - all_up_since >= healthy_after and (state.get('series') or state.get('holding')):
                state.pop('series', None)
                state.pop('holding', None)
                holding = False
                save_state(state, state_path)
        else:
            all_up_since = None
        for name, binary in expected.items():
            if binary_alive(binary, alive):
                seen.add(name)
                missing_since.pop(name, None)
                continue
            if name not in seen and now - started < startup_grace:
                continue
            first = missing_since.setdefault(name, now)
            if holding or now - first < missing_limit:
                continue
            reason = reason_of(name) if reason_of is not None else ''
            series = state.get('series') if isinstance(state.get('series'), dict) else {}
            same = series.get('worker') == name and series.get('reason') == reason_key(reason)
            restarts = series.get('restarts') if same else 0
            if isinstance(restarts, bool) or not isinstance(restarts, int) or restarts < 0:
                restarts = 0
            if restarts >= same_reason_limit:
                holding = True
                state.pop('series', None)
                state['holding'] = dict(moment(), worker=name, binary=binary, reason=reason, restarts=restarts)
                save_state(state, state_path)
                log(f'worker {name} ({binary}) is down again after {restarts} restarts in a row for the same '
                    f'reason ({reason or "it left no reason in the output"}); not restarting the container again')
                record_event({'type': 'worker_restarts_stopped', 'worker': name, 'binary': binary,
                              'worker_said': reason, 'restarts': {'made': restarts, 'limit': same_reason_limit}},
                             path=events_path, moment=moment)
                continue
            log(f'worker {name} ({binary}) down for {int(now - first)}s'
                + (f' ({reason})' if reason else '')
                + '; the vendor launcher does not respawn it, restarting the container'
                + f' (restart {restarts + 1} of {same_reason_limit} for this reason)')
            record_worker_down(name, binary, now - first, path=events_path, reason=reason,
                               attempt=restarts + 1, moment=moment)
            state['series'] = {'worker': name, 'reason': reason_key(reason), 'restarts': restarts + 1, 'pending': True}
            save_state(state, state_path)
            stop(child)
            return WORKER_DOWN_EXIT_CODE
        sleep(interval)


def main():
    secret = Path('/run/secrets/node_password').read_text().strip()
    # Imported keystores can use passwords unlike nfleet's generated hex secrets.
    # Preserve the retained password; the keystore authenticates its contents.
    if not secret or '\x00' in secret:
        raise ValueError('Retained node password must be nonempty and contain no NUL bytes')
    settings = application()
    prepare(settings)
    state = begin()

    def failed(worker, failure):
        state.setdefault('failures', {})[worker] = dict(failure, **boot_moment())
        save_state(state)

    output = LauncherOutput(on_failure=failed)
    env = dict(os.environ, PASSWORD=secret, DO_NOT_OVERWRITE_EDGE_LAUNCHER_CONFIGS='true')
    # The launcher's output, and its workers', comes through this script on its way to the
    # container's log: one stream, in the order written.
    child = subprocess.Popen(['/bin/start.sh'], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    pump = threading.Thread(target=output.pump, args=(child.stdout, sys.stdout.buffer), daemon=True)
    pump.start()

    def forward(signum, _frame):
        try:
            child.send_signal(signum)
        except ProcessLookupError:
            pass

    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, forward)
    grace = int(settings.get('startup_grace_seconds', 120) or 120)
    code = supervise(child, expected_workers(settings), startup_grace=grace,
                     reason_of=output.reason, state=state, state_path=SUPERVISOR_STATE)
    # The launcher's last lines are written on before the container ends; a worker that still
    # holds the output open is not waited for.
    pump.join(timeout=5)
    return code


if __name__ == '__main__':
    raise SystemExit(main())

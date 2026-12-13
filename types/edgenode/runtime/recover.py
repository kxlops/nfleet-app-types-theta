"""Bring back an Edge Node whose edgecore has lost its peers: for an operator, and by itself.

What a restart does, as measured and verified by binary disassembly of `/usr/bin/edgecore`
(README, "Reconnect" and "Transient live-verified p2p.seeds recovery"):
- `PeerTable.DeletePeer()` overwrites `edgecore/db/peer_table` to empty when all peers drop.
- At startup, `getAdditionalInitialPeers()` picks ONE random entry from `p2p.bootstrapSeeds`
  (`rand.Intn`) and stops at the first HTTP 200 even when every returned peer fails TCP.
- `cmds.runStart()` natively reads `p2p.seeds` (direct P2P `IP:port` addresses) and merges them
  into `initialPeers`, shuffled and truncated to `p2p.maxInitiallyAttemptedPeers`.
- The vendor launcher starts edgecore once and never again, so the way to a new edgecore process
  that the launcher still owns is a restart of the container: this file asks PID 1 to stop, as
  `docker stop` does, and Docker's restart policy starts the container again. start.py is not
  involved and not changed.

Every newly deployed or healthy node keeps 100% stock Theta `edgecore/config.yaml` at rest. When
a 0-peer reconnect fires (automatic or operator `reconnect`), this module saves the original
`edgecore/config.yaml` once to `/node-state/edgecore_config.before_seed_assist.yaml` (never
overwriting an existing backup across retries), runs a bounded 3-second parallel TCP probe across
curated official Theta mainnet `:21000` seeds, non-RFC1918 peers from all `bootstrapSeeds` RPCs,
and recently observed healthy peers (`/node-state/good_peers.json`), and transiently injects the
verified reachable peers into `p2p.seeds` (with `maxInitiallyAttemptedPeers: 128`). Once
`probe.py` sees the node peered and synced again, it atomically restores the saved stock
`edgecore/config.yaml` and removes the backup file.

The probe (probe.py, collector runs only) calls decide() once a minute with what edgecore
answered in that run, and restart_soon() when decide() says so. An operator runs the commands at
the end of this file with `nfleet app command <app-id> <name> --execute`:

  reconnect            restart the node now, unless a job is running; automatic restarts count anew
  auto-reconnect-off   no automatic restart for this node
  auto-reconnect-on    automatic restarts again, counted anew

The automatic restart, in the words of the limits below: after RECOVER_AFTER_SECONDS without
peers or without a moving height, when Theta's servers answer (so the network is there and a
restart can help) and the container itself has run that long (so an edgecore that was just
started, by anyone, gets its time), the node restarts — waiting indefinitely for running jobs on
unstaked/unknown nodes, and capping job deferral at STAKED_JOB_WAIT_SECONDS (10 min) on staked
Elite Edge Nodes. If that does not mend it, the next 4 rapid restarts wait RETRY_WAIT_SECONDS
(30m, 1h, 2h, 4h), followed by a bounded TAIL_RETRY_WAIT_SECONDS (12h) slow retry while Theta's
servers answer and automatic restarts remain enabled. Restarts count anew once edgecore has been
in order for IN_ORDER_SECONDS or an operator runs `reconnect` or `auto-reconnect-on`.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import ipaddress
import json
import os
from pathlib import Path
import queue
import re
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

STATE_DIR = Path('/node-state')
# What an operator command leaves for the probe's next collector run: a list of records.
REQUESTS_FILE = 'recovery_requests.json'
# Present: no automatic restart for this node. It is in the node's state folder, which is in
# the type's backup, so the choice goes with the node through a backup, a restore and a move.
SWITCH_FILE = 'auto_reconnect_off.json'
LOCK_FILE = 'recovery.lock'
# Passive cache of live established outbound edgecore P2P endpoints observed while healthy.
GOOD_PEERS_FILE = 'good_peers.json'
GOOD_PEERS_MAX = 48
GOOD_PEERS_MIN_PEERS = 10
GOOD_PEERS_REFRESH_SECONDS = 600
# Original edgecore/config.yaml saved once before transient p2p.seeds injection; restored
# automatically once peering recovers and never overwritten across retries.
CONFIG_BACKUP_FILE = 'edgecore_config.before_seed_assist.yaml'

# Curated official Theta mainnet P2P seed nodes (:21000, Guardian mainnet seed set).
OFFICIAL_MAINNET_SEEDS = (
    '18.217.234.19:21000',
    '3.16.9.73:21000',
    '3.20.109.241:21000',
    '18.223.165.134:21000',
    '35.184.232.41:21000',
    '35.230.172.8:21000',
)
STOCK_BOOTSTRAP_SEEDS = (
    '34.72.110.87:16888',
    '34.82.100.2:16888',
    '34.71.142.231:16888',
    '3.140.71.3:16888',
    '52.14.127.89:16888',
)
SEED_PROBE_BUDGET_SECONDS = 3.0
MAX_INJECTED_SEEDS = 24
MAX_CACHED_PROBE_CANDIDATES = 24
MAX_RPC_PROBE_CANDIDATES = 48
ASSIST_MIN_ATTEMPTED_PEERS = 128

# The first automatic restart comes when edgecore's own answers have shown no peers, or a height
# that stands still, for this long. Measured 5 to 16 Nov 2026 on 14 nodes: the height stood still
# 44 times for 6 to 20 minutes and went on by itself, never for 21 to 57 minutes, and 16 times for
# 58 minutes to 160 hours. A restart costs the node about half a minute (measured: 11 peers
# 15 seconds after the container started again); a staked node without peers loses about
# 4.4 TFUEL an hour (105 a day), since it is paid only at the checkpoints it votes in.
RECOVER_AFTER_SECONDS = 1200
# Maximum time a staked Elite Edge Node defers an eligible reconnect for a running compute job.
# Short encoding jobs (~1-3 min) finish cleanly, while multi-hour CPU Blender renders (~0.07 TFUEL)
# cannot hold a 500k-TFUEL node offline for hours (~4.4 TFUEL/h lost in checkpoint votes).
STAKED_JOB_WAIT_SECONDS = 600
# The wait after the first, second, third and fourth restart before the next rapid one.
RETRY_WAIT_SECONDS = (1800, 3600, 7200, 14400)
MAX_ATTEMPTS = len(RETRY_WAIT_SECONDS) + 1
# Bounded slow tail retry after the 5 rapid attempts (at most 2/day while Theta answers).
TAIL_RETRY_WAIT_SECONDS = 12 * 3600
# The restarts are counted anew once edgecore has been in order for this long. Peers that come
# back for a few minutes after every restart do not start a new series.
IN_ORDER_SECONDS = 1800
# Between the probe's answer and the stop: time for nfleet-node to read the answer.
RESTART_DELAY_SECONDS = 5
EVENT = 'core_reconnect'
RESTORE_EVENT = 'seed_assist_restored'
COMMANDS = ('reconnect', 'auto-reconnect-off', 'auto-reconnect-on')

FAULT_WORDS = {
    'no_peers': 'edgecore had no peers for %s',
    'height': "edgecore's block height had not moved for %s",
}

_EXCLUDED_REMOTE_PORTS = frozenset({0, 80, 443})
_EXCLUDED_LOCAL_PORTS = frozenset({40011, 17888, 17935, 17936, 15888})
_EDGECORE_EXES = frozenset({'/usr/bin/edgecore', '/bin/edgecore', '/opt/edge-node/original/edgecore'})


def _utc(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def _at(ts, now_ts):
    """A time for an operator to read: 05:53 UTC today, 15 Nov 05:53 UTC on another day."""
    then, now = datetime.fromtimestamp(ts, timezone.utc), datetime.fromtimestamp(now_ts, timezone.utc)
    if then.date() == now.date():
        return then.strftime('%H:%M UTC')
    return '%d %s' % (then.day, then.strftime('%b %H:%M UTC'))


def span(seconds):
    """21 min, 1 h 50 min, 7 h: whole minutes, never rounded up."""
    minutes = max(0, int(seconds)) // 60
    if minutes < 60:
        return '%d min' % minutes
    hours, minutes = divmod(minutes, 60)
    return '%d h %d min' % (hours, minutes) if minutes else '%d h' % hours


def _times(count):
    return 'once' if count == 1 else '%d times' % count


def _time(ledger, key, now_ts):
    """A saved time, or None. One ahead of now (the host's clock was set back) is not kept."""
    ts = ledger.get(key)
    if isinstance(ts, bool) or not isinstance(ts, int) or ts > now_ts:
        return None
    return ts


def _attempts(ledger, now_ts):
    """How many automatic restarts the ledger holds. A ledger that does not say when the last
    one was is not believed, and is emptied."""
    count = ledger.get('attempts')
    if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
        count = 0
    if count and _time(ledger, 'last_attempt_at', now_ts) is None:
        ledger.clear()
        return 0
    return count


def fault_words(fault):
    kind, _since, seconds = fault
    return FAULT_WORDS[kind] % span(seconds)


def node_age(proc=Path('/proc')):
    """For how many seconds the container's PID 1 has run, or None when /proc does not say.
    /proc/1/stat gives its start in clock ticks since the host started, /proc/uptime the time
    since then."""
    try:
        started = int(proc.joinpath('1', 'stat').read_text().rsplit(') ', 1)[1].split()[19])
        uptime = float(proc.joinpath('uptime').read_text().split()[0])
        age = uptime - started / os.sysconf('SC_CLK_TCK')
    except (OSError, ValueError, IndexError):
        return None
    return int(age) if age >= 0 else None


def decide(ledger, now_ts, fault, in_order, jobs, jobs_unknown, online, enabled, age, staked=False):
    """Whether the node restarts in this run, and what to tell the operator.

    ledger       the saved state of the automatic restarts; updated here
    fault        None, or (kind, since, seconds): what a restart could mend ('no_peers' or
                 'height'), since when, and for how long edgecore's own answers have shown it
    in_order     True: edgecore has peers, a moving height and is not behind; False: it is known
                 not to be; None: not known in this run (edgecore gave no answer)
    jobs         how many jobs the workers say they run, or None when that is not known; then
                 jobs_unknown says why
    online       Theta's servers answered in this run
    enabled      automatic restarts are not switched off for this node
    age          for how many seconds the container has run, or None when that is not known
    staked       True for a staked Elite Edge Node (staked_tfuelwei > 0); caps job deferral at
                 STAKED_JOB_WAIT_SECONDS once a restart is eligible

    Returns a dict: restart (bool), reason (the fault in words, with restart), status (a
    sentence, '' when there is nothing to say), warn (the status belongs in probe_warning),
    attempts (the count after this run), job_preempted (bool) and tail_retry (bool).
    """
    attempts = _attempts(ledger, now_ts)
    last = _time(ledger, 'last_attempt_at', now_ts)

    def out(status='', warn=False, restart=False, reason='', job_preempted=False, tail_retry=False):
        return {'restart': restart, 'reason': reason, 'status': status, 'warn': warn,
                'attempts': _attempts(ledger, now_ts), 'job_preempted': job_preempted,
                'tail_retry': tail_retry}

    if in_order is True:
        ledger.pop('job_wait_since', None)
        since = _time(ledger, 'in_order_since', now_ts)
        if since is None:
            since = ledger['in_order_since'] = now_ts
        if not attempts:
            return out()
        if now_ts - since >= IN_ORDER_SECONDS:
            ledger.clear()
            ledger['in_order_since'] = since
            return out()
        return out('in order again since %s after %s' % (
            _at(since, now_ts), 'one automatic restart' if attempts == 1 else '%d automatic restarts' % attempts))
    if in_order is False:
        ledger.pop('in_order_since', None)
    if fault is None:
        ledger.pop('job_wait_since', None)
        return out()

    reason = fault_words(fault)
    due = fault[2] >= RECOVER_AFTER_SECONDS
    if not enabled:
        ledger.pop('job_wait_since', None)
        if due:
            return out("automatic restart is switched off for this node (operator command "
                       "auto-reconnect-off); 'reconnect' restarts it now", warn=True)
        return out()

    in_tail = attempts >= MAX_ATTEMPTS
    restarted = 'the node restarted itself %s, the last time at %s' % (_times(attempts), _at(last, now_ts)) if attempts else ''
    if not due:
        ledger.pop('job_wait_since', None)
        if in_tail:
            first = _time(ledger, 'first_attempt_at', now_ts) or last
            next_at = max(last + TAIL_RETRY_WAIT_SECONDS, now_ts + (RECOVER_AFTER_SECONDS - fault[2]))
            return out("the node restarted itself %s since %s, the last time at %s, and edgecore is still not in "
                       "order; the next slow automatic retry is due at %s (or run 'reconnect' now)"
                       % (_times(attempts), _at(first, now_ts), _at(last, now_ts), _at(next_at, now_ts)), warn=True)
        return out(restarted)
    if attempts:
        wait = TAIL_RETRY_WAIT_SECONDS if in_tail else RETRY_WAIT_SECONDS[attempts - 1]
        if now_ts - last < wait:
            ledger.pop('job_wait_since', None)
            if in_tail:
                first = _time(ledger, 'first_attempt_at', now_ts) or last
                return out("the node restarted itself %s since %s, the last time at %s, and edgecore is still not in "
                           "order; the next slow automatic retry is due at %s (or run 'reconnect' now)"
                           % (_times(attempts), _at(first, now_ts), _at(last, now_ts), _at(last + wait, now_ts)),
                           warn=True)
            return out('%s; the next automatic restart (%d of %d) is due at %s' % (
                restarted, attempts + 1, MAX_ATTEMPTS, _at(last + wait, now_ts)), warn=True)

    label = ('automatic slow retry %d' % (attempts + 1) if in_tail
             else 'automatic restart %d of %d' % (attempts + 1, MAX_ATTEMPTS))
    waits = '%s is due and waits: ' % label
    if age is None:
        ledger.pop('job_wait_since', None)
        return out(waits + 'how long the container has run is not known', warn=True)
    if age < RECOVER_AFTER_SECONDS:
        ledger.pop('job_wait_since', None)
        return out('the container started %s ago; %s is due at %s if edgecore is still not '
                   'in order' % (span(age), label, _at(now_ts + RECOVER_AFTER_SECONDS - age, now_ts)),
                   warn=True)
    if jobs is None:
        ledger.pop('job_wait_since', None)
        return out(waits + 'whether a job is running is not known (%s)' % (jobs_unknown or 'no answer'), warn=True)
    job_preempted = False
    if jobs > 0:
        if not staked:
            return out(waits + ('a job is running' if jobs == 1 else '%d jobs are running' % jobs), warn=True)
        if not online:
            ledger.pop('job_wait_since', None)
            return out(waits + "Theta's servers gave no answer in this run either, so the network may be down "
                       "and a restart would not help", warn=True)
        wait_since = _time(ledger, 'job_wait_since', now_ts)
        if wait_since is None:
            wait_since = ledger['job_wait_since'] = now_ts
        if now_ts - wait_since < STAKED_JOB_WAIT_SECONDS:
            job_txt = 'a job is running' if jobs == 1 else '%d jobs are running' % jobs
            return out(waits + job_txt + '; staked node restarts at %s if still running'
                       % _at(wait_since + STAKED_JOB_WAIT_SECONDS, now_ts), warn=True)
        job_preempted = True
    else:
        ledger.pop('job_wait_since', None)
    if not online:
        return out(waits + "Theta's servers gave no answer in this run either, so the network may be down "
                   "and a restart would not help", warn=True)

    ledger.pop('job_wait_since', None)
    ledger['attempts'] = attempts + 1
    ledger['last_attempt_at'] = now_ts
    if _time(ledger, 'first_attempt_at', now_ts) is None or not attempts:
        ledger['first_attempt_at'] = now_ts
    return out('restarting the node now: %s (%s)' % (reason, label),
               restart=True, reason=reason, job_preempted=job_preempted, tail_retry=in_tail)


def event(reason, by, now_ts, native=None):
    """The event of one restart. `fields` is what the node page's panel shows; no number is at
    the top level, where nfleet would read it as an amount."""
    ev = {
        'type': EVENT,
        'occurred_at': _utc(now_ts),
        'restart_reason': 'restarted the node to reconnect edgecore: %s (%s)' % (reason, by),
        'fields': {'restart_summary': 'restarted the node: ' + reason, 'restart_by': by},
    }
    if native:
        ev['native'] = native
    return ev


def automatic_event(outcome, now_ts, native=None):
    if outcome.get('tail_retry'):
        by = 'automatic, slow retry %d' % outcome['attempts']
    else:
        by = 'automatic, restart %d of %d' % (outcome['attempts'], MAX_ATTEMPTS)
    return event(outcome['reason'], by, now_ts, native)


def restore_event(now_ts, peer_count, block_height):
    """The event recorded when stock edgecore/config.yaml is restored after peering recovers.
    Carries no `restart_reason` and no top-level numbers."""
    return {
        'type': RESTORE_EVENT,
        'occurred_at': _utc(now_ts),
        'fields': {
            'restart_summary': 'restored stock edgecore/config.yaml after peering recovered',
            'restart_by': 'automatic',
        },
        'native': {
            'peer_count': peer_count,
            'block_height': block_height,
            'backup_file': CONFIG_BACKUP_FILE,
        },
    }


def restart_soon(delay=RESTART_DELAY_SECONDS, popen=subprocess.Popen):
    """Ask PID 1 to stop after `delay` seconds, from a process of its own that outlives this one.

    SIGTERM to PID 1 is what `docker stop` sends: the launcher stops its workers, the container
    ends, and Docker's restart policy (unless-stopped) starts it again. Measured on a test node:
    the container ended with exit code 0 and was running again 0.2 seconds later. Raises OSError
    when the process cannot be started; then nothing restarts.
    """
    code = 'import os, signal, time; time.sleep(%d); os.kill(1, signal.SIGTERM)' % int(delay)
    popen([sys.executable, '-c', code], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
          stderr=subprocess.DEVNULL, start_new_session=True, close_fds=True)


# --- passive healthy peer cache & transient live-verified p2p.seeds assist ---------------------

def parse_public_peer_addr(addr):
    """Parse an IPv4 `ip:port` string and return `(ip_str, port)` only if the IP is globally
    routable (excludes RFC1918, loopback, link-local, CGNAT, multicast, unspecified) and port is
    1..65535. Returns None otherwise."""
    if not isinstance(addr, str) or ':' not in addr:
        return None
    host, port_str = addr.strip().rsplit(':', 1)
    host = host.strip()
    try:
        ip = ipaddress.IPv4Address(host)
        port = int(port_str.strip())
    except ValueError:
        return None
    if port <= 0 or port > 65535:
        return None
    if (not ip.is_global or ip.is_multicast or ip.is_reserved
            or ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_unspecified):
        return None
    return str(ip), port


def _edgecore_socket_inodes(proc):
    """Return `(has_pid_dirs, found_edgecore, inodes_or_None)`.

    When `proc` contains numeric PID directories (a real /proc), locate `/usr/bin/edgecore`,
    `/bin/edgecore`, or `/opt/edge-node/original/edgecore` and collect its socket inodes so
    non-edgecore sockets (anycast, workers, host processes during tests) are never captured. If an
    edgecore PID exists but its fd/ directory
    cannot be read due to permissions, `inodes` is None so the caller falls back to port/IP
    filtering on /proc/net/tcp. When `proc` has no numeric PID directories (minimal fixture),
    return `(False, False, None)` to parse net/tcp directly."""
    try:
        entries = list(proc.iterdir())
    except OSError:
        return False, False, None
    pid_dirs = [p for p in entries if p.name.isdigit() and p.is_dir()]
    if not pid_dirs:
        return False, False, None
    found = False
    inodes = set()
    fd_unreadable = False
    for pdir in pid_dirs:
        try:
            exe = os.readlink(pdir / 'exe')
        except OSError:
            continue
        if exe not in _EDGECORE_EXES:
            continue
        found = True
        try:
            for fd in (pdir / 'fd').iterdir():
                try:
                    target = os.readlink(fd)
                    if target.startswith('socket:[') and target.endswith(']'):
                        inodes.add(target[8:-1])
                except OSError:
                    continue
        except OSError:
            fd_unreadable = True
    if not found:
        return True, False, set()
    if fd_unreadable and not inodes:
        return True, True, None
    return True, True, inodes


def read_established_peers(proc=Path('/proc'), limit=GOOD_PEERS_MAX):
    """Snapshot live established outbound edgecore P2P peer `ip:port` endpoints from
    `/proc/net/tcp`, excluding loopback, non-global IPs, and `:80`/`:443`."""
    proc = Path(proc)
    tcp_path = proc / 'net' / 'tcp'
    try:
        lines = tcp_path.read_text(encoding='utf-8', errors='ignore').splitlines()
    except OSError:
        return []
    has_pids, found_core, inodes = _edgecore_socket_inodes(proc)
    if has_pids and not found_core:
        return []

    peers = []
    seen = set()
    for line in lines[1:]:
        cols = line.split()
        if len(cols) < 10 or cols[3] != '01':  # 01 == TCP_ESTABLISHED
            continue
        if inodes is not None and cols[9] not in inodes:
            continue
        try:
            _lip_hex, lport_hex = cols[1].split(':', 1)
            rip_hex, rport_hex = cols[2].split(':', 1)
            lport = int(lport_hex, 16)
            rport = int(rport_hex, 16)
            if lport in _EXCLUDED_LOCAL_PORTS or rport in _EXCLUDED_REMOTE_PORTS:
                continue
            ip_str = socket.inet_ntoa(struct.pack('<I', int(rip_hex, 16)))
        except (ValueError, struct.error, OSError):
            continue
        addr = '%s:%d' % (ip_str, rport)
        parsed = parse_public_peer_addr(addr)
        if parsed is None:
            continue
        norm = '%s:%d' % parsed
        if norm not in seen:
            seen.add(norm)
            peers.append(norm)
            if len(peers) >= limit:
                break
    return peers


def _atomic_write_bytes(path, data, mode=0o644):
    path = Path(path)
    fd, tmp_name = tempfile.mkstemp(prefix='.nfleet-tmp-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_name, mode)
        os.replace(tmp_name, path)
    finally:
        Path(tmp_name).unlink(missing_ok=True)


def load_good_peers(state_dir, limit=GOOD_PEERS_MAX):
    """Read cached healthy P2P `ip:port` endpoints from `/node-state/good_peers.json`."""
    path = Path(state_dir) / GOOD_PEERS_FILE
    try:
        if not path.is_file():
            return []
        doc = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError, TypeError):
        return []
    raw = doc.get('peers') if isinstance(doc, dict) else None
    if not isinstance(raw, list):
        return []
    out, seen = [], set()
    for item in raw:
        parsed = parse_public_peer_addr(item)
        if parsed is None:
            continue
        norm = '%s:%d' % parsed
        if norm not in seen:
            seen.add(norm)
            out.append(norm)
            if len(out) >= limit:
                break
    return out


def save_good_peers(state_dir, peers, now_ts, limit=GOOD_PEERS_MAX):
    """Atomically persist bounded healthy P2P `ip:port` endpoints to `/node-state/good_peers.json`.
    Never overwrites an existing cache with an empty list; skips disk writes when the peer list
    is unchanged and recently refreshed."""
    cleaned, seen = [], set()
    for item in peers or ():
        parsed = parse_public_peer_addr(item)
        if parsed is None:
            continue
        norm = '%s:%d' % parsed
        if norm not in seen:
            seen.add(norm)
            cleaned.append(norm)
            if len(cleaned) >= limit:
                break
    if not cleaned:
        return False
    path = Path(state_dir) / GOOD_PEERS_FILE
    try:
        if path.is_file():
            prev = json.loads(path.read_text(encoding='utf-8'))
            if (isinstance(prev, dict) and prev.get('peers') == cleaned
                    and isinstance(prev.get('updated_ts'), int)
                    and 0 <= now_ts - prev['updated_ts'] < GOOD_PEERS_REFRESH_SECONDS):
                return False
    except (OSError, ValueError, TypeError):
        pass
    payload = {'updated_at': _utc(now_ts), 'updated_ts': int(now_ts), 'peers': cleaned}
    try:
        _atomic_write_bytes(path, (json.dumps(payload, sort_keys=True) + '\n').encode('utf-8'), mode=0o644)
        return True
    except OSError:
        return False


def _p2p_section_bounds(lines):
    """Return `(start_idx, end_idx, indent)` for the top-level `p2p:` YAML block, or None."""
    start = None
    for i, line in enumerate(lines):
        if re.match(r'^p2p\s*:\s*(#.*)?$', line.rstrip('\r\n')):
            start = i
            break
    if start is None:
        return None
    end = len(lines)
    indent = ''
    for i in range(start + 1, len(lines)):
        raw = lines[i].rstrip('\r\n')
        stripped = raw.strip()
        if not stripped or stripped.startswith('#'):
            continue
        if not raw[0].isspace():
            end = i
            break
        if not indent:
            indent = raw[:len(raw) - len(raw.lstrip())]
    return start, end, indent or '  '


def _extract_p2p_csv(text, key):
    """Extract comma-separated values for `p2p.<key>` from `edgecore/config.yaml`."""
    lines = text.splitlines(keepends=True)
    bounds = _p2p_section_bounds(lines)
    if bounds is None:
        return []
    start, end, _ = bounds
    pat = re.compile(r'^\s+' + re.escape(key) + r'\s*:\s*(.*)$')
    for i in range(start + 1, end):
        m = pat.match(lines[i].rstrip('\r\n'))
        if m:
            val = m.group(1).split('#', 1)[0].strip().strip('\'"')
            return [s.strip() for s in val.split(',') if s.strip()]
    return []


def _inject_p2p_seeds(text, seeds, min_attempted=ASSIST_MIN_ATTEMPTED_PEERS):
    """Return updated `edgecore/config.yaml` text with `p2p.seeds` set to `seeds` and
    `p2p.maxInitiallyAttemptedPeers` raised to at least `min_attempted`, preserving all comments,
    `bootstrapSeeds`, and unrelated sections. Returns None when no `p2p:` section exists or
    `seeds` is empty."""
    if not seeds:
        return None
    lines = text.splitlines(keepends=True)
    bounds = _p2p_section_bounds(lines)
    if bounds is None:
        return None
    start, end, indent = bounds
    eol = '\r\n' if any(l.endswith('\r\n') for l in lines) else '\n'
    # Ensure the last line inside p2p ends with a newline before inserting anything after it.
    if lines and not lines[-1].endswith(('\n', '\r')):
        lines[-1] = lines[-1] + eol

    seeds_csv = ','.join(seeds)
    seeds_idx = None
    bootstrap_idx = None
    attempted_idx = None
    for i in range(start + 1, end):
        stripped = lines[i].rstrip('\r\n')
        if re.match(r'^\s+seeds\s*:', stripped):
            seeds_idx = i
        elif re.match(r'^\s+bootstrapSeeds\s*:', stripped):
            bootstrap_idx = i
        elif re.match(r'^\s+maxInitiallyAttemptedPeers\s*:', stripped):
            attempted_idx = i

    if attempted_idx is not None:
        raw_val = lines[attempted_idx].split(':', 1)[1].split('#', 1)[0].strip().strip('\'"')
        try:
            cur_val = int(raw_val)
        except ValueError:
            cur_val = 0
        if cur_val < min_attempted:
            line_eol = '\r\n' if lines[attempted_idx].endswith('\r\n') else '\n'
            lines[attempted_idx] = '%smaxInitiallyAttemptedPeers: %d%s' % (indent, min_attempted, line_eol)
    else:
        insert_at = end
        lines.insert(insert_at, '%smaxInitiallyAttemptedPeers: %d%s' % (indent, min_attempted, eol))
        end += 1

    if seeds_idx is not None:
        line_eol = '\r\n' if lines[seeds_idx].endswith('\r\n') else '\n'
        lines[seeds_idx] = '%sseeds: %s%s' % (indent, seeds_csv, line_eol)
    else:
        insert_at = bootstrap_idx if bootstrap_idx is not None else start + 1
        lines.insert(insert_at, '%sseeds: %s%s' % (indent, seeds_csv, eol))

    return ''.join(lines)


def _fetch_bootstrap_peers(seed, timeout=1.2):
    """Query `theta.GetPeerURLs` on one bootstrap seed RPC (`host:port`). Returns list[str] or None."""
    body = json.dumps({
        'jsonrpc': '2.0',
        'method': 'theta.GetPeerURLs',
        'params': [{'skip_edge_node': False}],
        'id': 1,
    }).encode('utf-8')
    req = urllib.request.Request(
        'http://%s/rpc' % seed,
        data=body,
        headers={'Content-Type': 'application/json', 'User-Agent': 'nfleet-probe/2.0'},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            doc = json.loads(resp.read(262144).decode('utf-8', errors='ignore'))
    except (OSError, ValueError, urllib.error.URLError):
        return None
    urls = (doc.get('result') or {}).get('peer_urls') if isinstance(doc, dict) else None
    if not isinstance(urls, list):
        return None
    return [u.strip() for u in urls if isinstance(u, str) and u.strip()]


def _tcp_reachable(addr, timeout=1.0):
    parsed = parse_public_peer_addr(addr)
    if parsed is None:
        return False
    host, port = parsed
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _run_bounded(items, fn, deadline, max_workers=24):
    """Run `fn(item, remaining)` across `items` using at most `max_workers` daemon threads,
    returning `{item: result}` for every item finished before `deadline`."""
    if not items:
        return {}
    work = queue.Queue()
    for item in items:
        work.put(item)
    results = {}
    lock = threading.Lock()

    def worker():
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0.05:
                return
            try:
                item = work.get_nowait()
            except queue.Empty:
                return
            try:
                res = fn(item, rem)
            except Exception:
                res = None
            with lock:
                results[item] = res

    threads = [threading.Thread(target=worker, daemon=True)
               for _ in range(min(max_workers, len(items)))]
    for t in threads:
        t.start()
    for t in threads:
        t.join(max(0.0, deadline - time.monotonic()))
    with lock:
        return dict(results)


def discover_reachable_seeds(bootstrap_seeds=(), cached_peers=(), extra_seeds=(),
                             budget=SEED_PROBE_BUDGET_SECONDS,
                             rpc_fetcher=None, tcp_checker=None):
    """Run a bounded parallel TCP probe (default 3 s) across:
      (a) curated official Theta mainnet `:21000` seeds,
      (b) non-RFC1918 public peers queried from ALL `bootstrapSeeds` RPCs, and
      (c) recently cached healthy peers (`/node-state/good_peers.json`).

    Returns a dict with prioritized verified reachable `seeds` (official -> existing -> cached ->
    bootstrap RPC), per-source lists, and probe counts for `core_reconnect.native`."""
    rpc_fetcher = _fetch_bootstrap_peers if rpc_fetcher is None else rpc_fetcher
    tcp_checker = _tcp_reachable if tcp_checker is None else tcp_checker

    def _dedup_public(items, limit=None, exclude=None):
        out, seen = [], set(exclude or ())
        for raw in items or ():
            parsed = parse_public_peer_addr(raw)
            if parsed is None:
                continue
            norm = '%s:%d' % parsed
            if norm not in seen:
                seen.add(norm)
                out.append(norm)
                if limit is not None and len(out) >= limit:
                    break
        return out

    official_list = _dedup_public(OFFICIAL_MAINNET_SEEDS)
    existing_list = _dedup_public(extra_seeds, exclude=official_list)
    cached_list = _dedup_public(cached_peers, limit=MAX_CACHED_PROBE_CANDIDATES,
                                exclude=set(official_list) | set(existing_list))
    bs_list = []
    seen_bs = set()
    for raw in (bootstrap_seeds or STOCK_BOOTSTRAP_SEEDS):
        s = str(raw).strip()
        if s and s not in seen_bs:
            seen_bs.add(s)
            bs_list.append(s)

    now_mono = time.monotonic()
    deadline = now_mono + max(0.2, float(budget))
    phase1_deadline = min(deadline, now_mono + min(1.3, float(budget) * 0.45))

    # Phase 1: query all bootstrapSeeds RPCs AND TCP-probe official/existing/cached peers in parallel.
    phase1_items = [('rpc', s) for s in bs_list] + [
        ('tcp', p) for p in (official_list + existing_list + cached_list)
    ]

    def _p1(item, rem):
        kind, target = item
        if kind == 'rpc':
            return rpc_fetcher(target, min(1.2, max(0.2, rem)))
        return bool(tcp_checker(target, min(1.0, max(0.2, rem))))

    p1_results = _run_bounded(phase1_items, _p1, phase1_deadline, max_workers=24)

    already_probed = set(official_list) | set(existing_list) | set(cached_list)
    answered_rpcs = 0
    rpc_raw_peers = []
    for s in bs_list:
        urls = p1_results.get(('rpc', s))
        if isinstance(urls, list):
            answered_rpcs += 1
            rpc_raw_peers.extend(urls)
    rpc_candidates = _dedup_public(rpc_raw_peers, limit=MAX_RPC_PROBE_CANDIDATES, exclude=already_probed)

    # Phase 2: TCP-probe discovered public bootstrap RPC peers within the remaining budget.
    p2_results = {}
    if rpc_candidates and deadline - time.monotonic() > 0.15:
        p2_results = _run_bounded(
            rpc_candidates,
            lambda addr, rem: bool(tcp_checker(addr, min(0.8, max(0.2, rem)))),
            deadline,
            max_workers=24,
        )

    verified_official = [p for p in official_list if p1_results.get(('tcp', p)) is True]
    verified_existing = [p for p in existing_list if p1_results.get(('tcp', p)) is True]
    verified_cached = [p for p in cached_list if p1_results.get(('tcp', p)) is True]
    verified_rpc = [p for p in rpc_candidates if p2_results.get(p) is True]

    combined = (verified_official + verified_existing + verified_cached + verified_rpc)[:MAX_INJECTED_SEEDS]
    sources = {
        'official': verified_official,
        'cached': verified_cached,
        'bootstrap_rpc': verified_rpc,
    }
    if verified_existing:
        sources['existing'] = verified_existing
    return {
        'seeds': combined,
        'sources': sources,
        'probed': {
            'official': len(official_list),
            'cached': len(cached_list),
            'bootstrap_rpc': len(rpc_candidates),
            'bootstrap_rpcs_queried': len(bs_list),
            'bootstrap_rpcs_answered': answered_rpcs,
        },
    }


def apply_seed_assist(config_file, state_dir=STATE_DIR, discover=None, budget=SEED_PROBE_BUDGET_SECONDS):
    """Save the original `edgecore/config.yaml` once to `/node-state/edgecore_config.before_seed_assist.yaml`
    (never overwriting if already present), probe live reachable peers, and atomically inject them
    into `p2p.seeds` (with `maxInitiallyAttemptedPeers: 128`).

    Returns `(info, rollback)`:
      - `(None, None)` when `config_file` does not exist (no network I/O performed).
      - `(info, rollback)` where `info` is the native dict for `core_reconnect.native['seed_assist']`
        and `rollback` is a zero-arg callable that reverts this edit if the subsequent restart fails
        (or `None` when the file was not changed)."""
    path = Path(config_file)
    if not path.is_file():
        return None, None
    state_dir = Path(state_dir)
    backup_path = state_dir / CONFIG_BACKUP_FILE
    try:
        prev_bytes = path.read_bytes()
        mode = path.stat().st_mode & 0o777 or 0o644
        had_backup = backup_path.is_file()
        base_bytes = backup_path.read_bytes() if had_backup else prev_bytes
        base_text = base_bytes.decode('utf-8')
    except (OSError, UnicodeDecodeError) as exc:
        return {'applied': False, 'error': str(exc) or type(exc).__name__}, None

    bootstrap_seeds = _extract_p2p_csv(base_text, 'bootstrapSeeds')
    extra_seeds = _extract_p2p_csv(base_text, 'seeds')
    cached_peers = load_good_peers(state_dir)

    if discover is None:
        found = discover_reachable_seeds(bootstrap_seeds, cached_peers, extra_seeds, budget=budget)
    else:
        found = discover(bootstrap_seeds, cached_peers, extra_seeds)

    seeds = list(found.get('seeds') or [])
    info = {
        'applied': False,
        'seeds': seeds,
        'sources': found.get('sources') or {},
        'probed': found.get('probed') or {},
        'backup_file': CONFIG_BACKUP_FILE,
    }
    if not seeds:
        info['reason'] = 'no_reachable_peers'
        return info, None

    updated_text = _inject_p2p_seeds(base_text, seeds, min_attempted=ASSIST_MIN_ATTEMPTED_PEERS)
    if updated_text is None:
        info['reason'] = 'no_p2p_section'
        return info, None

    try:
        if not had_backup:
            _atomic_write_bytes(backup_path, base_bytes, mode=mode)
        _atomic_write_bytes(path, updated_text.encode('utf-8'), mode=mode)
    except OSError as exc:
        if not had_backup:
            backup_path.unlink(missing_ok=True)
        info['error'] = str(exc) or type(exc).__name__
        return info, None

    info['applied'] = True
    info['max_initially_attempted_peers'] = ASSIST_MIN_ATTEMPTED_PEERS
    info['backup_preserved'] = had_backup

    def rollback():
        try:
            _atomic_write_bytes(path, prev_bytes, mode=mode)
            if not had_backup:
                backup_path.unlink(missing_ok=True)
        except OSError:
            pass

    return info, rollback


def restore_edgecore_config(config_file, state_dir=STATE_DIR):
    """If a seed-assist backup exists in `state_dir`, atomically restore it to `config_file` and
    delete the backup file. Returns `(restored_bool, error_str)`."""
    backup_path = Path(state_dir) / CONFIG_BACKUP_FILE
    if not backup_path.is_file():
        return False, ''
    path = Path(config_file)
    try:
        original = backup_path.read_bytes()
        mode = (path.stat().st_mode & 0o777) if path.exists() else 0o644
        if not mode:
            mode = 0o644
        _atomic_write_bytes(path, original, mode=mode)
        backup_path.unlink(missing_ok=True)
        return True, ''
    except OSError as exc:
        return False, str(exc) or type(exc).__name__


@contextmanager
def _locked(state_dir):
    """One at a time on the requests file: an operator command and the probe both write it."""
    with open(Path(state_dir) / LOCK_FILE, 'a') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def _write(path, payload):
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(payload, sort_keys=True))
    tmp.replace(path)


def add_request(state_dir, record):
    """Leave a record for the probe's next collector run. Raises OSError when it cannot."""
    path = Path(state_dir) / REQUESTS_FILE
    with _locked(state_dir):
        try:
            existing = json.loads(path.read_text()) if path.is_file() else []
        except ValueError:
            existing = []
        if not isinstance(existing, list):
            existing = []
        _write(path, existing[-20:] + [record])


def drain_requests(state_dir):
    """The records operator commands left, in order; the file is then gone. What is not a record
    this code knows is left out."""
    path = Path(state_dir) / REQUESTS_FILE
    try:
        if not path.is_file():
            return []
        with _locked(state_dir):
            records = json.loads(path.read_text())
            path.unlink()
    except (OSError, ValueError, TypeError):
        return []
    if not isinstance(records, list):
        return []
    return [r for r in records
            if isinstance(r, dict) and r.get('kind') in ('reconnect', 'rearm')
            and isinstance(r.get('at'), int) and not isinstance(r.get('at'), bool)]


def switched_off(state_dir):
    """Whether automatic restarts are switched off for this node."""
    return (Path(state_dir) / SWITCH_FILE).is_file()


def apply_requests(ledger, requests, now_ts):
    """What operator commands asked since the last collector run: each one makes the automatic
    restarts count anew, and a `reconnect` is an event. Returns the events."""
    events = []
    for req in requests:
        ledger.clear()
        if req['kind'] == 'reconnect':
            at = req['at'] if req['at'] <= now_ts else now_ts
            events.append(event(str(req.get('reason') or 'no reason noted')[:200], 'operator', at,
                                req.get('native') if isinstance(req.get('native'), dict) else None))
    return events


# --- operator commands -------------------------------------------------------------------------

def _look(settings, query):
    """What the workers answer now: (peers, height, jobs, jobs_unknown). peers and height are
    None when edgecore gives no answer or one this code does not know."""
    import probe
    peers = height = None
    try:
        height = probe._block_height(query(17888, 'edgecore.GetStatus').get('current_height'))
        listed = query(17888, 'edgecore.GetPeers').get('peers')
        peers = len(listed) if isinstance(listed, list) else None
    except (OSError, ValueError, TypeError):
        pass
    answers = {}
    for name, port, method in (('encoder', 17935, 'edgeencoder.GetLocalStatus'),
                               ('renderer', 17936, 'edgerenderer.GetStatus')):
        if not settings['workers'].get(name):
            answers[name] = False
            continue
        try:
            answers[name] = query(port, method)
        except (OSError, ValueError, TypeError):
            answers[name] = None
    jobs, unknown = probe.running_jobs(answers['encoder'], answers['renderer'])
    return peers, height, jobs, unknown


def main(argv=None, env=None, state_dir=STATE_DIR, query=None, restart=restart_soon, now=None, settings=None,
         config_path=None, discover=None):
    """Exit code 0 when the command did what was asked, 1 when it did not (a job is running, or
    the node's state folder cannot be written), 2 for a name that is not a command."""
    argv = sys.argv if argv is None else argv
    env = os.environ if env is None else env
    name = argv[1] if len(argv) == 2 else ''
    if name not in COMMANDS:
        print('edgenode recover: expected one of %s, got %r' % (', '.join(COMMANDS), ' '.join(argv[1:])), file=sys.stderr)
        return 2
    app_id = env.get('NFLEET_APP_ID', '') or '<app-id>'
    now_ts = int(time.time()) if now is None else int(now)
    state_dir = Path(state_dir)
    try:
        if name == 'auto-reconnect-off':
            _write(state_dir / SWITCH_FILE, {'set_at': _utc(now_ts), 'app_id': app_id})
            print('Automatic restart is now off for %s: the node no longer restarts itself when edgecore loses '
                  "its peers. 'nfleet app command %s reconnect --execute' restarts it by hand, and "
                  "'auto-reconnect-on' switches it on again." % (app_id, app_id))
            return 0
        if name == 'auto-reconnect-on':
            was_off = switched_off(state_dir)
            (state_dir / SWITCH_FILE).unlink(missing_ok=True)
            add_request(state_dir, {'kind': 'rearm', 'at': now_ts})
            print('Automatic restart is %s for %s, and its restarts are counted anew: after %s without peers or '
                  'without a moving block height the node restarts itself, up to %d rapid tries followed by a %s '
                  'slow retry while Theta answers.'
                  % ('on again' if was_off else 'on (it was not off)', app_id, span(RECOVER_AFTER_SECONDS),
                     MAX_ATTEMPTS, span(TAIL_RETRY_WAIT_SECONDS)))
            return 0

        import probe
        import start
        settings = start.application() if settings is None else settings
        peers, height, jobs, unknown = _look(settings, query or probe.rpc)
        if peers is None:
            seen = 'edgecore gives no answer about its peers'
            reason = 'edgecore gave no answer'
        else:
            seen = 'edgecore has %d peer%s' % (peers, '' if peers == 1 else 's')
            reason = 'edgecore had %s' % ('no peers' if peers == 0 else '%d peer%s' % (peers, '' if peers == 1 else 's'))
        if height is not None:
            seen += ' and is at block height {:,}'.format(height)
        print(seen + '.')
        if jobs is None or jobs > 0:
            why = ('whether a job is running is not known (%s)' % unknown if jobs is None
                   else 'a job is running' if jobs == 1 else '%d jobs are running' % jobs)
            print("Nothing was restarted: %s, and a restart would end it. Run this command again when no job is "
                  "running, or restart the node whatever it is doing with 'nfleet app restart %s'." % (why, app_id))
            return 1
        cfg_root = start.CONFIG if config_path is None else Path(config_path)
        seed_info, rollback = (
            apply_seed_assist(cfg_root / 'edgecore' / 'config.yaml', state_dir=state_dir, discover=discover)
            if peers == 0 else (None, None)
        )
        try:
            restart(2)
        except OSError:
            if rollback is not None:
                rollback()
            raise
        if seed_info and seed_info.get('applied'):
            print('Temporarily added %d live-verified peer(s) to p2p.seeds in edgecore/config.yaml '
                  '(original saved to /node-state/%s; stock config restores automatically once peered).'
                  % (len(seed_info['seeds']), CONFIG_BACKUP_FILE))
        elif seed_info and seed_info.get('reason') == 'no_reachable_peers':
            print('Seed probe found no TCP-reachable peers; left edgecore/config.yaml unchanged.')
        print('No job is running. %s restarts now: the container stops and Docker starts it again, with a new '
              'edgecore that asks Theta for a new list of peers. Peers are normally back within a minute; the '
              'node page shows them, and this restart, after the next probe.' % app_id)
        native = {'peer_count': peers, 'block_height': height}
        if seed_info is not None:
            native['seed_assist'] = seed_info
        try:
            add_request(state_dir, {'kind': 'reconnect', 'at': now_ts, 'reason': reason, 'native': native})
        except OSError as exc:
            print('The restart is under way, but it could not be noted for the node page: %s.' % exc)
        return 0
    except OSError as exc:
        print('edgenode recover %s: %s. Nothing was restarted.' % (name, exc), file=sys.stderr)
        return 1


if __name__ == '__main__':
    # Run as the module `recover`, the one probe.py imports, not as a second copy named __main__.
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import recover
    raise SystemExit(recover.main())

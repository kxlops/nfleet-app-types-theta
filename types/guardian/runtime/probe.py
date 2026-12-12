#!/usr/bin/env python3
"""Guardian RPC telemetry. Holder identity and stake-source wallets are distinct.

Every value is sent as the node's RPC reports it: an amount as the whole number of wei it is
(the manifest's scale says where the decimal point goes), a time as RFC 3339 in UTC, and the
RPC's own records as payloads. The probe converts no unit.
"""
from datetime import datetime, timezone
import email.utils
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import sys
import time
from urllib.parse import urlsplit
import urllib.request
from guardian_telemetry import enrich, iso, stake_details

ROOT = Path('/theta')
PINNED_VERSION = '4.1.4'
REVISION = 'f60ce0c87b92672986ba5dc7e22d3a61066feae6'
BINARY_DISCOVERY_URL = 'https://mainnet-data.thetatoken.org/binary?os=linux&name=theta'
PINNED_BINARY_URL = 'https://theta-downloader.s3.amazonaws.com/binary/linux/theta'
PINNED_BINARY_ETAG = 'cc41ee04393748f97d4bb45e7bfc4165-2'
PINNED_BINARY_LENGTH = 33310136
UPSTREAM_VERSION_URL = 'https://raw.githubusercontent.com/thetatoken/theta-protocol-ledger/master/version/version_number.txt'
BINARY_HOSTS = {'theta-downloader.s3.amazonaws.com', 'drzm1v2r1c2e3.cloudfront.net'}
RELEASE_TTL_SECONDS = 6 * 3600
RELEASE_RETRY_SECONDS = 1800
RELEASE_USER_AGENT = 'nfleet-guardian-probe/0.1'
DEADLINE = None


def utc_iso(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def theta_version_key(version):
    if not isinstance(version, str):
        return None
    match = re.fullmatch(r'v?([0-9]+(?:\.[0-9]+)+)', version.strip())
    return tuple(int(part) for part in match[1].split('.')) if match else None


def theta_component(installed_version, installed_git_hash='', release=None):
    comp = {
        'name': 'theta',
        'label': 'Theta Guardian',
        'version': installed_version,
        'source': BINARY_DISCOVERY_URL,
    }
    release = release if isinstance(release, dict) else {}
    latest = release.get('latest') if isinstance(release.get('latest'), str) else ''
    if latest:
        comp['latest'] = latest
        installed_key = theta_version_key(installed_version)
        latest_key = theta_version_key(latest.split(' ', 1)[0])
        newer_version = installed_key is not None and latest_key is not None and latest_key > installed_key
        rebuilt_pinned = (
            bool(release.get('binary_changed'))
            and installed_version == PINNED_VERSION
            and (not installed_git_hash or installed_git_hash == REVISION)
        )
        comp['update_available'] = newer_version or rebuilt_pinned
    if isinstance(release.get('checked_at'), str) and release['checked_at']:
        comp['checked_at'] = release['checked_at']
    if isinstance(release.get('error'), str) and release['error']:
        comp['check_error'] = release['error'][:200]
    return comp


def _format_binary_build(last_modified, etag):
    if last_modified:
        try:
            dt = email.utils.parsedate_to_datetime(last_modified)
            return dt.astimezone(timezone.utc).strftime('%Y-%m-%d')
        except (TypeError, ValueError):
            pass
    if etag:
        return etag[:12]
    return 'rebuilt'


def fetch_theta_release(open_url=urllib.request.urlopen):
    remaining = DEADLINE - time.monotonic() if DEADLINE is not None else 5.0
    budget = min(5.0, remaining)
    if budget <= 0:
        raise TimeoutError('Probe release check time budget exhausted')

    def check_upstream():
        req = urllib.request.Request(BINARY_DISCOVERY_URL, headers={'User-Agent': RELEASE_USER_AGENT})
        with open_url(req, timeout=min(4.0, budget)) as resp:
            binary_url = resp.read(2049).decode('utf-8').strip()
        if len(binary_url) > 2048:
            raise ValueError('Guardian binary discovery response exceeds 2 KiB')
        parsed = urlsplit(binary_url)
        if (parsed.scheme != 'https' or parsed.hostname not in BINARY_HOSTS
                or parsed.username or parsed.password):
            raise ValueError('Unrecognized official Guardian binary URL')
        head_req = urllib.request.Request(binary_url, method='HEAD', headers={'User-Agent': RELEASE_USER_AGENT})
        with open_url(head_req, timeout=min(4.0, budget)) as resp:
            headers = resp.headers
            etag = (headers.get('ETag') or '').strip().strip('"')
            last_modified = (headers.get('Last-Modified') or '').strip()
            raw_len = (headers.get('Content-Length') or '').strip()
        length = None
        if raw_len:
            length = uint(raw_len, 'Guardian binary length')
            if length <= 0:
                raise ValueError('Invalid Guardian binary length')
        if not etag and not last_modified:
            raise ValueError('Missing Guardian binary ETag and Last-Modified headers')
        if etag:
            same_binary = (
                binary_url == PINNED_BINARY_URL
                and etag == PINNED_BINARY_ETAG
                and (length is None or length == PINNED_BINARY_LENGTH)
            )
        else:
            same_binary = (
                binary_url == PINNED_BINARY_URL
                and length == PINNED_BINARY_LENGTH
            )
        if same_binary:
            return {
                'latest': PINNED_VERSION,
                'binary_changed': False,
                'etag': etag,
                'last_modified': last_modified,
            }
        latest = ''
        try:
            ver_req = urllib.request.Request(UPSTREAM_VERSION_URL, headers={'User-Agent': RELEASE_USER_AGENT})
            with open_url(ver_req, timeout=min(3.0, budget)) as resp:
                candidate = resp.read(65).decode('utf-8').strip()
            cand_key = theta_version_key(candidate)
            if len(candidate) <= 64 and cand_key is not None and cand_key > theta_version_key(PINNED_VERSION):
                latest = candidate.lstrip('v')
        except Exception:
            latest = ''
        if not latest:
            latest = f'{PINNED_VERSION} ({_format_binary_build(last_modified, etag)})'
        return {
            'latest': latest,
            'binary_changed': True,
            'etag': etag,
            'last_modified': last_modified,
        }

    return budgeted(check_upstream, seconds=budget)


def latest_theta_release(now_ts, cache_path, fetch=fetch_theta_release, allow_fetch=True):
    cached = {}
    try:
        if cache_path.is_file() and cache_path.stat().st_size <= 65536:
            loaded = json.loads(cache_path.read_text())
            if isinstance(loaded, dict):
                cached = loaded
    except (OSError, ValueError):
        cached = {}
    attempted = cached.get('attempted_ts')
    ttl = RELEASE_RETRY_SECONDS if cached.get('error') else RELEASE_TTL_SECONDS
    valid_attempt = isinstance(attempted, int) and not isinstance(attempted, bool) and 0 <= now_ts - attempted < ttl
    if not allow_fetch or valid_attempt:
        return cached
    result = dict(cached)
    result['attempted_ts'] = int(now_ts)
    try:
        result.update(fetch(), checked_at=utc_iso(now_ts), error='')
    except Exception as exc:  # noqa: BLE001 - lookup failure is reported in check_error, never fatal
        result['error'] = (str(exc) or type(exc).__name__)[:200]
    try:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = cache_path.with_suffix('.tmp')
        with temporary.open('w') as output:
            json.dump(result, output, separators=(',', ':'))
            output.flush()
            os.fsync(output.fileno())
        temporary.replace(cache_path)
    except OSError:
        pass
    return result


def uint(value, field):
    if isinstance(value, bool) or not re.fullmatch(r'[0-9]+', str(value)):
        raise ValueError('Unrecognized ' + field)
    return int(value)


def address(value):
    if not isinstance(value, str) or not re.fullmatch(r'0x[a-fA-F0-9]{40}', value):
        raise ValueError('Invalid Guardian address')
    return value.lower()


def rpc(method, params=None):
    remaining = DEADLINE - time.monotonic() if DEADLINE is not None else 4
    if remaining <= 0:
        raise TimeoutError('Probe RPC time budget exhausted')
    body = json.dumps({'jsonrpc': '2.0', 'method': method, 'params': [params or {}], 'id': 1}).encode()
    request = urllib.request.Request('http://127.0.0.1:16888/rpc', data=body,
                                     headers={'Content-Type': 'application/json'})
    def read_response():
        with urllib.request.urlopen(request, timeout=min(4, remaining)) as response:
            raw = response.read(8 * 1024 * 1024 + 1)
        if len(raw) > 8 * 1024 * 1024:
            raise ValueError(method + ' response exceeds 8 MiB')
        data = json.loads(raw)
        if data.get('error') or not isinstance(data.get('result'), dict):
            raise ValueError(method + ': ' + str(data.get('error') or 'invalid result')[:200])
        return data['result']
    return budgeted(read_response, seconds=remaining)


def parse_stakes(pool, identity):
    pairs = pool.get('BlockHashGcpPairs')
    if not isinstance(pairs, list) or len(pairs) != 1:
        raise ValueError('Unrecognized Guardian stake pool response')
    guardians = pairs[0].get('Gcp', {}).get('SortedGuardians')
    if not isinstance(guardians, list):
        raise ValueError('Unrecognized Guardian stake pool shape')
    found = []
    matches = 0
    for guardian in guardians:
        if address(guardian['Holder']) != identity:
            continue
        matches += 1
        found = guardian['Stakes']
        if not isinstance(found, list) or matches > 1:
            raise ValueError('Invalid Guardian stake records')
        for stake in found:
            address(stake['source'])
            uint(stake['amount'], 'stake amount')
            uint(stake['return_height'], 'stake return height')
            if not isinstance(stake['withdrawn'], bool):
                raise ValueError('Invalid stake withdrawn flag')
    active = [s for s in found if not s['withdrawn']]
    amount = sum(uint(s['amount'], 'stake amount') for s in active)
    # stake_thetawei is the sum of the records' own amounts, in wei as Theta reports them.
    return {**stake_details(pool, identity), 'guardian_staked': amount > 0, 'stake_known': True,
            'stake_thetawei': amount,
            'stake_sources': len({s['source'].lower() for s in active}), 'guardian_stakes': found}


def collect(call=rpc, now=None, detailed=False, state=None, advance=False):
    now = time.time() if now is None else now
    checks = {'configuration': True, 'identity': False, 'rpc': False, 'synced': False, 'peers': False}
    metrics = {'probe_warning': '', 'ready_to_stake': False, 'stake_known': False,
               'guardian_state': 'starting', 'guardian_summary': '', 'rpc_ready': False,
               'guardian_staked': None, 'stake_thetawei': None,
               'stake_sources': None, 'guardian_stakes': None,
               'withdrawn_thetawei': None, 'withdrawal_count': None, 'next_return_height': None,
               'staking_wallet': None, 'network_active_guardians': None}
    result = {'status': 'error', 'ready': False, 'checks': checks, 'metrics': metrics, 'events': []}
    warnings = []
    try:
        status = call('theta.GetStatus')
        checks['rpc'] = True
        metrics['rpc_ready'] = True
        identity = address(status['address'])
        result['identity'] = identity
        checks['identity'] = True
        if not isinstance(status['syncing'], bool):
            raise ValueError('Unrecognized syncing flag')
        height = uint(status['latest_finalized_block_height'], 'finalized height')
        timestamp = uint(status['latest_finalized_block_time'], 'finalized time')
        if timestamp > now + 60:
            raise ValueError('Finalized block timestamp is more than 60 seconds ahead of the local clock')
        current = uint(status['current_height'], 'current height')
        # chain_status is the RPC's answer, unchanged. The time is the same instant as RFC 3339.
        metrics.update(chain_status=status, chain_id=status['chain_id'], syncing=status['syncing'],
                       block_height=height, current_height=current,
                       finalized_block_time=iso(timestamp),
                       block_age_seconds=max(0, int(now - timestamp)), rpc_ready=True)
        checks['rpc'] = True
        checks['configuration'] = status['chain_id'] == 'mainnet'
        checks['synced'] = not status['syncing']
        recent_block = height > 0 and -60 <= now - timestamp <= 300
        peers = call('theta.GetPeers')['peers']
        if not isinstance(peers, list) or any(not isinstance(p, str) for p in peers):
            raise ValueError('Unrecognized peer list')
        metrics['peer_count'] = len(peers)
        checks['peers'] = bool(peers)
        guardian = call('theta.GetGuardianInfo')
        same_identity = address(guardian['Address']) == identity
        checks['configuration'] = checks['configuration'] and same_identity
        parts = [guardian['Address']]
        for field, size in [('BLSPubkey', 96), ('BLSPop', 192), ('Signature', 130)]:
            value = guardian[field]
            if not isinstance(value, str) or not re.fullmatch('[a-fA-F0-9]{' + str(size) + '}', value):
                raise ValueError('Unrecognized Guardian ' + field)
            parts.append(value)
        metrics['guardian_summary'] = ''.join(parts)
        try:
            version = call('theta.GetVersion')
            if not isinstance(version['version'], str) or not isinstance(version['git_hash'], str):
                raise ValueError('Unrecognized node version')
            result['components'] = [theta_component(version['version'], version['git_hash'])]
            metrics['node_version'] = version['version']
            if version['version'] != PINNED_VERSION or version['git_hash'] != REVISION:
                warnings.append('Node version or source revision differs from the pinned 4.1.4 binary')
        except Exception as exc:
            warnings.append('Node version unavailable: ' + str(exc))
        # A syncing node's current state need not contain the finalized pool yet.
        if checks['synced'] and height:
            try:
                metrics.update(parse_stakes(call('theta.GetGcpByHeight', {'height': str(height)}), identity))
            except Exception as exc:
                warnings.append('Guardian stake data unavailable: ' + str(exc))
        ready = all(checks.values()) and recent_block
        staked = metrics.get('guardian_staked', False)
        metrics['ready_to_stake'] = ready and metrics['stake_known'] and not staked
        if not checks['configuration']:
            result['status'] = 'degraded'
            warnings.append('Wrong chain or Guardian identity mismatch')
        elif not recent_block and checks['synced']:
            result['status'] = 'degraded'
            warnings.append('Finalized blocks are stale or have an invalid timestamp')
        else:
            result['status'] = 'ok' if ready else 'connecting'
        metrics['guardian_state'] = ('syncing' if status['syncing'] else
                                     'disconnected' if not ready else
                                     'stake unknown' if not metrics['stake_known'] else
                                     'staked' if staked else 'ready to stake')
        result['ready'] = ready
    except Exception as exc:
        metrics['error'] = 'Guardian RPC: ' + str(exc)
        metrics['guardian_state'] = 'RPC unavailable'
        result['status'] = 'error'
        result['ready'] = False
    metrics['probe_warning'] = '; '.join(warnings)
    if detailed:
        enrich(result, call, state if state is not None else {}, now, advance)
    return result


def diagnostics(result, fetch_release=fetch_theta_release, now=None):
    """Only the collector advances its ledger. Health/readiness checks are read-only."""
    path = ROOT / 'state/guardian-telemetry.json'
    check = os.environ.get('NFLEET_PROBE_MODE') == 'check'
    now_ts = time.time() if now is None else now
    lock = None
    problem = None
    state = {}
    try:
        if not check:
            lock = (ROOT / 'state/guardian-telemetry.lock').open('a')
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if path.exists():
            if path.stat().st_size > 1024 * 1024:
                raise ValueError('Guardian telemetry ledger exceeds 1 MiB')
            state = json.loads(path.read_text())
            if state.get('schema') != 1 or state.get('identity') != result.get('identity'):
                raise ValueError('Guardian telemetry ledger schema or identity mismatch')
        else:
            state = {'schema': 1, 'identity': result.get('identity')}
    except Exception as exc:
        problem = str(exc)
        state = {}
    try:
        if result.get('components') and result['checks'].get('configuration'):
            allow_release_fetch = not check and problem is None
            rel = latest_theta_release(
                int(now_ts),
                ROOT / 'state/theta-release.json',
                fetch=fetch_release,
                allow_fetch=allow_release_fetch,
            )
            comp0 = result['components'][0]
            git_hash = 'custom' if 'differs from the pinned' in result['metrics'].get('probe_warning', '') else REVISION
            result['components'] = [theta_component(comp0['version'], git_hash, rel)]
        enrich(result, rpc, state, now_ts, advance=not check and problem is None)
        if problem:
            result['metrics'].update(receipt_scan_known=False, receipt_status='ledger unavailable',
                                     wallet_receipts_tfuelwei_total=None, wallet_receipts_total=None)
            raise ValueError(problem)
        if not check and result.get('ready') and result['metrics'].get('stake_known'):
            temporary = path.with_suffix('.tmp')
            with temporary.open('w') as output:
                json.dump(state, output, separators=(',', ':'))
                output.flush()
                os.fsync(output.fileno())
            temporary.replace(path)
    except Exception as exc:
        warning = result['metrics']['probe_warning']
        result['metrics']['probe_warning'] = '; '.join(filter(None, [warning, 'Guardian telemetry ledger: ' + str(exc)]))
    finally:
        if lock is not None:
            lock.close()


def run():
    result = collect()
    # Snapshot import can legitimately keep RPC unavailable for several minutes.
    if not result['checks']['rpc']:
        try:
            startup = json.loads((ROOT / 'state/startup.json').read_text())
            phase = startup['phase']
            now = time.time()
            warming = 0 <= now - startup.get('phase_started_at', startup['started_at']) < 3600
            partial = ROOT / 'data/snapshot.part'
            if phase == 'downloading snapshot' and partial.is_file():
                # At Theta's documented 5 Mbps minimum a full snapshot can take
                # hours. Active download progress is not a stalled node.
                warming = warming or 0 <= now - partial.stat().st_mtime < 120
            if phase != 'error' and warming:
                result['status'] = 'starting'
                result['metrics'].pop('error', None)
                result['metrics']['guardian_state'] = phase
            elif phase == 'error':
                result['metrics']['error'] = startup.get('error', 'Guardian startup failed')
        except (OSError, ValueError, KeyError, TypeError):
            pass
    try:
        retained = json.loads((ROOT / 'state/identity.json').read_text())['address']
        result['checks']['identity'] = True
        if result.get('identity') and result['identity'] != retained:
            result['checks']['configuration'] = False
            result['ready'] = False
            result['status'] = 'degraded'
            result['metrics']['ready_to_stake'] = False
            result['metrics']['guardian_summary'] = ''
            result['metrics']['probe_warning'] = 'RPC identity differs from the retained signing identity'
        result['identity'] = retained
    except (OSError, ValueError, KeyError):
        result['checks']['identity'] = False
        result['ready'] = False
        result['metrics']['ready_to_stake'] = False
    if '--summary' in sys.argv:
        metrics = result['metrics']
        print(json.dumps({'address': result.get('identity', ''), 'summary': metrics['guardian_summary'],
                          'ready_to_stake': metrics['ready_to_stake'],
                          'guardian_state': metrics['guardian_state']}))
        return 0 if metrics['guardian_summary'] else 1
    if '--health' not in sys.argv:
        diagnostics(result)
    print(json.dumps(result, separators=(',', ':')))
    return 0 if result['ready'] or result['status'] in ('starting', 'connecting') else 1


def budgeted(action, seconds=20):
    """Bound only RPC I/O/parsing; never asynchronously interrupt ledger mutations."""
    def expired(signum, frame):
        raise TimeoutError('Guardian probe wall-clock budget exhausted')
    previous = signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        return action()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def main():
    global DEADLINE
    DEADLINE = time.monotonic() + 20
    return run()


if __name__ == '__main__':
    raise SystemExit(main())

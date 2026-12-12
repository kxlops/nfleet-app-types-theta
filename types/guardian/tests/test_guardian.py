#!/usr/bin/env python3
"""Offline Guardian contracts: real captures plus synthetic edge cases."""
import copy
from contextlib import redirect_stdout
import importlib.util
import io
import json
import os
import re
import sys
from pathlib import Path
import tempfile
import unittest
import urllib.error
from unittest.mock import patch

TYPE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TYPE / 'runtime'))
ADDRESS = '0x' + '1' * 40
OTHER = '0x' + '2' * 40
NOW = 1800000000


class GuardianTests(unittest.TestCase):
    def load(self, name):
        path = TYPE / 'runtime' / (name + '.py')
        self.assertTrue(path.is_file(), 'Guardian runtime has not been implemented')
        spec = importlib.util.spec_from_file_location('guardian_' + name, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module


class IdentityTests(GuardianTests):
    def test_snapshot_validation_uses_disk_and_cleans_only_stale_validation_directories(self):
        m = self.load('start')
        self.assertTrue(hasattr(m, 'prepare_temp'))
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / 'tmp/tmpdb123').mkdir(parents=True)
            (root / 'tmp/keep').mkdir()
            (root / 'data').mkdir()
            (root / 'data/keep').write_text('retained')
            m.prepare_temp(root)
            self.assertFalse((root / 'tmp/tmpdb123').exists())
            self.assertTrue((root / 'tmp/keep').is_dir())
            self.assertEqual((root / 'data/keep').read_text(), 'retained')

    def test_runtime_settings_use_nfleets_application_envelope(self):
        m = self.load('start')
        self.assertTrue(hasattr(m, 'load_settings'))
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / 'node.json'
            settings = {'snapshot_endpoint': 'https://mainnet-data.thetatoken.org/snapshot'}
            p.write_text(json.dumps({'node_id': 'guardian-0001', 'application': settings}))
            self.assertEqual(m.load_settings(p), settings)

    def keygen(self, directory, password):
        self.generated += 1
        p = directory / 'keys/encrypted' / ADDRESS[2:]
        p.parent.mkdir(parents=True)
        p.write_text(json.dumps({'version': 3, 'address': ADDRESS[2:], 'crypto': {}}))

    def test_new_node_and_restart_keep_one_identity(self):
        m = self.load('start')
        self.generated = 0
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            self.assertEqual(m.prepare_identity(root, 'secret', self.keygen), ADDRESS)
            self.assertEqual(m.prepare_identity(root, 'secret', self.keygen), ADDRESS)
            self.assertEqual(self.generated, 1)

    def test_missing_retained_key_is_never_regenerated(self):
        m = self.load('start')
        self.generated = 0
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            m.prepare_identity(root, 'secret', self.keygen)
            next((root / 'data/key/encrypted').iterdir()).unlink()
            with self.assertRaisesRegex(ValueError, 'identity|key'):
                m.prepare_identity(root, 'secret', self.keygen)
            self.assertEqual(self.generated, 1)

    def test_retained_data_without_any_identity_marker_is_not_a_fresh_node(self):
        m = self.load('start')
        self.generated = 0
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / 'data').mkdir()
            (root / 'data/config.yaml').write_text('retained config')
            with self.assertRaises(ValueError):
                m.prepare_identity(root, 'secret', self.keygen)
            self.assertEqual(self.generated, 0)

    def test_replaced_or_multiple_keys_are_refused(self):
        m = self.load('start')
        for multiple in (False, True):
            with self.subTest(multiple=multiple), tempfile.TemporaryDirectory() as d:
                self.generated = 0
                root = Path(d)
                m.prepare_identity(root, 'secret', self.keygen)
                keys = root / 'data/key/encrypted'
                original = next(keys.iterdir())
                p = keys / 'another' if multiple else original
                p.write_text(json.dumps({'version': 3, 'address': OTHER[2:], 'crypto': {}}))
                with self.assertRaises(ValueError):
                    m.prepare_identity(root, 'secret', self.keygen)
                self.assertEqual(self.generated, 1)

    def test_interrupted_key_creation_is_not_retried_with_a_new_key(self):
        m = self.load('start')
        self.generated = 0
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / 'data/.keygen').mkdir(parents=True)
            with self.assertRaises(ValueError):
                m.prepare_identity(root, 'secret', self.keygen)
            self.assertEqual(self.generated, 0)


class Response(io.BytesIO):
    def __init__(self, body, status=200, **headers):
        super().__init__(body)
        self.status = status
        self.headers = headers


class DownloadTests(GuardianTests):
    def test_completed_partial_is_published_after_an_interrupted_rename(self):
        m = self.load('start')
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / 'snapshot'
            url = 'https://example.test/snapshot'
            p.with_suffix('.part').write_bytes(b'abcdef')
            p.with_suffix('.source').write_text(url)
            def complete(req, **kwargs):
                raise urllib.error.HTTPError(url, 416, 'range complete',
                                             {'Content-Range': 'bytes */6'}, None)
            try:
                m.download(url, p, complete)
            except urllib.error.HTTPError:
                self.fail('A complete retained snapshot must not enter a permanent 416 restart loop')
            self.assertEqual(p.read_bytes(), b'abcdef')

    def test_partial_response_never_replaces_snapshot(self):
        m = self.load('start')
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / 'snapshot'
            with self.assertRaisesRegex(ValueError, 'incomplete'):
                m.download('https://example.test/snapshot', p,
                           lambda req, **kw: Response(b'abc', **{'Content-Length': '6'}))
            self.assertFalse(p.exists())
            self.assertEqual(p.with_suffix('.part').read_bytes(), b'abc')
            def resume(req, **kwargs):
                self.assertEqual(req.get_header('Range'), 'bytes=3-')
                return Response(b'def', 206, **{'Content-Length': '3', 'Content-Range': 'bytes 3-5/6'})
            m.download('https://example.test/snapshot', p, resume)
            self.assertEqual(p.read_bytes(), b'abcdef')

    def test_server_ignoring_range_restarts_without_appending(self):
        m = self.load('start')
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / 'snapshot'
            p.with_suffix('.part').write_bytes(b'old')
            p.with_suffix('.source').write_text('https://example.test/snapshot')
            m.download('https://example.test/snapshot', p,
                       lambda req, **kw: Response(b'fresh', **{'Content-Length': '5'}))
            self.assertEqual(p.read_bytes(), b'fresh')

    def test_mismatched_range_is_refused(self):
        m = self.load('start')
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / 'snapshot'
            p.with_suffix('.part').write_bytes(b'abc')
            p.with_suffix('.source').write_text('https://example.test/snapshot')
            with self.assertRaises(ValueError):
                m.download('https://example.test/snapshot', p, lambda req, **kw:
                           Response(b'def', 206, **{'Content-Length': '3', 'Content-Range': 'bytes 0-2/6'}))
            self.assertFalse(p.exists())


class ProbeTests(GuardianTests):
    def test_captured_rpc_replays_real_syncing_and_native_stake_shapes(self):
        m = self.load('probe')
        data = json.loads((TYPE / 'tests/fixtures/captured-rpc-syncing.json').read_text())
        now = int(data['theta.GetStatus']['current_time'])
        result = m.collect(lambda method, params=None: copy.deepcopy(data[method]), now=now)
        self.assertEqual(result['status'], 'connecting')
        self.assertEqual(result['metrics']['guardian_state'], 'syncing')
        self.assertFalse(result['metrics']['ready_to_stake'])
        pool = data['theta.GetGcpByHeight']
        guardian = pool['BlockHashGcpPairs'][0]['Gcp']['SortedGuardians'][0]
        parsed = m.parse_stakes(pool, guardian['Holder'].lower())
        self.assertTrue(parsed['stake_known'])
        self.assertTrue(parsed['guardian_staked'])
        self.assertEqual(parsed['guardian_stakes'], guardian['Stakes'])

    def test_slow_snapshot_download_and_later_import_have_independent_warmup(self):
        m = self.load('probe')
        for phase, phase_time in [('downloading snapshot', NOW - 8000), ('starting ledger', NOW - 2)]:
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as d:
                root = Path(d)
                (root / 'state').mkdir()
                (root / 'data').mkdir()
                (root / 'state/startup.json').write_text(json.dumps(
                    {'phase': phase, 'started_at': NOW - 8000, 'phase_started_at': phase_time}))
                (root / 'state/identity.json').write_text(json.dumps({'address': ADDRESS}))
                part = root / 'data/snapshot.part'
                part.write_bytes(b'progress')
                os.utime(part, (NOW - 2, NOW - 2))
                unavailable = m.collect(lambda *args: (_ for _ in ()).throw(OSError('not listening')), now=NOW)
                output = io.StringIO()
                with patch.object(m, 'ROOT', root), patch.object(m, 'collect', return_value=unavailable), \
                        patch.object(m.time, 'time', return_value=NOW), \
                        patch.object(m.sys, 'argv', ['probe.py']), redirect_stdout(output):
                    m.main()
                self.assertEqual(json.loads(output.getvalue())['status'], 'starting')

    def responses(self):
        return {
            'theta.GetStatus': {'address': ADDRESS, 'chain_id': 'mainnet', 'syncing': False,
                                'latest_finalized_block_height': '123401',
                                'latest_finalized_block_time': str(NOW - 6), 'current_height': '123402'},
            'theta.GetPeers': {'peers': ['peer-one']},
            'theta.GetGuardianInfo': {'Address': ADDRESS, 'BLSPubkey': 'ab' * 48,
                                      'BLSPop': 'cd' * 96, 'Signature': 'ef' * 65},
            'theta.GetVersion': {'version': '4.1.4', 'git_hash': 'f60ce0c87b92672986ba5dc7e22d3a61066feae6'},
            'theta.GetGcpByHeight': {'BlockHashGcpPairs': [{'BlockHash': '0xabc', 'Gcp': {'SortedGuardians': []}}]},
        }

    def collect(self, data):
        m = self.load('probe')
        return m.collect(lambda method, params=None: copy.deepcopy(data[method]), now=NOW)

    def test_synced_unstaked_node_is_healthy_and_ready_to_stake(self):
        result = self.collect(self.responses())
        self.assertEqual(result['status'], 'ok')
        self.assertTrue(result['ready'])
        self.assertEqual(result['identity'], ADDRESS)
        self.assertTrue(result['metrics']['ready_to_stake'])
        self.assertFalse(result['metrics']['guardian_staked'])
        self.assertEqual(result['metrics']['guardian_state'], 'ready to stake')
        self.assertEqual(result['metrics']['guardian_summary'], ADDRESS + 'ab' * 48 + 'cd' * 96 + 'ef' * 65)

    def test_sync_and_stale_blocks_are_not_ready(self):
        for changes in ({'syncing': True}, {'latest_finalized_block_time': str(NOW - 900)}):
            with self.subTest(changes=changes):
                data = self.responses()
                data['theta.GetStatus'].update(changes)
                result = self.collect(data)
                self.assertFalse(result['ready'])
                self.assertFalse(result['metrics']['ready_to_stake'])

    def test_only_active_stakes_to_this_holder_are_counted_with_native_amounts(self):
        data = self.responses()
        native = {'source': OTHER, 'amount': '1000000000000000000001', 'withdrawn': False, 'return_height': '0'}
        data['theta.GetGcpByHeight']['BlockHashGcpPairs'][0]['Gcp']['SortedGuardians'] = [
            {'Holder': ADDRESS, 'Stakes': [native, dict(native, withdrawn=True, amount='5000000000000000000000')]},
            {'Holder': OTHER, 'Stakes': [dict(native, amount='999999999999999999999999')]},
        ]
        result = self.collect(data)
        self.assertTrue(result['metrics']['guardian_staked'])
        # The sum of the active records' own amounts, in wei, as a whole number: no digit lost.
        self.assertEqual(result['metrics']['stake_thetawei'], 1000000000000000000001)
        self.assertEqual(json.loads(json.dumps(result['metrics']))['stake_thetawei'], 1000000000000000000001)
        self.assertEqual(result['metrics']['withdrawn_thetawei'], 5000000000000000000000)
        self.assertEqual(result['metrics']['stake_sources'], 1)
        self.assertEqual(result['metrics']['guardian_stakes'][0], native)
        self.assertFalse(result['metrics']['ready_to_stake'])

    def test_unknown_pool_shape_is_a_warning_and_never_zero_stake(self):
        data = self.responses()
        data['theta.GetGcpByHeight'] = {'unexpected': []}
        result = self.collect(data)
        self.assertIn('stake', result['metrics']['probe_warning'].lower())
        self.assertIsNone(result['metrics']['guardian_staked'])
        self.assertFalse(result['metrics']['ready_to_stake'])

    def test_identity_mismatch_and_wrong_chain_are_configuration_errors(self):
        for method, field, value in [('theta.GetGuardianInfo', 'Address', OTHER),
                                      ('theta.GetStatus', 'chain_id', 'testnet')]:
            with self.subTest(method=method, field=field):
                data = self.responses()
                data[method][field] = value
                result = self.collect(data)
                self.assertFalse(result['checks']['configuration'])
                self.assertEqual(result['status'], 'degraded')

    def test_invalid_status_values_cannot_become_healthy(self):
        for field, value in [('syncing', 'false'), ('latest_finalized_block_height', 'unknown'),
                              ('latest_finalized_block_time', None),
                              ('latest_finalized_block_time', str(NOW + 900))]:
            with self.subTest(field=field):
                data = self.responses()
                data['theta.GetStatus'][field] = value
                result = self.collect(data)
                self.assertEqual(result['status'], 'error')
                self.assertFalse(result['ready'])

    def test_staking_summary_command_prints_only_public_staking_fields(self):
        m = self.load('probe')
        result = self.collect(self.responses())
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / 'state').mkdir()
            (root / 'state/identity.json').write_text(json.dumps({'address': ADDRESS}))
            output = io.StringIO()
            with patch.object(m, 'ROOT', root), patch.object(m, 'collect', return_value=result), \
                    patch.object(m.sys, 'argv', ['probe.py', '--summary']), redirect_stdout(output):
                self.assertEqual(m.main(), 0)
            public = json.loads(output.getvalue())
            self.assertEqual(public['summary'], result['metrics']['guardian_summary'])
            self.assertEqual(public['address'], ADDRESS)
            self.assertNotIn('metrics', public)

    def test_retained_identity_mismatch_never_reports_the_foreign_identity(self):
        m = self.load('probe')
        result = self.collect(self.responses())
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / 'state').mkdir()
            (root / 'state/identity.json').write_text(json.dumps({'address': OTHER}))
            output = io.StringIO()
            with patch.object(m, 'ROOT', root), patch.object(m, 'collect', return_value=result), \
                    patch.object(m.sys, 'argv', ['probe.py']), redirect_stdout(output):
                self.assertEqual(m.main(), 1)
            report = json.loads(output.getvalue())
            self.assertEqual(report['identity'], OTHER)
            self.assertFalse(report['checks']['configuration'])
            self.assertFalse(report['metrics']['ready_to_stake'])


class TelemetryTests(GuardianTests):
    def captured(self, name):
        import gzip
        p = TYPE / 'tests/fixtures' / name
        return json.loads(gzip.decompress(p.read_bytes()) if p.suffix == '.gz' else p.read_text())

    def test_real_stake_has_withdrawal_and_wallet_details_in_native_units(self):
        m = self.load('guardian_telemetry')
        capture = self.captured('captured-rpc-staked.json')
        identity = capture['theta.GetStatus']['result']['address'].lower()
        pool = capture['theta.GetGcpByHeight']['result']
        data = m.stake_details(pool, identity)
        self.assertEqual(data['withdrawn_thetawei'], 0)
        self.assertIsNone(data['next_return_height'])
        self.assertEqual(data['staking_wallet'], '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')
        account = capture['account:' + data['staking_wallet']]['result']
        parsed = m.account_details(account)
        self.assertEqual(parsed['coins'], account['coins'])
        self.assertEqual(parsed['sequence'], '42')

    def test_withdrawn_stake_has_native_return_height_and_is_not_active(self):
        m = self.load('guardian_telemetry')
        p = {'BlockHashGcpPairs': [{'BlockHash': '0xabc', 'Gcp': {'SortedGuardians': [
            {'Holder': ADDRESS, 'Stakes': [{'source': OTHER, 'amount': '1000000000000000000001',
                                         'withdrawn': True, 'return_height': '123456'}]}]}}]}
        d = m.stake_details(p, ADDRESS)
        self.assertEqual(d['withdrawn_thetawei'], 1000000000000000000001)
        self.assertEqual(d['next_return_height'], 123456)

    def test_real_votes_use_historical_voted_pool_not_current_new_stake(self):
        m = self.load('guardian_telemetry')
        c = self.captured('captured-checkpoint.json.gz')
        b = c['checkpoint-block']['response']['result']
        voted = c['voted-block']['response']['result']
        pool = c['voted-pool']['response']['result']
        identity = '0x8888888888888888888888888888888888888888'
        d = m.vote_details(b, voted, pool, identity)
        self.assertFalse(d['checkpoint_eligible'])
        self.assertIsNone(d['vote_included'])
        self.assertEqual(d['vote_state'], 'Pending')
        self.assertEqual(d['voted_checkpoint_height'], 30704901)
        # A real active Guardian with a nonzero multiplier is included.
        holders = [g for g in pool['BlockHashGcpPairs'][0]['Gcp']['SortedGuardians']
                   if any(not s['withdrawn'] for s in g['Stakes'])]
        idx = next(i for i, v in enumerate(b['guardian_votes']['Multiplies']) if v > 0)
        included = m.vote_details(b, voted, pool, holders[idx]['Holder'])
        self.assertTrue(included['vote_included'])
        # Mismatching the pool/block or array must be unknown, not a guessed index.
        for change in ['block', 'pool', 'length']:
            bad_b, bad_v, bad_p = copy.deepcopy(b), copy.deepcopy(voted), copy.deepcopy(pool)
            if change == 'block': bad_v['hash'] = '0x' + 'b' * 64
            if change == 'pool': bad_p['BlockHashGcpPairs'][0]['BlockHash'] = '0x' + 'b' * 64
            if change == 'length': bad_b['guardian_votes']['Multiplies'].pop()
            with self.assertRaises(ValueError): m.vote_details(bad_b, bad_v, bad_p, identity)

    def test_wallet_receipts_are_exact_coinbase_outputs_not_balance_deltas(self):
        m = self.load('guardian_telemetry')
        b = self.captured('captured-wallet-receipt.json')
        wallet = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
        events = m.wallet_receipts(b, {wallet})
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]['native']['output']['coins']['tfuelwei'], '5588235294117647064')
        self.assertEqual(events[0]['type'], 'staking_wallet_receipt')
        self.assertNotIn('reward_tfuel', events[0])
        self.assertIn(wallet, events[0]['id'])
        # The declared amount is the output's tfuelwei as the block has it: a text of digits.
        self.assertEqual(events[0]['fields'], {'tfuelwei': '5588235294117647064',
                                               'last_wallet_receipt_wallet': wallet,
                                               'last_wallet_receipt_tx': events[0]['native']['transaction_hash']})
        self.assertEqual(sorted(events[0]['native']), ['block_hash', 'height', 'output', 'transaction_hash'])
        self.assertIn(events[0]['native']['output'], b['transactions'][0]['raw']['outputs'])
        b['transactions'][0]['type'] = 2
        self.assertEqual(m.wallet_receipts(b, {wallet}), [])

    def test_unknown_accounts_and_coinbase_shapes_cannot_silently_be_zero(self):
        m = self.load('guardian_telemetry')
        for account in [{}, {'coins': {'tfuelwei': 'bad', 'thetawei': '0'}, 'sequence': '1'}]:
            with self.assertRaises(ValueError): m.account_details(account)
        b = self.captured('captured-wallet-receipt.json')
        b['transactions'][0]['raw']['outputs'] = None
        with self.assertRaises(ValueError): m.wallet_receipts(b, {OTHER})

    def test_receipt_cursor_replays_stable_ids_and_check_mode_never_advances(self):
        m = self.load('guardian_telemetry')
        b = self.captured('captured-wallet-receipt.json')
        wallet = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
        h = int(b['height'])
        state = {}
        def call(method, params):
            self.assertEqual(method, 'theta.GetBlockByHeight')
            return copy.deepcopy(b)
        metrics, events = m.scan_receipts(call, state, h, 1, {wallet}, advance=True)
        self.assertEqual(metrics['wallet_receipts_tfuelwei_total'], 5588235294117647064)
        self.assertEqual(metrics['last_wallet_receipt_tfuelwei'], 5588235294117647064)
        self.assertEqual(metrics['receipt_scanned_height'], h)
        before = copy.deepcopy(state)
        again, repeated = m.scan_receipts(call, state, h, 1, {wallet}, advance=False)
        self.assertEqual(state, before)
        self.assertEqual(events, repeated)
        self.assertEqual(again['wallet_receipts_tfuelwei_total'], metrics['wallet_receipts_tfuelwei_total'])
        # A failed next block leaves its cursor for a later retry.
        def failed(*args): raise ValueError('unknown response')
        with self.assertRaises(ValueError): m.scan_receipts(failed, state, h + 100, 1, {wallet}, advance=True)
        self.assertEqual(state, before)

    def test_collect_exposes_extended_native_metrics_and_unknown_values_clear(self):
        m = self.load('probe')
        capture = self.captured('captured-rpc-staked.json')
        votes = self.captured('captured-checkpoint.json.gz')
        receipt = self.captured('captured-wallet-receipt.json')
        def call(method, params=None):
            if method == 'theta.GetAccount': return capture['account:' + params['address']]['result']
            if method == 'theta.GetBlockByHeight': return votes['checkpoint-block']['response']['result']
            if method == 'theta.GetBlock': return votes['voted-block']['response']['result']
            if method == 'theta.GetGcpByHeight' and params['height'] == votes['voted-block']['response']['result']['height']:
                return votes['voted-pool']['response']['result']
            return capture[method]['result']
        now = int(capture['theta.GetStatus']['result']['current_time'])
        state = {}
        result = m.collect(call, now=now, detailed=True, state=state, advance=True)
        wallet = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
        account = capture['account:' + wallet]['result']
        self.assertEqual(result['metrics']['stake_thetawei'], 1000 * 10 ** 18)
        self.assertEqual(result['metrics']['withdrawal_count'], 0)
        self.assertTrue(result['metrics']['wallet_balances_known'])
        # The wallet's balances are theta.GetAccount's own wei, and the account is kept as reported.
        self.assertEqual(result['metrics']['staking_wallet_tfuelwei'], int(account['coins']['tfuelwei']))
        self.assertEqual(result['metrics']['staking_wallet_thetawei'], int(account['coins']['thetawei']))
        self.assertEqual(result['metrics']['staking_wallet_accounts'],
                         {wallet: {'coins': account['coins'], 'sequence': account['sequence']}})
        self.assertEqual(result['metrics']['staking_wallet'], wallet)
        self.assertTrue(result['metrics']['vote_known'])
        self.assertEqual(result['metrics']['vote_state'], 'Pending')
        self.assertEqual(result['metrics']['guardian_state'], 'Awaiting checkpoint')
        self.assertEqual(result['metrics']['reward_split_basis_points'], 0)
        self.assertEqual(result['metrics']['receipt_status'], 'current')
        # Times are RFC 3339 in UTC; the ledger keeps the block's own timestamp.
        status = capture['theta.GetStatus']['result']
        self.assertEqual(result['metrics']['finalized_block_time'],
                         m.utc_iso(status['latest_finalized_block_time']))
        self.assertEqual(result['metrics']['checkpoint_recorded_time'],
                         m.utc_iso(votes['checkpoint-block']['response']['result']['timestamp']))
        self.assertEqual(state['vote']['checkpoint_recorded_time'],
                         votes['checkpoint-block']['response']['result']['timestamp'])
        before = copy.deepcopy(state)
        again = m.collect(call, now=now, detailed=True, state=state, advance=False)
        self.assertEqual(state, before)
        self.assertEqual(again['metrics']['checkpoint_observations_total'], 1)
        self.assertEqual(again['metrics']['checkpoint_eligible_total'], 0)
        self.assertNotIn('reward_tfuel', result['metrics'])
        # Optional diagnostics fail independently and clear old values explicitly.
        def unavailable(method, params=None):
            if method in ('theta.GetAccount', 'theta.GetBlockByHeight', 'theta.GetStakeRewardDistributionByHeight'):
                raise ValueError('Unavailable')
            return call(method, params)
        bad = m.collect(unavailable, now=now, detailed=True, state={}, advance=False)
        self.assertTrue(bad['ready'])
        self.assertFalse(bad['metrics']['vote_known'])
        self.assertIsNone(bad['metrics']['vote_included'])
        self.assertIsNone(bad['metrics']['staking_wallet_tfuelwei'])
        self.assertIsNone(bad['metrics']['wallet_receipts_tfuelwei_total'])
        self.assertIn('unavailable', bad['metrics']['probe_warning'].lower())
        # The wallets are known from the stake, also when no balance could be read.
        self.assertEqual(bad['metrics']['staking_wallet_accounts'], {wallet: None})
        self.assertFalse(bad['metrics']['wallet_balances_known'])

    def test_receipt_snapshot_gap_is_explicit_and_check_reads_do_not_create_state(self):
        m = self.load('guardian_telemetry')
        b = self.captured('captured-wallet-receipt.json')
        h = int(b['height']); wallet = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
        state = {}
        m.scan_receipts(lambda *args: b, state, h, 0, {wallet}, advance=False)
        self.assertEqual(state, {})
        m.scan_receipts(lambda *args: b, state, h, 0, {wallet}, advance=True)
        newer = copy.deepcopy(b); newer['height'] = str(h + 1000)
        metrics, events = m.scan_receipts(lambda *args: newer, state, h + 1000, h + 950, {wallet}, advance=True)
        self.assertEqual(metrics['receipt_status'], 'history gap after snapshot')
        self.assertEqual(metrics['receipt_scanned_height'], h + 1000)


    def test_readiness_check_mode_does_not_create_or_mutate_telemetry_files(self):
        m = self.load('probe')
        result = ProbeTests().collect(ProbeTests().responses())
        for exists in (False, True):
            with self.subTest(exists=exists), tempfile.TemporaryDirectory() as directory:
                root = Path(directory); (root / 'state').mkdir()
                path = root / 'state/guardian-telemetry.json'
                content = json.dumps({'schema': 1, 'identity': ADDRESS})
                if exists: path.write_text(content)
                with patch.object(m, 'ROOT', root), patch.dict(os.environ, {'NFLEET_PROBE_MODE': 'check'}), \
                     patch.object(m, 'rpc', side_effect=ValueError('offline')):
                    m.diagnostics(copy.deepcopy(result))
                self.assertEqual(path.exists(), exists)
                if exists: self.assertEqual(path.read_text(), content)
                self.assertFalse((root / 'state/guardian-telemetry.lock').exists())


    def test_configured_split_is_validated_without_sending_transactions(self):
        m = self.load('guardian_telemetry')
        p = self.load('probe')
        c = self.captured('captured-rpc-staked.json')
        identity = c['theta.GetStatus']['result']['address'].lower()
        now = int(c['theta.GetStatus']['result']['current_time'])
        base = p.collect(lambda method, params=None: c[method]['result'], now=now)
        for basis in (300, 10001):
            rule = {'StakeHolder': identity, 'Beneficiary': OTHER, 'SplitBasisPoint': basis}
            split = copy.deepcopy(c['theta.GetStakeRewardDistributionByHeight']['result'])
            split['BlockHashStakeRewardDistributionRuleSetPairs'][0]['StakeRewardDistributionRuleSet'] = [rule]
            def call(method, params=None):
                if method == 'theta.GetStakeRewardDistributionByHeight': return split
                raise ValueError('other optional query offline')
            result = copy.deepcopy(base)
            m.enrich(result, call, {}, now, advance=False)
            if basis == 300:
                self.assertTrue(result['metrics']['reward_split_known'])
                # The rule's own basis points; the manifest's scale: 2 reads them as 3.00 %.
                self.assertEqual(result['metrics']['reward_split_basis_points'], 300)
                self.assertEqual(result['metrics']['reward_split_beneficiary'], OTHER)
            else:
                self.assertFalse(result['metrics']['reward_split_known'])
                self.assertIsNone(result['metrics']['reward_split_basis_points'])

    def test_receipt_catchup_is_bounded_and_reports_backlog(self):
        m = self.load('guardian_telemetry')
        block = self.captured('captured-wallet-receipt.json')
        h = int(block['height']); wallet = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
        state = {}; calls = []
        def call(method, params):
            height = int(params['height']); calls.append(height)
            b = copy.deepcopy(block); b['height'] = str(height)
            return b
        m.scan_receipts(call, state, h, 0, {wallet}, advance=True)
        calls.clear()
        metrics, events = m.scan_receipts(call, state, h + 2000, 0, {wallet}, advance=True)
        self.assertEqual(len(calls), 8)
        self.assertEqual(metrics['receipt_backlog_checkpoints'], 12)
        self.assertEqual(metrics['receipt_status'], 'catching up')
        self.assertLessEqual(len(events), 16)


    def test_receipt_catchup_preserves_successful_blocks_when_later_query_times_out(self):
        m = self.load('guardian_telemetry')
        block = self.captured('captured-wallet-receipt.json')
        h = int(block['height']); wallet = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
        state = {}
        def call(method, params):
            b = copy.deepcopy(block); b['height'] = params['height']; return b
        m.scan_receipts(call, state, h, 0, {wallet}, advance=True)
        def slow(method, params):
            if int(params['height']) >= h + 500: raise TimeoutError('time budget exhausted')
            return call(method, params)
        metrics, events = m.scan_receipts(slow, state, h + 1000, 0, {wallet}, advance=True)
        self.assertEqual(state['receipts']['cursor'], h + 400)
        self.assertEqual(metrics['receipt_status'], 'catch-up interrupted')
        self.assertIn('time budget', metrics['receipt_scan_error'])
        metrics, events = m.scan_receipts(call, state, h + 1000, 0, {wallet}, advance=True)
        self.assertEqual(metrics['receipt_scanned_height'], h + 1000)
        self.assertEqual(metrics['receipt_status'], 'current')
        self.assertEqual(metrics['receipt_scan_error'], '')


    def test_many_wallets_emit_all_new_receipts_without_exceeding_agent_limit(self):
        m = self.load('guardian_telemetry')
        block = self.captured('captured-wallet-receipt.json')
        h = int(block['height'])
        for count in (3, 8):
            state = {}; wallets = {'0x' + str(i + 1).zfill(40) for i in range(count)}
            def call(method, params):
                b = copy.deepcopy(block); b['height'] = params['height']
                tx = b['transactions'][0]
                tx['hash'] = '0x' + hex(int(params['height']))[2:].zfill(64)
                tx['raw']['outputs'] = [{'address': w, 'coins': {'thetawei': '0', 'tfuelwei': '1000000000000000000'}}
                                        for w in sorted(wallets)]
                return b
            m.scan_receipts(call, state, h, 0, wallets, advance=True)
            metrics, events = m.scan_receipts(call, state, h + 800, 0, wallets, advance=True)
            scanned = (metrics['receipt_scanned_height'] - h) // 100
            new_events = [e for e in events if int(e['native']['height']) > h]
            self.assertEqual(len(new_events), scanned * count)
            self.assertLessEqual(len(events), 50)
            if count == 3: self.assertEqual(scanned, 8)

    def test_wall_clock_budget_interrupts_a_response_that_keeps_streaming(self):
        import signal
        import time
        m = self.load('probe')
        original = signal.getsignal(signal.SIGALRM)
        started = time.monotonic()
        with self.assertRaisesRegex(TimeoutError, 'budget'):
            m.budgeted(lambda: time.sleep(0.3), seconds=0.02)
        self.assertLess(time.monotonic() - started, 0.2)
        self.assertEqual(signal.getsignal(signal.SIGALRM), original)
        self.assertEqual(signal.getitimer(signal.ITIMER_REAL), (0.0, 0.0))


    def test_unknown_transaction_type_is_not_silently_treated_as_no_rewards(self):
        m = self.load('guardian_telemetry')
        b = self.captured('captured-wallet-receipt.json')
        b['transactions'][0]['type'] = '0'
        with self.assertRaises(ValueError): m.wallet_receipts(b, {OTHER})


    def test_active_node_uses_short_labels_even_with_legacy_cached_vote_text(self):
        m = self.load('guardian_telemetry')
        p = self.load('probe')
        captured = self.captured('captured-probe-0.1-staked.json')
        now = int(captured['metrics']['chain_status']['current_time'])
        cached = {k: captured['metrics'][k] for k in [
            'vote_known', 'checkpoint_eligible', 'vote_included', 'vote_state',
            'checkpoint_recorded_height', 'voted_checkpoint_height', 'checkpoint_recorded_time',
            'vote_multiplier', 'vote_evidence']}
        self.assertEqual(cached['vote_state'], 'included in finalized aggregate')
        state = {'vote': cached}
        def offline(*args): raise ValueError('optional RPC offline')
        for eligible, included, expected_vote, expected_node in [
                (True, True, 'Confirmed', 'Active'),
                (True, False, 'Unconfirmed', 'Awaiting vote'),
                (False, None, 'Pending', 'Awaiting checkpoint')]:
            result = copy.deepcopy(captured)
            state['vote'].update(checkpoint_eligible=eligible, vote_included=included)
            m.enrich(result, offline, state, now, advance=False)
            self.assertEqual(result['metrics']['vote_state'], expected_vote)
            self.assertEqual(result['metrics']['guardian_state'], expected_node)

    def test_wallet_credit_exposes_exact_destination_and_transaction_for_verification(self):
        m = self.load('guardian_telemetry')
        block = self.captured('captured-wallet-receipt.json')
        wallet = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
        state = {}; h = int(block['height'])
        metrics, events = m.scan_receipts(lambda *args: block, state, h, 0, {wallet}, advance=True)
        self.assertEqual(events[-1]['fields']['last_wallet_receipt_wallet'], wallet)
        self.assertEqual(events[-1]['fields']['last_wallet_receipt_tx'], events[-1]['native']['transaction_hash'])
        self.assertEqual(metrics['last_wallet_receipt_time'], events[-1]['occurred_at'])
        self.assertEqual(str(metrics['wallet_receipts_tfuelwei_total']), events[-1]['native']['output']['coins']['tfuelwei'])
        self.assertEqual(events[-1]['fields']['tfuelwei'], events[-1]['native']['output']['coins']['tfuelwei'])


    def test_sent_reward_rows_replay_legacy_receipts_with_exact_amount_and_wallet_links(self):
        m = self.load('guardian_telemetry')
        capture = self.captured('captured-probe-0.1-staked.json')
        event = capture['events'][0]
        self.assertNotIn('fields', event)
        h = int(event['native']['height'])
        wallet = event['native']['output']['address'].lower()
        state = {'receipts': {'wallets': [wallet], 'cursor': h, 'start_height': h,
                 'start_time': event['occurred_at'], 'total_wei': event['native']['output']['coins']['tfuelwei'],
                 'count': 1, 'recent': [event], 'gap': False, 'last_time': event['occurred_at'],
                 'last_height': h, 'last_wei': event['native']['output']['coins']['tfuelwei']}}
        before = copy.deepcopy(state)
        metrics, rows = m.scan_receipts(lambda *args: self.fail('No historical RPC needed'), state, h, 0, {wallet}, advance=False)
        self.assertEqual(state, before)
        self.assertEqual(rows[0]['id'], event['job_id'])
        self.assertNotIn('job_id', rows[0])
        self.assertEqual(rows[0]['fields']['tfuelwei'], '11620795107033639154')
        self.assertEqual(rows[0]['fields']['last_wallet_receipt_wallet'], wallet)
        self.assertEqual(rows[0]['fields']['last_wallet_receipt_tx'], event['native']['transaction_hash'])
        self.assertEqual(rows[0]['native'], event['native'])
        self.assertFalse(any(isinstance(v, (int, float)) for v in rows[0].values()))


    def test_idle_replay_enriches_all_retained_reward_rows_within_agent_limit(self):
        m = self.load('guardian_telemetry')
        event = self.captured('captured-probe-0.1-staked.json')['events'][0]
        wallet = event['native']['output']['address'].lower(); h = int(event['native']['height'])
        recent = [dict(copy.deepcopy(event), job_id='legacy:' + str(i)) for i in range(24)]
        state = {'receipts': {'wallets': [wallet], 'cursor': h, 'start_height': h,
                 'total_wei': '0', 'count': 24, 'recent': recent, 'gap': False}}
        metrics, events = m.scan_receipts(lambda *args: self.fail('No new checkpoint'), state, h, 0, {wallet}, advance=False)
        self.assertEqual(len(events), 24)
        self.assertTrue(all('fields' in e for e in events))
        self.assertLessEqual(len(events), 50)

    def test_upstream_release_check_tracks_official_binary_and_caches_results(self):
        m = self.load('probe')
        cap = self.captured('captured-theta-release.json')

        def make_opener(etag=None, last_modified=None, length=None, version_text=None, discovery_url=None):
            disc = discovery_url if discovery_url is not None else cap['discovery']['body']
            hdrs = dict(cap['binary_head']['headers'])
            if etag is not None:
                hdrs['ETag'] = etag
            if last_modified is not None:
                hdrs['Last-Modified'] = last_modified
            if length is not None:
                hdrs['Content-Length'] = str(length)
            ver = version_text if version_text is not None else cap['upstream_version']['body']

            def open_url(req, timeout=None):
                if req.full_url == m.BINARY_DISCOVERY_URL:
                    return Response(disc.encode())
                if req.get_method() == 'HEAD':
                    return Response(b'', **hdrs)
                if req.full_url == m.UPSTREAM_VERSION_URL:
                    return Response(ver.encode())
                raise AssertionError('Unexpected URL: ' + req.full_url)

            return open_url

        # 1. Live captured S3 headers match pinned 4.1.4 build: update_available is False even if
        #    GitHub master version_number.txt were bumped ahead of publishing a Linux binary.
        unchanged = m.fetch_theta_release(make_opener(version_text='4.1.9\n'))
        self.assertEqual(unchanged['latest'], '4.1.4')
        self.assertFalse(unchanged['binary_changed'])
        comp = m.theta_component('4.1.4', m.REVISION, unchanged)
        self.assertFalse(comp['update_available'])

        # 2. New S3 binary + bumped version_number.txt -> clean semantic version and update_available=True.
        bumped = m.fetch_theta_release(make_opener(etag='"new-etag-1"', version_text='4.1.5\n'))
        self.assertEqual(bumped['latest'], '4.1.5')
        self.assertTrue(bumped['binary_changed'])
        self.assertTrue(m.theta_component('4.1.4', m.REVISION, bumped)['update_available'])

        # 3. Silent S3 rebuild under 4.1.4 -> dated build label, update_available=True on pinned build only.
        rebuilt = m.fetch_theta_release(make_opener(
            etag='"rebuilt-etag"',
            last_modified='Tue, 15 Dec 2026 10:00:00 GMT',
            version_text='4.1.4\n',
        ))
        self.assertEqual(rebuilt['latest'], '4.1.4 (2026-12-15)')
        self.assertTrue(m.theta_component('4.1.4', m.REVISION, rebuilt)['update_available'])
        self.assertFalse(m.theta_component('4.1.4', 'custom-hash', rebuilt)['update_available'])

        # 4. Untrusted redirect/discovery host is rejected before any HEAD call.
        for bad_url in ('http://theta-downloader.s3.amazonaws.com/binary/linux/theta',
                        'https://evil.example/theta'):
            with self.assertRaises(ValueError):
                m.fetch_theta_release(make_opener(discovery_url=bad_url))

        # 5. Cache TTL, failure retention, retry window, and check-mode immutability in diagnostics().
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'state').mkdir()
            calls = []

            def fetch():
                calls.append(1)
                return bumped

            base = ProbeTests().collect(ProbeTests().responses())
            with patch.object(m, 'ROOT', root), patch.object(m, 'rpc', side_effect=ValueError('offline')):
                r1 = copy.deepcopy(base)
                m.diagnostics(r1, fetch_release=fetch, now=NOW)
                self.assertEqual(len(calls), 1)
                self.assertTrue(r1['components'][0]['update_available'])
                self.assertEqual(r1['components'][0]['latest'], '4.1.5')

                # Within 6h TTL: cached, no second fetch.
                r2 = copy.deepcopy(base)
                m.diagnostics(r2, fetch_release=fetch, now=NOW + 3600)
                self.assertEqual(len(calls), 1)

                # After 6h TTL: failed fetch keeps 4.1.5 and surfaces check_error without failing readiness.
                r3 = copy.deepcopy(base)
                m.diagnostics(r3, fetch_release=lambda: (_ for _ in ()).throw(OSError('S3 timeout')), now=NOW + 6 * 3600 + 1)
                self.assertTrue(r3['ready'])
                self.assertEqual(r3['components'][0]['latest'], '4.1.5')
                self.assertTrue(r3['components'][0]['update_available'])
                self.assertIn('S3 timeout', r3['components'][0]['check_error'])

                # NFLEET_PROBE_MODE=check reads cached release without mutating files or calling fetch.
                cache_file = root / 'state/theta-release.json'
                before_bytes = cache_file.read_bytes()
                with patch.dict(os.environ, {'NFLEET_PROBE_MODE': 'check'}):
                    r4 = copy.deepcopy(base)
                    m.diagnostics(r4, fetch_release=lambda: self.fail('check mode must not fetch'), now=NOW + 9 * 3600)
                self.assertEqual(cache_file.read_bytes(), before_bytes)
                self.assertEqual(r4['components'][0]['latest'], '4.1.5')


RFC3339 = re.compile(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z')


def manifest():
    import yaml
    return yaml.safe_load((TYPE / 'manifest.yaml').read_text())


class StandardTests(GuardianTests):
    """What App Type Standard v2 asks of the probe: each value in its declared form, as the
    node reports it."""

    captured = TelemetryTests.captured

    def staked_call(self):
        capture = self.captured('captured-rpc-staked.json')
        votes = self.captured('captured-checkpoint.json.gz')
        def call(method, params=None):
            if method == 'theta.GetAccount': return capture['account:' + params['address']]['result']
            if method == 'theta.GetBlockByHeight': return votes['checkpoint-block']['response']['result']
            if method == 'theta.GetBlock': return votes['voted-block']['response']['result']
            if method == 'theta.GetGcpByHeight' and params['height'] == votes['voted-block']['response']['result']['height']:
                return votes['voted-pool']['response']['result']
            return capture[method]['result']
        return call, int(capture['theta.GetStatus']['result']['current_time'])

    def probe_lines(self):
        """The probe's line for three states of a node, from the captured RPC answers."""
        m = self.load('probe')
        lines = {}
        # Before the RPC answers: the whole run, with the launcher's phase file.
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / 'state').mkdir()
            (root / 'state/startup.json').write_text(json.dumps(
                {'phase': 'starting ledger', 'started_at': NOW - 600, 'phase_started_at': NOW - 2}))
            (root / 'state/identity.json').write_text(json.dumps({'address': ADDRESS}))
            def offline(*args, **kwargs): raise OSError('[Errno 111] Connection refused')
            output = io.StringIO()
            with patch.object(m, 'ROOT', root), patch.object(m, 'rpc', offline), \
                    patch.object(m.time, 'time', return_value=NOW), \
                    patch.object(m.sys, 'argv', ['probe.py']), redirect_stdout(output):
                m.main()
            lines['starting'] = json.loads(output.getvalue())
        # Catching up after the snapshot import.
        syncing = self.captured('captured-rpc-syncing.json')
        lines['syncing'] = m.collect(lambda method, params=None: copy.deepcopy(syncing[method]),
                                     now=int(syncing['theta.GetStatus']['current_time']),
                                     detailed=True, state={}, advance=True)
        # Synced and staked, with the checkpoint, the wallet's account and the reward split.
        call, now = self.staked_call()
        lines['staked'] = m.collect(call, now=now, detailed=True, state={}, advance=True)
        return json.loads(json.dumps(lines))

    def test_probe_fixtures_are_the_lines_the_probe_prints(self):
        notes = {
            'starting': 'The line of probe.py while the launcher is in its phase "starting ledger" and the RPC does not answer yet. Not captured: printed by this version of the probe in tests/test_guardian.py.',
            'syncing': 'The line of this version of the probe for the RPC answers of captured-rpc-syncing.json (a real node catching up). The answers are captured; the line is printed in tests/test_guardian.py.',
            'staked': 'The line of this version of the probe for the RPC answers of captured-rpc-staked.json and captured-checkpoint.json.gz (a real node with 1,000 THETA staked). The answers are captured; the line is printed in tests/test_guardian.py.',
        }
        for name, line in self.probe_lines().items():
            path = TYPE / 'tests/fixtures' / ('probe-guardian-' + name + '.json')
            expected = dict(line, _note=notes[name])
            if os.environ.get('GUARDIAN_WRITE_FIXTURES') == '1':
                path.write_text(json.dumps(expected, indent=1, sort_keys=True) + '\n')
            with self.subTest(fixture=path.name):
                self.assertEqual(json.loads(path.read_text()), expected)

    def test_every_metric_is_declared_and_in_its_declared_form(self):
        declared = {metric['name']: metric for metric in manifest()['telemetry']['metrics']}
        reserved = {'probe_warning', 'error'}
        sent = set()
        for name, line in self.probe_lines().items():
            for key, value in line['metrics'].items():
                with self.subTest(line=name, metric=key):
                    if key in reserved:
                        continue
                    self.assertIn(key, declared)
                    spec = declared[key]
                    form = spec.get('form') or {'reading': 'number', 'total': 'number',
                                                'state': 'yes_no', 'fact': 'text'}[spec['nature']]
                    if value is None:
                        continue
                    sent.add(key)
                    if form == 'number':
                        # A whole number as the node reports it: no float, so no digit is rounded.
                        self.assertIs(type(value), int)
                    elif form == 'yes_no':
                        self.assertIs(type(value), bool)
                    elif form == 'time':
                        self.assertRegex(value, RFC3339)
                    elif form == 'text':
                        self.assertIs(type(value), str)
                    else:
                        self.assertIn(type(value), (dict, list))
        # The staked line has a value for every declared metric but these, which need what the
        # capture does not have: a withdrawn stake, a confirmed vote, a credit to the wallet in
        # the checkpoint read.
        staked = {k for k, v in self.probe_lines()['staked']['metrics'].items() if v is not None}
        self.assertEqual(set(declared) - staked,
                         {'next_return_height', 'vote_included', 'vote_multiplier',
                          'last_included_checkpoint', 'last_included_time',
                          'last_wallet_receipt_time', 'last_wallet_receipt_height', 'last_wallet_receipt_tfuelwei'})
        # No key of an older version is sent beside its new name.
        older = {'staked_theta', 'withdrawn_theta', 'staking_wallet_tfuel', 'staking_wallet_theta',
                 'wallet_receipts_tfuel_total', 'last_wallet_receipt_tfuel', 'reward_split_percent'}
        for line in self.probe_lines().values():
            self.assertEqual(older & set(line['metrics']), set())

    def test_the_credit_event_is_as_the_manifest_declares_it(self):
        mf = manifest()
        self.assertEqual(mf['schema_version'], 2)
        self.assertEqual(mf['version'], '0.3.1')
        self.assertEqual(mf['requires_nfleet'], '0.2.0')
        self.assertNotIn('schema_version', mf['backup'])
        self.assertNotIn('control', mf['deployment'])
        self.assertNotIn('startup', mf['deployment'])
        telemetry = mf['telemetry']
        for metric_spec in telemetry['metrics']:
            self.assertNotIn('was', metric_spec)
        event = telemetry['events'][0]
        self.assertTrue(event.get('deduplicate'))
        self.assertNotIn('once_per_job', event)
        for field_spec in event['fields']:
            self.assertNotIn('was', field_spec)
        account = telemetry['accounts'][0]
        self.assertEqual(account['credit'], {'event': event['name'], 'account': 'last_wallet_receipt_wallet'})
        m = self.load('guardian_telemetry')
        block = self.captured('captured-wallet-receipt.json')
        wallet = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
        sent = m.wallet_receipts(block, {wallet})[0]
        self.assertEqual(sent['type'], event['name'])
        self.assertEqual(list(sent['fields']), [field['name'] for field in event['fields']])
        self.assertRegex(sent['fields'][event['amount']], r'^[0-9]+$')
        self.assertRegex(sent['occurred_at'], RFC3339)
        self.assertTrue(sent['id'])
        self.assertNotIn('job_id', sent)
        # The account an app watches is a key of the watched payload, as the credit names it.
        call, now = self.staked_call()
        line = self.load('probe').collect(call, now=now, detailed=True, state={}, advance=True)
        self.assertIn('identity', line)
        self.assertNotIn('wallet_address', line)
        self.assertEqual(list(line['metrics'][account['watched']]), [sent['fields'][account['credit']['account']]])

    def test_readiness_names_what_the_probe_sends(self):
        telemetry = manifest()['telemetry']
        readiness = telemetry['readiness']
        line = self.probe_lines()['staked']
        for check in readiness['starting_checks'] + readiness['connecting_checks']:
            self.assertIn(check, line['checks'])
        declared = {metric['name'] for metric in telemetry['metrics']}
        for metric in readiness['degraded_when']:
            self.assertIn(metric, declared)
            self.assertIs(type(line['metrics'][metric]), int)

    def test_several_staking_wallets_are_each_an_account_and_no_balance_is_sent_as_one(self):
        m = self.load('probe')
        call, now = self.staked_call()
        capture = self.captured('captured-rpc-staked.json')
        first = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
        second = '0x' + '5' * 40
        pool = copy.deepcopy(capture['theta.GetGcpByHeight']['result'])
        stakes = pool['BlockHashGcpPairs'][0]['Gcp']['SortedGuardians'][0]['Stakes']
        stakes.append(dict(stakes[0], source=second, amount='2000000000000000000000'))
        accounts = {first: capture['account:' + first]['result'],
                    second: {'coins': {'thetawei': '7', 'tfuelwei': '9'}, 'sequence': '1'}}
        voted_height = self.captured('captured-checkpoint.json.gz')['voted-block']['response']['result']['height']
        def two(method, params=None):
            if method == 'theta.GetAccount': return accounts[params['address']]
            if method == 'theta.GetGcpByHeight' and params['height'] != voted_height: return pool
            return call(method, params)
        metrics = m.collect(two, now=now, detailed=True, state={}, advance=True)['metrics']
        self.assertEqual(metrics['stake_thetawei'], 3000 * 10 ** 18)
        self.assertEqual(metrics['stake_sources'], 2)
        self.assertIsNone(metrics['staking_wallet'])
        self.assertEqual(metrics['staking_wallet_accounts'],
                         {first: {'coins': accounts[first]['coins'], 'sequence': accounts[first]['sequence']},
                          second: accounts[second]})
        self.assertTrue(metrics['wallet_balances_known'])
        for figure in ('staking_wallet_tfuelwei', 'staking_wallet_thetawei'):
            self.assertIsNone(metrics[figure], figure)
        # The app's own sum and count of the credits are of all its wallets together, so they are
        # sent whatever the number of wallets, and they are no account's figures.
        declared = {metric['name']: metric for metric in manifest()['telemetry']['metrics']}
        for figure in ('wallet_receipts_tfuelwei_total', 'wallet_receipts_total'):
            self.assertIs(type(metrics[figure]), int, figure)
            self.assertNotIn('account', declared[figure], figure)
        self.assertEqual(metrics['receipt_status'], 'current')

    def test_the_wallets_are_known_with_the_stake_while_the_node_is_not_ready(self):
        m = self.load('probe')
        call, now = self.staked_call()
        def no_peers(method, params=None):
            return {'peers': []} if method == 'theta.GetPeers' else call(method, params)
        line = m.collect(no_peers, now=now, detailed=True, state={}, advance=False)
        self.assertFalse(line['ready'])
        self.assertTrue(line['metrics']['stake_known'])
        self.assertEqual(line['metrics']['staking_wallet_accounts'],
                         {'0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa': None})
        self.assertEqual(line['metrics']['vote_state'], 'Unknown')


if __name__ == '__main__':
    unittest.main()

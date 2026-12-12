"""Staking uses captured official responses; no tests contact Theta or Docker.

Amounts are sent as Theta gives them (edgenode 1.5.0): the stake, the pending returns and the
credits as whole numbers of wei, the reward split in basis points. The tests that hand the
collector a ledger written by 1.4.5 are in OlderLedgerTests."""
import copy
import gzip
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'runtime'))
import staking

FIXTURES = Path(__file__).parent / 'fixtures'
HOLDER = '0x1111111111111111111111111111111111111111'
T0 = 1794816000  # 2026-11-16T08:00:00Z
WALLET = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
OTHER = '0x' + 'c' * 40

# No test reaches Theta: a connection attempt fails the module (tearDownModule).
OPENED = []


def _no_network(*args, **kwargs):
    OPENED.append(args[0] if args else kwargs)
    raise OSError('tests do not contact Theta')


def setUpModule():
    global network_patch
    network_patch = patch('urllib.request.urlopen', _no_network)
    network_patch.start()


def tearDownModule():
    network_patch.stop()
    if OPENED:
        raise AssertionError('a test opened a connection: %r' % OPENED[:3])


def capture(name):
    return json.loads((FIXTURES / name).read_text())['response']

def at_height(source, height):
    result = copy.deepcopy(source)
    result['height'] = str(height)
    result['timestamp'] = str(int(source['timestamp']) + (height - int(source['height'])) * 6)
    for tx in result['transactions']:
        if tx['type'] == 0:
            tx['raw']['block_height'] = str(height - 1)
            tx['hash'] = '0x' + format(height, '064x')
    return result

def block():
    with gzip.open(FIXTURES / 'captured-payment-block.json.gz', 'rt') as f:
        return json.load(f)['response']['result']

class StakeTests(unittest.TestCase):
    def test_captured_active_stake_and_pending_withdrawals(self):
        m = staking.stake_details(capture('captured-stake.json'), HOLDER)
        # The sum of the records' amounts, the whole number of wei: no figure in TFUEL beside it.
        self.assertEqual(m['staked_tfuelwei'], 500000000000000000000000)
        self.assertIs(type(m['staked_tfuelwei']), int)
        self.assertFalse({'active_stake_wei', 'staked_tfuel'} & set(m))
        self.assertEqual(m['staking_status'], 'Elite Edge Node')
        self.assertIn(WALLET, m['stake_sources'])
        self.assertIn('500000 TFUEL', m['stake_sources'])
        pending = capture('captured-pending-returns.json')['result']
        row = pending['EENHeightStakeReturnsPairs'][0]['EENStakeReturns'][0]
        p = staking.pending_details(pending, row['Holder'])
        self.assertEqual(p['withdrawn_tfuelwei'], int(row['Stake']['amount']))
        self.assertIs(type(p['withdrawn_tfuelwei']), int)
        self.assertEqual(str(p['withdrawn_tfuelwei']), row['Stake']['amount'])
        self.assertFalse({'withdrawn_stake_wei', 'withdrawn_tfuel'} & set(p))
        self.assertEqual(p['withdrawal_count'], 1)
        self.assertEqual(p['next_return_height'], int(row['Stake']['return_height']))
        self.assertEqual(staking.pending_details(pending, HOLDER)['withdrawn_tfuelwei'], 0)

    def test_captured_no_split_and_synthetic_configured_split(self):
        data=capture('captured-reward-split.json')['result']
        block_hash=data['BlockHashStakeRewardDistributionRuleSetPairs'][0]['BlockHash']
        m=staking.split_details(data,HOLDER,block_hash)
        self.assertEqual(m['reward_split_basis_points'],0)
        self.assertNotIn('reward_split_percent',m)
        self.assertIsNone(m['reward_split_beneficiary'])
        data['BlockHashStakeRewardDistributionRuleSetPairs'][0]['StakeRewardDistributionRuleSet']=[
            {'StakeHolder':HOLDER,'Beneficiary':OTHER,'SplitBasisPoint':300}]
        self.assertEqual(staking.split_details(data,HOLDER,block_hash)['reward_split_beneficiary'],OTHER)
        # The split is sent as Theta's SplitBasisPoint: 300 is 3 %.
        self.assertEqual(staking.split_details(data,HOLDER,block_hash)['reward_split_basis_points'],300)
        # An answer for another block than the one asked about is tried again, not a new shape.
        with self.assertRaises(staking.Retry):staking.split_details(data,HOLDER,'0x'+'00'*32)
        self.assertFalse(staking.unrecognized(staking.Retry('x')))

    def test_captured_configured_split(self):
        # A third party's holder with a 10% split, captured 16 Nov 2026 (not a fleet wallet).
        cap=json.loads((FIXTURES/'captured-split-configured.json').read_text())
        m=staking.split_details(cap['response']['result'],cap['params']['address'],cap['status']['latest_finalized_block_hash'])
        self.assertEqual(m['reward_split_basis_points'],1000)
        self.assertEqual(cap['response']['result']['BlockHashStakeRewardDistributionRuleSetPairs'][0]
                         ['StakeRewardDistributionRuleSet'][0]['SplitBasisPoint'],m['reward_split_basis_points'])
        self.assertEqual(m['reward_split_beneficiary'],'0x7777777777777777777777777777777777777777')
        self.assertTrue(all(r['split_matches_status'] for r in cap['rounds']))

    def test_multiple_sources_withdrawn_excluded_and_unknown_not_zero(self):
        data = capture('captured-stake.json')
        row = copy.deepcopy(data['body']['holderRecords'][0])
        row.update(source=OTHER, amount='123000000000000000001', withdrawn=True, return_height='36709000')
        data['body']['holderRecords'].append(row)
        m = staking.stake_details(data, HOLDER)
        self.assertEqual(m['staked_tfuelwei'], 500000000000000000000000)
        self.assertIn('withdrawn', m['stake_sources'])
        self.assertIn('123.000000000000000001', m['stake_sources'])
        row['withdrawn'] = False
        self.assertEqual(len(staking.stake_details(data, HOLDER)['stake_wallets']), 2)
        for field, bad in [('amount', 1.5), ('withdrawn', 'false'), ('holder', OTHER), ('source','bogus')]:
            broken = copy.deepcopy(data); broken['body']['holderRecords'][0][field] = bad
            with self.assertRaises((ValueError, KeyError, TypeError)):
                staking.stake_details(broken, HOLDER)
        with self.assertRaises((ValueError, KeyError, TypeError)):
            staking.stake_details({'body': {}}, HOLDER)
        self.assertEqual(staking.stake_details({'type':'stake','body':{'holderRecords':[], 'sourceRecords':[]}}, HOLDER)['staking_status'], 'No active stake')

class PaymentTests(unittest.TestCase):
    def test_captured_payment_native_values_and_no_earned_value(self):
        b = block()
        output = next(t for t in b['transactions'] if t['type'] == 0)['raw']['outputs'][0]
        wallet = output['address'].lower()
        events = staking.wallet_receipts(b, {wallet})
        self.assertEqual(len(events), 1)
        event = events[0]
        self.assertEqual(event['native']['output'], output)
        self.assertEqual(event['native']['timestamp'], b['timestamp'])
        # A credit is the wallet's, not earned by the node: it carries no job reward.
        self.assertNotIn('reward_tfuel', event)
        self.assertNotIn('reward_tfuelwei', event['fields'])
        self.assertFalse(any(isinstance(v, (int,float)) and not isinstance(v,bool) and v > 0 for v in event.values()))
        self.assertEqual(event['fields']['payment_wallet'], wallet)
        # The amount is the output's own tfuelwei, the text the block has.
        self.assertEqual(event['fields']['payment_tfuelwei'], output['coins']['tfuelwei'])
        self.assertNotIn('payment_tfuel', event['fields'])
        self.assertEqual(list(event['fields']), ['payment_tfuelwei', 'payment_wallet', 'payment_tx', 'payment_scope'])
        self.assertIn('other nodes', event['native']['scope'])
        self.assertIn('coinbase:', event['id'])
        b['status'] = 3
        with self.assertRaises(ValueError): staking.wallet_receipts(b, {wallet})

    def test_captured_known_staking_wallet_payment(self):
        with gzip.open(FIXTURES/'captured-wallet-payment.json.gz','rt') as f:
            b=json.load(f)['response']['result']
        event,=staking.wallet_receipts(b,{WALLET})
        self.assertEqual(event['fields']['payment_tfuelwei'],'11620795107033639154')
        self.assertEqual(event['native']['output']['coins']['tfuelwei'],'11620795107033639154')
        self.assertEqual(event['native']['output_index'],'3')
        self.assertEqual(event['occurred_at'],'2026-11-15T21:04:31Z')

    def test_scanning_replays_without_duplicate_totals_and_check_never_writes(self):
        b = block(); height = int(b['height'])
        wallet = next(t for t in b['transactions'] if t['type']==0)['raw']['outputs'][0]['address'].lower()
        def call(method, params):
            return at_height(b, int(params['height']))
        state = {}
        first, events = staking.scan_receipts(call,state,height,0,{wallet},True,event_budget=20)
        self.assertTrue(events)
        snapshot = copy.deepcopy(state)
        second, replay = staking.scan_receipts(call,state,height,0,{wallet},True,event_budget=20)
        self.assertEqual(state,snapshot)
        self.assertEqual(first['wallet_receipts_tfuelwei_total'], second['wallet_receipts_tfuelwei_total'])
        # The node's own sum of the credits it recorded: a whole number of wei, the events' amounts added.
        self.assertIs(type(first['wallet_receipts_tfuelwei_total']), int)
        self.assertEqual(first['wallet_receipts_tfuelwei_total'], sum(int(e['fields']['payment_tfuelwei']) for e in events))
        self.assertFalse({'wallet_receipts_wei_total', 'wallet_receipts_tfuel_total'} & set(first))
        self.assertEqual({e['id'] for e in events}, {e['id'] for e in replay})
        staking.scan_receipts(call,state,height+1000,0,{wallet,OTHER},False,event_budget=20)
        self.assertEqual(state,snapshot)

    def test_bounded_catchup_membership_changes_and_snapshot_gaps(self):
        b=block(); h=int(b['height']); calls=[]
        def call(method,params):
            calls.append(int(params['height'])); return at_height(b, int(params['height']))
        state={}
        staking.scan_receipts(call,state,h,0,{WALLET},True,event_budget=20)
        previous=copy.deepcopy(state)
        m,_=staking.scan_receipts(call,state,h+10000,0,{WALLET,OTHER},True,event_budget=20)
        self.assertLessEqual(len(calls),2*staking.SCAN_BATCH)
        self.assertGreater(m['receipt_backlog_checkpoints'],0)
        self.assertEqual(state['payments']['start_height'],previous['payments']['start_height'])
        self.assertIn(OTHER,state['payments']['wallets'])
        self.assertIn(WALLET,state['payments']['wallets'])
        m,_=staking.scan_receipts(call,state,h+20000,h+15000,{WALLET},True,event_budget=20)
        self.assertIn('gap', m['receipt_status'])
        self.assertTrue(state['payments']['gaps'])
        # Per wallet the first checkpoint read for it, and the gaps: the object itself, not JSON text.
        self.assertEqual(m['receipt_coverage_detail'], {'wallets': state['payments']['wallets'], 'gaps': state['payments']['gaps']})
        self.assertNotIn('receipt_coverage', m)

    def test_failure_does_not_advance_and_partial_success_is_retained(self):
        b=block();h=int(b['height']);state={}
        def failed(*args): raise ValueError('unrecognized response')
        with self.assertRaises(ValueError):staking.scan_receipts(failed,state,h,0,{WALLET},True,20)
        self.assertEqual(state,{})
        count=0
        def partial(method,params):
            nonlocal count
            count+=1
            if count==2:raise OSError('timeout')
            return at_height(b, int(params['height']))
        m,_=staking.scan_receipts(partial,state,h,0,{WALLET},True,20)
        self.assertFalse(m['receipt_scan_known'])
        self.assertEqual(m['receipt_status'],'catch-up interrupted')
        self.assertIn('timeout',m['receipt_scan_error'])
        self.assertEqual(state['payments']['cursor'],h-(staking.SCAN_BATCH-1)*100)

class CollectorTests(unittest.TestCase):
    def test_the_captured_line_of_1_3_0_is_kept_for_its_values_and_every_key_of_it_has_a_place_now(self):
        # The first live collector output (edgenode 1.3.0, 15 Nov 2026). It is no line of this
        # version: the lines 1.5.0 prints, which the manifest is held to and whose sizes are
        # checked, are tests/fixtures/probe-edgenode-*.json (test_probe_lines.py).
        import yaml
        result=json.loads((FIXTURES/'captured-probe-1.3-staking.json').read_text())
        manifest=yaml.safe_load((FIXTURES.parents[1]/'manifest.yaml').read_text())
        declared={m['name']:m for m in manifest['telemetry']['metrics']}
        older={'pending_tfuel':'pending_tfuelwei','receipt_coverage':'receipt_coverage_detail',
               'renderer_pending_tfuel':'renderer_pending_tfuelwei','reward_split_percent':'reward_split_basis_points',
               'staked_tfuel':'staked_tfuelwei','tfuel_balance':'node_wallet_tfuelwei',
               'theta_balance':'node_wallet_thetawei','wallet_receipts_tfuel_total':'wallet_receipts_tfuelwei_total',
               'withdrawn_tfuel':'withdrawn_tfuelwei'}
        sent=set(result['metrics'])
        beside={'active_stake_wei':'staked_tfuelwei','withdrawn_stake_wei':'withdrawn_tfuelwei',
                'wallet_receipts_wei_total':'wallet_receipts_tfuelwei_total'}
        self.assertEqual(sent-set(declared)-set(older),set(beside))
        for old,new in {**older,**beside}.items():
            self.assertIn(new,declared)
        m=result['metrics']
        self.assertEqual(int(m['staked_tfuel'])*10**declared['staked_tfuelwei']['scale'],int(m['active_stake_wei']))
        self.assertEqual(round(m['reward_split_percent']*10**declared['reward_split_basis_points']['scale']),0)
        # Its values: six credits to the shared wallet, their exact sum, a ready node.
        self.assertLessEqual(len(result['events']),50)
        self.assertEqual(len({e['job_id'] for e in result['events']}),6)
        self.assertEqual(m['wallet_receipts_wei_total'],'67050319302544672442')
        self.assertEqual(sum(int(e['native']['output']['coins']['tfuelwei']) for e in result['events']),67050319302544672442)
        self.assertTrue(result['ready'])

    def test_the_captured_line_of_1_2_has_only_keys_that_are_declared_or_renamed_wei_figures(self):
        import yaml
        result=json.loads((FIXTURES/'captured-probe-1.2-edgenode.json').read_text())
        manifest=yaml.safe_load((FIXTURES.parents[1]/'manifest.yaml').read_text())
        declared={m['name'] for m in manifest['telemetry']['metrics']}
        renamed={'pending_tfuel':'pending_tfuelwei','renderer_pending_tfuel':'renderer_pending_tfuelwei',
                 'tfuel_balance':'node_wallet_tfuelwei','theta_balance':'node_wallet_thetawei'}
        self.assertEqual(set(result['metrics'])-declared,set(renamed))
        self.assertTrue(set(renamed.values())<=declared)
        # The encoder's pending keeps its name: it was and is the number in TFUEL the encoder sends.
        self.assertEqual(result['metrics']['encoder_pending_tfuel'],2.816)

    def test_optional_errors_hold_the_stake_and_preserve_known_wallet_scan(self):
        state = {}
        b = block(); h = int(b['height'])
        status = capture('captured-chain-status.json')['result']
        def query(method, params):
            if method == 'theta.GetStatus': return status
            if method == 'theta.GetStakeRewardDistributionByHeight':
                result=capture('captured-reward-split.json')['result']
                result['BlockHashStakeRewardDistributionRuleSetPairs'][0]['BlockHash']=status['latest_finalized_block_hash']
                return result
            if method == 'theta.GetAllPendingEliteEdgeNodeStakeReturns':
                return capture('captured-pending-returns.json')['result']
            return at_height(b, int(params['height']))
        m, _, warnings = staking.collect(HOLDER, state, query=query, fetch=lambda _:capture('captured-stake.json'), now=T0)
        self.assertEqual(m['staking_status'], 'Elite Edge Node')
        self.assertFalse(warnings)
        def failed(*args): raise ValueError('bad source shape')
        m, _, warnings = staking.collect(HOLDER, state, query=query, fetch=failed, now=T0 + 901)
        # The last read stands, held as of when it was read; the shape is a warning.
        self.assertEqual(m['staked_tfuelwei'], 500000000000000000000000)
        self.assertEqual(m['staked_tfuel_as_of'], staking.iso(T0))
        self.assertEqual(m['staked_tfuel_held'], 'missing')
        self.assertEqual(m['staking_status'], 'Elite Edge Node')
        self.assertTrue(m['receipt_scan_known'])
        self.assertIn('bad source shape', ';'.join(warnings))

    def test_thetas_finalized_height_is_reported_or_unknown(self):
        # The probe measures the node's height against this figure (Blocks behind).
        status = capture('captured-chain-status.json')['result']
        b = block()
        def query(method, params):
            if method == 'theta.GetStatus': return status
            if method == 'theta.GetBlockByHeight': return at_height(b, int(params['height']))
            raise ValueError('not asked in this test')
        fetch = lambda _: capture('captured-stake.json')
        m, _, _ = staking.collect(HOLDER, {}, query=query, fetch=fetch)
        self.assertEqual(m['theta_finalized_height'], 30705643)  # "latest_finalized_block_height": "30705643"
        self.assertIsNone(staking.EMPTY['theta_finalized_height'])
        # A server that is still synchronizing, another chain, a height in another shape, no answer:
        # the figure is not known, and never 0.
        for change in ({'syncing': True}, {'chain_id': 'testnet'}, {'latest_finalized_block_height': 36705643.0},
                       {'latest_finalized_block_height': None}):
            status = dict(capture('captured-chain-status.json')['result'], **change)
            m, _, warnings = staking.collect(HOLDER, {}, query=query, fetch=fetch)
            self.assertIsNone(m['theta_finalized_height'], change)
            self.assertTrue(warnings, change)
        def no_answer(method, params): raise OSError('timed out')
        m, _, _ = staking.collect(HOLDER, {}, query=no_answer, fetch=fetch)
        self.assertIsNone(m['theta_finalized_height'])

    def test_payment_budget_never_skips_unemitted_checkpoint(self):
        b=block();h=int(b['height']);state={}
        wallet=next(t for t in b['transactions'] if t['type']==0)['raw']['outputs'][0]['address'].lower()
        def query(method, params): return at_height(b, int(params['height']))
        m,events=staking.scan_receipts(query,state,h,0,{wallet},True,event_budget=2)
        self.assertEqual(len(events),2)
        self.assertEqual(m['wallet_receipts_total'],2)
        self.assertGreater(m['receipt_backlog_checkpoints'],0)
        self.assertEqual(state['payments']['cursor'],h-600)

    def test_corrupt_ledger_is_not_overwritten_or_reset(self):
        import probe
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'state.json';path.write_text('{corrupt')
            settings={'workers':{'encoder':False,'renderer':False}}
            running={'/usr/bin/edgelauncher','/usr/bin/anycast','/usr/bin/edgecore'}
            def local(port,method):
                if method=='edgecore.GetPeers': return {'peers':['peer']}
                return {'address':HOLDER,'chain_id':'mainnet'}
            with patch.object(probe,'_fetch_wallet_chain_info',return_value=({},[])), patch.object(staking,'collect',side_effect=AssertionError('must not reset')):
                result=probe.observe(settings,running=running,query=local,collect_extended=True,state_path=path)
            self.assertEqual(path.read_text(),'{corrupt')
            self.assertFalse(result['metrics']['receipt_scan_known'])
            self.assertIn('unreadable',result['metrics']['probe_warning'])

    def test_timed_out_scan_cannot_mutate_saved_cursor_later(self):
        import probe
        import tempfile
        import threading
        release=threading.Event();ended=threading.Event()
        def late(holder,state,budget):
            release.wait(3)
            state['payments']['cursor']=99999999
            ended.set()
            return {},[],[]
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'state.json';path.write_text(json.dumps({'staking':{'payments':{'cursor':123}}}))
            settings={'workers':{'encoder':False,'renderer':False}}
            running={'/usr/bin/edgelauncher','/usr/bin/anycast','/usr/bin/edgecore'}
            def local(port,method):
                if method=='edgecore.GetPeers': return {'peers':['peer']}
                return {'address':HOLDER,'chain_id':'mainnet'}
            try:
                with patch.object(probe,'_fetch_wallet_chain_info',return_value=({},[])), patch.object(probe,'STAKING_DEADLINE_SECONDS',0.02), patch.object(staking,'collect',side_effect=late):
                    result=probe.observe(settings,running=running,query=local,collect_extended=True,state_path=path)
                self.assertFalse(result['metrics']['receipt_scan_known'])
                # Theta's servers not answering in time is shown on the tiles, not a warning.
                self.assertEqual(result['metrics']['receipt_status'],'lookup failed')
                self.assertIn('no answer within',result['metrics']['receipt_scan_error'])
                self.assertEqual(result['metrics']['receipt_scanned_height'],None)
                self.assertNotIn('no answer',result['metrics'].get('probe_warning',''))
                self.assertEqual(result['metrics']['staking_lookup'][:17],'lookup failed at ')
            finally: release.set()
            self.assertTrue(ended.wait(1))
            self.assertEqual(json.loads(path.read_text())['staking']['payments']['cursor'],123)

    def test_busy_ledger_keeps_local_readiness_and_reports_unknown_payments(self):
        import probe
        import tempfile
        import io
        from contextlib import redirect_stdout
        with tempfile.TemporaryDirectory() as tmp:
            result={'ready':True,'status':'ok','identity':HOLDER,'checks':{},'metrics':{},'events':[]}
            output=io.StringIO()
            with patch.object(probe,'STATE_FILE',Path(tmp)/'state.json'), patch.object(probe.fcntl,'flock',side_effect=BlockingIOError('busy')), patch.object(probe,'observe',return_value=result) as observe, patch.object(probe,'application',return_value={}), patch.object(probe.sys,'argv',['probe.py']), redirect_stdout(output):
                self.assertEqual(probe.main(),0)
            self.assertFalse(observe.call_args.kwargs['collect_extended'])
            data=json.loads(output.getvalue())
            self.assertEqual(data['metrics']['receipt_status'],'Ledger unavailable')
            self.assertIsNone(data['metrics']['staked_tfuelwei'])
            self.assertIn('busy',data['metrics']['probe_warning'])

    def test_readiness_mode_never_collects_or_saves(self):
        import probe
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'state.json';path.write_text('{"marker":true}')
            settings={'workers':{'encoder':False,'renderer':False}}
            running={'/usr/bin/edgelauncher','/usr/bin/anycast','/usr/bin/edgecore'}
            def local(port,method): return {'address':HOLDER,'chain_id':'mainnet'}
            with patch.dict(probe.os.environ, {'NFLEET_PROBE_MODE':'check'}), patch.object(staking,'collect',side_effect=AssertionError('must not scan')):
                probe.observe(settings,running=running,query=local,collect_extended=True,state_path=path)
            self.assertEqual(path.read_text(),'{"marker":true}')

class Theta:
    """Theta's servers as captured: the partner status of 15 Nov (finalized height at a checkpoint
    block), the holder's stake, the network's pending returns, a no-split answer for the block
    asked about and the captured payment block at every checkpoint. Counts every call."""

    def __init__(self):
        self.status = capture('captured-chain-status.json')['result']
        self.b = block()
        self.set_height(int(self.b['height']))
        self.calls = []
        self.down = {}          # method or 'explorer' -> exception it raises
        self.split_answers = [] # answers the next split calls give before the normal one
        self.stake = capture('captured-stake.json')

    def set_height(self, height):
        self.status = dict(self.status, latest_finalized_block_height=str(height),
                           latest_finalized_block_hash='0x' + format(height, '064x'))

    def query(self, method, params):
        self.calls.append(method)
        if method in self.down:
            raise self.down[method]
        if method == 'theta.GetStatus':
            return self.status
        if method == 'theta.GetAllPendingEliteEdgeNodeStakeReturns':
            return capture('captured-pending-returns.json')['result']
        if method == 'theta.GetStakeRewardDistributionByHeight':
            self.asked = params
            if self.split_answers:
                return self.split_answers.pop(0)
            result = capture('captured-reward-split.json')['result']
            result['BlockHashStakeRewardDistributionRuleSetPairs'][0]['BlockHash'] = '0x' + format(int(params['height']), '064x')
            return result
        return at_height(self.b, int(params['height']))

    def fetch(self, holder):
        self.calls.append('explorer')
        if 'explorer' in self.down:
            raise self.down['explorer']
        return self.stake

    def run(self, state, now):
        self.calls = []
        return staking.collect(HOLDER, state, query=self.query, fetch=self.fetch, now=now, uniform=lambda a, b: a)


def forbidden():
    import urllib.error
    return urllib.error.HTTPError(staking.RPC_URL, 403, 'Forbidden', {}, None)


class LookupLedgerTests(unittest.TestCase):
    def test_lookups_are_read_every_ten_to_fifteen_minutes_and_status_every_run(self):
        theta, state = Theta(), {}
        m, _, warnings = theta.run(state, T0)
        self.assertEqual(warnings, [])
        self.assertEqual({'explorer', 'theta.GetAllPendingEliteEdgeNodeStakeReturns', 'theta.GetStakeRewardDistributionByHeight'}
                         - set(theta.calls), set())
        self.assertEqual(m['staking_lookup'], 'read 08:00 UTC')
        self.assertEqual(m['stake_observed_at'], staking.iso(T0))
        for minute in range(1, 10):
            m, _, _ = theta.run(state, T0 + minute * 60)
            # Only the status: the chain watch measures the node against it on every run.
            self.assertEqual(theta.calls, ['theta.GetStatus'], minute)
            self.assertEqual(m['staked_tfuelwei'], 500000000000000000000000)
            self.assertIsNone(m['staked_tfuel_as_of'])
            self.assertEqual(m['theta_finalized_height'], int(theta.b['height']))
        theta.run(state, T0 + 600)
        self.assertIn('explorer', theta.calls)
        self.assertIn('theta.GetAllPendingEliteEdgeNodeStakeReturns', theta.calls)
        self.assertIn('theta.GetStakeRewardDistributionByHeight', theta.calls)
        # The wait is drawn between 10 and 15 minutes, anew after each read.
        draws = []
        staking.collect(HOLDER, {}, query=Theta().query, fetch=Theta().fetch, now=T0,
                        uniform=lambda a, b: draws.append((a, b)) or a)
        self.assertEqual(set(draws), {staking.REFRESH_SECONDS})
        self.assertEqual(staking.REFRESH_SECONDS, (600, 900))

    def test_a_checkpoint_block_is_fetched_only_when_a_new_checkpoint_exists(self):
        theta, state = Theta(), {}
        h = int(theta.b['height'])
        theta.run(state, T0)
        for minute in range(1, 11):
            theta.set_height(h + minute * 9)  # still before the next checkpoint
            theta.run(state, T0 + minute * 60)
            self.assertNotIn('theta.GetBlockByHeight', theta.calls)
        theta.set_height(h + 100)
        m, _, _ = theta.run(state, T0 + 11 * 60)
        self.assertEqual(theta.calls.count('theta.GetBlockByHeight'), 1)
        self.assertEqual(m['receipt_scanned_height'], h + 100)
        self.assertEqual(m['receipt_status'], 'current')

    def test_a_failed_lookup_is_held_on_the_tiles_and_is_no_warning(self):
        theta, state = Theta(), {}
        theta.run(state, T0)
        theta.down = {'explorer': forbidden(), 'theta.GetAllPendingEliteEdgeNodeStakeReturns': OSError('timed out')}
        m, _, warnings = theta.run(state, T0 + 900)
        self.assertEqual(warnings, [])
        # The as_of and held keys keep the names the figures had before 1.5.0.
        self.assertEqual(m['staked_tfuelwei'], 500000000000000000000000)
        self.assertEqual(m['staked_tfuel_as_of'], '2026-11-16T08:00:00Z')
        self.assertEqual(m['staked_tfuel_held'], 'missing')
        self.assertEqual(m['withdrawn_tfuelwei'], 0)
        self.assertEqual(m['withdrawn_tfuel_as_of'], '2026-11-16T08:00:00Z')
        self.assertIsNone(m['reward_split_percent_as_of'])  # read again in this run
        self.assertEqual(m['staking_lookup'], 'lookup failed at 08:15 UTC: stake (HTTP Error 403: Forbidden); '
                                              'pending returns (timed out); figures as of 08:00 UTC')
        self.assertTrue(m['stake_known'])
        self.assertTrue(m['receipt_scan_known'])
        # Tried again after the shorter wait, not on every run.
        theta.run(state, T0 + 960)
        self.assertNotIn('explorer', theta.calls)
        theta.down = {}
        m, _, _ = theta.run(state, T0 + 900 + staking.RETRY_SECONDS[0])
        self.assertIn('explorer', theta.calls)
        self.assertIsNone(m['staked_tfuel_as_of'])
        self.assertEqual(m['staked_tfuel_held'], '')
        self.assertEqual(m['staking_lookup'], 'read 08:15 UTC')

    def test_a_lookup_never_read_sends_no_figure_and_says_so(self):
        theta = Theta()
        theta.down = {'explorer': OSError('<urlopen error _ssl.c:983: The handshake operation timed out>')}
        m, _, warnings = theta.run({}, T0)
        self.assertEqual(warnings, [])
        self.assertIsNone(m['staked_tfuelwei'])
        self.assertIsNone(m['staked_tfuel_as_of'])
        self.assertEqual(m['staked_tfuel_held'], 'missing')
        self.assertEqual(m['staking_status'], 'Unknown')
        self.assertIn('stake (<urlopen error', m['staking_lookup'])

    def test_an_unrecognized_answer_is_a_warning_on_every_run_until_read(self):
        theta, state = Theta(), {}
        theta.run(state, T0)
        theta.stake = {'type': 'stake', 'body': {'holderRecords': 'not a list'}}
        for now in (T0 + 900, T0 + 960, T0 + 1020):
            m, _, warnings = theta.run(state, now)
            self.assertEqual(warnings, ['Stake: unrecognized answer, held from 08:00 UTC: Unrecognized Explorer stake response'])
            self.assertEqual(m['staked_tfuelwei'], 500000000000000000000000)
            self.assertEqual(m['staked_tfuel_as_of'], '2026-11-16T08:00:00Z')
        theta.stake = capture('captured-stake.json')
        _, _, warnings = theta.run(state, T0 + 900 + staking.RETRY_SECONDS[0])
        self.assertEqual(warnings, [])

    def test_the_split_is_verified_against_the_block_asked_about_and_asked_again_once(self):
        theta, state = Theta(), {}
        h = int(theta.b['height'])
        asked = '0x' + format(h, '064x')
        other = {'BlockHash': '0x' + 'cd' * 32, 'StakeRewardDistributionRuleSet': [None]}
        # A server that does not hold the block yet answers no pair; the second answer counts.
        theta.split_answers = [{'BlockHashStakeRewardDistributionRuleSetPairs': []}]
        m, _, warnings = theta.run(state, T0)
        self.assertEqual(theta.calls.count('theta.GetStakeRewardDistributionByHeight'), 2)
        self.assertEqual(theta.asked, {'height': str(h), 'address': HOLDER})
        self.assertTrue(m['reward_split_known'])
        self.assertEqual(warnings, [])
        # Two blocks at that height: the pair of the block asked about is the split.
        theta.split_answers = [{'BlockHashStakeRewardDistributionRuleSetPairs': [
            other, {'BlockHash': asked, 'StakeRewardDistributionRuleSet': [
                {'StakeHolder': HOLDER, 'Beneficiary': OTHER, 'SplitBasisPoint': '500'}]}]}]
        m, _, _ = theta.run(state, T0 + 600)
        self.assertEqual(m['reward_split_basis_points'], 500)
        self.assertEqual(m['reward_split_beneficiary'], OTHER)
        # Twice for another block: a failed lookup, the last split held, no warning.
        theta.split_answers = [{'BlockHashStakeRewardDistributionRuleSetPairs': [other]}] * 2
        m, _, warnings = theta.run(state, T0 + 1200)
        self.assertEqual(warnings, [])
        self.assertEqual(m['reward_split_basis_points'], 500)
        self.assertEqual(m['reward_split_percent_as_of'], staking.iso(T0 + 600))
        self.assertIn('reward split (Theta answered the reward split for another block', m['staking_lookup'])

    def test_a_node_without_stake_stays_quiet_when_a_lookup_fails(self):
        # edgenode-0020, 15 Nov 2026 23:49 UTC (1.3.2): no stake, and "Reward split did not match
        # finalized block" turned the app WARNING for that minute.
        theta, state = Theta(), {}
        theta.stake = {'type': 'stake', 'body': {'holderRecords': [], 'sourceRecords': []}}
        m, _, _ = theta.run(state, T0)
        self.assertEqual((m['staking_status'], m['receipt_status']), ('No active stake', 'No staking wallets'))
        other = {'BlockHashStakeRewardDistributionRuleSetPairs': [{'BlockHash': '0x' + 'cd' * 32, 'StakeRewardDistributionRuleSet': [None]}]}
        theta.split_answers = [other, other]
        theta.down = {'explorer': OSError('The read operation timed out')}
        m, _, warnings = theta.run(state, T0 + 900)
        self.assertEqual(warnings, [])
        self.assertEqual((m['staking_status'], m['receipt_status'], m['staked_tfuelwei']), ('No active stake', 'No staking wallets', 0))

    def test_no_status_keeps_the_ledgers_payments_and_is_no_warning(self):
        theta, state = Theta(), {}
        first, _, _ = theta.run(state, T0)
        theta.down = {'theta.GetStatus': forbidden()}
        m, events, warnings = theta.run(state, T0 + 900)
        self.assertEqual(warnings, [])
        self.assertEqual(events, [])
        self.assertIsNone(m['theta_finalized_height'])
        self.assertEqual(m['receipt_status'], 'lookup failed')
        self.assertFalse(m['receipt_scan_known'])
        self.assertEqual(m['receipt_scanned_height'], first['receipt_scanned_height'])
        self.assertEqual(m['wallet_receipts_tfuelwei_total'], first['wallet_receipts_tfuelwei_total'])
        self.assertIn('reward split (theta.GetStatus: HTTP Error 403: Forbidden)', m['staking_lookup'])
        self.assertNotIn('theta.GetStakeRewardDistributionByHeight', theta.calls)

    def test_held_figures_of_a_run_that_timed_out_leave_the_ledger(self):
        theta, state = Theta(), {}
        theta.run(state, T0)
        saved = copy.deepcopy(state)
        m, warnings = staking.held(state, T0 + 60, 'no answer within 8 s')
        self.assertEqual(warnings, [])
        self.assertEqual(state, saved)
        self.assertEqual(m['staked_tfuelwei'], 500000000000000000000000)
        self.assertEqual(m['staked_tfuel_as_of'], '2026-11-16T08:00:00Z')
        self.assertEqual(m['receipt_status'], 'lookup failed')
        self.assertEqual(m['staking_lookup'], 'lookup failed at 08:01 UTC: stake, pending returns, reward split '
                                              '(no answer within 8 s); figures as of 08:00 UTC')
        self.assertEqual(set(m), set(staking.EMPTY))

    def test_a_refusal_or_an_error_page_is_a_failed_lookup_a_new_shape_a_warning(self):
        with patch.object(staking, 'read_json', return_value={'jsonrpc': '2.0', 'id': 1, 'error': {'code': -32000, 'message': 'busy'}}):
            with self.assertRaises(staking.Retry):
                staking.call('theta.GetStatus', {})
        with patch.object(staking, 'read_json', side_effect=json.JSONDecodeError('Expecting value', '<html>', 0)):
            try:
                staking.call('theta.GetStatus', {})
            except Exception as exc:
                self.assertFalse(staking.unrecognized(exc))
        with patch.object(staking, 'read_json', return_value={'jsonrpc': '2.0', 'id': 1, 'result': None}):
            try:
                staking.call('theta.GetStatus', {})
            except Exception as exc:
                self.assertTrue(staking.unrecognized(exc))
        self.assertFalse(staking.unrecognized(forbidden()))
        self.assertTrue(staking.unrecognized(KeyError('height')))

    def test_a_refused_theta_leaves_a_healthy_node_healthy(self):
        import probe
        import tempfile
        theta = Theta()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'state.json'
            settings = {'workers': {'encoder': False, 'renderer': False}}
            running = {'/usr/bin/edgelauncher', '/usr/bin/anycast', '/usr/bin/edgecore'}
            def local(port, method):
                if method == 'edgecore.GetPeers': return {'peers': ['peer']}
                return {'address': HOLDER, 'chain_id': 'mainnet', 'current_height': theta.status['latest_finalized_block_height']}
            collect = staking.collect
            def offline(holder, state, budget):
                return collect(holder, state, budget, query=theta.query, fetch=theta.fetch)
            with patch.object(probe, '_fetch_wallet_chain_info', return_value=({}, [])), \
                    patch.object(staking, 'collect', offline):
                first = probe.observe(settings, running=running, query=local, collect_extended=True, state_path=path)
                self.assertNotIn('probe_warning', first['metrics'])
                theta.down = {'explorer': forbidden(), 'theta.GetAllPendingEliteEdgeNodeStakeReturns': forbidden(),
                              'theta.GetStakeRewardDistributionByHeight': forbidden()}
                ledger = json.loads(path.read_text())
                for entry in ledger['staking']['lookups'].values():
                    entry['next_at'] = 0  # every lookup due in the next run
                path.write_text(json.dumps(ledger))
                second = probe.observe(settings, running=running, query=local, collect_extended=True, state_path=path)
        self.assertEqual((second['status'], second['ready']), ('ok', True))
        self.assertNotIn('probe_warning', second['metrics'])
        self.assertEqual(second['metrics']['staked_tfuelwei'], 500000000000000000000000)
        self.assertIsNotNone(second['metrics']['staked_tfuel_as_of'])
        self.assertIn('lookup failed', second['metrics']['staking_lookup'])

    def test_a_ledger_entry_that_cannot_be_read_is_read_again(self):
        theta, state = Theta(), {}
        theta.run(state, T0)
        state['lookups']['pending']['figures']['pending_returns'] = [{'Stake': {'source': 'bogus'}}]
        state['lookups']['stake']['next_at'] = 'soon'
        state['lookups']['split'].update(failed_at='yesterday', error=7)
        m, _, warnings = theta.run(state, T0 + 60)
        self.assertIn('explorer', theta.calls)
        self.assertEqual(warnings, [])
        self.assertIsNone(m['withdrawn_tfuelwei'])
        theta.run(state, T0 + 120)
        self.assertIn('theta.GetAllPendingEliteEdgeNodeStakeReturns', theta.calls)



def ledger_of_1_4_5(state):
    """A staking ledger this version wrote, as edgenode 1.4.5 kept the same reads: the stake and
    the pending returns in wei as text beside the TFUEL it sent (a float), the split in percent,
    and a credit's amount as TFUEL text. Nothing else of the ledger differed."""
    old = copy.deepcopy(state)
    stake = old['lookups']['stake']['figures']
    wei = stake.pop('staked_tfuelwei')
    stake.update(staked_tfuel=float(staking.decimal_token(wei)), active_stake_wei=str(wei))
    pending = old['lookups']['pending']['figures']
    wei = pending.pop('withdrawn_tfuelwei')
    pending.update(withdrawn_stake_wei=str(wei), withdrawn_tfuel=float(staking.decimal_token(wei)))
    split = old['lookups']['split']['figures']
    split['reward_split_percent'] = split.pop('reward_split_basis_points') / 100
    for event in old['payments']['recent']:
        if event['type'] == 'staking_wallet_receipt':
            fields = event['fields']
            amount = fields.pop('payment_tfuelwei')
            event['fields'] = dict({'payment_tfuel': staking.decimal_token(amount)}, **fields)
    return old


class OlderLedgerTests(unittest.TestCase):
    """The first run of edgenode 1.5.0 on a ledger edgenode 1.4.5 wrote: the figures it holds are
    sent under this version's names with exact values, and a credit it kept for replay is sent in
    this version's shape. What cannot be brought forward is read again, never guessed."""

    # The lookups' figures as the live collector of 1.3.0 sent them (captured-probe-1.3-staking.json).
    CAPTURED = json.loads((FIXTURES / 'captured-probe-1.3-staking.json').read_text())

    def test_the_captured_figures_of_an_older_version_are_given_this_versions_names(self):
        m = self.CAPTURED['metrics']
        stake = staking.figures_now('stake', {k: m[k] for k in (
            'stake_known', 'eenp_staked', 'staking_status', 'staked_tfuel', 'active_stake_wei', 'stake_records',
            'stake_sources', 'stake_observed_at')})
        self.assertEqual(stake['staked_tfuelwei'], 500000000000000000000000)
        self.assertIs(type(stake['staked_tfuelwei']), int)
        self.assertFalse({'staked_tfuel', 'active_stake_wei'} & set(stake))
        self.assertEqual({k: stake[k] for k in ('staking_status', 'stake_records', 'stake_sources', 'stake_observed_at')},
                         {k: m[k] for k in ('staking_status', 'stake_records', 'stake_sources', 'stake_observed_at')})
        pending = staking.figures_now('pending', {k: m[k] for k in (
            'withdrawals_known', 'withdrawn_stake_wei', 'withdrawn_tfuel', 'withdrawal_count', 'next_return_height',
            'pending_returns', 'withdrawal_sources')})
        self.assertEqual((pending['withdrawn_tfuelwei'], pending['withdrawal_count']), (0, 0))
        self.assertFalse({'withdrawn_tfuel', 'withdrawn_stake_wei'} & set(pending))
        split = staking.figures_now('split', {k: m[k] for k in (
            'reward_split_known', 'reward_split_percent', 'reward_split_beneficiary', 'reward_split_native')})
        self.assertEqual(split, {'reward_split_known': True, 'reward_split_basis_points': 0,
                                 'reward_split_beneficiary': None, 'reward_split_native': m['reward_split_native']})

    def test_the_wei_is_taken_as_the_ledger_has_it_not_from_the_rounded_tfuel(self):
        # 123.000000000000000001 TFUEL is 123.0 as the float 1.4.5 sent; the wei beside it is exact.
        got = staking.figures_now('stake', {'staked_tfuel': 123.0, 'active_stake_wei': '123000000000000000001'})
        self.assertEqual(got, {'staked_tfuelwei': 123000000000000000001})
        got = staking.figures_now('pending', {'withdrawn_tfuel': 0.3, 'withdrawn_stake_wei': '300000000000000001', 'withdrawal_count': 1})
        self.assertEqual(got, {'withdrawn_tfuelwei': 300000000000000001, 'withdrawal_count': 1})
        # The percent was SplitBasisPoint / 100: every whole number of basis points comes back.
        for basis in (0, 1, 7, 29, 57, 115, 300, 333, 999, 1000):
            self.assertEqual(staking.figures_now('split', {'reward_split_percent': basis / 100})['reward_split_basis_points'], basis)
            self.assertIs(type(staking.figures_now('split', {'reward_split_percent': basis / 100})['reward_split_basis_points']), int)

    def test_figures_of_this_version_are_left_as_they_are(self):
        for name, figures in (('stake', {'staked_tfuelwei': 5, 'stake_wallets': [WALLET]}),
                              ('pending', {'withdrawn_tfuelwei': 0}),
                              ('split', {'reward_split_basis_points': 1000, 'reward_split_beneficiary': OTHER})):
            given = copy.deepcopy(figures)
            self.assertEqual(staking.figures_now(name, figures), given)
            self.assertEqual(figures, given)
            self.assertIsNot(staking.figures_now(name, figures), figures)

    def test_figures_that_cannot_be_brought_forward_raise(self):
        for name, figures in (('stake', {'staked_tfuel': 500000.0}),                       # no wei beside it
                              ('stake', {'staked_tfuel': 1.5, 'active_stake_wei': 1.5e18}),  # not a whole number of wei
                              ('stake', {'staked_tfuel': 1.5, 'active_stake_wei': '-1'}),
                              ('pending', {'withdrawn_tfuel': 0.0}),
                              ('pending', {'withdrawn_tfuel': 0.0, 'withdrawn_stake_wei': None}),
                              ('split', {}),
                              ('split', {'reward_split_percent': '10'}),
                              ('split', {'reward_split_percent': True}),
                              ('split', {'reward_split_percent': 10.5}),   # over Theta's limit of 10 %
                              ('split', {'reward_split_percent': -1})):
            with self.subTest(name=name, figures=figures), self.assertRaises((KeyError, TypeError, ValueError)):
                staking.figures_now(name, figures)

    def test_the_first_run_on_a_ledger_of_1_4_5_sends_its_figures_under_the_new_names(self):
        theta, state = Theta(), {}
        first, _, _ = theta.run(state, T0)
        old = ledger_of_1_4_5(state)
        self.assertEqual(old['lookups']['stake']['figures']['staked_tfuel'], 500000.0)
        self.assertNotIn('staked_tfuelwei', old['lookups']['stake']['figures'])
        # A minute on no lookup is due: every figure is the ledger's.
        m, _, warnings = theta.run(old, T0 + 60)
        self.assertEqual(theta.calls, ['theta.GetStatus'])
        self.assertEqual(warnings, [])
        self.assertEqual((m['staked_tfuelwei'], m['withdrawn_tfuelwei'], m['reward_split_basis_points']),
                         (500000000000000000000000, 0, 0))
        for stem in ('staked_tfuel', 'withdrawn_tfuel', 'reward_split_percent'):
            self.assertEqual((m[stem + '_as_of'], m[stem + '_held']), (None, ''), stem)
        self.assertEqual(m['staking_lookup'], 'read 08:00 UTC')
        self.assertEqual(m['staking_wallets_watched'][WALLET]['stake_tfuelwei'], '500000000000000000000000')
        # No key of 1.4.5 is sent, and every key is one a run on a ledger of this version sends.
        self.assertEqual(set(m), set(first))
        self.assertFalse({'staked_tfuel', 'active_stake_wei', 'withdrawn_tfuel', 'withdrawn_stake_wei', 'reward_split_percent',
                          'wallet_receipts_wei_total', 'wallet_receipts_tfuel_total', 'receipt_coverage', 'staking_wallets'} & set(m))
        # The ledger is now this version's: the lookups it holds are as a run of 1.5.0 left them.
        self.assertEqual(old['lookups'], state['lookups'])
        # A run whose lookups gave no result sends the same figures, held.
        held, _ = staking.held(ledger_of_1_4_5(state), T0 + 60, 'no answer within 8 s')
        self.assertEqual((held['staked_tfuelwei'], held['staked_tfuel_as_of'], held['staked_tfuel_held']),
                         (500000000000000000000000, '2026-11-16T08:00:00Z', 'missing'))
        self.assertEqual(set(held), set(staking.EMPTY))

    def test_a_ledger_figure_that_cannot_be_brought_forward_is_dropped_and_read_again(self):
        theta, state = Theta(), {}
        theta.run(state, T0)
        old = ledger_of_1_4_5(state)
        del old['lookups']['stake']['figures']['active_stake_wei']      # the TFUEL float alone is not exact
        old['lookups']['split']['figures']['reward_split_percent'] = 'ten'
        m, _, warnings = theta.run(old, T0 + 60)
        self.assertEqual(warnings, [])
        # Both are read in this run, not waited for until their next time; the pending returns stand.
        self.assertEqual(theta.calls.count('explorer'), 1)
        self.assertEqual(theta.calls.count('theta.GetStakeRewardDistributionByHeight'), 1)
        self.assertNotIn('theta.GetAllPendingEliteEdgeNodeStakeReturns', theta.calls)
        self.assertEqual((m['staked_tfuelwei'], m['reward_split_basis_points'], m['withdrawn_tfuelwei']), (500000000000000000000000, 0, 0))
        self.assertEqual(old['lookups']['stake']['read_at'], T0 + 60)
        self.assertEqual(old['lookups']['pending']['read_at'], T0)
        # While Theta gives no answer, the figure that could not be brought forward is unknown, never 0.
        old = ledger_of_1_4_5(state)
        del old['lookups']['stake']['figures']['active_stake_wei']
        theta.down = {'explorer': OSError('timed out')}
        m, _, warnings = theta.run(old, T0 + 60)
        self.assertEqual(warnings, [])
        self.assertEqual((m['staked_tfuelwei'], m['staked_tfuel_as_of'], m['staked_tfuel_held'], m['staking_status']),
                         (None, None, 'missing', 'Unknown'))

    def test_a_credit_recorded_by_1_4_5_is_replayed_with_the_outputs_own_wei(self):
        # The six credits edgenode-0001 recorded on 15 Nov 2026, as 1.3.0 sent and kept them.
        for old in self.CAPTURED['events']:
            kept = copy.deepcopy(old)
            now = staking.receipt_now(old)
            self.assertEqual(old, kept)  # the ledger's entry is left as it is
            self.assertEqual(now['fields']['payment_tfuelwei'], old['native']['output']['coins']['tfuelwei'])
            self.assertEqual(staking.decimal_token(now['fields']['payment_tfuelwei']), old['fields']['payment_tfuel'])
            self.assertEqual(list(now['fields']), ['payment_tfuelwei', 'payment_scope', 'payment_tx', 'payment_wallet'])
            self.assertEqual(now['id'], old['job_id'])
            self.assertEqual({k: v for k, v in now.items() if k not in ('fields', 'id')},
                             {k: v for k, v in old.items() if k not in ('fields', 'job_id')})
            self.assertEqual({k: v for k, v in now['fields'].items() if k != 'payment_tfuelwei'},
                             {k: v for k, v in old['fields'].items() if k != 'payment_tfuel'})
        self.assertEqual(sum(int(staking.receipt_now(e)['fields']['payment_tfuelwei']) for e in self.CAPTURED['events']),
                         int(self.CAPTURED['metrics']['wallet_receipts_wei_total']))

    def test_a_credit_of_this_version_and_another_event_are_replayed_as_they_are(self):
        with gzip.open(FIXTURES / 'captured-wallet-payment.json.gz', 'rt') as f:
            credit, = staking.wallet_receipts(json.load(f)['response']['result'], {WALLET})
        self.assertIs(staking.receipt_now(credit), credit)
        _, vote = staking.checkpoint_vote(vote_block(), NODE_0003)
        self.assertIs(staking.receipt_now(vote), vote)

    def test_a_credit_whose_record_has_no_amount_is_not_replayed(self):
        for change in (lambda e: e['native'].pop('output'), lambda e: e['native']['output'].update(coins=None),
                       lambda e: e['native']['output']['coins'].update(tfuelwei='11.14'),
                       lambda e: e['native']['output']['coins'].update(tfuelwei=None), lambda e: e.pop('native')):
            old = copy.deepcopy(self.CAPTURED['events'][0])
            change(old)
            self.assertIsNone(staking.receipt_now(old))

    def test_a_scan_replays_the_credits_of_1_4_5_in_this_versions_shape_and_counts_them_once(self):
        b = block(); height = int(b['height'])
        wallet = next(t for t in b['transactions'] if t['type'] == 0)['raw']['outputs'][0]['address'].lower()
        def call(method, params):
            return at_height(b, int(params['height']))
        state = {}
        figures, events = staking.scan_receipts(call, state, height, 0, {wallet}, True, event_budget=20)
        self.assertEqual(len(events), 8)
        old = {'payments': ledger_of_1_4_5({'lookups': {n: {'figures': dict(f)} for n, f in (
            ('stake', {'staked_tfuelwei': 0}), ('pending', {'withdrawn_tfuelwei': 0}), ('split', {'reward_split_basis_points': 0}))},
            'payments': state['payments']})['payments']}
        self.assertTrue(all('payment_tfuel' in e['fields'] and 'payment_tfuelwei' not in e['fields'] for e in old['payments']['recent']))
        kept = copy.deepcopy(old)
        again, replay = staking.scan_receipts(call, old, height, 0, {wallet}, True, event_budget=20)
        # The same events as a ledger of this version replays, to the letter.
        self.assertEqual(replay, events)
        self.assertEqual((again['wallet_receipts_tfuelwei_total'], again['wallet_receipts_total']),
                         (figures['wallet_receipts_tfuelwei_total'], figures['wallet_receipts_total']))
        self.assertEqual(old, kept)  # nothing new was scanned: the ledger keeps its record as it was
        # One whose record lost its amount is left out of the replay and stays in the ledger.
        del old['payments']['recent'][0]['native']['output']
        _, replay = staking.scan_receipts(call, old, height, 0, {wallet}, True, event_budget=20)
        self.assertEqual([e['id'] for e in replay], [e['id'] for e in events[1:]])
        self.assertEqual(len(old['payments']['recent']), 8)
        # The next checkpoint's credit is new and is counted once beside them.
        more, replay = staking.scan_receipts(call, kept, height + 100, 0, {wallet}, True, event_budget=20)
        self.assertEqual(more['wallet_receipts_total'], 9)
        self.assertEqual(len({e['id'] for e in replay}), 9)
        self.assertTrue(all('payment_tfuelwei' in e['fields'] and 'payment_tfuel' not in e['fields'] for e in replay))


# Checkpoint 30705201 as Theta sent it on 15 Nov 2026, trimmed (fixtures/README.md). Two nodes of the
# fleet voted; the shared staking wallet's coinbase credit is one sum for both.
NODE_0003 = '0x3333333333333333333333333333333333333333'
NODE_0008 = '0x4444444444444444444444444444444444444444'


def vote_block():
    return json.loads((FIXTURES / 'captured-checkpoint-votes.json').read_text())['response']['result']


def voting(source, height, voters):
    """The captured checkpoint moved to height (at_height), with Addresses as captured plus the
    holders in voters and minus the fleet nodes not in it: a synthetic variant."""
    result = at_height(source, height)
    votes = result['elite_edge_node_votes']
    kept = [(a, m) for a, m in zip(votes['Addresses'], votes['Multiplies'])
            if a.lower() not in (NODE_0003, NODE_0008, HOLDER) or a.lower() in voters]
    kept += [(v, 7) for v in voters if v not in {a.lower() for a, _ in kept}]
    votes['Addresses'], votes['Multiplies'] = [a for a, _ in kept], [m for _, m in kept]
    return result


class CheckpointVoteTests(unittest.TestCase):
    def test_the_captured_checkpoint_lists_the_nodes_that_voted_with_native_fields(self):
        b = vote_block()
        self.assertEqual(b['height'], '30705201')
        record, event = staking.checkpoint_vote(b, NODE_0003)
        self.assertEqual(record, {'height': '30705201', 'timestamp': '1794776671', 'hash': b['hash'],
                                  'votes_block': b['elite_edge_node_votes']['Block'], 'voters': 616, 'voted': True})
        self.assertEqual(event['type'], 'checkpoint_vote')
        self.assertEqual(event['id'], 'checkpoint_vote:30705201:' + NODE_0003)
        self.assertEqual(event['occurred_at'], '2026-11-15T21:04:31Z')
        native = event['native']['elite_edge_node_votes']
        self.assertEqual((native['index'], native['Multiply'], native['addresses']), ('275', 74, '616'))
        self.assertEqual(native['Address'], b['elite_edge_node_votes']['Addresses'][275])
        self.assertEqual(native['Signature'], {})
        self.assertEqual(event['native']['block_hash'], b['hash'])
        self.assertEqual(event['fields'], {'vote_height': '30705201', 'vote_voters': '616'})
        # No figure of the event is an amount: nfleet reads a positive top-level number as one.
        self.assertFalse(any(isinstance(v, (int, float)) and not isinstance(v, bool) for v in event.values()))
        self.assertNotIn('reward_tfuel', json.dumps(event))
        self.assertTrue(staking.checkpoint_vote(b, NODE_0008)[0]['voted'])
        record, event = staking.checkpoint_vote(b, HOLDER)
        self.assertFalse(record['voted'])
        self.assertIsNone(event)
        # The wallet's credit in the same block is one sum for both nodes: 2 x about 5.81 TFUEL.
        receipt, = staking.wallet_receipts(b, {WALLET})
        self.assertEqual(receipt['fields']['payment_tfuelwei'], '11620795107033639154')

    def test_a_vote_list_in_an_unknown_shape_is_an_error_never_no_vote(self):
        for change in (lambda v: [], lambda v: 'null', lambda v: dict(v, Addresses=None), lambda v: dict(v, Multiplies=v['Multiplies'][1:]),
                       lambda v: dict(v, Block='0x12'), lambda v: dict(v, Addresses=['node'] + v['Addresses'][1:]),
                       lambda v: dict(v, Multiplies=['x'] + v['Multiplies'][1:])):
            b = vote_block()
            b['elite_edge_node_votes'] = change(b['elite_edge_node_votes'])
            with self.assertRaises((ValueError, KeyError, TypeError)):
                staking.checkpoint_vote(b, NODE_0003)

    def scan(self, state, heights, voters, staked=True, holder=NODE_0003, change=None):
        """Scan up to each height in heights; voters(height) is the set of holders that voted."""
        source, events = vote_block(), []
        def query(method, params):
            h = int(params['height'])
            result = voting(source, h, voters(h))
            if change:
                change(h, result)
            return result
        for h in heights:
            m, e = staking.scan_receipts(query, state, h + 50, 0, {WALLET}, True, 40, holder=holder, staked=staked)
            events.extend(e)
        return m, events

    def test_the_scan_counts_votes_keeps_the_last_and_counts_payments_alone(self):
        h, state = 30705201, {}
        m, events = self.scan(state, [h + 700, h + 1500], lambda x: {NODE_0003} if x in (h + 300, h + 1100) else set())
        votes = state['payments']['votes']
        self.assertEqual(votes['count'], 2)
        self.assertEqual(votes['last']['height'], str(h + 1100))
        self.assertEqual(len(votes['checkpoints']), 16)
        self.assertEqual([c['voted'] for c in votes['checkpoints']].count(True), 2)
        # The second run replays the first vote too: nfleet keeps one event per id.
        self.assertEqual({e['id'] for e in events if e['type'] == 'checkpoint_vote'},
                         {'checkpoint_vote:%d:%s' % (x, NODE_0003) for x in (h + 300, h + 1100)})
        # Payments count only receipts: 16 checkpoints, one credit each.
        self.assertEqual(state['payments']['count'], 16)
        self.assertEqual(m['wallet_receipts_total'], 16)
        # A run over the same checkpoints replays and counts nothing twice.
        saved = copy.deepcopy(state)
        self.scan(state, [h + 1500], lambda x: {NODE_0003})
        self.assertEqual(state, saved)
        now = int(votes['checkpoints'][-1]['timestamp'])
        figures, warnings = staking.vote_figures(state['payments'], True, now)
        self.assertEqual(warnings, [])
        self.assertEqual(figures['checkpoint_votes_total'], 2)
        self.assertEqual(figures['checkpoint_votes_24h'], 2)
        self.assertEqual(figures['checkpoints_scanned_24h'], 16)
        self.assertEqual(figures['last_checkpoint_vote_height'], h + 1100)
        self.assertEqual(figures['last_checkpoint_vote_at'], staking.iso(1794776671 + 1100 * 6))
        self.assertEqual(figures['last_checkpoint_vote'], '2026-11-15 22:54 UTC (block 30,706,301)')
        # 24 hours on, the votes have left the window; the counter has not.
        figures, _ = staking.vote_figures(state['payments'], True, now + 86400)
        self.assertEqual((figures['checkpoint_votes_24h'], figures['checkpoints_scanned_24h']), (None, 0))
        self.assertEqual(figures['checkpoint_votes_total'], 2)

    def test_twelve_hours_of_checkpoints_without_a_vote_is_a_warning_with_its_reason(self):
        h, state = 30705201, {}
        # A checkpoint every 600 s here (at_height: 6 s a block): 12 hours are 72 checkpoints.
        heights = [h + 700 + 800 * i for i in range(10)]
        self.scan(state, heights[:1], lambda x: {NODE_0003} if x == h else set())
        last = int(state['payments']['votes']['last']['timestamp'])
        for through in heights[1:]:
            self.scan(state, [through], lambda x: set())
            cps = state['payments']['votes']['checkpoints']
            silence = int(cps[-1]['timestamp']) - last
            figures, warnings = staking.vote_figures(state['payments'], True, int(cps[-1]['timestamp']))
            self.assertEqual(bool(warnings), silence >= staking.VOTE_SILENCE_SECONDS, silence)
        self.assertEqual(warnings, ['No checkpoint vote for 13 h 10 min (79 checkpoints since 2026-11-15 21:04 UTC, '
                                    'the last vote at block 30,705,201): a staked Elite Edge Node that does not vote is not paid'])
        self.assertEqual(figures['checkpoint_votes_24h'], 1)
        self.assertEqual(figures['last_checkpoint_vote'], '2026-11-15 21:04 UTC (block 30,705,201)')
        # A node without stake is not watched: no warning, every figure not applicable.
        figures, warnings = staking.vote_figures(state['payments'], False, int(cps[-1]['timestamp']))
        self.assertEqual(warnings, [])
        self.assertEqual(figures, dict(staking.VOTE_EMPTY, last_checkpoint_vote='not applicable (no active stake)'))
        figures, warnings = staking.vote_figures(state['payments'], None, int(cps[-1]['timestamp']))
        self.assertEqual((figures['checkpoint_votes_24h'], figures['last_checkpoint_vote'], warnings),
                         (None, 'unknown (stake not read)', []))
        # The next vote ends the warning.
        self.scan(state, [heights[-1] + 100], lambda x: {NODE_0003})
        self.assertEqual(staking.vote_figures(state['payments'], True, int(cps[-1]['timestamp']) + 600)[1], [])

    def test_the_watch_begins_with_the_stake_and_again_after_a_gap(self):
        h, state = 30705201, {}
        heights = [h + 700 + 800 * i for i in range(20)]
        # Unstaked: checkpoints are recorded, nothing is watched.
        self.scan(state, heights[:5], lambda x: set(), staked=False)
        self.assertIsNone(state['payments']['votes']['since'])
        self.assertEqual(staking.vote_figures(state['payments'], True, int(staking.uint(state['payments']['votes']['checkpoints'][-1]['timestamp'])))[1], [])
        # Staked from the next checkpoint: 12 hours later without a vote, the warning.
        self.scan(state, heights[5:], lambda x: set(), staked=True)
        votes = state['payments']['votes']
        self.assertEqual(votes['since']['height'], str(heights[4] + 100))
        figures, warnings = staking.vote_figures(state['payments'], True, int(votes['checkpoints'][-1]['timestamp']))
        self.assertIn('no vote since the watch began', warnings[0])
        self.assertTrue(figures['last_checkpoint_vote'].startswith('none in 119 checkpoints since '))
        self.assertEqual(figures['checkpoint_votes_24h'], 0)
        # A history gap: the checkpoints not scanned may hold votes, so the watch begins anew.
        source = vote_block()
        far = heights[-1] + 50000
        staking.scan_receipts(lambda m, p: voting(source, int(p['height']), set()), state, far, far - 1000,
                              {WALLET}, True, 40, holder=NODE_0003, staked=True)
        self.assertTrue(state['payments']['gaps'])
        votes = state['payments']['votes']
        self.assertEqual(staking.vote_figures(state['payments'], True, int(votes['checkpoints'][-1]['timestamp']))[1], [])
        self.assertGreater(int(votes['since']['height']), heights[-1])

    def test_an_unknown_vote_list_keeps_the_scan_going_and_is_a_warning(self):
        h, state = 30705201, {}
        def change(height, result):
            if height == h + 500:
                result['elite_edge_node_votes'] = ['0x00']
        m, events = self.scan(state, [h + 700], lambda x: {NODE_0003} if x == h + 300 else set(), change=change)
        self.assertEqual(m['receipt_scanned_height'], h + 700)
        self.assertEqual(state['payments']['count'], 8)
        unknown, = [c for c in state['payments']['votes']['checkpoints'] if c['voted'] is None]
        self.assertEqual(unknown['height'], str(h + 500))
        now = int(state['payments']['votes']['checkpoints'][-1]['timestamp'])
        figures, warnings = staking.vote_figures(state['payments'], True, now)
        self.assertIsNone(figures['checkpoint_votes_24h'])
        self.assertEqual(figures['checkpoints_scanned_24h'], 8)
        self.assertEqual(warnings, ['Checkpoint votes: unrecognized elite_edge_node_votes at block %d: '
                                    'Unrecognized elite_edge_node_votes: ["0x00"]' % (h + 500)])

    def test_a_checkpoint_without_elite_edge_node_votes_is_no_vote_and_no_warning(self):
        # Block 30746901 as the RPC sent it on 19 Nov 2026: guardian votes, elite_edge_node_votes null.
        captured = json.loads((FIXTURES / 'captured-checkpoint-no-een-votes.json').read_text())['response']['result']
        self.assertIsNone(captured['elite_edge_node_votes'])
        record, event = staking.checkpoint_vote(captured, NODE_0003)
        self.assertEqual(record, {'height': '30746901', 'timestamp': '1795068222', 'hash': captured['hash'],
                                  'votes_block': None, 'voters': 0, 'voted': False})
        self.assertIsNone(event)
        # In a scan it is a checkpoint the node did not vote at: counted, and nothing to warn of.
        h, state = 30705201, {}
        def change(height, result):
            if height == h + 500:
                result['elite_edge_node_votes'] = None
        self.scan(state, [h + 700], lambda x: {NODE_0003} if x != h + 500 else set(), change=change)
        ledger = state['payments']['votes']
        self.assertEqual([c['voted'] for c in ledger['checkpoints']].count(False), 1)
        now = int(ledger['checkpoints'][-1]['timestamp'])
        figures, warnings = staking.vote_figures(state['payments'], True, now)
        self.assertEqual(warnings, [])
        self.assertEqual((figures['checkpoint_votes_24h'], figures['checkpoints_scanned_24h']), (7, 8))
        # null where the block has no guardian votes either, or on a block that is no checkpoint,
        # is still a shape this module does not know.
        for odd in ({**captured, 'guardian_votes': None}, {**captured, 'height': '36746902'}):
            with self.assertRaises(ValueError):
                staking.checkpoint_vote(odd, NODE_0003)

    def test_a_silence_reaches_probe_warning_when_the_collector_answers_and_when_it_is_late(self):
        import probe
        import tempfile
        silence = 'No checkpoint vote for 12 h 0 min (72 checkpoints since 2026-11-15 21:04 UTC, no vote since the watch began): ' \
                  'a staked Elite Edge Node that does not vote is not paid'
        settings = {'workers': {'encoder': False, 'renderer': False}}
        running = {'/usr/bin/edgelauncher', '/usr/bin/anycast', '/usr/bin/edgecore'}
        def local(port, method):
            if method == 'edgecore.GetPeers': return {'peers': ['peer']}
            return {'address': HOLDER, 'chain_id': 'mainnet'}
        figures = dict(staking.EMPTY, theta_finalized_height=1)
        for name, patches in (('collect', {'collect': lambda h, s, b: (figures, [], [silence])}),
                              ('held', {'held': lambda s, n, w: (dict(staking.EMPTY), [silence])})):
            with tempfile.TemporaryDirectory() as tmp, self.subTest(name):
                path = Path(tmp) / 'state.json'
                with patch.object(probe, '_fetch_wallet_chain_info', return_value=({}, [])), \
                        patch.multiple(staking, **patches):
                    if name == 'held':
                        with patch.object(probe, '_within_deadline', return_value={'staking': (False, 'no answer within 8 s')}):
                            result = probe.observe(settings, running=running, query=local, collect_extended=True, state_path=path)
                    else:
                        result = probe.observe(settings, running=running, query=local, collect_extended=True, state_path=path)
                self.assertIn(silence, result['metrics'].get('probe_warning', ''))

    def test_collect_sends_the_vote_figures_and_held_runs_keep_them(self):
        theta, state = Theta(), {}
        source = vote_block()
        h = int(source['height'])
        theta.b = voting(source, h, {HOLDER})
        theta.set_height(h + 50)
        m, events, warnings = theta.run(state, T0)
        self.assertEqual(warnings, [])
        self.assertEqual(m['staking_status'], 'Elite Edge Node')
        self.assertEqual(m['checkpoint_votes_24h'], 8)
        self.assertEqual(m['checkpoints_scanned_24h'], 8)
        self.assertEqual(m['checkpoint_votes_total'], 8)
        self.assertEqual(m['last_checkpoint_vote_height'], h)
        self.assertEqual(len([e for e in events if e['type'] == 'checkpoint_vote']), 8)
        self.assertLessEqual(set(staking.VOTE_EMPTY), set(m))
        held, warnings = staking.held(state, T0 + 60, 'no answer within 8 s')
        self.assertEqual((held['checkpoint_votes_24h'], held['last_checkpoint_vote_height'], warnings), (8, h, []))
        # Not staked: the figures are not applicable and no block brings a vote figure.
        theta, state = Theta(), {}
        theta.stake = {'type': 'stake', 'body': {'holderRecords': [], 'sourceRecords': []}}
        m, _, warnings = theta.run(state, T0)
        self.assertEqual(m['staking_status'], 'No active stake')
        self.assertEqual(m['last_checkpoint_vote'], 'not applicable (no active stake)')
        self.assertIsNone(m['checkpoint_votes_24h'])
        self.assertNotIn('theta.GetBlockByHeight', theta.calls)


# The payment ledger of edgenode-0001 as its probe reported it in receipt_coverage on 19 Nov 2026
# (scan began at checkpoint 36705001, no gap), with the cursor and scan time it reported.
LEDGER_0001 = {'cursor': 36744201, 'start_height': 36705001, 'start_time': '2026-11-15T20:41:32Z',
               'through_time': '2026-11-19T00:45:54Z', 'total_wei': '0', 'count': 0, 'recent': [],
               'gaps': [], 'wallets': {WALLET: {'start_height': 36705001, 'start_time': '2026-11-15T20:41:32Z'}}}


class WalletWatchTests(unittest.TestCase):
    """staking_wallets_watched is the payload nfleet reads the accounts a node watches from, and
    joins across the nodes of one wallet: an object keyed by account, {"<account>": {"since",
    "through", "stake_tfuelwei"}}, the times RFC 3339 and the stake a text of digits in wei."""

    def records(self):
        return capture('captured-stake.json')['body']['holderRecords']

    def test_captured_ledger_and_stake_give_the_wallet_its_coverage_and_stake(self):
        got = staking.wallet_watches(copy.deepcopy(LEDGER_0001), self.records())
        self.assertEqual(got, {WALLET: {'since': '2026-11-15T20:41:32Z', 'through': '2026-11-19T00:45:54Z',
                                        'stake_tfuelwei': '500000000000000000000000'}})
        for entry in got.values():
            self.assertLessEqual(set(entry), {'since', 'through', 'stake_tfuelwei'})
            self.assertRegex(entry['stake_tfuelwei'], r'^[0-9]+$')
        # As the Explorer's record has the amount, digit for digit.
        self.assertEqual(got[WALLET]['stake_tfuelwei'], self.records()[0]['amount'])
        json.dumps(got)  # a payload: an object that goes into the line as it is

    def test_a_withdrawn_stake_is_0_and_an_unread_one_is_left_out(self):
        withdrawn = self.records()
        withdrawn[0]['withdrawn'] = True
        self.assertEqual(staking.wallet_watches(copy.deepcopy(LEDGER_0001), withdrawn)[WALLET]['stake_tfuelwei'], '0')
        unread = staking.wallet_watches(copy.deepcopy(LEDGER_0001), None)[WALLET]
        self.assertEqual(set(unread), {'since', 'through'})
        # A stake from another wallet is not this wallet's.
        other = self.records()
        other[0]['source'] = OTHER
        self.assertEqual(staking.wallet_watches(copy.deepcopy(LEDGER_0001), other)[WALLET]['stake_tfuelwei'], '0')

    def test_a_wallet_not_yet_scanned_is_left_out_and_an_unknown_ledger_is_no_figure(self):
        ledger = copy.deepcopy(LEDGER_0001)
        ledger['wallets'][OTHER] = {'start_height': 36744301, 'start_time': None}
        self.assertEqual(set(staking.wallet_watches(ledger, self.records())), {WALLET})
        self.assertIsNone(staking.wallet_watches(None, self.records()))
        self.assertIsNone(staking.wallet_watches({'wallets': []}, self.records()))
        self.assertIsNone(staking.wallet_watches(dict(LEDGER_0001, gaps=[{'from_height': 'x'}]), self.records()))
        self.assertEqual(staking.wallet_watches(dict(LEDGER_0001, wallets={}), None), {})

    def test_coverage_after_a_gap_begins_at_the_first_checkpoint_scanned_after_it(self):
        b = block(); h = int(b['height'])
        def call(method, params):
            return at_height(b, int(params['height']))
        state = {}
        staking.scan_receipts(call, state, h, 0, {WALLET}, True, event_budget=20)
        first = staking.wallet_watches(state['payments'], None)[WALLET]['since']
        # The partner's snapshot moved past the cursor: the checkpoints between are a gap.
        staking.scan_receipts(call, state, h + 20000, h + 15000, {WALLET}, True, event_budget=20)
        gap = state['payments']['gaps'][-1]
        self.assertEqual(gap['resumed_time'], staking.iso(at_height(b, gap['through_height'] + 100)['timestamp']))
        watch = staking.wallet_watches(state['payments'], None)[WALLET]
        self.assertEqual(watch['since'], gap['resumed_time'])
        self.assertGreater(watch['since'], first)
        self.assertEqual(watch['through'], state['payments']['through_time'])
        # A gap of a ledger from before 1.3.13 has no resume time: since is not known, never guessed.
        del state['payments']['gaps'][-1]['resumed_time']
        self.assertNotIn('since', staking.wallet_watches(state['payments'], None)[WALLET])
        staking.scan_receipts(call, state, h + 20100, h + 15000, {WALLET}, True, event_budget=20)
        self.assertNotIn('resumed_time', state['payments']['gaps'][-1])

    def test_collector_and_held_runs_report_the_figure_from_the_ledger(self):
        theta, state = Theta(), {}
        m, _, _ = theta.run(state, T0)
        watch = m['staking_wallets_watched']
        self.assertEqual(set(watch), {WALLET})
        self.assertEqual(watch[WALLET]['stake_tfuelwei'], '500000000000000000000000')
        self.assertEqual(watch[WALLET]['through'], state['payments']['through_time'])
        held, _ = staking.held(state, T0 + 60, 'deadline')
        self.assertEqual(held['staking_wallets_watched'], m['staking_wallets_watched'])
        self.assertIsNone(staking.held({}, T0, 'deadline')[0]['staking_wallets_watched'])
        self.assertIn('staking_wallets_watched', staking.EMPTY)
        self.assertIsNone(staking.EMPTY['staking_wallets_watched'])
        self.assertNotIn('staking_wallets', m)

    def test_manifest_points_the_account_at_the_figure(self):
        import yaml
        telemetry = yaml.safe_load((FIXTURES.parents[1] / 'manifest.yaml').read_text())['telemetry']
        metrics = {m['name']: m for m in telemetry['metrics']}
        # The figure is a payload keyed by account.
        self.assertEqual(metrics['staking_wallets_watched']['form'], 'payload')
        self.assertNotIn('staking_wallets', metrics)
        account, = telemetry['accounts']
        self.assertEqual((account['id'], account['label'], account['watched']),
                         ('staking_wallet', 'Staking wallet', 'staking_wallets_watched'))
        # A credit to the account is the event, and the event's field payment_wallet names the account.
        self.assertEqual(account['credit'], {'event': 'staking_wallet_receipt', 'account': 'payment_wallet'})
        credit = next(e for e in telemetry['events'] if e['name'] == 'staking_wallet_receipt')
        # One record per credit whichever node reported it: deduplicated by id.
        self.assertIs(credit['deduplicate'], True)
        self.assertEqual(credit['amount'], 'payment_tfuelwei')
        self.assertIn('payment_wallet', [f['name'] for f in credit['fields']])
        # The credits are the account's, shown with it on Earnings: no section lists the event
        # a second time, and no income counts it as the node's.
        self.assertFalse([s['id'] for s in telemetry['view']['sections'] if 'staking_wallet_receipt' in s.get('events', [])])
        self.assertFalse([i['id'] for i in telemetry['income'] if 'staking_wallet_receipt' in (i.get('event'), i.get('paid_by'))])


if __name__ == '__main__': unittest.main()

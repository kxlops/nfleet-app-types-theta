"""Finalized Guardian evidence and staking-wallet receipts, never inferred earnings.

Amounts stay in wei, as Theta reports them: a metric is the whole number, an event's amount the
text of digits the block has. Nothing here divides by 10^18; the manifest's scale does.
"""
import copy
from datetime import datetime, timezone
import json
import re

MAX_WALLETS = 8
SCAN_BATCH = 8


def uint(value):
    if isinstance(value, bool) or not re.fullmatch(r'[0-9]+', str(value)):
        raise ValueError('Unrecognized unsigned integer: ' + str(value)[:80])
    return int(value)


def address(value):
    if not isinstance(value, str) or not re.fullmatch(r'0x[0-9a-fA-F]{40}', value):
        raise ValueError('Unrecognized wallet/holder address')
    return value.lower()


def iso(value):
    """A Unix time in seconds, as Theta reports it, as the same instant in RFC 3339."""
    return datetime.fromtimestamp(uint(value), timezone.utc).isoformat().replace('+00:00', 'Z')


def guardians(pool, expected_hash=None):
    pairs = pool['BlockHashGcpPairs']
    if not isinstance(pairs, list) or len(pairs) != 1:
        raise ValueError('Ambiguous Guardian pool')
    if expected_hash is not None and pairs[0]['BlockHash'].lower() != expected_hash.lower():
        raise ValueError('Guardian pool does not belong to the voted block')
    rows = pairs[0]['Gcp']['SortedGuardians']
    if not isinstance(rows, list):
        raise ValueError('Unrecognized Guardian pool')
    holders = []
    for row in rows:
        holders.append(address(row['Holder']))
        if not isinstance(row['Stakes'], list):
            raise ValueError('Unrecognized stake list')
        for stake in row['Stakes']:
            if not isinstance(stake['withdrawn'], bool):
                raise ValueError('Unrecognized withdrawn flag')
    if holders != sorted(set(holders)):
        raise ValueError('Guardian holders are not uniquely sorted')
    return rows


def stake_details(pool, identity):
    rows = guardians(pool)
    stakes = next((g['Stakes'] for g in rows if address(g['Holder']) == identity), [])
    withdrawn = [s for s in stakes if s['withdrawn']]
    amount = sum(uint(s['amount']) for s in withdrawn)
    returns = [uint(s['return_height']) for s in withdrawn]
    wallets = sorted({address(s['source']) for s in stakes})
    active_holders = sum(any(not s['withdrawn'] for s in g['Stakes']) for g in rows)
    return {'withdrawn_thetawei': amount,
            'withdrawal_count': len(withdrawn), 'next_return_height': min(returns) if returns else None,
            'staking_wallet': wallets[0] if len(wallets) == 1 else None,
            'network_active_guardians': active_holders}


def account_details(account):
    if not isinstance(account, dict) or not isinstance(account.get('coins'), dict) or 'sequence' not in account:
        raise ValueError('Unrecognized account response')
    coins = account['coins']
    uint(coins['thetawei'])
    uint(coins['tfuelwei'])
    uint(account['sequence'])
    return {'coins': coins, 'sequence': account['sequence']}


def finalized(block, expected_height=None):
    height = uint(block['height'])
    if block['status'] not in (4, 5, 6) or isinstance(block['status'], bool):
        raise ValueError('Block is not finalized')
    if expected_height is not None and height != expected_height:
        raise ValueError('Unexpected finalized block height')
    uint(block['timestamp'])
    if not isinstance(block['hash'], str) or not re.fullmatch(r'0x[0-9a-fA-F]{64}', block['hash']):
        raise ValueError('Unrecognized block hash')
    return height


def vote_label(eligible, included):
    if eligible is True and isinstance(included, bool):
        return 'Confirmed' if included else 'Unconfirmed'
    if eligible is False and included is None:
        return 'Pending'
    raise ValueError('Unrecognized checkpoint eligibility/inclusion')


def vote_details(block, voted, pool, identity):
    recorded_height = finalized(block)
    voted_height = finalized(voted)
    votes = block['guardian_votes']
    if not isinstance(votes, dict) or votes['Block'].lower() != voted['hash'].lower():
        raise ValueError('Guardian votes do not name the queried block')
    if voted_height >= recorded_height or voted_height % 100 != 1:
        raise ValueError('Unexpected voted checkpoint height')
    active = [g for g in guardians(pool, voted['hash']) if any(not s['withdrawn'] for s in g['Stakes'])]
    multipliers = votes['Multiplies']
    if not isinstance(multipliers, list) or len(multipliers) != len(active):
        raise ValueError('Guardian multiplier count does not match the historical active pool')
    if any(not isinstance(n, int) or isinstance(n, bool) or not 0 <= n < 2 ** 32 for n in multipliers):
        raise ValueError('Unrecognized Guardian multipliers')
    index = next((i for i, g in enumerate(active) if address(g['Holder']) == identity), None)
    multiplier = multipliers[index] if index is not None else None
    included = multiplier > 0 if multiplier is not None else None
    # A multiplier is signature aggregation multiplicity, NOT a number of votes/jobs.
    return {'vote_known': True, 'checkpoint_eligible': index is not None, 'vote_included': included,
            'vote_state': vote_label(index is not None, included),
            'checkpoint_recorded_height': recorded_height, 'voted_checkpoint_height': voted_height,
            'checkpoint_recorded_time': block['timestamp'], 'vote_multiplier': multiplier,
            'vote_evidence': {'recorded_block_hash': block['hash'], 'voted_block_hash': voted['hash'],
                              'Gcp': votes['Gcp'], 'Signature': votes['Signature'],
                              'guardian_index': index, 'multiplier': multiplier}}


def wallet_receipts(block, wallets):
    height = finalized(block)
    txs = block['transactions']
    if not isinstance(txs, list):
        raise ValueError('Unrecognized finalized transaction list')
    events = []
    for tx in txs:
        if not isinstance(tx['type'], int) or isinstance(tx['type'], bool):
            raise ValueError('Unrecognized transaction type')
        if tx['type'] != 0:
            continue
        outputs = tx['raw']['outputs']
        if not isinstance(outputs, list):
            raise ValueError('Unrecognized coinbase outputs')
        for index, output in enumerate(outputs):
            wallet = address(output['address'])
            coins = output['coins']
            amount = uint(coins['tfuelwei'])
            uint(coins['thetawei'])
            if wallet not in wallets or amount == 0:
                continue
            # native is the chain's own record of the credit: where it is and the output as the
            # block has it.
            events.append({'type': 'staking_wallet_receipt',
                           'id': 'coinbase:' + tx['hash'].lower() + ':' + str(index) + ':' + wallet,
                           'occurred_at': iso(block['timestamp']),
                           'native': {'height': str(height), 'block_hash': block['hash'],
                                      'transaction_hash': tx['hash'], 'output': output}})
    return [receipt_fields(event) for event in events]


def receipt_fields(event):
    """The declared fields of a credit, read from its native record: the amount is the output's
    tfuelwei, the text of digits the block has."""
    native = event['native']
    amount = native['output']['coins']['tfuelwei']
    uint(amount)
    out = dict(event, fields={'tfuelwei': str(amount),
                              'last_wallet_receipt_wallet': address(native['output']['address']),
                              'last_wallet_receipt_tx': native['transaction_hash']})
    if 'id' not in out and 'job_id' in out:
        out['id'] = out.pop('job_id')
    return out


def scan_receipts(call, state, height, snapshot_height, wallets, advance):
    """Only finalized checkpoint coinbases pay staking rewards. Bound catch-up work.

    Replay recent receipts; nfleet keeps an event once per job id. The manifest
    declares the event as the credit of a shared account, so these receipts are
    the wallet's and never this Guardian's own earnings.
    """
    work = copy.deepcopy(state)
    end = (height - 1) // 100 * 100 + 1
    wallet_list = sorted(wallets)
    if not wallet_list:
        return {'receipt_status': 'no staking wallets', 'receipt_scan_known': False}, []
    if len(wallet_list) > MAX_WALLETS:
        raise ValueError('More than 8 staking wallets; receipt coverage is unknown')
    ledger = work.get('receipts')
    if ledger is None or ledger['wallets'] != wallet_list:
        ledger = {'wallets': wallet_list, 'cursor': end - 100, 'start_height': end,
                  'total_wei': '0', 'count': 0, 'recent': [], 'gap': False}
        work['receipts'] = ledger
    # A fresh snapshot after restore may no longer contain an older cursor's blocks.
    earliest = ((snapshot_height - 1) // 100 + 1) * 100 + 1
    if ledger['cursor'] + 100 < earliest:
        ledger['gap'] = True
        ledger['cursor'] = earliest - 100
    if ledger['cursor'] > end:
        raise ValueError('Receipt cursor is ahead of the finalized chain')
    replay_limit = 16 if ledger['cursor'] < end else 50
    emitted = {(e.get('id') or e['job_id']): e for e in ledger['recent'][-replay_limit:]}
    successful = 0
    error = ''
    for next_height in range(ledger['cursor'] + 100, min(end, ledger['cursor'] + SCAN_BATCH * 100) + 1, 100):
        try:
            block = call('theta.GetBlockByHeight', {'height': str(next_height)})
            finalized(block, next_height)
            events = wallet_receipts(block, wallets)
            new_ids = {e['id'] for e in events} - emitted.keys()
            if len(emitted) + len(new_ids) > 50:
                if successful:
                    break  # Retain this block for next run; never drop new events.
                raise ValueError('One checkpoint exceeds the 50-event receipt budget')
        except Exception as exc:
            if not successful:
                raise
            error = str(exc)
            break  # Preserve successful finalized blocks even after a timeout.
        if 'start_time' not in ledger:
            ledger['start_time'] = iso(block['timestamp'])
        for event in events:
            ledger['total_wei'] = str(uint(ledger['total_wei']) + uint(event['native']['output']['coins']['tfuelwei']))
            ledger['count'] += 1
            ledger['last_time'] = event['occurred_at']
            ledger['last_height'] = next_height
            ledger['last_wei'] = event['native']['output']['coins']['tfuelwei']
        ledger['recent'] = (ledger['recent'] + events)[-50:]
        emitted.update((e['id'], e) for e in events)
        ledger['cursor'] = next_height
        successful += 1
    if advance:
        state['receipts'] = ledger
    backlog = max(0, (end - ledger['cursor']) // 100)
    # The ledger's sum and count are of all the wallets together: the app's own record, not a
    # figure of one account.
    metrics = {'receipt_scan_known': not bool(error), 'receipt_scan_error': error,
               'receipt_status': 'catch-up interrupted' if error else 'history gap after snapshot' if ledger['gap'] else 'catching up' if backlog else 'current',
               'receipt_coverage_start_height': ledger['start_height'],
               'receipt_coverage_start_time': ledger.get('start_time'),
               'receipt_scanned_height': ledger['cursor'], 'receipt_backlog_checkpoints': backlog,
               'wallet_receipts_tfuelwei_total': uint(ledger['total_wei']),
               'wallet_receipts_total': ledger['count'],
               'last_wallet_receipt_time': ledger.get('last_time'),
               'last_wallet_receipt_height': ledger.get('last_height'),
               'last_wallet_receipt_tfuelwei': uint(ledger['last_wei']) if 'last_wei' in ledger else None}
    # Events retained by an older version get the declared fields on replay, with their stable event ids.
    return metrics, [receipt_fields(event) for event in emitted.values()]


def enrich(result, call, state, now, advance):
    """Optional diagnostics fail independently from core RPC/sync readiness."""
    metrics = result['metrics']
    warnings = [metrics['probe_warning']] if metrics['probe_warning'] else []
    metrics.update(vote_known=False, vote_state='Unknown', checkpoint_eligible=None, vote_included=None,
                   vote_multiplier=None, vote_evidence=None, voted_checkpoint_height=None,
                   checkpoint_recorded_height=None, checkpoint_recorded_time=None, checkpoint_age_seconds=None,
                   checkpoint_observations_total=None, checkpoint_eligible_total=None, checkpoint_included_total=None,
                   last_included_checkpoint=None, last_included_time=None,
                   staking_wallet_accounts=None, staking_wallet_tfuelwei=None, staking_wallet_thetawei=None,
                   wallet_balances_known=False, reward_split_known=False, reward_split_basis_points=None,
                   reward_split_beneficiary=None, reward_split_native=None, receipt_scan_known=False,
                   receipt_status='unknown', receipt_scan_error='', wallet_receipts_tfuelwei_total=None,
                   wallet_receipts_total=None, last_wallet_receipt_time=None, last_wallet_receipt_height=None,
                   last_wallet_receipt_tfuelwei=None, receipt_backlog_checkpoints=None,
                   receipt_coverage_start_height=None, receipt_coverage_start_time=None, receipt_scanned_height=None)
    if not metrics.get('stake_known'):
        return
    # Which wallets stake to this holder is known with the stake, also while the node is not
    # ready: one entry per wallet, the account as reported once it is read below.
    wallets = {address(s['source']) for s in metrics['guardian_stakes']}
    accounts = dict.fromkeys(sorted(wallets))
    metrics['staking_wallet_accounts'] = accounts
    if not result.get('ready'):
        return
    identity = result['identity']
    height = metrics['block_height']
    try:
        checkpoint = (height - 1) // 100 * 100 + 1
        cached = state.get('vote')
        if cached and cached['checkpoint_recorded_height'] == checkpoint:
            observed = cached
        else:
            block = call('theta.GetBlockByHeight', {'height': str(checkpoint)})
            finalized(block, checkpoint)
            if not isinstance(block.get('guardian_votes'), dict):
                raise ValueError('No Guardian aggregate in latest finalized checkpoint')
            voted = call('theta.GetBlock', {'hash': block['guardian_votes']['Block']})
            pool = call('theta.GetGcpByHeight', {'height': voted['height']})
            observed = vote_details(block, voted, pool, identity)
        # A live update may read a 0.1.1 cache containing the old verbose label.
        observed = dict(observed, vote_state=vote_label(observed['checkpoint_eligible'], observed['vote_included']))
        if advance:
            state['vote'] = observed
        metrics.update(observed)
        # The ledger keeps the block's own timestamp; the metric is the same instant as RFC 3339.
        metrics['checkpoint_recorded_time'] = iso(observed['checkpoint_recorded_time'])
        metrics['checkpoint_age_seconds'] = max(0, int(now - uint(observed['checkpoint_recorded_time'])))
        if advance:
            counts = copy.deepcopy(state.get('participation', {'observed': 0, 'eligible': 0, 'included': 0, 'recent': {}}))
            key = observed['vote_evidence']['voted_block_hash']
            previous = counts['recent'].get(key)
            if previous is None:
                counts['observed'] += 1
                counts['eligible'] += int(observed['checkpoint_eligible'])
                counts['included'] += int(observed['vote_included'] is True)
            elif observed['vote_included'] is True and previous['vote_included'] is not True:
                counts['included'] += 1
            counts['recent'][key] = observed
            counts['recent'] = dict(list(counts['recent'].items())[-128:])
            if observed['vote_included'] is True:
                counts['last_included_height'] = observed['voted_checkpoint_height']
                counts['last_included_time'] = iso(observed['checkpoint_recorded_time'])
            state['participation'] = counts
        if metrics.get('guardian_staked'):
            metrics['guardian_state'] = ('Active' if observed['vote_included'] is True else
                                         'Awaiting vote' if observed['checkpoint_eligible'] else
                                         'Awaiting checkpoint')
    except Exception as exc:
        warnings.append('Guardian participation unavailable: ' + str(exc))
    counts = state.get('participation', {})
    metrics.update(checkpoint_observations_total=counts.get('observed'),
                   checkpoint_eligible_total=counts.get('eligible'), checkpoint_included_total=counts.get('included'),
                   last_included_checkpoint=counts.get('last_included_height'),
                   last_included_time=counts.get('last_included_time'))
    try:
        snapshot = uint(metrics['chain_status'].get('snapshot_block_height', 0))
        receipt_metrics, events = scan_receipts(call, state, height, snapshot, wallets, advance)
        metrics.update(receipt_metrics)
        result['events'].extend(events)
        if receipt_metrics.get('receipt_scan_error'):
            warnings.append('Wallet receipt catch-up interrupted: ' + receipt_metrics['receipt_scan_error'])
    except Exception as exc:
        warnings.append('Staking wallet receipts unavailable: ' + str(exc))
    try:
        if len(wallets) > MAX_WALLETS:
            raise ValueError('More than 8 staking wallets; balances are unknown')
        read = {w: account_details(call('theta.GetAccount', {'address': w})) for w in accounts}
        accounts.update(read)
        metrics['wallet_balances_known'] = True
        # A balance is one account's figure. With several wallets each has its own, in the
        # accounts as reported; a sum of them would be read as each account's.
        if len(read) == 1:
            coins = next(iter(read.values()))['coins']
            metrics.update(staking_wallet_tfuelwei=uint(coins['tfuelwei']),
                           staking_wallet_thetawei=uint(coins['thetawei']))
    except Exception as exc:
        warnings.append('Staking wallet balances unavailable: ' + str(exc))
    try:
        split = call('theta.GetStakeRewardDistributionByHeight', {'height': str(height), 'address': identity})
        pairs = split['BlockHashStakeRewardDistributionRuleSetPairs']
        if len(pairs) != 1 or pairs[0]['BlockHash'].lower() != metrics['chain_status']['latest_finalized_block_hash'].lower():
            raise ValueError('Reward split query did not match finalized block')
        rules = pairs[0]['StakeRewardDistributionRuleSet']
        if rules == [None] or rules == []:
            basis, beneficiary = 0, ''
        elif len(rules) == 1 and address(rules[0]['StakeHolder']) == identity:
            basis = uint(rules[0]['SplitBasisPoint'])
            if basis > 10000:
                raise ValueError('Invalid reward split percentage')
            beneficiary = address(rules[0]['Beneficiary'])
        else:
            raise ValueError('Unrecognized reward split rule')
        metrics.update(reward_split_known=True, reward_split_basis_points=basis,
                       reward_split_beneficiary=beneficiary, reward_split_native=split)
    except Exception as exc:
        warnings.append('Reward split unavailable: ' + str(exc))
    metrics['probe_warning'] = '; '.join(warnings)

"""Official Theta stake records and finalized shared-wallet coinbase receipts.

No reward estimate, balance delta, or holder attribution enters earned value.
All mutable work is isolated until the collector saves it under its file lock.

The stake, the pending stake returns and the reward split change rarely, and Theta's partner RPC
refuses an address that asks too often (HTTP 403 Forbidden, seen on edgenode-0007 on 16 Nov 2026
and on a workstation after about 140 calls in 2 minutes): each is read every 10 to 15 minutes and
kept in the ledger with the time it was read (LOOKUPS). theta.GetStatus is asked on every run, as
the chain watch measures the node against it, and a checkpoint block only once a new checkpoint
exists. A lookup that fails keeps its last figures, which the run sends as held with that time,
and says so in staking_lookup; it is no probe_warning, so it does not change the app's health.
Only an answer in a shape this module does not know is a warning, on every run until a read
succeeds again.

Amounts are sent as Theta gives them: whole numbers of wei (the manifest declares scale: 18), the
reward split in basis points. The lines for an operator to read (stake_sources) say TFUEL.
"""
import copy
from datetime import datetime, timezone
import http.client
import json
import random
import re
import time
import urllib.request

WEI = 10 ** 18
SCAN_BATCH = 8
MAX_WALLETS = 32
RPC_URL = 'https://theta-bridge-wallet-partner.thetatoken.org/rpc'
STAKE_URL = 'https://explorer-api.thetatoken.org/api/stake/'
SCOPE = 'Shared staking wallet; may include other nodes and Guardian/validator rewards; not verified earnings from this node'
# Seconds until a lookup is read again: drawn anew after each read, so the nodes of a fleet, which
# ask from the same address, spread their reads out. After a failed read, the shorter wait.
REFRESH_SECONDS = (600, 900)
RETRY_SECONDS = (180, 300)
# The lookups kept in the ledger, with the words staking_lookup uses for them.
LOOKUPS = {'stake': 'stake', 'pending': 'pending returns', 'split': 'reward split'}
HELD_MISSING = 'missing'  # the word the probe's other held figures use
# Checkpoint votes. The checkpoint block (height ending in 01) lists in elite_edge_node_votes.
# Addresses the Elite Edge Nodes that voted, 566 to 688 of them per checkpoint; the staking wallet's
# coinbase credit in the same block follows how many of its nodes are in that list (0 TFUEL in all
# 35 checkpoints where none was, 5.84 TFUEL, the median of 79, where exactly one was). Measured over
# 151 checkpoints from 14 Nov 19:20 to 16 Nov 00:28 UTC 2026, a healthy staked node voted about 18
# times a day (about one checkpoint in seven) at irregular intervals; edgenode-0009 voted 11 times
# in the 54 checkpoints before its edgecore lost its peers and in none of the 97 after, edgenode-0007
# in none of 71 during a 13.8-hour stall, and an unstaked node never. At one checkpoint in seven, a
# healthy node goes 12 hours (about 62 checkpoints) without a vote about once in 14,000 such
# stretches, while both failures above went longer: a staked node without a vote for
# VOTE_SILENCE_SECONDS is a probe_warning (the app WARNING), measured in block time over the
# checkpoints scanned.
VOTE_SILENCE_SECONDS = 12 * 3600
VOTE_WINDOW_SECONDS = 24 * 3600
# The checkpoints the ledger keeps, by block time back from the newest scanned, and at most so many.
VOTE_KEEP_SECONDS = 26 * 3600
VOTE_KEEP = 200
VOTE_EMPTY = {
    # The ledger's count of the checkpoints the node voted at since it began watching (a counter).
    'checkpoint_votes_total': None,
    # Votes and checkpoints scanned whose block time is in the last 24 hours; None for a node
    # without active stake, before a checkpoint is scanned, or while a checkpoint of the 24 hours
    # has a vote list in a shape this module does not know.
    'checkpoint_votes_24h': None, 'checkpoints_scanned_24h': None,
    'last_checkpoint_vote_at': None, 'last_checkpoint_vote_height': None,
    # One line for the tiles and the Nodes table: the last vote, none since when, or why there is
    # no figure ("not applicable (no active stake)").
    'last_checkpoint_vote': None}


class Retry(Exception):
    """No usable answer this time, the lookup is tried again: Theta refused (a JSON-RPC error),
    answered for another block than the one asked about, or the run ran out of room. With the
    transport errors (TRANSPORT) it is a failed lookup, not a warning."""


# A server that did not answer, refused (HTTP 403, 502) or sent no JSON (an HTML error page).
TRANSPORT = (OSError, http.client.HTTPException, json.JSONDecodeError, Retry)


def unrecognized(exc):
    """True for an answer in a shape this module does not know: a warning, never 0."""
    return not isinstance(exc, TRANSPORT)


def reason(exc):
    return (str(exc) or type(exc).__name__)[:300]


def uint(value):
    if isinstance(value, bool) or not isinstance(value, (str, int)) or not re.fullmatch(r'[0-9]+', str(value)):
        raise ValueError('Unrecognized unsigned integer: ' + str(value)[:80])
    return int(value)


def address(value):
    if not isinstance(value, str) or not re.fullmatch(r'0x[0-9a-fA-F]{40}', value):
        raise ValueError('Unrecognized wallet/holder address')
    return value.lower()


def txhash(value):
    if not isinstance(value, str) or not re.fullmatch(r'0x[0-9a-fA-F]{64}', value):
        raise ValueError('Unrecognized transaction/block hash')
    return value.lower()


def decimal_token(value):
    whole, fraction = divmod(uint(value), WEI)
    return str(whole) + ('.' + str(fraction).zfill(18).rstrip('0') if fraction else '')


def iso(value):
    return datetime.fromtimestamp(uint(value), timezone.utc).isoformat().replace('+00:00', 'Z')


def read_json(request, timeout=1.5):
    with urllib.request.urlopen(request, timeout=timeout) as response:
        raw = response.read(4 * 1024 * 1024 + 1)
    if len(raw) > 4 * 1024 * 1024:
        raise ValueError('Theta response exceeds 4 MiB')
    return json.loads(raw)


def call(method, params):
    request = urllib.request.Request(RPC_URL, json.dumps({
        'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': [params]}).encode(),
        {'Content-Type': 'application/json', 'User-Agent': 'nfleet-probe/2.0'})
    data = read_json(request)
    if isinstance(data, dict) and data.get('error'):
        raise Retry('Theta RPC ' + method + ': ' + str(data['error'])[:160])
    if not isinstance(data, dict) or data.get('id') != 1 or not isinstance(data.get('result'), dict):
        raise ValueError('Theta RPC ' + method + ': unrecognized answer ' + json.dumps(data, default=str)[:160])
    return data['result']


def get_stake(holder):
    return read_json(urllib.request.Request(STAKE_URL + address(holder) + '?types[]=eenp',
                                          headers={'User-Agent': 'nfleet-probe/2.0'}))


def validate_stake(stake):
    address(stake['source'])
    # Native amounts must remain decimal strings (never binary floats).
    if not isinstance(stake['amount'], str):
        raise ValueError('Stake amount is not a native wei string')
    uint(stake['amount'])
    uint(stake['return_height'])
    if not isinstance(stake['withdrawn'], bool):
        raise ValueError('Unrecognized stake withdrawn flag')


def stake_details(payload, holder, now=None):
    if payload['type'] != 'stake' or not isinstance(payload['body']['holderRecords'], list):
        raise ValueError('Unrecognized Explorer stake response')
    rows = payload['body']['holderRecords']
    if len(rows) > MAX_WALLETS:
        raise ValueError('More than 32 stake sources; stake data unknown')
    sources = set()
    for row in rows:
        if row['type'] != 'eenp' or address(row['holder']) != holder:
            raise ValueError('Explorer returned a different stake holder/type')
        validate_stake(row)
        source = address(row['source'])
        if source in sources:
            raise ValueError('Duplicate stake source')
        sources.add(source)
    total = sum(uint(s['amount']) for s in rows if not s['withdrawn'])
    return {'stake_known': True, 'eenp_staked': total > 0,
            'staking_status': 'Elite Edge Node' if total > 0 else 'No active stake',
            'staked_tfuelwei': total,
            'stake_wallets': sorted(sources), 'stake_records': rows,
            'stake_sources': '\n'.join(address(s['source']) + ': ' + decimal_token(s['amount']) +
                                       ' TFUEL' + (' (withdrawn; return block ' + str(s['return_height']) + ')' if s['withdrawn'] else ' (active)') for s in rows) or 'None',
            'stake_observed_at': iso(int(time.time()) if now is None else now)}


def pending_details(payload, holder):
    pairs = payload['EENHeightStakeReturnsPairs']
    if not isinstance(pairs, list):
        raise ValueError('Unrecognized pending stake returns')
    rows = []
    for pair in pairs:
        if not isinstance(pair['EENStakeReturns'], list):
            raise ValueError('Unrecognized pending return list')
        for row in pair['EENStakeReturns']:
            if address(row['Holder']) != holder:
                continue
            validate_stake(row['Stake'])
            if row['Stake']['withdrawn'] is not True or pair['HeightKey'] != 'ls/eensrk/' + str(row['Stake']['return_height']):
                raise ValueError('Inconsistent pending stake return')
            rows.append(row)
    if len(rows) > MAX_WALLETS:
        raise ValueError('More than 32 pending returns; withdrawals unknown')
    amount = sum(uint(r['Stake']['amount']) for r in rows)
    return {'withdrawals_known': True, 'withdrawn_tfuelwei': amount, 'withdrawal_count': len(rows),
            'next_return_height': min((uint(r['Stake']['return_height']) for r in rows), default=None),
            'pending_returns': rows,
            'withdrawal_sources': '\n'.join(address(r['Stake']['source']) + ': ' + decimal_token(r['Stake']['amount']) +
                                            ' TFUEL (return block ' + str(r['Stake']['return_height']) + ')' for r in rows) or 'None'}


def split_details(payload, holder, block_hash):
    """The split of the pair for block_hash, the block asked about. The answer lists a pair per
    block Theta holds at that height; one for another block only (a server that does not hold
    that block yet) is Retry, not a shape this module does not know."""
    pairs = payload['BlockHashStakeRewardDistributionRuleSetPairs']
    if not isinstance(pairs, list):
        raise ValueError('Unrecognized reward split answer')
    matching = [pair for pair in pairs if txhash(pair['BlockHash']) == txhash(block_hash)]
    if len(matching) != 1:
        raise Retry('Theta answered the reward split for another block than ' + txhash(block_hash)[:10] + '…')
    rules = matching[0]['StakeRewardDistributionRuleSet']
    beneficiary, basis = None, 0
    if rules not in ([], [None]):
        if not isinstance(rules, list) or len(rules) != 1 or address(rules[0]['StakeHolder']) != holder:
            raise ValueError('Unrecognized reward split rule')
        basis = uint(rules[0]['SplitBasisPoint'])
        if not 0 < basis <= 1000:
            raise ValueError('Reward split outside official 10% limit')
        beneficiary = address(rules[0]['Beneficiary'])
    return {'reward_split_known': True, 'reward_split_basis_points': basis,
            'reward_split_beneficiary': beneficiary, 'reward_split_native': payload}


def read_split(query, holder, height, block_hash):
    """The reward split at the finalized block height/block_hash, asked again once when Theta
    answers for another block."""
    params = {'height': str(height), 'address': holder}
    try:
        return split_details(query('theta.GetStakeRewardDistributionByHeight', params), holder, block_hash)
    except Retry:
        return split_details(query('theta.GetStakeRewardDistributionByHeight', params), holder, block_hash)


def finalized(block, expected_height=None):
    height = uint(block['height'])
    if block['chain_id'] != 'mainnet' or isinstance(block['status'], bool) or block['status'] not in (4, 5, 6):
        raise ValueError('Block is not finalized mainnet data')
    if expected_height is not None and height != expected_height:
        raise ValueError('Unexpected finalized block height')
    uint(block['timestamp'])
    txhash(block['hash'])
    return height


def wallet_receipts(block, wallets):
    height = finalized(block)
    if not isinstance(block['transactions'], list):
        raise ValueError('Unrecognized finalized transaction list')
    events = []
    for tx in block['transactions']:
        if isinstance(tx['type'], bool) or not isinstance(tx['type'], int):
            raise ValueError('Unrecognized transaction type')
        if tx['type'] != 0:
            continue
        txhash(tx['hash'])
        if not isinstance(tx['raw']['outputs'], list):
            raise ValueError('Unrecognized coinbase outputs')
        if uint(tx['raw']['block_height']) != height - 1:
            raise ValueError('Coinbase height does not match block')
        for index, output in enumerate(tx['raw']['outputs']):
            wallet = address(output['address'])
            if wallet not in wallets:
                continue
            coins = output['coins']
            if not isinstance(coins['tfuelwei'], str):
                raise ValueError('Coinbase amount is not a native wei string')
            amount = uint(coins['tfuelwei'])
            uint(coins['thetawei'])
            if not amount:
                continue
            events.append({'type': 'staking_wallet_receipt',
                           'id': 'coinbase:' + tx['hash'].lower() + ':' + str(index) + ':' + wallet,
                           'occurred_at': iso(block['timestamp']),
                           'native': {'source': 'theta.GetBlockByHeight', 'scope': SCOPE,
                                      'height': block['height'], 'timestamp': block['timestamp'],
                                      'block_hash': block['hash'], 'transaction_hash': tx['hash'],
                                      'coinbase_block_height': tx['raw']['block_height'],
                                      'output_index': str(index), 'output': output},
                           'fields': {'payment_tfuelwei': coins['tfuelwei'], 'payment_wallet': wallet,
                                      'payment_tx': tx['hash'], 'payment_scope': 'Shared staking wallet'}})
    return events


def receipt_now(event):
    """An event the payment ledger kept for replay, in the shape this version sends. A credit
    recorded by edgenode <= 1.4.5 has its amount as TFUEL text (payment_tfuel): it is sent with
    the output's own tfuelwei, which the ledger kept beside it under native, so that nfleet
    keeps one shape for a credit; None when the ledger's record has no such amount. The ledger
    itself is left as it is."""
    if 'id' not in event and 'job_id' in event:
        event = dict(event)
        event['id'] = event.pop('job_id')
    fields = event.get('fields')
    if event.get('type') != 'staking_wallet_receipt' or not isinstance(fields, dict) or 'payment_tfuelwei' in fields:
        return event
    try:
        amount = event['native']['output']['coins']['tfuelwei']
        uint(amount)
    except (KeyError, TypeError, ValueError):
        return None  # no amount to send it with: not replayed, and still in the ledger
    rest = {k: v for k, v in fields.items() if k != 'payment_tfuel'}
    return dict(event, fields=dict({'payment_tfuelwei': amount}, **rest))


def checkpoint_vote(block, holder):
    """Whether holder is among the Elite Edge Nodes that voted at the finalized checkpoint block:
    the checkpoint's record for the ledger, with its native fields, and a checkpoint_vote event
    when it voted. A checkpoint with guardian votes whose elite_edge_node_votes is null has no
    Elite Edge Node vote in it. A vote list in any other shape this module does not know is
    ValueError, never "no vote"."""
    votes = block.get('elite_edge_node_votes')
    if votes is None and isinstance(block.get('guardian_votes'), dict) and uint(block['height']) % 100 == 1:
        # A checkpoint that carries guardian votes and no Elite Edge Node votes at all, as block
        # 36746901 of 19 Nov 2026 did (its coinbase paid no Edge Node staking wallet): the chain's
        # record of it holds no Elite Edge Node's vote, so holder did not vote at it.
        return {'height': block['height'], 'timestamp': block['timestamp'], 'hash': block['hash'],
                'votes_block': None, 'voters': 0, 'voted': False}, None
    if not isinstance(votes, dict) or not isinstance(votes.get('Addresses'), list) \
            or not isinstance(votes.get('Multiplies'), list):
        raise ValueError('Unrecognized elite_edge_node_votes: ' + json.dumps(votes, default=str)[:120])
    if len(votes['Addresses']) != len(votes['Multiplies']):
        raise ValueError('elite_edge_node_votes has %d Addresses and %d Multiplies'
                         % (len(votes['Addresses']), len(votes['Multiplies'])))
    txhash(votes['Block'])
    addresses = [address(a) for a in votes['Addresses']]
    for multiply in votes['Multiplies']:
        uint(multiply)
    record = {'height': block['height'], 'timestamp': block['timestamp'], 'hash': block['hash'],
              'votes_block': votes['Block'], 'voters': len(addresses), 'voted': holder in addresses}
    if not record['voted']:
        return record, None
    index = addresses.index(holder)
    return record, {
        'type': 'checkpoint_vote',
        'id': 'checkpoint_vote:' + str(block['height']) + ':' + holder,
        'occurred_at': iso(block['timestamp']),
        'native': {'source': 'theta.GetBlockByHeight', 'height': block['height'], 'timestamp': block['timestamp'],
                   'block_hash': block['hash'],
                   'elite_edge_node_votes': {'Block': votes['Block'], 'index': str(index),
                                             'Address': votes['Addresses'][index], 'Multiply': votes['Multiplies'][index],
                                             'addresses': str(len(addresses)), 'Signature': votes.get('Signature')}},
        'fields': {'vote_height': str(block['height']), 'vote_voters': str(len(addresses))}}


def _vote_record(block, holder):
    try:
        return checkpoint_vote(block, holder)
    except (ValueError, KeyError, TypeError) as exc:
        return {'height': block['height'], 'timestamp': block['timestamp'], 'hash': block['hash'],
                'voted': None, 'error': reason(exc)}, None


def _note_vote(votes, record, staked):
    """Keep a scanned checkpoint's record in the vote ledger. The watch for a silence begins at the
    first checkpoint scanned while the node has active stake, and anew after the stake ended."""
    votes['checkpoints'] = [c for c in votes['checkpoints']
                            if uint(c['timestamp']) >= uint(record['timestamp']) - VOTE_KEEP_SECONDS][-(VOTE_KEEP - 1):]
    votes['checkpoints'].append(record)
    if staked is False:
        votes.update(since=None, missed=0)
    elif staked and votes['since'] is None:
        votes.update(since={'height': record['height'], 'timestamp': record['timestamp']}, missed=0)
    if record['voted']:
        votes['count'] += 1
        votes.update(last={k: record[k] for k in ('height', 'timestamp', 'hash')}, missed=0)
    elif record['voted'] is False and votes['since'] is not None and record['height'] != votes['since']['height']:
        votes['missed'] += 1


def _new_votes(holder):
    return {'holder': holder, 'count': 0, 'last': None, 'since': None, 'missed': 0, 'checkpoints': []}


def scan_receipts(query, state, height, snapshot_height, wallets, advance, event_budget=40, holder=None, staked=None):
    """Scan checkpoint coinbases, keep progress per known wallet, and replay stable IDs.

    New wallets start at the next unscanned block; old wallets and their coverage
    survive stake changes. The first scan covers at most eight recent checkpoints.
    With holder, each scanned checkpoint also says whether holder voted (checkpoint_vote);
    staked is whether it has active stake (None: not known), for the watch of a silence.
    """
    work = copy.deepcopy(state.get('payments'))
    end = (uint(height) - 1) // 100 * 100 + 1
    earliest = max(1, (uint(snapshot_height) // 100) * 100 + 1)
    if earliest <= snapshot_height:
        earliest += 100
    if work is None:
        start = max(earliest, end - (SCAN_BATCH - 1) * 100)
        work = {'cursor': start - 100, 'start_height': start, 'wallets': {},
                'total_wei': '0', 'count': 0, 'recent': [], 'gaps': []}
    for wallet in sorted(wallets):
        work['wallets'].setdefault(address(wallet), {'start_height': work['cursor'] + 100, 'start_time': None})
    if len(work['wallets']) > MAX_WALLETS:
        raise ValueError('More than 32 known staking wallets; payment coverage unknown')
    if not work['wallets']:
        return {'receipt_status': 'No staking wallets', 'receipt_scan_known': True}, []
    if work['cursor'] > end:
        raise ValueError('Payment cursor ahead of finalized chain')
    if holder is not None:
        holder = address(holder)
        if not isinstance(work.get('votes'), dict) or work['votes'].get('holder') != holder:
            work['votes'] = _new_votes(holder)
    if work['cursor'] + 100 < earliest:
        # resumed_time: the block time of the first checkpoint scanned after the gap, set by the
        # scan below. A gap of a ledger from before 1.3.13 has no such key: it is not known.
        work['gaps'].append({'from_height': work['cursor'] + 100, 'through_height': earliest - 100, 'resumed_time': None})
        work['cursor'] = earliest - 100
        if holder is not None:
            # Checkpoints that were not scanned may hold votes: the watch begins anew after the gap.
            work['votes'].update(since=None, missed=0)
    event_budget = max(0, min(40, event_budget))
    # Leave room for new events; every omitted replay remains in the retained ledger.
    replay_limit = event_budget if work['cursor'] == end else event_budget // 2
    replayed = [receipt_now(e) for e in (work['recent'][-replay_limit:] if replay_limit else [])]
    emitted = {e['id']: e for e in replayed if e is not None}
    error = None
    successful = 0
    for next_height in range(work['cursor'] + 100, min(end, work['cursor'] + SCAN_BATCH * 100) + 1, 100):
        try:
            block = query('theta.GetBlockByHeight', {'height': str(next_height)})
            finalized(block, next_height)
            eligible = {w for w, coverage in work['wallets'].items() if coverage['start_height'] <= next_height}
            events = wallet_receipts(block, eligible)
            vote, vote_event = _vote_record(block, holder) if holder is not None else (None, None)
            if vote_event is not None:
                events.append(vote_event)
            new = {e['id']: e for e in events if not any((r.get('id') or r.get('job_id')) == e['id'] for r in work['recent'])}
            if len(emitted.keys() | new.keys()) > event_budget:
                raise Retry('Payment event budget reached; checkpoint retained for retry')
        except Exception as exc:
            if not successful:
                raise
            error = exc
            break
        timestamp = iso(block['timestamp'])
        work.setdefault('start_time', timestamp)
        if work['gaps'] and 'resumed_time' in work['gaps'][-1] and work['gaps'][-1]['resumed_time'] is None:
            work['gaps'][-1]['resumed_time'] = timestamp
        for wallet in eligible:
            if work['wallets'][wallet]['start_time'] is None:
                work['wallets'][wallet]['start_time'] = timestamp
        for event in new.values():
            if event['type'] != 'staking_wallet_receipt':
                continue
            work['total_wei'] = str(uint(work['total_wei']) + uint(event['native']['output']['coins']['tfuelwei']))
            work['count'] += 1
        if vote is not None:
            _note_vote(work['votes'], vote, staked)
        work['recent'] = (work['recent'] + list(new.values()))[-50:]
        emitted.update(new)
        work['cursor'] = next_height
        work['through_time'] = timestamp
        successful += 1
    if advance:
        state['payments'] = work
    figures = payment_figures(work, (end - work['cursor']) // 100,
                              'catch-up interrupted' if error else None, reason(error) if error else '')
    if error is not None:
        figures['_failure'] = error
    return figures, list(emitted.values())


def payment_figures(work, backlog, status=None, error=''):
    """The payment figures of the ledger's scan `work`; status None says it from the scan."""
    if status is None:
        status = 'history gap' if work['gaps'] else 'catching up' if backlog else 'current'
    return {'receipt_scan_known': not error, 'receipt_scan_error': error, 'receipt_status': status,
            'receipt_coverage_start_time': work.get('start_time'), 'receipt_coverage_end_time': work.get('through_time'),
            'receipt_scanned_height': work['cursor'], 'receipt_backlog_checkpoints': backlog,
            'receipt_coverage_detail': {'wallets': work['wallets'], 'gaps': work['gaps']},
            'wallet_receipts_tfuelwei_total': uint(work['total_wei']),
            'wallet_receipts_total': work['count'], 'reward_scope': SCOPE}


def wallet_watches(work, records):
    """staking_wallets_watched, the payload nfleet reads the accounts this node watches from: an
    object with an entry per wallet the ledger `work` has scanned a checkpoint for,
    {"since", "through", "stake_tfuelwei"}. since is the block time of the first checkpoint
    scanned for the wallet, or of the first after the newest gap since then (left out for a gap
    of an older ledger, whose end is not known); through is the newest checkpoint scanned.
    stake_tfuelwei is the active stake of the wallet to this node in `records`, the Explorer's
    holder records, in wei as text of digits, as the records have their amounts; "0" for a wallet
    that no longer stakes (an old wallet keeps being scanned), and left out while the stake has
    not been read. None without a ledger, or with one in a shape this module does not know."""
    if not isinstance(work, dict):
        return None
    try:
        out = {}
        for wallet, coverage in work['wallets'].items():
            if not coverage.get('start_time'):
                continue
            entry = {'since': coverage['start_time'], 'through': work['through_time']}
            for gap in work['gaps']:
                if uint(gap['through_height']) < uint(coverage['start_height']):
                    continue
                if gap.get('resumed_time') is None:
                    entry.pop('since', None)
                    break
                entry['since'] = max(entry['since'], gap['resumed_time'])
            if records is not None:
                entry['stake_tfuelwei'] = str(sum(uint(r['amount']) for r in records
                                                  if address(r['source']) == address(wallet) and not r['withdrawn']))
            out[address(wallet)] = entry
        return out
    except (KeyError, TypeError, ValueError, AttributeError):
        return None


def _utc_minute(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime('%Y-%m-%d %H:%M UTC')


def _hours(seconds):
    return '%d h %d min' % (seconds // 3600, seconds % 3600 // 60)


def vote_figures(work, staked, now):
    """The vote figures of the payment ledger `work` for a node whose active stake is `staked`
    (None: not known), and the warnings: a vote list in a shape this module does not know, and a
    staked node without a vote for VOTE_SILENCE_SECONDS of scanned checkpoints."""
    figures = dict(VOTE_EMPTY)
    if staked is False:
        figures['last_checkpoint_vote'] = 'not applicable (no active stake)'
        return figures, []
    if staked is None:
        figures['last_checkpoint_vote'] = 'unknown (stake not read)'
        return figures, []
    votes = work.get('votes') if isinstance(work, dict) else None
    if not isinstance(votes, dict) or not votes.get('checkpoints'):
        figures['last_checkpoint_vote'] = 'unknown (no checkpoint scanned yet)'
        return figures, []
    try:
        checkpoints = votes['checkpoints']
        window = [c for c in checkpoints if uint(c['timestamp']) > now - VOTE_WINDOW_SECONDS]
        unknown = [c for c in checkpoints if c['voted'] is None]
        last, since = votes['last'], votes['since']
        figures.update(checkpoint_votes_total=uint(votes['count']), checkpoints_scanned_24h=len(window))
        if window and not any(c['voted'] is None for c in window):
            figures['checkpoint_votes_24h'] = sum(1 for c in window if c['voted'])
        if last:
            figures.update(last_checkpoint_vote_at=iso(last['timestamp']), last_checkpoint_vote_height=uint(last['height']))
        ref = max([uint(x['timestamp']) for x in (last, since) if x], default=None)
        silence = uint(checkpoints[-1]['timestamp']) - ref if ref is not None else None
    except (KeyError, TypeError, ValueError):
        figures['last_checkpoint_vote'] = 'unknown (vote ledger unreadable)'
        return figures, []
    warnings = []
    if unknown:
        warnings.append('Checkpoint votes: unrecognized elite_edge_node_votes at block %s: %s'
                        % (unknown[-1]['height'], unknown[-1].get('error', '')))
    if last and (not since or uint(last['timestamp']) >= uint(since['timestamp'])):
        figures['last_checkpoint_vote'] = '%s (block %s)' % (_utc_minute(uint(last['timestamp'])), format(uint(last['height']), ','))
    elif since:
        figures['last_checkpoint_vote'] = 'none in %d checkpoints since %s' % (votes['missed'], _utc_minute(uint(since['timestamp'])))
    else:
        figures['last_checkpoint_vote'] = 'unknown (watch begins at the next checkpoint)'
    # A silence is measured only from a watch that began while the node had stake, and not over a
    # checkpoint whose vote list could not be read.
    if since and silence is not None and silence >= VOTE_SILENCE_SECONDS and \
            not any(c['voted'] is None and uint(c['timestamp']) > ref for c in checkpoints):
        warnings.append('No checkpoint vote for %s (%d checkpoints since %s%s): a staked Elite Edge Node '
                        'that does not vote is not paid' % (
                            _hours(silence), votes['missed'], _utc_minute(ref),
                            ', the last vote at block ' + format(uint(last['height']), ',') if last and uint(last['timestamp']) == ref
                            else ', no vote since the watch began'))
    return figures, warnings


EMPTY = {'stake_known': False, 'eenp_staked': None, 'staking_status': 'Unknown',
         'staked_tfuelwei': None, 'stake_sources': None,
         'stake_records': None, 'stake_observed_at': None, 'withdrawals_known': False,
         'withdrawn_tfuelwei': None, 'withdrawal_count': None,
         'pending_returns': None, 'withdrawal_sources': None, 'next_return_height': None,
         'receipt_scan_known': False, 'receipt_status': 'Unknown', 'receipt_scan_error': '',
         'receipt_coverage_start_time': None, 'receipt_coverage_end_time': None,
         'receipt_scanned_height': None, 'receipt_backlog_checkpoints': None, 'receipt_coverage_detail': None,
         'wallet_receipts_tfuelwei_total': None, 'wallet_receipts_total': None,
         # The wallets the ledger scans, with their coverage and stake (wallet_watches).
         'staking_wallets_watched': None,
         'reward_scope': SCOPE, 'reward_split_known': False, 'reward_split_basis_points': None,
         'reward_split_beneficiary': None, 'reward_split_native': None,
         # A figure of a failed lookup is its last read, held: <stem>_as_of is when it was read
         # (UTC) and <stem>_held why; None and '' while the figure is current. The stems are the
         # names the three figures had before 1.5.0 (HELD_FIGURE).
         'staked_tfuel_as_of': None, 'staked_tfuel_held': '',
         'withdrawn_tfuel_as_of': None, 'withdrawn_tfuel_held': '',
         'reward_split_percent_as_of': None, 'reward_split_percent_held': '',
         # One line for the staking tiles: when the lookups were read, which one failed and why.
         'staking_lookup': None,
         # Theta's latest finalized block height, from theta.GetStatus of a partner server that
         # says it is synchronized mainnet; None when that answer is not there. The probe sets
         # the node's own height against it.
         'theta_finalized_height': None,
         **VOTE_EMPTY}

# The stem of the as_of and held keys of each lookup's figure (staked_tfuelwei,
# withdrawn_tfuelwei, reward_split_basis_points): the name the figure had before 1.5.0.
HELD_FIGURE = {'stake': 'staked_tfuel', 'pending': 'withdrawn_tfuel', 'split': 'reward_split_percent'}


def figures_now(name, figures):
    """A lookup's figures as the ledger holds them, in the names this version sends. A ledger
    written by edgenode <= 1.4.5 holds the stake and the pending returns in wei as text beside
    the TFUEL it sent, and the split in percent: the wei is taken as it is, the percent is
    SplitBasisPoint / 100, so times 100 gives the basis points back. Anything else raises, and
    the lookup is read again."""
    figures = dict(figures)
    if name == 'stake' and 'staked_tfuelwei' not in figures:
        figures['staked_tfuelwei'] = uint(figures.pop('active_stake_wei'))
        figures.pop('staked_tfuel', None)
    elif name == 'pending' and 'withdrawn_tfuelwei' not in figures:
        figures['withdrawn_tfuelwei'] = uint(figures.pop('withdrawn_stake_wei'))
        figures.pop('withdrawn_tfuel', None)
    elif name == 'split' and 'reward_split_basis_points' not in figures:
        percent = figures.pop('reward_split_percent')
        if isinstance(percent, bool) or not isinstance(percent, (int, float)) or not 0 <= percent <= 10:
            raise ValueError('Unrecognized reward split in the ledger')
        figures['reward_split_basis_points'] = round(percent * 100)
    return figures


def clock(ts, now):
    """05:53 UTC today, 15 Nov 05:53 UTC on another day."""
    then, today = datetime.fromtimestamp(ts, timezone.utc), datetime.fromtimestamp(now, timezone.utc)
    return then.strftime('%H:%M UTC') if then.date() == today.date() else '%d %s' % (then.day, then.strftime('%b %H:%M UTC'))


def _stamp(value, now):
    return value if isinstance(value, int) and not isinstance(value, bool) and 0 < value <= now else None


def _entries(state, now):
    """The ledger's lookups {name: entry}, an entry in another shape started anew. An entry is
    {read_at, figures, next_at, failed_at, error, unrecognized}: the last good read and its time,
    when to read again, and the failure since that read, if any."""
    lookups = state.get('lookups') if isinstance(state.get('lookups'), dict) else {}
    entries = {}
    for name in LOOKUPS:
        entry = lookups.get(name) if isinstance(lookups.get(name), dict) else {}
        if not isinstance(entry.get('figures'), dict) or _stamp(entry.get('read_at'), now) is None:
            entry.pop('figures', None)
            entry.pop('read_at', None)
        else:
            try:
                entry['figures'] = figures_now(name, entry['figures'])
            except (KeyError, TypeError, ValueError):
                entry.pop('figures', None)
                entry.pop('read_at', None)
                entry['next_at'] = now
        if entry.get('failed_at') is not None and _stamp(entry['failed_at'], now) is None:
            entry.update(failed_at=None, next_at=now)
        if not isinstance(entry.get('error', ''), str):
            entry['error'] = ''
        entries[name] = entry
    state['lookups'] = entries
    return entries


def _due(entry, now):
    """A lookup is read when its time has come; a time further off than a refresh (the host's
    clock was set back) is not waited for."""
    nxt = entry.get('next_at')
    return isinstance(nxt, bool) or not isinstance(nxt, int) or now >= nxt or nxt - now > REFRESH_SECONDS[1]


def _read(entry, now, read, uniform):
    try:
        figures = read()
    except Exception as exc:  # noqa: BLE001 - every failure is kept and shown, a new shape as a warning
        entry.update(failed_at=now, error=reason(exc), unrecognized=unrecognized(exc),
                     next_at=now + int(uniform(*RETRY_SECONDS)))
        return
    entry.update(read_at=now, figures=figures, failed_at=None, error='', unrecognized=False,
                 next_at=now + int(uniform(*REFRESH_SECONDS)))


def _failing(entry):
    return entry.get('failed_at') is not None


def render(entries, now):
    """The figures of the lookups as the ledger holds them, held where the last read failed, the
    staking_lookup line, the wallets they name and the warnings for answers in an unknown shape."""
    metrics, wallets, warnings = {}, set(), []
    for name, entry in entries.items():
        figures = dict(entry['figures']) if 'figures' in entry else None
        try:
            named = set()
            if figures is None:
                pass
            elif name == 'stake':
                named.update(address(w) for w in figures.pop('stake_wallets', []))
            elif name == 'pending':
                named.update(address(r['Stake']['source']) for r in figures.get('pending_returns') or [])
            elif figures.get('reward_split_beneficiary'):
                named.add(address(figures['reward_split_beneficiary']))
        except (ValueError, KeyError, TypeError):
            # Figures the ledger cannot give back are read again on this or the next run.
            entry.pop('figures', None)
            entry.pop('read_at', None)
            entry['next_at'] = now
            figures, named = None, set()
        if figures is not None:
            wallets.update(named)
            metrics.update(figures)
        figure = HELD_FIGURE[name]
        held = _failing(entry) and figures is not None
        metrics[figure + '_as_of'] = iso(entry['read_at']) if held else None
        metrics[figure + '_held'] = HELD_MISSING if _failing(entry) else ''
        if _failing(entry) and entry.get('unrecognized'):
            warnings.append('%s: unrecognized answer, %s: %s' % (
                LOOKUPS[name].capitalize(), 'held from ' + clock(entry['read_at'], now) if held else 'unknown',
                entry.get('error', '')))
    metrics['staking_lookup'] = lookup_line(entries, now)
    return metrics, wallets, warnings


def lookup_line(entries, now):
    """"read 14:02 UTC" while every lookup is current; else which failed, when and why, and as of
    when the figures are; None before the first read."""
    if not any(e.get('read_at') or _failing(e) for e in entries.values()):
        return None
    failed = [(n, e) for n, e in entries.items() if _failing(e)]
    reads = [e['read_at'] for e in entries.values() if e.get('read_at')]
    if not failed:
        return 'read ' + clock(min(reads), now)
    by_reason = {}
    for n, e in failed:
        by_reason.setdefault(e.get('error', '')[:120], []).append(LOOKUPS[n])
    line = 'lookup failed at %s: %s' % (clock(max(e['failed_at'] for _, e in failed), now),
                                        '; '.join('%s (%s)' % (', '.join(names), why) for why, names in by_reason.items()))
    held = [e['read_at'] for _, e in failed if e.get('read_at')]
    if held:
        line += '; figures as of ' + clock(min(held), now)
    else:
        line += '; never read'
    return line


def status_details(status):
    if status['chain_id'] != 'mainnet' or status['syncing'] is not False:
        raise Retry('Partner RPC is not synchronized mainnet')
    return {'height': uint(status['latest_finalized_block_height']), 'hash': txhash(status['latest_finalized_block_hash']),
            'snapshot': uint(status['snapshot_block_height'])}


def _ledger_payments(state, error):
    """The ledger's payment figures for a run that could not scan, or none when it holds none."""
    try:
        return payment_figures(state['payments'], None, 'lookup failed', error)
    except (KeyError, TypeError, ValueError):
        return {'receipt_status': 'lookup failed', 'receipt_scan_error': error}


def collect(holder, state, event_budget=40, query=call, fetch=get_stake, now=None, uniform=random.uniform):
    """Optional public sources do not change local application readiness: a failed lookup is
    shown on the staking tiles, only an answer in an unknown shape is a warning."""
    now = int(time.time()) if now is None else now
    metrics = dict(EMPTY)
    warnings = []
    # Return partial successful checkpoints before the outer eight-second wall
    # budget. The final HTTP request itself has a 1.5-second timeout.
    deadline = time.monotonic() + 6.0
    original_query = query
    def bounded_query(method, params):
        if time.monotonic() >= deadline:
            raise TimeoutError('Staking scan time budget reached; retry remaining checkpoints')
        return original_query(method, params)
    query = bounded_query
    holder = address(holder)
    if state.get('holder', holder) != holder:
        raise ValueError('Staking ledger belongs to another holder')
    state['holder'] = holder
    entries = _entries(state, now)
    # Every run: the chain watch measures the node against Theta's finalized height.
    status, status_error = None, None
    try:
        status = status_details(query('theta.GetStatus', {}))
        metrics['theta_finalized_height'] = status['height']
    except Exception as exc:  # noqa: BLE001
        status_error = exc
        if unrecognized(exc):
            warnings.append('theta.GetStatus: unrecognized answer: ' + reason(exc))
    if _due(entries['stake'], now):
        _read(entries['stake'], now, lambda: stake_details(fetch(holder), holder, now), uniform)
    if _due(entries['pending'], now):
        _read(entries['pending'], now, lambda: pending_details(
            query('theta.GetAllPendingEliteEdgeNodeStakeReturns', {}), holder), uniform)
    if _due(entries['split'], now):
        if status is None:
            # Without the finalized block there is no block to ask about; not a split warning.
            entries['split'].update(failed_at=now, error='theta.GetStatus: ' + reason(status_error),
                                    unrecognized=False, next_at=now + int(uniform(*RETRY_SECONDS)))
        else:
            _read(entries['split'], now, lambda: read_split(query, holder, status['height'], status['hash']), uniform)
    figures, wallets, lookup_warnings = render(entries, now)
    metrics.update(figures)
    warnings.extend(lookup_warnings)
    # Keep scanning previously discovered wallets even if a lookup fails.
    payments = state.get('payments') if isinstance(state.get('payments'), dict) else {}
    wallets.update(payments.get('wallets', {}))
    events = []
    if status is None:
        metrics.update(_ledger_payments(state, 'theta.GetStatus: ' + reason(status_error)))
    elif not wallets and 'figures' not in entries['stake']:
        # The stake has not been read yet: whether there is a wallet to scan is not known.
        metrics.update(receipt_status='Unknown', receipt_scan_error='stake not read yet')
    else:
        try:
            scanned, events = scan_receipts(query, state, status['height'], status['snapshot'], wallets, True, event_budget,
                                            holder=holder, staked=metrics.get('eenp_staked'))
        except Exception as exc:  # noqa: BLE001
            scanned = _ledger_payments(state, reason(exc))
            scanned['_failure'] = exc
        failure = scanned.pop('_failure', None)
        if failure is not None and unrecognized(failure):
            warnings.append('Payments: unrecognized answer: ' + reason(failure))
        metrics.update(scanned)
    # The votes of the checkpoints scanned so far, this run's or the ledger's.
    votes, vote_warnings = vote_figures(state.get('payments'), metrics.get('eenp_staked'), now)
    metrics.update(votes)
    warnings.extend(vote_warnings)
    metrics['staking_wallets_watched'] = wallet_watches(state.get('payments'), metrics.get('stake_records'))
    return metrics, events, warnings


def held(state, now, why):
    """The figures of a run whose lookups gave no result at all (the probe stopped waiting): the
    ledger's figures, held, every lookup failed for `why`, and the warnings of the votes the ledger
    holds. The ledger is not changed."""
    entries = _entries(copy.deepcopy(state if isinstance(state, dict) else {}), now)
    for entry in entries.values():
        entry.update(failed_at=now, error=why, unrecognized=False)
    metrics = dict(EMPTY)
    figures, _, _ = render(entries, now)
    metrics.update(figures)
    metrics.update(_ledger_payments(state if isinstance(state, dict) else {}, why))
    payments = (state or {}).get('payments') if isinstance(state, dict) else None
    votes, warnings = vote_figures(payments, metrics.get('eenp_staked'), now)
    metrics.update(votes)
    metrics['staking_wallets_watched'] = wallet_watches(payments, metrics.get('stake_records'))
    return metrics, warnings

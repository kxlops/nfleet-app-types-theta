"""Compute payouts, read from Theta's ledger (edgenode 1.5.1), and the older rule beside it.

From the ledger: when the node wallet's balance has risen between two readings, the blocks of
that time are read (theta.GetBlockByHeight, a few a run) for what they pay the wallet. A send from
Theta's payout wallet is an encoder payout and a call to Theta's payout contract a renderer
payout: the amount, the transaction and the block time are the ledger's own, and the event is
sent at once. The fall of the worker's pending, whenever the worker shows it, is the check beside
it. Measured on 8 Dec 2026 (docs/edgenode-payouts-ledger.md of the type's repository): each of
the 14 renderer payouts of that day is one entry of a contract call's balance changes, equal to
the wallet's rise to the wei, in a block from 3 before to 7 after the finalized height at the
last reading of the old balance.

The older rule (edgenode 1.4.0) stays for a rise the ledger does not explain: one whose blocks
cannot be searched (no height at the readings, the wallet not read for a long time, no answer
from Theta), or one paid from an address this type does not know. It is a drop of a worker's
pending TFUEL that the node wallet shows as a rise of the same amount. Never a drop alone. The
earnings check of the manifest's income shows a payout both ways missed.

Measured on the fleet's telemetry.db (tests/fixtures/captured-pending-history.json):
- 1 Nov 2026, encoder, five nodes: pending fell between 00:43 and 00:50 UTC and each wallet rose
  by exactly the pending before the drop (7.365, 6.999, 7.081, 7.306 and 6.211 TFUEL), from
  2 minutes before (edgenode-0016) to 55 minutes after (edgenode-0023) the drop. On
  edgenode-0020 the pending fell to 0.2, not 0: a job landed in the same minute, and the wallet
  rose by the 7.306 before the drop.
- Theta paid no renderer pending in the 31 days on record. The renderer's pending reads 0 and
  comes back (76 times, up to 7.9 h), and on edgenode-0017 it fell from 7.337 to 0.072 after a
  restore on 16 Nov with no rise of the wallet in the three days since: drops that are no payout.

- 8 Dec 2026, renderer, 14 nodes (tests/fixtures/captured-payout-history.json): Theta paid a part
  of the renderer's pending, 7.411 to 13.578 TFUEL a node. Each wallet rose first, between 00:14
  and 00:33 UTC; the renderer showed the fall only when it next refreshed its figure, 3 to 153
  minutes later. On eight nodes the pending fell by exactly the rise. On six it fell by the rise
  less the reward of one render (0.048 to 0.077 TFUEL) that reached the pending in the same
  reading; the probe listed that job in the same run (four nodes) or one run later (two). The
  rule of 1.4.0 to 1.4.5 allowed an hour before the fall and no reward between, and recorded 2 of
  the 14. The same shape on 20 and 21 Oct 2026 (edgenode-0021 1.948 TFUEL, edgenode-0022 1.986
  TFUEL, the wallet 66 and 169 minutes before the fall), before payouts were recorded.
- A reward and its job: over 1,965 renders of 15 Nov to 8 Dec the reward reached the pending in
  the run that listed the job 1,913 times, one run before it 47 times, and 2 to 14 runs apart
  five times. Every reward of both workers is a whole number of thousandths of a TFUEL.

The encoder's payout transaction (captured 19 Nov and 9 Dec 2026): a send (type 2) from Theta's
payout wallet with one output per paid node, block time 00:44:49 on 1 Nov, inside the minute
between the last read of the old balance and the first read of the new one. The Explorer's list
of a wallet's transactions holds these sends and never a renderer payout, which names the wallet
only inside a contract call; until 1.5.0 the probe looked a payout's transaction up there.
"""
import json
import re

WEI_PER_TFUEL = 10 ** 18
# edgeencoder reports pending TFUEL with 3 decimals; the 1 Nov payouts matched it exactly.
TOLERANCE_WEI = 10 ** 15
# The window a rise of the wallet must fall in, around the first reading below the last one: from
# a day before to two hours after (55 minutes at most measured). Before: a worker shows a payout
# only when it next refreshes its pending, 153 minutes after the wallet rose on 8 Dec 2026 and
# 169 on 21 Oct; an idle worker may take longer, and what tells a payout from another rise is the
# amount, not the time (an hour until 1.4.5: six of the 14 payouts of 8 Dec fell outside it). A
# rise happened somewhere between the last read of the old balance and the first read of the new
# one; that span must touch the window, so a balance that could not be read for a while still
# matches.
BEFORE_SECONDS = 86400
AFTER_SECONDS = 2 * 3600
# A reward that reaches the pending in the reading that shows a payout makes the fall smaller
# than the rise by that reward. The rewards that may stand between the two are those of the
# worker's jobs the probe listed after the reading before the fall and up to this long after the
# fall (a job is listed up to 14 runs away from its reward, measured). They must make up the
# difference to the wei: rewards are whole thousandths of a TFUEL, as is the encoder's pending.
JOBS_AFTER_SECONDS = 900
# The rewards kept for that (a busy encoder lists about 150 jobs a day), and how many of them
# are tried against one fall.
MAX_JOBS = 400
MATCH_JOBS = 16
# A drop the wallet does not show is forgotten once the wallet has been read after its window, or
# after this long when it is not read at all.
KEEP_SECONDS = 86400
MAX_DROPS_PER_WORKER = 8

# Who pays (captured 9 Dec 2026). The encoder: a send from this wallet, one output per paid
# node (1 Sep 2024 to 1 Dec 2026). The renderer: a call to this contract, which pays up to 500
# wallets from the call's own value (21 Oct and 8 Dec 2026).
ENCODER_PAYER = '0x07a9591ef45321128b063da36460765bd87f5fd6'
RENDERER_CONTRACT = '0x6497c326dee33d72221d7678c57872a01476b6ad'
# The blocks searched for a rise of the wallet: from this many before the height at the last
# reading of the old balance to the height at the first reading of the new one. Measured on the
# 14 payouts of 8 Dec 2026 with Theta's finalized height: the paying block was 3 before to 7
# after the first height, and 3 to 11 before the second. The search begins SEARCH_FIRST_BLOCKS
# before the first height and goes up, then takes the blocks below.
SEARCH_BEFORE_BLOCKS = 10
SEARCH_FIRST_BLOCKS = 3
# A rise whose two readings are further apart than this is left to the older rule (about a
# quarter of an hour of blocks: the wallet was not read for that long).
SEARCH_MAX_BLOCKS = 150
# Blocks asked for in one run, over all searches. A block with a payout call is about 200 KB.
SEARCH_BLOCKS_PER_RUN = 4
# Runs in which Theta gave no block before a search is given up.
SEARCH_FAILED_RUNS = 30
_HASH = re.compile(r'0x[0-9a-fA-F]{64}')
_ADDRESS = re.compile(r'0x[0-9a-fA-F]{40}')
NOT_SEARCHED = 'not searched: %s'


class Later(Exception):
    """Theta gave no usable block now (no answer, a refusal, a block not finalized yet): the
    search goes on in the next run."""


def tfuel_text(wei):
    """Exact TFUEL of a whole wei amount, as decimal text, for the words of a summary:
    7365000000000000000 -> '7.365'."""
    whole, frac = divmod(int(wei), WEI_PER_TFUEL)
    return str(whole) + ('.' + str(frac).zfill(18).rstrip('0') if frac else '')


def wei_of_text(text):
    """The whole wei of an exact TFUEL decimal text, the reverse of tfuel_text: '7.365' ->
    7365000000000000000. None for anything else."""
    if not isinstance(text, str) or not re.fullmatch(r'[0-9]+(\.[0-9]{1,18})?', text):
        return None
    whole, _, frac = text.partition('.')
    return int(whole) * WEI_PER_TFUEL + int(frac.ljust(18, '0') or '0')


def _int(value):
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def book_of(state):
    """The probe's payout ledger in state: the last reading of each worker, the drops not yet
    matched or forgotten, the rewards of the jobs listed lately ([run, worker, wei]), the
    searches of the blocks still going on, the payouts read from the ledger whose worker has
    not shown the fall yet (waiting), and the Explorer lookups edgenode <= 1.5.0 queued."""
    book = state.get('payouts')
    if not isinstance(book, dict):
        book = state['payouts'] = {}
    for key, empty in (('reads', {}), ('drops', []), ('jobs', []), ('lookups', []), ('searches', []), ('waiting', [])):
        if not isinstance(book.get(key), type(empty)):
            book[key] = empty
    return book


def _reading(entry):
    if isinstance(entry, dict) and _int(entry.get('ts')) is not None and _int(entry.get('wei')) is not None:
        return entry
    return None


def note_readings(book, readings, now_ts, confirmed=None):
    """Records this run's pending readings ({worker: {'wei', 'native'} or None}) and the drops
    they show: a reading below the worker's last one by more than TOLERANCE_WEI. A drop is
    withdrawn when a later reading is back at what it fell from (Theta's pause, not a payout).

    confirmed is the held figures' store ({worker: {'ts', 'wei', 'native', 'zero_since'}}): a
    worker held at 0 when this ledger begins has its drop from the held figure, so the payout
    that ends the hold is recorded too."""
    reads, drops = book['reads'], book['drops']
    for part, held in (confirmed or {}).items():
        since = _int(held.get('zero_since')) if isinstance(held, dict) else None
        if part not in reads and since is not None and _reading(held) and held['wei'] > 0:
            drops.append({'part': part, 'at': since, 'before': {k: held.get(k) for k in ('ts', 'wei', 'native')},
                          'after': {'wei': 0, 'native': None}})
    for part, reading in readings.items():
        if reading is None:
            continue
        drops[:] = [d for d in drops if d.get('part') != part or reading['wei'] < d['before']['wei'] - TOLERANCE_WEI]
        last = _reading(reads.get(part))
        if last is not None and reading['wei'] < last['wei'] - TOLERANCE_WEI:
            mine = [d for d in drops if d.get('part') == part]
            if not any(abs(d['before']['wei'] - last['wei']) <= TOLERANCE_WEI for d in mine):
                drops.append({'part': part, 'at': now_ts, 'before': dict(last),
                              'after': {'wei': reading['wei'], 'native': reading.get('native')}})
                if len(mine) + 1 > MAX_DROPS_PER_WORKER:
                    drops.remove(mine[0])
        reads[part] = {'ts': now_ts, 'wei': reading['wei'], 'native': reading.get('native')}


def note_jobs(book, rewards, now_ts):
    """Records the rewards of the jobs this run listed as live work ([(worker, wei), ...]): what
    may have reached a worker's pending together with a payout (see JOBS_AFTER_SECONDS). Kept
    for KEEP_SECONDS, as long as a drop is."""
    jobs = book['jobs']
    jobs[:] = [j for j in jobs if isinstance(j, list) and len(j) == 3 and _int(j[0]) is not None
               and isinstance(j[1], str) and _int(j[2]) is not None and now_ts - j[0] <= KEEP_SECONDS]
    jobs.extend([now_ts, part, wei] for part, wei in rewards if isinstance(part, str) and _int(wei) and wei > 0)
    del jobs[:-MAX_JOBS]


def _rewards_between(book, drop, rise):
    """The rewards of the drop's worker that, added to the fall, give the rise to the wei: a
    list of wei, or None. Tried are the jobs listed after the reading before the fall and up to
    JOBS_AFTER_SECONDS after it, the MATCH_JOBS nearest to the fall."""
    rest = rise - (drop['before']['wei'] - drop['after']['wei'])
    if rest <= 0:
        return None
    near = [j for j in book['jobs'] if j[1] == drop['part'] and drop['before']['ts'] < j[0] <= drop['at'] + JOBS_AFTER_SECONDS]
    near.sort(key=lambda j: abs(j[0] - drop['at']))
    sums = {0: []}
    for _, _, wei in near[:MATCH_JOBS]:
        for total, parts in list(sums.items()):
            if total + wei <= rest and total + wei not in sums:
                sums[total + wei] = parts + [wei]
    return sums.get(rest)


def _open_drops(book):
    """The drops of the book that are whole, in place: an entry in another shape is dropped."""
    drops = book['drops']
    drops[:] = [d for d in drops if isinstance(d, dict) and _int(d.get('at')) is not None and isinstance(d.get('part'), str)
                and _reading(d.get('before')) and isinstance(d.get('after'), dict) and _int(d['after'].get('wei')) is not None]
    return drops


def _steps(history):
    """The wallet's rises: (first read of the new balance, before, after, last read of the old
    balance) for each pair of balances in history['points'] ([first read, wei, last read])."""
    points = [p for p in history.get('points') or [] if isinstance(p, list) and len(p) in (2, 3)
              and all(_int(x) is not None for x in p)]
    for prev, cur in zip(points, points[1:]):
        if cur[1] > prev[1]:
            yield cur[0], prev[1], cur[1], prev[2] if len(prev) == 3 else prev[0]


def _in_window(drop, prev_last, cur_first):
    return prev_last < drop['at'] + AFTER_SECONDS and cur_first >= drop['at'] - BEFORE_SECONDS


def match(book, history, wallet, now_ts, last_read):
    """Matches the open drops with the wallet's rises; returns the payouts, one per worker paid.

    A rise matches one drop when it equals the pending before the drop, or the drop itself
    (before - after), to within TOLERANCE_WEI, and the span of the rise touches the drop's
    window; or two drops of the two workers when it equals what they fell from together; or,
    when none of these holds, one drop when it equals the drop plus rewards of that worker's
    jobs listed around it (_rewards_between), to the wei. Each rise and each drop is used once.
    A rise whose blocks are still being searched waits, and one the ledger explained is used
    (run_searches). history is the probe's wallet_history for wallet (None without a wallet);
    last_read the time the balance was last read."""
    drops = _open_drops(book)
    paid = []
    if history is not None and wallet:
        used = history.setdefault('paid_steps', [])
        busy = {search.get('first') for search in book['searches'] if isinstance(search, dict)}
        notes = history.get('searched') if isinstance(history.get('searched'), dict) else {}
        for first, before, after, prev_last in _steps(history):
            if first in used or first in busy:
                continue
            rise = after - before
            open_ = sorted((d for d in drops if _in_window(d, prev_last, first)), key=lambda d: d['at'])
            chosen, how = None, ''
            for d in open_:
                if abs(rise - d['before']['wei']) <= TOLERANCE_WEI:
                    chosen, how = [d], 'the pending before the drop'
                elif abs(rise - (d['before']['wei'] - d['after']['wei'])) <= TOLERANCE_WEI:
                    chosen, how = [d], 'the drop'
                if chosen:
                    break
            if not chosen:
                for i, a in enumerate(open_):
                    for b in open_[i + 1:]:
                        if a['part'] != b['part'] and abs(rise - a['before']['wei'] - b['before']['wei']) <= TOLERANCE_WEI:
                            chosen, how = [a, b], 'the pending of both workers before their drops'
                            break
                    if chosen:
                        break
            rewards = None
            if not chosen:
                for d in open_:
                    rewards = _rewards_between(book, d, rise)
                    if rewards:
                        chosen, how = [d], 'the drop and the reward of %s that reached the pending with it' % (
                            'a job' if len(rewards) == 1 else '%d jobs' % len(rewards))
                        break
            if not chosen:
                continue
            used.append(first)
            for d in chosen:
                drops.remove(d)
                amount = rise if len(chosen) == 1 else d['before']['wei']
                paid.append({'part': d['part'], 'drop': d, 'amount': amount, 'rise': rise, 'matched': how, 'rewards': rewards,
                             'search': dict(notes.get(str(first)) or {}),
                             'wallet': wallet, 'wallet_before': before, 'wallet_after': after,
                             'wallet_before_read': prev_last, 'wallet_after_read': first})
    # Forget a drop once the wallet was read after its window (that read was matched above), or
    # after KEEP_SECONDS without one.
    drops[:] = [d for d in drops if not ((last_read is not None and last_read > d['at'] + AFTER_SECONDS)
                                         or now_ts - d['at'] > KEEP_SECONDS)]
    return paid


def _utc(ts):
    from datetime import datetime, timezone
    return datetime.fromtimestamp(ts, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def _minutes(seconds):
    m = int(abs(seconds)) // 60
    return '%d h %d min' % divmod(m, 60) if m >= 60 else '%d min' % m


def event(payout):
    """The event of a payout the older rule found. Its amount, payout_tfuelwei, is what the
    wallet rose by for this worker, in wei as theta.GetAccount gave the two balances; what it
    was matched from is under native. payout_tx is the transaction when the search of the
    blocks found one credit of that amount from an address this type does not know, and
    payout_tx_lookup says what the search did."""
    d, part = payout['drop'], payout['part']
    lag = payout['wallet_after_read'] - d['at']
    when = '%s after' % _minutes(lag) if lag >= 0 else '%s before' % _minutes(lag)
    summary = '%s pending of %s TFUEL paid: the node wallet rose by %s TFUEL, first seen %s the pending fell' % (
        part, tfuel_text(d['before']['wei']), tfuel_text(payout['rise']), when)
    between = {'rewards_between_wei': [str(wei) for wei in payout['rewards']]} if payout.get('rewards') else {}
    search = payout.get('search') or {}
    tx = search.get('tx') if isinstance(search.get('tx'), str) else ''
    if tx:
        between['payout_tx'] = tx
    return {
        'type': 'payout',
        'occurred_at': _utc(d['at']),
        'id': 'payout:%s:%d' % (part, d['at']),
        'fields': {'payout_tfuelwei': str(payout['amount']), 'payout_worker': part,
                   'payout_summary': summary, 'payout_tx': tx,
                   'payout_tx_lookup': search.get('lookup') or NOT_SEARCHED % 'no block height at the wallet\'s readings'},
        'native': {
            'worker': part,
            'wallet': payout['wallet'],
            'matched': payout['matched'],
            'pending_before_wei': str(d['before']['wei']), 'pending_before_reported': d['before'].get('native'),
            'pending_before_read_at': _utc(d['before']['ts']),
            'pending_after_wei': str(d['after']['wei']), 'pending_after_reported': d['after'].get('native'),
            'pending_fell_at': _utc(d['at']),
            'wallet_before_tfuelwei': str(payout['wallet_before']), 'wallet_before_last_read_at': _utc(payout['wallet_before_read']),
            'wallet_after_tfuelwei': str(payout['wallet_after']), 'wallet_after_first_read_at': _utc(payout['wallet_after_read']),
            'wallet_rise_wei': str(payout['rise']),
            **between,
        },
    }


def event_now(ev):
    """A payout event the ledger kept for its transaction lookup, in the shape this version
    sends. One queued by edgenode <= 1.4.5 has its amount as TFUEL text (payout_tfuel): it is
    sent as the wei that text says, exactly, so that nfleet keeps one shape for a payout. An
    amount that is not such a text is left as the ledger has it."""
    ev = json.loads(json.dumps(ev))
    if 'id' not in ev and 'job_id' in ev:
        ev['id'] = ev.pop('job_id')
    fields = ev.get('fields')
    if isinstance(fields, dict) and 'payout_tfuelwei' not in fields and 'payout_tfuel' in fields:
        wei = wei_of_text(fields['payout_tfuel'])
        if wei is not None:
            del fields['payout_tfuel']
            ev['fields'] = dict({'payout_tfuelwei': str(wei)}, **fields)
    return ev


def close_lookups(book):
    """The Explorer lookups edgenode <= 1.5.0 left in the ledger: each event is sent once more
    (same id), in this version's shape, saying that its transaction is not looked up."""
    again = []
    for entry in book['lookups']:
        if isinstance(entry, dict) and isinstance(entry.get('event'), dict) and isinstance(entry['event'].get('fields'), dict):
            ev = event_now(entry['event'])
            ev['fields']['payout_tx'] = ''
            ev['fields']['payout_tx_lookup'] = ('not looked up: since edgenode 1.5.1 a payout\'s transaction is read from '
                                                'the blocks when the wallet rises, and this payout is older')
            again.append(ev)
    book['lookups'] = []
    return again


# ---------------------------------------------------------------------------- the ledger

def _unknown(what, value):
    return ValueError('payout search: unrecognized %s %s' % (what, json.dumps(value, default=str)[:120]))


def _address(value, what):
    if not isinstance(value, str) or not _ADDRESS.fullmatch(value):
        raise _unknown(what, value)
    return value.lower()


def _outputs_to(outputs, wallet):
    """(wei, the outputs as sent) of a send's or a coinbase's outputs to wallet."""
    if not isinstance(outputs, list):
        raise _unknown('outputs', outputs)
    total, mine = 0, []
    for out in outputs:
        if not isinstance(out, dict) or not isinstance(out.get('coins'), dict):
            raise _unknown('output', out)
        if _address(out.get('address'), 'output address') != wallet:
            continue
        amount = out['coins'].get('tfuelwei')
        if not isinstance(amount, str) or not amount.isdigit():
            raise _unknown('tfuelwei', amount)
        total += int(amount)
        mine.append(out)
    return total, mine


def _changes_to(changes, wallet):
    """(wei, the entries as sent) of a contract call's balance changes for wallet: the TFUEL it
    gained less the TFUEL it lost. An entry is {address, token_type, is_negative, delta}; delta is
    a JSON number, a whole number of wei without a sign. token_type 1 is TFUEL (the only one
    seen); an entry of another type is kept under the entries and not counted."""
    if changes is None:
        return 0, []
    entries = changes.get('BalanceChanges') if isinstance(changes, dict) else False
    if entries is None:
        return 0, []
    if not isinstance(entries, list):
        raise _unknown('balance changes', changes)
    total, mine = 0, []
    for entry in entries:
        if not isinstance(entry, dict):
            raise _unknown('balance change', entry)
        if _address(entry.get('address'), 'balance change address') != wallet:
            continue
        kind, negative, delta = entry.get('token_type'), entry.get('is_negative'), entry.get('delta')
        if _int(kind) is None or not isinstance(negative, bool) or _int(delta) is None or delta < 0:
            raise _unknown('balance change', entry)
        mine.append(entry)
        if kind == 1:
            total += -delta if negative else delta
    return total, mine


def credits(block, wallet, height):
    """What the finalized block at height pays wallet in TFUEL, as theta.GetBlockByHeight gives
    the block: a list of {'tx', 'kind', 'wei', 'from', 'to', 'height', 'time', 'as_reported'}.

    kind is 'send' (type 2: the wallet is one of the outputs; 'from' the addresses of the
    inputs), 'call' (type 7: the wallet has an entry in the call's balance_changes; 'from' the
    caller, 'to' the contract) or 'coinbase' (type 0: a staking reward). Raises Later for a
    block that is not finalized yet and ValueError for a shape this code does not know."""
    if not isinstance(block, dict) or not isinstance(block.get('transactions'), list):
        raise _unknown('block', block)
    status, stamp = block.get('status'), block.get('timestamp')
    if (block.get('chain_id') != 'mainnet' or str(block.get('height')) != str(height) or _int(status) is None
            or not isinstance(stamp, str) or not stamp.isdigit()):
        raise _unknown('block', {k: block.get(k) for k in ('chain_id', 'height', 'status', 'timestamp')})
    if status not in (4, 5, 6):
        raise Later('block %d is not finalized yet' % height)
    wallet = wallet.lower()
    found = []
    for tx in block['transactions']:
        if (not isinstance(tx, dict) or _int(tx.get('type')) is None or not isinstance(tx.get('hash'), str)
                or not _HASH.fullmatch(tx['hash'])):
            raise _unknown('transaction', {k: tx.get(k) for k in ('type', 'hash')} if isinstance(tx, dict) else tx)
        kind, raw = tx['type'], tx.get('raw')
        if kind not in (0, 2, 7):
            continue
        if not isinstance(raw, dict):
            raise _unknown('transaction', {'type': kind, 'raw': raw})
        if kind == 7:
            wei, mine = _changes_to(tx.get('balance_changes'), wallet)
            if wei <= 0:
                continue
            if not isinstance(raw.get('from'), dict) or not isinstance(raw.get('to'), dict):
                raise _unknown('contract call', {k: raw.get(k) for k in ('from', 'to')})
            sender, to, name = [_address(raw['from'].get('address'), 'caller')], _address(raw['to'].get('address'), 'contract'), 'call'
        else:
            wei, mine = _outputs_to(raw.get('outputs'), wallet)
            if wei <= 0:
                continue
            sender, to, name = [], '', 'coinbase'
            if kind == 2:
                if not isinstance(raw.get('inputs'), list) or not all(isinstance(i, dict) for i in raw['inputs']):
                    raise _unknown('inputs', raw.get('inputs'))
                sender, name = [_address(i.get('address'), 'input address') for i in raw['inputs']], 'send'
        found.append({'tx': tx['hash'].lower(), 'kind': name, 'wei': wei, 'from': sender, 'to': to,
                      'height': height, 'time': int(stamp), 'as_reported': mine})
    return found


def worker_of(credit):
    """The worker a credit pays, or None when it does not come from where Theta is known to pay."""
    if credit['kind'] == 'send' and ENCODER_PAYER in credit['from']:
        return 'encoder'
    if credit['kind'] == 'call' and credit['to'] == RENDERER_CONTRACT:
        return 'renderer'
    return None


def note_height(history, ts, height):
    """Keeps the chain's height at a reading of the wallet (history['heights'], by the reading's
    time), for the readings that begin or end a balance in history['points']."""
    heights = history.get('heights')
    if not isinstance(heights, dict):
        heights = history['heights'] = {}
    if _int(height) is not None and height > 0:
        heights[str(ts)] = height
    kept = set()
    for point in history.get('points') or []:
        if isinstance(point, list):
            kept.update(str(t) for t in point[0:1] + point[2:3] if _int(t) is not None)
    for key in [k for k in heights if k not in kept]:
        del heights[key]


def _notes(history):
    notes = history.get('searched')
    if not isinstance(notes, dict):
        notes = history['searched'] = {}
    return notes


def plan_searches(book, history, wallet):
    """Queues the search of the blocks for each rise of the wallet not looked at yet, and notes
    for a rise that cannot be searched why (history['searched'], by the first reading of the new
    balance): the older rule then says so in its event."""
    heights = history.get('heights') if isinstance(history.get('heights'), dict) else {}
    used = history.setdefault('paid_steps', [])
    notes = _notes(history)
    steps = list(_steps(history))
    for key in [k for k in notes if k not in {str(step[0]) for step in steps}]:
        del notes[key]
    for first, before, after, prev_last in steps:
        if first in used or str(first) in notes:
            continue
        low, high = _int(heights.get(str(prev_last))), _int(heights.get(str(first)))
        if low is None or high is None:
            notes[str(first)] = {'lookup': NOT_SEARCHED % 'no block height at the wallet\'s readings'}
            continue
        start = low - SEARCH_BEFORE_BLOCKS
        if high < low or high - start + 1 > SEARCH_MAX_BLOCKS:
            notes[str(first)] = {'lookup': NOT_SEARCHED % ('%d blocks between the wallet\'s two readings' % (high - low))}
            continue
        begin = max(start, low - SEARCH_FIRST_BLOCKS)
        notes[str(first)] = {'lookup': 'searching blocks %d to %d' % (start, high)}
        book['searches'].append({'first': first, 'prev_last': prev_last, 'wallet': wallet, 'before': before, 'after': after,
                                 'low': start, 'high': high, 'failed_runs': 0, 'found': [],
                                 'todo': list(range(begin, high + 1)) + list(range(begin - 1, start - 1, -1))})


def _whole_search(search):
    return (isinstance(search, dict) and isinstance(search.get('wallet'), str) and isinstance(search.get('todo'), list)
            and isinstance(search.get('found'), list)
            and all(_int(search.get(k)) is not None for k in ('first', 'prev_last', 'before', 'after', 'low', 'high', 'failed_runs'))
            and all(_int(h) is not None for h in search['todo'])
            and all(isinstance(c, dict) and _int(c.get('wei')) is not None for c in search['found']))


def run_searches(book, history, fetch, budget=SEARCH_BLOCKS_PER_RUN):
    """Reads up to budget blocks for the searches going on; returns (payout events, warnings).

    fetch(height) is theta.GetBlockByHeight's result, or raises Later (no answer now) or
    ValueError (an answer in a shape this code does not know: a warning, and that search ends).
    A search ends when the credits it found make up the rise, when its blocks are all read, or
    after SEARCH_FAILED_RUNS runs without an answer. Each credit from where Theta pays is a
    payout, sent at once; the rise is then used, as is one that is all staking rewards. Any
    other rise is left to the older rule, with what the search found for its event."""
    events, warnings = [], []
    book['searches'] = [search for search in book['searches'] if _whole_search(search)]
    for search in list(book['searches']):
        rise, gave_up = search['after'] - search['before'], ''
        while budget > 0 and search['todo'] and sum(c['wei'] for c in search['found']) < rise:
            height = search['todo'][0]
            try:
                found = credits(fetch(height), search['wallet'], height)
            except Later as exc:
                search['failed_runs'] += 1
                search['last_failure'] = str(exc)[:160]
                budget = 0
                break
            except ValueError as exc:
                gave_up = str(exc)[:200]
                warnings.append(gave_up)
                break
            budget -= 1
            search['todo'].pop(0)
            search['found'].extend(found)
        if (search['todo'] and not gave_up and search['failed_runs'] < SEARCH_FAILED_RUNS
                and sum(c['wei'] for c in search['found']) < rise):
            continue
        book['searches'].remove(search)
        events.extend(_finish(book, history, search, gave_up))
    return events, warnings


def _finish(book, history, search, gave_up):
    note = _notes(history).setdefault(str(search['first']), {})
    note.pop('tx', None)
    events = []
    for credit in search['found']:
        part = worker_of(credit)
        if part is not None:
            ev = ledger_event(credit, part, search)
            events.append(ev)
            book['waiting'].append({'part': part, 'wei': credit['wei'], 'at': credit['time'], 'event': ev})
    others = [c for c in search['found'] if worker_of(c) is None and c['kind'] != 'coinbase']
    span = 'blocks %d to %d' % (search['low'], search['high'])
    if events or (search['found'] and not others):
        history.setdefault('paid_steps', []).append(search['first'])
        note['lookup'] = 'read from the ledger'
    elif others:
        note['lookup'] = 'in %s the wallet is paid from %s, where Theta is not known to pay from' % (
            span, ', '.join(sorted({a for c in others for a in (c['from'] or [c['to']])})))
        if len(others) == 1 and others[0]['wei'] == search['after'] - search['before']:
            note['tx'] = others[0]['tx']
    elif gave_up:
        note['lookup'] = 'not found: ' + gave_up
    elif search['todo']:
        note['lookup'] = 'not found: Theta gave no block in %d runs (%s)' % (search['failed_runs'], search.get('last_failure') or 'no answer')
    else:
        note['lookup'] = 'not found in ' + span
    return events


def ledger_event(credit, part, search):
    """The event of a payout read from the ledger. The amount, the transaction and the time are
    the block's; id is payout:<transaction>. What the block says of the wallet is under
    native as it was sent, beside the two readings of the wallet that led to the search."""
    how = 'a send from Theta\'s payout wallet' if credit['kind'] == 'send' else 'a call to Theta\'s payout contract'
    native = {
        'worker': part, 'wallet': search['wallet'], 'matched': 'the ledger',
        'source': 'theta.GetBlockByHeight', 'height': str(credit['height']), 'timestamp': str(credit['time']),
        'payout_tx': credit['tx'], 'kind': credit['kind'], 'from': credit['from'], 'as_reported': credit['as_reported'],
        'wallet_before_tfuelwei': str(search['before']), 'wallet_before_last_read_at': _utc(search['prev_last']),
        'wallet_after_tfuelwei': str(search['after']), 'wallet_after_first_read_at': _utc(search['first']),
        'wallet_rise_wei': str(search['after'] - search['before']),
    }
    if credit['to']:
        native['contract'] = credit['to']
    return {
        'type': 'payout',
        'occurred_at': _utc(credit['time']),
        'id': 'payout:' + credit['tx'],
        'fields': {'payout_tfuelwei': str(credit['wei']), 'payout_worker': part,
                   'payout_summary': '%s paid %s TFUEL in block %d: %s' % (part, tfuel_text(credit['wei']), credit['height'], how),
                   'payout_tx': credit['tx'], 'payout_tx_lookup': 'read from block %d' % credit['height']},
        'native': native,
    }


def check(book, now_ts):
    """Pairs each payout read from the ledger with the fall of its worker's pending: returns
    (the workers whose fall was paired in this run, the payout events to send again).

    The fall is the payout's check, not its source: it is paired when it is of that worker, not
    larger than the payout (a pending that reads 0 for a while falls by all of it) and seen from
    AFTER_SECONDS before the payout to BEFORE_SECONDS after it. The event is sent again (same
    id) with the fall beside the ledger's record. A payout whose worker shows no such fall
    in that time stays as it was sent."""
    parts, again = set(), []
    drops = _open_drops(book)
    book['waiting'] = [w for w in book['waiting'] if isinstance(w, dict) and isinstance(w.get('part'), str)
                       and _int(w.get('wei')) is not None and _int(w.get('at')) is not None
                       and isinstance(w.get('event'), dict) and isinstance(w['event'].get('fields'), dict)
                       and isinstance(w['event'].get('native'), dict)]
    for entry in list(book['waiting']):
        near = sorted((d for d in drops if d['part'] == entry['part']), key=lambda d: abs(d['at'] - entry['at']))
        drop = next((d for d in near if d['at'] - BEFORE_SECONDS <= entry['at'] <= d['at'] + AFTER_SECONDS
                     and 0 < d['before']['wei'] - d['after']['wei'] <= entry['wei'] + TOLERANCE_WEI), None)
        if drop is None:
            if now_ts - entry['at'] > BEFORE_SECONDS + AFTER_SECONDS:
                book['waiting'].remove(entry)
            continue
        drops.remove(drop)
        book['waiting'].remove(entry)
        parts.add(entry['part'])
        ev = json.loads(json.dumps(entry['event']))
        if 'id' not in ev and 'job_id' in ev:
            ev['id'] = ev.pop('job_id')
        lag = drop['at'] - entry['at']
        ev['fields']['payout_summary'] += '; its pending fell from %s to %s TFUEL, seen %s the payment' % (
            tfuel_text(drop['before']['wei']), tfuel_text(drop['after']['wei']),
            '%s after' % _minutes(lag) if lag >= 0 else '%s before' % _minutes(lag))
        ev['native'].update({
            'pending_before_wei': str(drop['before']['wei']), 'pending_before_reported': drop['before'].get('native'),
            'pending_before_read_at': _utc(drop['before']['ts']),
            'pending_after_wei': str(drop['after']['wei']), 'pending_after_reported': drop['after'].get('native'),
            'pending_fell_at': _utc(drop['at'])})
        again.append(ev)
    return parts, again

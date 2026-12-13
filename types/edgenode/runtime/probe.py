"""Read-only local readiness and rich Theta Edge Node telemetry probe.

When invoked with --health (Docker HEALTHCHECK), only fast local process and
worker RPC checks run. When invoked without --health (by nfleet-node telemetry
collector), also gathers P2P peer count, encoder/renderer pending TFUEL,
active/completed job counts (persisted in /node-state/telemetry_state.json),
and on-chain wallet balances, TFUEL stake records and shared-wallet payments.
NFLEET_PROBE_MODE=check and --health perform no ledger mutations.

Every value is sent as its source reports it (App Type Standard v2): an amount Theta gives in wei
as that whole number, which the manifest declares with scale: 18; the encoder's pending as the
number in TFUEL it answers; a worker's answer of this run as a payload beside the figures read
from it. What an event's list shows is in the event's fields, and Theta's own record under native.

What a worker answers is sent as it answers it: 0 peers is 0 peers. A saved answer stands in
only for an answer that did not come, and for at most BRIDGE_SECONDS after the worker last
answered itself; a run that used a saved answer does not renew it. The wallet balances and the
pending TFUEL are different: a figure that is not read is sent as its last confirmed value with the
time it was confirmed, never as 0, and a pending figure that drops to 0 is held until the wallet
shows the payout (see Held figures below). The collector also watches
edgecore's chain state (peers, height, distance to Theta's latest finalized block) and says
since when it has not been in order.

The collector is also what restarts a node whose edgecore has lost its peers (recover.py holds
the rules and the limits): it restarts nothing in --health or check mode, and waits for running
jobs indefinitely on unstaked/unknown nodes (or up to 10 minutes on staked Elite Edge Nodes).
"""
from datetime import datetime, timezone
import copy
import decimal
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import sys
import threading
import time
import urllib.error
import urllib.request

import payouts
import recover
import staking

from start import (CONFIG, SUPERVISOR_EVENTS, SUPERVISOR_STATE, application, binary_alive,  # noqa: F401
                   boot_moment, ensure_encoder_data_path, load_state as load_supervisor_state, processes)

STATE_FILE = Path('/node-state/telemetry_state.json')
PARTNER_RPC_URL = 'https://theta-bridge-wallet-partner.thetatoken.org/rpc'
ACTIVE_ENCODER_STATUSES = {'downloading', 'transcoding', 'uploading', 'busy'}
# What an encoder that runs no job answers as its status: "available" and, after a finished job,
# "success" (the fleet's history from 16 Oct to 16 Nov 2026 holds these and the active ones, no
# other); "error" is a failed job the encoder still holds, which this probe ends.
IDLE_ENCODER_STATUSES = {'available', 'success', 'error'}
JOB_FRESH_SECONDS = 600
WEI_PER_TFUEL = 10 ** 18
SEED_REPLAY_GUARD_SECONDS = 3600
# The Theta server that gives the wallet balances is bounded separately, and
# the probe waits for them at most this long, a name lookup that hangs included. A figure that is
# not in by then is left out of the result, which says so in probe_warning; the app's status
# follows only what the local Edge Node client answers.
CHAIN_DEADLINE_SECONDS = 3.0
STAKING_DEADLINE_SECONDS = 8.0
# The blocks a run reads for a rise of the wallet (payouts.SEARCH_BLOCKS_PER_RUN of them) share
# this much time; what is not read by then is read in the next run.
PAYOUT_SEARCH_DEADLINE_SECONDS = 6.0
# A worker's saved answer may stand in for an answer that did not come for this long after the
# worker last answered itself, and no longer: one failed RPC call does not change the app's state.
BRIDGE_SECONDS = 900
# More than this many blocks behind Theta's latest finalized block, the node is not ready
# (CONNECTING). Theta closes a checkpoint every 100 blocks (about 11 minutes): a node further back
# has not seen the newest one. Measured 2026-11-16, a healthy node is 0 or 1 block behind, and a
# node whose height had stood still made up as many as 81,291 blocks within one minute.
BEHIND_BLOCKS = 100
# No peers, a height that does not move, or more than BEHIND_BLOCKS behind, for longer than this,
# and the node is stalled (DEGRADED). Measured 5 to 16 Nov 2026 on 14 nodes, the height stood
# still 44 times for 6 to 20 minutes (9 to 16 minutes on all six nodes of one host on 9 Nov),
# never for 21 to 57 minutes, and 16 times for 58 minutes to 160 hours.
STALL_SECONDS = 1800
# The clocks of the chain watch start again when no collector run saw the node for longer than
# this (the container was stopped or paused): what happened meanwhile was not observed.
WATCH_GAP_SECONDS = 300
# A missed call to Theta's servers is not a warning; none of them answering for this long is, the
# same one on every run until one answers. "Answering" is theta.GetStatus or theta.GetAccount of
# the partner RPC, asked on every run. On a working connection both fail in the same run for at
# most a couple of minutes; when an IP is rate-limited (403 Forbidden) or Theta's endpoints stop
# answering, every call times out for hours.
THETA_SILENT_SECONDS = 900
# Docker Hub publishes every Linux Edge Node release image under thetalabsorg/edgelauncher_mainnet.
# The collector checks its tag list at most once every 6 hours (retrying after 30 minutes on error),
# caches the result in launcher_release.json, and reports the running and newest release in the
# standard nfleet `components` list so `component_update_available` fires when Theta ships a new image.
LAUNCHER_IMAGE_REPO = 'thetalabsorg/edgelauncher_mainnet'
LAUNCHER_TAGS_URL = (
    'https://hub.docker.com/v2/repositories/thetalabsorg/edgelauncher_mainnet/tags/'
    '?page_size=50&ordering=last_updated'
)
LAUNCHER_RELEASE_TTL_SECONDS = 6 * 3600
LAUNCHER_RELEASE_RETRY_SECONDS = 1800
LAUNCHER_RELEASE_DEADLINE_SECONDS = 5.0
KNOWN_LAUNCHER_DIGESTS = {
    'sha256:26860ff19589e468aedfffd9cdd1dd694375590f1f1a8cb20ca829e05daee7dc': 'v1.4.0',
    'sha256:ad587ffbc52564df61fdde5e66293f9661d7f8df9161ee47ddadedbb006fe540': 'v1.4.4',
}


def _terminate_encoder_process(proc=Path('/proc')):
    killed = False
    for directory in proc.glob('[0-9]*'):
        try:
            if directory.joinpath('stat').read_text().split(') ', 1)[1].startswith('Z '):
                continue
            exe = str(directory.joinpath('exe').resolve(strict=True))
            if exe in ('/usr/bin/edgeencoder', '/bin/edgeencoder'):
                os.kill(int(directory.name), signal.SIGTERM)
                killed = True
        except (OSError, IndexError, ValueError):
            continue
    return killed


def running_jobs(encoder, renderer):
    """How many jobs the workers say they run right now, as (count, ''), or (None, why) when that
    is not known.

    encoder is edgeencoder.GetLocalStatus' own answer of this run and renderer
    edgerenderer.GetStatus'; False for a worker that is switched off, None for one that gave no
    answer. A status or a job list in a shape this code does not know is not known, never 0.
    """
    count = 0
    if encoder is not False:
        if not isinstance(encoder, dict) or not encoder:
            return None, 'edgeencoder gave no answer'
        status = encoder.get('status')
        low = status.strip().lower() if isinstance(status, str) else None
        if low in ACTIVE_ENCODER_STATUSES:
            count += 1
        elif low not in IDLE_ENCODER_STATUSES:
            return None, 'edgeencoder reports a status this probe does not know: ' + json.dumps(status, default=str)[:60]
    if renderer is not False:
        if not isinstance(renderer, dict) or not renderer:
            return None, 'edgerenderer gave no answer'
        current = renderer.get('current_jobs')
        if not isinstance(current, list):
            return None, 'edgerenderer.GetStatus: unrecognized current_jobs ' + json.dumps(current, default=str)[:60]
        count += len(current)
    return count, ''


def rpc(port, method, params=None, timeout=2.5):
    if params is None:
        params = []
    request = urllib.request.Request(
        f'http://127.0.0.1:{port}/rpc',
        json.dumps({'jsonrpc': '2.0', 'method': method, 'params': params, 'id': 1}).encode(),
        {'Content-Type': 'application/json'})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=timeout) as response:
        payload = json.loads(response.read(262144))
    if payload.get('id') != 1 or payload.get('error') or not isinstance(payload.get('result'), dict):
        raise ValueError('Native RPC did not return a result')
    return payload['result']


def _wei_to_tfuel(amount):
    """TFUEL from a whole, non-negative wei amount (int or integer string), for the words of a
    summary and for a ledger entry of edgenode <= 1.4.5; None for anything else. No figure is
    sent through it: an amount leaves the probe as the wei it is."""
    if isinstance(amount, bool):
        return None
    if isinstance(amount, float):
        if not amount.is_integer():
            return None
        amount = int(amount)
    if isinstance(amount, str):
        amount = amount.strip()
        if not amount.isdigit():
            return None
        amount = int(amount)
    if not isinstance(amount, int) or amount < 0:
        return None
    whole, frac = divmod(amount, WEI_PER_TFUEL)
    return round(whole + frac / WEI_PER_TFUEL, 6)


def _reward_wei(val, what, warnings, wrapped=False):
    """A job's reward as Theta reports it, in wei: edgeencoder's reward_tfuelwei string, or
    (wrapped) edgerenderer's {"amount": "<wei>", "token_name": "tfuel", "chain_id": "361"} object.
    Returns the whole wei as int; 0 for a reward Theta has not set ("" or, for the encoder, null).
    A shape this code does not recognize, or another token, is None and adds a warning: the event
    then carries no amount, which nfleet counts as an amount it could not read, never as 0."""
    if val == '' or (val is None and not wrapped):
        return 0
    amount, token = val, 'tfuel'
    if isinstance(val, dict):
        amount = val.get('amount')
        token = str(val.get('token_name') or val.get('type') or 'tfuel').strip().lower()
    elif wrapped:
        amount = None
    if token != 'tfuel':
        warnings.append('%s: reward in %s is not counted as TFUEL' % (what, token))
        return None
    if isinstance(amount, float) and amount.is_integer():
        amount = int(amount)
    wei = _whole_wei(amount.strip() if isinstance(amount, str) else amount)
    if wei is None:
        warnings.append('%s: unrecognized reward %s' % (what, json.dumps(val, sort_keys=True, default=str)[:120]))
    return wei


def _whole_wei(amount):
    """A whole, non-negative wei amount as int: an int or a decimal digit string. None for
    anything else."""
    if isinstance(amount, bool):
        return None
    if isinstance(amount, int):
        return amount if amount >= 0 else None
    if isinstance(amount, str) and amount.isascii() and amount.isdigit():
        return int(amount)
    return None


# ---- Held figures -------------------------------------------------------------------------------
# A figure a worker or Theta did not give is sent as its last confirmed value, with the time it was
# confirmed (<figure>_as_of, UTC) and why it is held (<figure>_held); it is never sent as 0. The
# manifest declares `as_of` on each such metric, which is how nfleet shows "as of 14:02".
HELD_MISSING = 'missing'            # no answer, or an answer in a shape this probe does not know
HELD_UNCONFIRMED = 'zero unconfirmed'  # a pending figure read 0 and no payout has shown yet
# A pending figure that drops to 0 from a positive value is held until the wallet shows the payout
# (payouts.py: a rise of the same amount) or this long has passed. Measured 25 Oct to 16 Nov 2026 on 14 nodes: renderer pending dropped to 0
# 76 times and came back to the same value whenever it came back (4 drops were followed by no
# figure), after up to 472 probes (7.9 hours, edgenode-0020 and -0021 on 29 Oct); encoder pending
# did so for single probes. A real payout (encoder, 1 Nov, five nodes) raised each wallet by
# exactly the pending amount, between 2 minutes before and 55 minutes after the pending read 0.
# Theta paid no renderer pending in that time.
ZERO_HOLD_SECONDS = 86400
WALLET_HISTORY_MAX = 200


def _encoder_pending_reading(answer):
    """edgeencoder.GetStatus' pending_tfuel as a reading {'wei', 'native'}, or (None, warning).

    Captured 16 Nov 2026 on edgenode-0007: a JSON number in TFUEL ("pending_tfuel": 16.855); the
    fleet's history holds no other shape. native is the number as JSON text."""
    if 'pending_tfuel' not in answer:
        return None, 'edgeencoder.GetStatus sent no pending_tfuel'
    value = answer['pending_tfuel']
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value != value or value in (float('inf'), -float('inf')) or value < 0:
        return None, 'edgeencoder.GetStatus: unrecognized pending_tfuel ' + json.dumps(value, default=str)[:80]
    native = json.dumps(value)
    return {'wei': int(decimal.Decimal(native) * WEI_PER_TFUEL), 'native': native}, ''


def _renderer_pending_reading(answer):
    """edgerenderer.GetStatus' pending_balances as a reading {'wei', 'native'}, or (None, warning).

    Captured 16 Nov 2026 on edgenode-0007: a list of {"token_name": "tfuel", "chain_id": "361",
    "amount": "<wei>", "token_address": null}; an empty list is 0. An entry in a shape this probe
    does not know makes the whole figure unknown, never 0. native is the list as JSON text."""
    balances = answer.get('pending_balances')
    if not isinstance(balances, list):
        return None, 'edgerenderer.GetStatus: unrecognized pending_balances ' + json.dumps(balances, default=str)[:80]
    total, warnings = 0, []
    for entry in balances:
        token = entry.get('token_name') if isinstance(entry, dict) else None
        wei = _whole_wei(entry.get('amount')) if isinstance(entry, dict) else None
        if not isinstance(token, str) or wei is None:
            return None, 'edgerenderer.GetStatus: unrecognized pending balance ' + json.dumps(entry, sort_keys=True, default=str)[:120]
        if token.strip().lower() != 'tfuel':
            warnings.append('renderer pending balance in %s is not counted as TFUEL' % token)
            continue
        total += wei
    return {'wei': total, 'native': json.dumps(balances, separators=(',', ':'))}, '; '.join(warnings)


# The pending figure each worker's reading is sent as. The as_of and held keys of both are
# <worker>_pending_tfuel_as_of and _held, as before 1.5.0.
PENDING_FIGURE = {'encoder': 'encoder_pending_tfuel', 'renderer': 'renderer_pending_tfuelwei'}


def _reported(fig, kind):
    """What the worker answered for a settled pending figure (its 'native', kept as JSON text),
    as the JSON value it was; None when there is none or it is not of `kind`."""
    native = fig.get('native') if isinstance(fig, dict) else None
    if not isinstance(native, str):
        return None
    try:
        value = json.loads(native)
    except ValueError:
        return None
    return value if isinstance(value, kind) and not isinstance(value, bool) else None


def _confirmed(entry):
    """A saved confirmed reading {'ts', 'wei', 'native', ...} when it is whole, else None."""
    if (isinstance(entry, dict) and isinstance(entry.get('ts'), int) and not isinstance(entry['ts'], bool)
            and isinstance(entry.get('wei'), int) and not isinstance(entry['wei'], bool) and entry['wei'] >= 0):
        return entry
    return None


def _wallet_points(state, wallet):
    """The wallet's confirmed TFUEL balances, [[first read, wei, last read], ...] oldest first, one
    per change (payouts.py matches its rises with the drops of pending)."""
    hist = state.get('wallet_history')
    if not isinstance(hist, dict) or hist.get('wallet') != wallet:
        hist = state['wallet_history'] = {'wallet': wallet, 'points': []}
    if not isinstance(hist.get('points'), list):
        hist['points'] = []
    return hist


def _note_wallet(state, wallet, ts, wei):
    """Records a confirmed TFUEL balance of the wallet: a new point when it differs from the last
    one, else the last point's last read. A point of edgenode <= 1.3.15 has no last read."""
    hist = _wallet_points(state, wallet)
    points = hist['points']
    if points and isinstance(points[-1], list) and len(points[-1]) in (2, 3) and points[-1][1] == wei:
        points[-1] = [points[-1][0], wei, ts]
    else:
        points.append([ts, wei, ts])
    keep = ts - ZERO_HOLD_SECONDS - payouts.BEFORE_SECONDS
    while len(points) > 1 and (points[1][0] <= keep or len(points) > WALLET_HISTORY_MAX):
        points.pop(0)
    first = points[0][0] if isinstance(points[0], list) and points[0] else ts
    hist['paid_steps'] = [t for t in hist.get('paid_steps') or [] if isinstance(t, int) and t >= first]
    hist.pop('payout_used_at', None)


def _settle_pending(store, readings, now_ts, paid_parts):
    """The pending figures to send, from this run's readings and the confirmed ones in `store`.

    readings is {part: reading or None} for each worker that is to run; paid_parts the workers
    whose payout the wallet showed in this run (payouts.match). A positive reading is confirmed
    as it is. A reading of 0 after a positive confirmed value is held (HELD_UNCONFIRMED) until
    the worker's payout shows or ZERO_HOLD_SECONDS have passed; no reading sends the confirmed
    value (HELD_MISSING), and without one no figure at all.

    Returns ({part: {'wei', 'native', 'ts', 'held'}} with wei None for no figure, and the holds
    at 0 that started or ended in this run:
    [{'part', 'outcome': HOLD_STARTED or how it ended, 'held': the confirmed reading held,
    'since': when it read 0, 'reading': this run's reading}]). A held figure adds no
    probe_warning: it would turn a HEALTHY app to WARNING for what is Theta's own pause, and
    <figure>_held says it."""
    out, zero, started, changes = {}, [], set(), []
    for part, reading in readings.items():
        last = _confirmed(store.get(part))
        if reading is None:
            out[part] = dict(last, held=HELD_MISSING) if last else {'wei': None, 'native': None, 'ts': None, 'held': HELD_MISSING}
            continue
        if reading['wei'] > 0 or last is None or last['wei'] == 0:
            since = last.get('zero_since') if last else None
            if isinstance(since, int) and not isinstance(since, bool):
                changes.append({'part': part, 'outcome': HOLD_CAME_BACK, 'held': last, 'since': since, 'reading': reading})
            store[part] = dict(reading, ts=now_ts)
            out[part] = dict(store[part], held='')
            continue
        since = last.get('zero_since')
        if isinstance(since, bool) or not isinstance(since, int):
            started.add(part)
        if part in started or since > now_ts:
            last['zero_since'] = now_ts
        zero.append(part)
    for part in zero:
        last = store[part]
        paid = part in paid_parts
        if paid or now_ts - last['zero_since'] >= ZERO_HOLD_SECONDS:
            changes.append({'part': part, 'outcome': HOLD_PAID if paid else HOLD_TIMED_OUT, 'held': last,
                            'since': last['zero_since'], 'reading': readings[part]})
            store[part] = dict(readings[part], ts=now_ts)
            out[part] = dict(store[part], held='')
        else:
            if part in started:
                changes.append({'part': part, 'outcome': HOLD_STARTED, 'held': last,
                                'since': last['zero_since'], 'reading': readings[part]})
            out[part] = dict(last, held=HELD_UNCONFIRMED)
    return out, changes


# How a hold at 0 started or ended, in the events pending_hold_started and pending_hold_ended.
HOLD_STARTED = 'held'
HOLD_CAME_BACK = 'came back'        # the worker sent a positive figure again: it was not paid
HOLD_PAID = 'paid'                  # the wallet rose by what was held: a payout event too
HOLD_TIMED_OUT = 'taken after 24 h'  # neither in ZERO_HOLD_SECONDS: the 0 is taken as it is
# Lists left out of the answer an event keeps: job URLs and the wallet's job history.
ANSWER_LISTS_LEFT_OUT = ('recent_jobs', 'past_jobs', 'current_jobs')
ANSWER_MAX_BYTES = 4096


def _answer_for_event(answer):
    """A worker's GetStatus answer as it sent it, for an event or a payload: its job lists
    replaced by how many entries they had (left_out), and nothing at all when the rest is over
    ANSWER_MAX_BYTES."""
    if not isinstance(answer, dict):
        return None
    kept = {k: v for k, v in answer.items() if k not in ANSWER_LISTS_LEFT_OUT}
    left_out = {k: len(answer[k]) if isinstance(answer[k], list) else type(answer[k]).__name__
                for k in ANSWER_LISTS_LEFT_OUT if k in answer}
    if left_out:
        kept['left_out'] = left_out
    return kept if len(json.dumps(kept, default=str)) <= ANSWER_MAX_BYTES else {'left_out': 'answer over %d bytes' % ANSWER_MAX_BYTES}


def _own_answer(name, answer, bridged):
    """A worker's answer of this run, or None: no answer, or a saved one standing in for it."""
    return answer if isinstance(answer, dict) and answer and name not in bridged else None


def _duration_text(seconds):
    hours, minutes = divmod(max(0, int(seconds)) // 60, 60)
    return '%d h %d min' % (hours, minutes) if hours else '%d min' % minutes


def _pending_hold_event(change, now_ts, answer):
    """The event of a hold at 0 that started or ended. Every figure is text or nested: a positive
    top-level number in an event becomes a reward row in nfleet."""
    part, outcome = change['part'], change['outcome']
    held_tfuel = '%g TFUEL' % _wei_to_tfuel(change['held']['wei'])
    reading_tfuel = '%g TFUEL' % _wei_to_tfuel(change['reading']['wei'])
    took = _duration_text(now_ts - change['since'])
    if outcome == HOLD_STARTED:
        summary = '%s pending read 0 after %s; held until the wallet shows a payout or 24 h' % (part, held_tfuel)
    elif outcome == HOLD_CAME_BACK:
        summary = '%s pending came back to %s after %s at 0 (held %s): not paid' % (part, reading_tfuel, took, held_tfuel)
    elif outcome == HOLD_PAID:
        summary = '%s pending of %s paid: the wallet rose by it, %s after it read 0' % (part, held_tfuel, took)
    else:
        summary = '%s pending read 0 for %s and the wallet did not show %s: taken as 0' % (part, took, held_tfuel)
    return {
        'type': 'pending_hold_started' if outcome == HOLD_STARTED else 'pending_hold_ended',
        'occurred_at': _utc_text(now_ts),
        'fields': {'hold_summary': summary, 'hold_outcome': outcome},
        'native': {
            'worker': part,  # not top level: a job event's 'worker' says whose job it is
            'held_wei': str(change['held']['wei']), 'held_reported': change['held'].get('native'),
            'held_confirmed_at': _utc_text(change['held']['ts']), 'zero_since': _utc_text(change['since']),
            'reading_wei': str(change['reading']['wei']), 'reading_reported': change['reading'].get('native'),
            'answer': _answer_for_event(answer),
        },
    }


def _put_figure(metrics, name, value, held, ts, stem=None):
    """A figure with its <stem>_as_of and <stem>_held, all three on every run: nfleet-node repeats
    a key a run leaves out for up to 30 minutes, so a held flag that was left out once the figure
    was confirmed again stayed on for 30 minutes (1.3.5, measured 16 Nov 2026 after single 3 s
    partner RPC misses). A current figure sends as_of None and held ''; no figure at all sends
    None with the reason it is missing. stem is the name the two keys are built from when it is
    not the figure's own: a figure that got a new name in 1.5.0 keeps its as_of and held keys."""
    stem = name if stem is None else stem
    metrics[name] = value
    metrics[stem + '_as_of'] = _utc_text(ts) if held and value is not None else None
    metrics[stem + '_held'] = held or ''


# ---- Jobs ---------------------------------------------------------------------------------------
# A job counts only as Theta lists it: in edgeencoder.GetStatus.recent_jobs or
# edgerenderer.GetStatus.past_jobs, completed when is_failed is false (and, for a render,
# is_finished true), failed when is_failed is true. Captured on edgenode-0007 on 16 Nov 2026
# (tests/fixtures/captured-jobs.json): an encoder job has exactly create_time, error, failed_at,
# finish_time, id, is_failed, reward_tfuelwei, start_time and type (no status; error and failed_at
# are "" on a job that did not fail), a render has is_finished, is_failed, error and failed_at (null
# on a job that did not fail). 918 of 918 jobs listed on 15 and 16 Nov were not failed. A job in
# another shape is a warning and is not counted.
#
# The encoder's own word that it no longer runs a job is not a completion: on edgenode-0008 on 16
# Nov, two jobs seen transcoding and uploading were never listed and Theta paid nothing for them.
# A job the encoder ran that Theta has not listed UNLISTED_AFTER_SECONDS after the encoder stopped
# running it is a job_ended_unlisted (unlisted_jobs_total); Theta listing it later still makes it
# completed or failed. The counters only go up: a job counted unlisted, completed or failed stays
# counted, as nfleet derives its windows from a counter's steps up. Measured on edgenode-0021 on 16
# Nov 2026 (15 s polls): two jobs that ended at 10:05:47 and 10:06:49 UTC were listed together at
# 10:12:44, 7 and 6 minutes later; Theta lists renders up to 11 minutes late.
UNLISTED_AFTER_SECONDS = 1800

# Theta's job fields kept verbatim on job events (App Type rule: capture data in its native format).
# upload_url, info (asset URLs) and assigned_to (the wallet) are left out.
NATIVE_JOB_FIELDS = {
    'encoder': ('id', 'type', 'reward_tfuelwei', 'is_failed', 'error', 'failed_at', 'create_time', 'start_time',
                'finish_time'),
    'renderer': ('id', 'type', 'status', 'reward', 'is_finished', 'is_failed', 'is_approved', 'error', 'failed_at',
                 'started_at', 'finished_at', 'status_updated_at'),
}
NATIVE_JOB_SOURCE = {'encoder': 'edgeencoder.GetStatus.recent_jobs', 'renderer': 'edgerenderer.GetStatus.past_jobs'}
# Theta's error text is kept up to this many characters (nfleet stores at most 16 KiB of an event).
JOB_ERROR_MAX_CHARS = 4096


def _native_job(worker, job):
    native = {'source': NATIVE_JOB_SOURCE[worker], 'job': {k: job[k] for k in NATIVE_JOB_FIELDS[worker] if k in job}}
    error = native['job'].get('error')
    if isinstance(error, str) and len(error) > JOB_ERROR_MAX_CHARS:
        native['job']['error'] = error[:JOB_ERROR_MAX_CHARS]
        native['error_chars'] = len(error)
    return native


def _job_outcome(worker, jid, job):
    """'completed' or 'failed' as Theta lists the job, or (None, warning) for a shape this probe
    does not know: an is_failed that is not a boolean, or a render neither finished nor failed."""
    failed = job.get('is_failed')
    if not isinstance(failed, bool):
        return None, '%s job %s: unrecognized is_failed %s' % (worker, jid, json.dumps(failed, default=str)[:40])
    if failed:
        return 'failed', ''
    if worker == 'renderer' and job.get('is_finished') is not True:
        return None, 'renderer job %s is listed neither finished nor failed (is_finished %s)' % (
            jid, json.dumps(job.get('is_finished'), default=str)[:40])
    return 'completed', ''


def _listed_id(job):
    """A listed job's id as text: encoder ids are strings ("job_..."), render ids integers. None for
    an entry without one."""
    jid = job.get('id') if isinstance(job, dict) else None
    if isinstance(jid, bool) or not isinstance(jid, (str, int)):
        return None
    return str(jid).strip() or None


def _record_failed(failed, events, worker, jid, parsed_ts, now_ts, emit, native):
    """Add a job Theta lists as failed to the failed ledger, once, and send job_failed when emit is
    true. Its reward is only in native: a failed job earns nothing."""
    key = worker + ':' + jid
    if key in failed:
        return
    failed[key] = {'job_id': jid, 'worker': worker, 'ts': parsed_ts if parsed_ts is not None else now_ts}
    if emit:
        ev = {'type': 'job_failed', 'id': jid, 'fields': {'worker': worker, 'status': 'failed'}, 'native': native}
        if parsed_ts is not None:
            ev['occurred_at'] = _utc_text(parsed_ts)
        events.append(ev)


def _listing_summary(source, jobs, time_key):
    """What a run's job list held, for a job_ended_unlisted event: how many jobs and the span of
    their times as Theta sends them."""
    times = sorted(j[time_key] for j in jobs if isinstance(j, dict) and isinstance(j.get(time_key), str) and j[time_key])
    return {'source': source, 'jobs_listed': len(jobs), 'oldest_' + time_key: times[0] if times else None,
            'newest_' + time_key: times[-1] if times else None}


def _end_unlisted(waiting, unlisted, ledgers, events, now_ts, checked, listed_ids=()):
    """Jobs the encoder stopped running: one Theta has listed since leaves `waiting`; one still not
    listed UNLISTED_AFTER_SECONDS after it ended, in a run that read Theta's list (`checked`, None
    otherwise), becomes a job_ended_unlisted. A job in this run's list in a shape the probe does
    not know (listed_ids) is listed: it waits, and its warning says why it is not counted."""
    for key in list(waiting):
        wait = waiting[key]
        if any(key in ledger for ledger in ledgers) or not isinstance(wait, dict):
            waiting.pop(key)
            continue
        ended = wait.get('ended_seen_at')
        if isinstance(ended, bool) or not isinstance(ended, int):
            waiting.pop(key)
            continue
        if checked is None or now_ts - ended < UNLISTED_AFTER_SECONDS or wait.get('job_id') in listed_ids:
            continue
        waiting.pop(key)
        unlisted[key] = {'job_id': wait.get('job_id'), 'worker': wait.get('worker'), 'ts': ended}
        last = wait.get('last_answer') if isinstance(wait.get('last_answer'), dict) else {}
        events.append({
            'type': 'job_ended_unlisted', 'id': wait.get('job_id'),
            'occurred_at': _utc_text(ended),
            'fields': {'worker': wait.get('worker'), 'last_status': last.get('status')},
            'native': {'source': 'edgeencoder.GetLocalStatus', 'last_answer': wait.get('last_answer'),
                       'ended_with': wait.get('ended_with'), 'checked': checked,
                       'checked_at': _utc_text(now_ts)},
        })


def _mark_listed_late(events, unlisted, now_ts):
    """A job_completed or job_failed of a job counted unlisted says when it ended unlisted."""
    for ev in events:
        if ev.get('type') not in ('job_completed', 'job_failed') or not isinstance(ev.get('fields'), dict):
            continue
        entry = unlisted.get('%s:%s' % (ev['fields'].get('worker'), ev.get('id')))
        if isinstance(entry, dict) and isinstance(entry.get('ts'), int):
            ev['fields']['ended_unlisted_at'] = _utc_text(entry['ts'])
            entry.setdefault('listed_at', now_ts)


def _summarize_warnings(warnings, limit=3):
    unique = list(dict.fromkeys(w for w in warnings if w))
    text = '; '.join(unique[:limit])
    return text + ('; (+%d more)' % (len(unique) - limit) if len(unique) > limit else '')


def _ledger_reward_raised(entry, reward):
    """Whether `reward` (wei, or None for one the probe could not read) is more than the ledger
    has for the job. An entry of edgenode <= 1.4.5 holds the reward in TFUEL rounded to 6
    decimals (reward_tfuel): it is compared as that version compared it, so the first run of
    this version sends no job again for the digits the rounding dropped."""
    if reward is None:
        return False
    known = entry.get('reward_wei')
    if isinstance(known, int) and not isinstance(known, bool):
        return reward > known
    return (_wei_to_tfuel(reward) or 0.0) > float(entry.get('reward_tfuel') or 0.0)


def _record_job(jobs_ledger, events, worker, jid, parsed_ts, now_ts, reward, status, emit, native=None):
    """Add a job to the ledger, or raise its reward. Emits one job_completed (same id, so nfleet
    replaces the stored event and counts the reward once) when emit is true. reward is Theta's
    whole wei, or None for a reward the probe could not read: the ledger then holds 0, so that a
    reward read later raises it, and the event carries no amount. `native` is the source's job as
    reported."""
    key = worker + ':' + jid
    entry = jobs_ledger.get(key) if isinstance(jobs_ledger.get(key), dict) else None
    if entry is None:
        jobs_ledger[key] = {'job_id': jid, 'worker': worker, 'ts': parsed_ts if parsed_ts is not None else now_ts,
                            'reward_wei': reward or 0, 'status': status}
    elif _ledger_reward_raised(entry, reward):
        entry.pop('reward_tfuel', None)
        entry.update(reward_wei=reward, status=status)
        if parsed_ts is not None:
            entry['ts'] = parsed_ts
    else:
        return
    if emit:
        fields = {'worker': worker, 'status': status}
        if reward is not None:
            fields['reward_tfuelwei'] = str(reward)
        ev = {'type': 'job_completed', 'id': jid, 'fields': fields}
        if parsed_ts is not None:
            ev['occurred_at'] = _utc_text(parsed_ts)
        if native:
            ev['native'] = native
        events.append(ev)


def _should_emit(seeded, seeded_at, parsed_ts, now_ts):
    """Whether a newly listed job (or a raised reward) is live activity rather than history.

    Before a worker's ledger is seeded, only jobs that finished in the last 10 minutes count; the
    rest of Theta's past_jobs/recent_jobs is history. Once seeded, any job is live however late
    Theta lists it (renders appear in past_jobs up to ~11 minutes after finishing), except jobs
    that finished well before the seed: those mean the first listing came back short."""
    if not seeded:
        return parsed_ts is not None and now_ts - parsed_ts <= JOB_FRESH_SECONDS
    return parsed_ts is None or parsed_ts >= seeded_at - SEED_REPLAY_GUARD_SECONDS


def _parse_timestamp(val, fallback):
    if isinstance(val, (int, float)) and val > 0:
        return int(val / 1000) if val > 1e12 else int(val)
    if isinstance(val, str) and val.strip():
        s = val.strip()
        if s.isdigit():
            v = int(s)
            return int(v / 1000) if v > 1e12 else v
        try:
            if s.endswith('Z'):
                s = s[:-1] + '+00:00'
            return int(datetime.fromisoformat(s).timestamp())
        except ValueError:
            pass
    return fallback


def _saved_answer(answers, name, now_ts):
    """The worker's own last answer to `name` ({'ts': when, ...}) when it is at most BRIDGE_SECONDS
    old, else None. Only a run in which the worker answered itself writes these."""
    entry = answers.get(name) if isinstance(answers, dict) else None
    if not isinstance(entry, dict) or isinstance(entry.get('ts'), bool) or not isinstance(entry.get('ts'), int):
        return None
    return entry if 0 <= now_ts - entry['ts'] <= BRIDGE_SECONDS else None


WORKER_BINARY = {'core': 'edgecore', 'encoder': 'edgeencoder', 'renderer': 'edgerenderer'}


def _no_answer(answers, name, now_ts):
    """Words for an RPC that gave no answer: since when, if the worker ever answered itself."""
    entry = answers.get(name)
    ts = entry.get('ts') if isinstance(entry, dict) else None
    if isinstance(ts, bool) or not isinstance(ts, int) or ts > now_ts:
        return 'gave no answer'
    return 'has not answered since ' + _since(ts, now_ts)


def _block_height(value):
    """edgecore's current_height as an int: a decimal string as edgecore.GetStatus sends it
    ("36707314", and "0" on a node that has no chain yet) or a whole number. None for anything
    else, which the caller reports as a shape it does not know, never as height 0."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, str) and value.isascii() and value.isdigit():
        return int(value)
    return None


def _utc_text(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def _since(ts, now_ts):
    """A time for an operator to read: 05:53 UTC today, 15 Nov 05:53 UTC on another day."""
    then, now = datetime.fromtimestamp(ts, timezone.utc), datetime.fromtimestamp(now_ts, timezone.utc)
    if then.date() == now.date():
        return then.strftime('%H:%M UTC')
    return '%d %s' % (then.day, then.strftime('%b %H:%M UTC'))


def _clock(watch, key, now_ts):
    """The start time a chain-watch clock holds, or None. A time ahead of now (the host's clock
    was set back) is not kept."""
    ts = watch.get(key)
    if isinstance(ts, bool) or not isinstance(ts, int) or ts > now_ts:
        return None
    return ts


def _watch_chain(watch, now_ts, height, peer_count, theta_height):
    """Follows edgecore's chain state from one collector run to the next.

    height and peer_count are what edgecore itself answered in this run, None for an answer that
    did not come or was not understood (a saved answer is not passed in); theta_height is Theta's
    latest finalized height from this run, or None. `watch` is the saved state and is updated.
    Every clock starts and runs on edgecore's own answers only; what was last seen stands for
    BRIDGE_SECONDS without a new answer, and is not reported after that.

    Returns (figures, synced, progressing, reasons, fault):
      figures      block_height_since, no_peers_since (UTC texts or None) and blocks_behind
      synced       False: more than BEHIND_BLOCKS behind Theta, or height 0; True: not; None: not known
      progressing  False once the node has been without peers, without a moving height, or behind,
                   for longer than STALL_SECONDS
      reasons      sentences that say what is wrong and since when
      fault        None, or (kind, since, seconds): what a restart of the node could mend, since
                   when, and for how long edgecore's own answers have shown it. 'no_peers', or
                   'height' for a height that has stood still for WATCH_GAP_SECONDS and more while
                   the node is not level with Theta; the one that has lasted longer.
    """
    seen = _clock(watch, 'observed_at', now_ts)
    if seen is None or now_ts - seen > WATCH_GAP_SECONDS:
        watch.clear()
    watch['observed_at'] = now_ts

    def fresh(key):
        at = _clock(watch, key, now_ts)
        return at is not None and now_ts - at <= BRIDGE_SECONDS

    if height is not None:
        if watch.get('height') != height or _clock(watch, 'height_since', now_ts) is None:
            watch['height'], watch['height_since'] = height, now_ts
        watch['height_seen'] = now_ts
    if peer_count is not None:
        if peer_count > 0:
            watch.pop('no_peers_since', None)
        elif _clock(watch, 'no_peers_since', now_ts) is None:
            watch['no_peers_since'] = now_ts
        watch['peers_seen'] = now_ts
    elif not fresh('peers_seen'):
        watch.pop('no_peers_since', None)

    behind = None
    if height is not None and theta_height is not None:
        behind = max(0, theta_height - height)
    synced = None
    if height == 0:
        synced = False
    elif behind is not None:
        synced = behind <= BEHIND_BLOCKS
    if synced is not None:
        watch['synced'], watch['synced_at'] = synced, now_ts
    elif isinstance(watch.get('synced'), bool) and fresh('synced_at'):
        synced = watch['synced']  # not compared in this run: the last comparison stands
    if synced is False:
        if _clock(watch, 'behind_since', now_ts) is None:
            watch['behind_since'] = now_ts
    else:
        watch.pop('behind_since', None)

    no_peers_since = _clock(watch, 'no_peers_since', now_ts)
    behind_since = _clock(watch, 'behind_since', now_ts)
    height_since = _clock(watch, 'height_since', now_ts) if fresh('height_seen') else None
    known_height = watch.get('height')
    # How long the height is known to have stood still: between edgecore's own answers. A height
    # that stands still while the node is level with Theta is Theta's own pause, not the node's.
    still = watch['height_seen'] - height_since if height_since is not None else 0
    stuck = still > STALL_SECONDS and synced is not True
    peers_seen = _clock(watch, 'peers_seen', now_ts) or 0
    progressing = not (
        stuck
        or (no_peers_since is not None and peers_seen - no_peers_since > STALL_SECONDS)
        or (behind_since is not None and now_ts - behind_since > STALL_SECONDS))

    reasons = []
    if no_peers_since is not None:
        reasons.append('edgecore has had no peers since ' + _since(no_peers_since, now_ts))
    if synced is False:
        if height_since is not None and known_height == 0:
            reasons.append('edgecore reports block height 0')
        elif behind is not None:
            reasons.append("edgecore is {:,} blocks behind Theta's latest finalized block {:,}".format(behind, theta_height))
        else:
            reasons.append('edgecore was more than %d blocks behind Theta when last compared, at %s'
                           % (BEHIND_BLOCKS, _since(watch['synced_at'], now_ts)))
    if stuck or (reasons and still >= WATCH_GAP_SECONDS):
        reasons.append("edgecore's block height {:,} has not moved since {}".format(known_height, _since(height_since, now_ts)))

    fault = None
    lost = peers_seen - no_peers_since if no_peers_since is not None else None
    held = still if synced is not True and still >= WATCH_GAP_SECONDS else None
    if lost is not None and (held is None or lost >= held):
        fault = ('no_peers', no_peers_since, lost)
    elif held is not None:
        fault = ('height', height_since, held)

    figures = {
        'blocks_behind': behind,
        'block_height_since': _utc_text(height_since) if height_since is not None else None,
        'no_peers_since': _utc_text(no_peers_since) if no_peers_since is not None else None,
    }
    return figures, synced, progressing, reasons, fault


def _load_state(path=STATE_FILE):
    try:
        if path.is_file():
            data = json.loads(path.read_text())
            if isinstance(data, dict):
                return data
            raise ValueError('Telemetry ledger is not an object')
    except (OSError, ValueError, TypeError) as exc:
        return {'_state_error': str(exc)}
    return {}


def _save_state(state, path=STATE_FILE):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix('.tmp')
        with tmp.open('w') as output:
            json.dump(state, output, sort_keys=True)
            output.flush()
            os.fsync(output.fileno())
        tmp.replace(path)
        return True
    except OSError:
        return False


SUPERVISOR_EVENT_TYPES = ('worker_down', 'worker_restarts_stopped', 'anycast_db_repaired')


def _supervisor_event_time(rec, now_ts, moment):
    """When a record of start.py happened, as (time, the time start.py wrote when it is not used).

    start.py runs in the first seconds after the host starts, and on a host that reads its
    hardware clock wrongly the wall clock is hours ahead just then (measured: 6.0 h for 62 to
    65 s after every boot); nfleet-node refuses an event dated more than 5 minutes ahead. So a
    record is dated by the host's own count of seconds when the host has not started since:
    now, less the seconds that have passed. Otherwise the time written stands when it is not
    ahead of now, and now stands in for one that is. The time written is given back only when
    it is more than a minute from the one used: then the clock was wrong, or was set since."""
    written = rec.get('occurred_at') if isinstance(rec.get('occurred_at'), str) else ''
    written_ts = _parse_timestamp(written, None) if written else None
    then = rec.get('moment') if isinstance(rec.get('moment'), dict) else {}
    try:
        if moment and then.get('boot_id') and then['boot_id'] == moment.get('boot_id'):
            ago = float(moment['uptime_seconds']) - float(then['uptime_seconds'])
            if ago >= 0:
                dated = int(now_ts - ago)
                differs = written and (written_ts is None or abs(written_ts - dated) > 60)
                return _utc_text(dated), (written if differs else '')
    except (KeyError, TypeError, ValueError):
        pass
    if written_ts is not None and written_ts <= now_ts:
        return written, ''
    return _utc_text(now_ts), written


def _drain_supervisor_events(path, now_ts=None, moment=None):
    """Return the records start.py wrote (a restart for a worker that was down, the end of such
    restarts, a repair of anycast's database at start) as events, then clear them."""
    try:
        if not path.is_file():
            return []
        records = json.loads(path.read_text())
        path.unlink()
    except (OSError, ValueError, TypeError):
        return []
    if not isinstance(records, list):
        return []
    now_ts = int(time.time()) if now_ts is None else now_ts
    events = []
    for rec in records:
        if not isinstance(rec, dict) or rec.get('type') not in SUPERVISOR_EVENT_TYPES:
            continue
        ev = {k: rec[k] for k in ('type', 'worker', 'binary', 'down_seconds', 'exit_code', 'restart_reason',
                                  'worker_said', 'attempt', 'restarts', 'summary', 'native') if k in rec}
        if 'occurred_at' in rec or 'moment' in rec:
            ev['occurred_at'], written = _supervisor_event_time(rec, now_ts, moment)
            if written:
                ev['written_at'] = written
        # The same two columns a restart by recover.py has, for the node page's list of restarts.
        worker, said = rec.get('worker'), rec.get('worker_said')
        said = ' (%s)' % said if isinstance(said, str) and said else ''
        down = rec.get('down_seconds')
        if rec['type'] == 'worker_down':
            if isinstance(worker, str) and isinstance(down, int) and not isinstance(down, bool):
                attempt = rec.get('attempt') if isinstance(rec.get('attempt'), dict) else {}
                by = 'supervisor'
                if attempt.get('restart') and attempt.get('of'):
                    by = 'supervisor, restart %s of %s for this reason' % (attempt['restart'], attempt['of'])
                ev['fields'] = {'restart_summary': 'restarted the node: the %s worker was down for %d s%s' % (worker, down, said),
                                'restart_by': by}
        elif rec['type'] == 'worker_restarts_stopped':
            made = rec['restarts'].get('made') if isinstance(rec.get('restarts'), dict) else None
            if isinstance(worker, str):
                ev['fields'] = {'restart_summary': 'did not restart the node again: the %s worker was down again after %s restarts in a row%s'
                                                   % (worker, made if made is not None else 'its', said),
                                'restart_by': 'supervisor'}
        elif isinstance(rec.get('summary'), str):
            ev['fields'] = {'restart_summary': rec['summary'], 'restart_by': 'the start of the container'}
        events.append(ev)
    return events


def _supervisor_words(supervisor, checks, app_id=''):
    """What start.py found and decided, for an operator, the cause first: (words, blocked).
    `blocked` is True when the node cannot come up by itself: its container is not restarted any
    more, or anycast's database has damage that was not mended."""
    words, blocked = [], False
    database = supervisor.get('anycast_db') if isinstance(supervisor.get('anycast_db'), dict) else {}
    if database.get('state') in ('damaged', 'unrecognized') and isinstance(database.get('summary'), str):
        words.append(database['summary'])
        blocked = database['state'] == 'damaged'
    words.extend(note for note in database.get('notes') or [] if isinstance(note, str))
    holding = supervisor.get('holding') if isinstance(supervisor.get('holding'), dict) else None
    failures = supervisor.get('failures') if isinstance(supervisor.get('failures'), dict) else {}
    if holding and isinstance(holding.get('worker'), str):
        blocked = True
        said = holding.get('reason') if isinstance(holding.get('reason'), str) and holding['reason'] else \
            'it left no reason in the output'
        words.append("%s keeps ending at start (%s): the node restarted its container %s times in a row for it and "
                     "restarts it no more. When the cause is mended, 'nfleet app restart %s' starts the node again "
                     "and its restarts are counted anew"
                     % (holding['worker'], said, holding.get('restarts'), app_id or '<app-id>'))
    else:
        for worker, failure in sorted(failures.items()):
            if checks.get(worker) is False and isinstance(failure, dict):
                said = failure.get('said') or failure.get('launcher_said')
                if isinstance(said, str) and said:
                    words.append('%s ended: %s' % (worker, said))
    return words, blocked


def _get_account(wallet, timeout):
    """The wallet's settled coins from the Theta partner RPC as Theta sends them: (tfuelwei,
    thetawei), whole wei as decimal text. A coin in another shape is a ValueError, never 0."""
    req = urllib.request.Request(
        PARTNER_RPC_URL,
        json.dumps({
            'jsonrpc': '2.0',
            'method': 'theta.GetAccount',
            'params': [{'address': wallet}],
            'id': 1,
        }).encode(),
        {'Content-Type': 'application/json', 'User-Agent': 'nfleet-probe/2.0'},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read(65536))
    err = payload.get('error')
    if isinstance(err, dict) and 'not found' in str(err.get('message', '')).lower():
        return '0', '0'  # an account the chain has never seen holds nothing
    if err:
        raise staking.Retry('theta.GetAccount: ' + json.dumps(err, sort_keys=True, default=str)[:160])
    if not isinstance(payload.get('result'), dict):
        raise ValueError('the partner RPC answered without a result')
    coins = payload['result'].get('coins')
    native = tuple(coins.get(k) if isinstance(coins, dict) else None for k in ('tfuelwei', 'thetawei'))
    if any(_whole_wei(v) is None or not isinstance(v, str) for v in native):
        raise ValueError('unrecognized coins ' + json.dumps(coins, sort_keys=True, default=str)[:120])
    return native


def _watch_theta(state, now_ts, answered, failed, why):
    """Follows whether Theta's servers answer this node, from one collector run to the next.
    Returns the warning once none has answered for THETA_SILENT_SECONDS, else ''."""
    watch = state.get('theta_watch') if isinstance(state.get('theta_watch'), dict) else {}
    last, silent = _clock(watch, 'last_run', now_ts), _clock(watch, 'silent_since', now_ts)
    answered_at = _clock(watch, 'answered_at', now_ts)
    if last is None or now_ts - last > WATCH_GAP_SECONDS:
        silent = None  # the runs in between were not observed
    if answered:
        silent, answered_at = None, now_ts
    elif failed and silent is None:
        silent = now_ts
    state['theta_watch'] = {'last_run': now_ts, 'silent_since': silent, 'answered_at': answered_at}
    if silent is None or now_ts - silent < THETA_SILENT_SECONDS:
        return ''
    since = answered_at if answered_at is not None and answered_at <= silent else silent
    return "Theta's servers have not answered since %s: %s" % (_since(since, now_ts), why)


def _within_deadline(calls, deadline):
    """Runs calls ({name: fn}) at the same time and waits for them at most deadline seconds.

    Returns {name: (True, value)} or {name: (False, reason)}; a call that has not returned by
    then is (False, 'no answer within N s') and is left running in a thread the probe does not
    wait for when it exits.
    """
    results = {}

    def run(name, fn):
        try:
            results[name] = (True, fn())
        except (OSError, ValueError, TypeError, KeyError, urllib.error.URLError) as exc:
            results[name] = (False, str(exc) or type(exc).__name__)

    threads = [threading.Thread(target=run, args=(name, fn), daemon=True) for name, fn in calls.items()]
    end = time.monotonic() + deadline
    for t in threads:
        t.start()
    for t in threads:
        t.join(max(0.0, end - time.monotonic()))
    done = dict(results)
    return {name: done.get(name, (False, f'no answer within {deadline:g} s')) for name in calls}


def launcher_version_key(tag):
    """(major, minor, patch) for a release tag vX.Y.Z, or None for latest/diagnostic/pre-release tags."""
    if not isinstance(tag, str):
        return None
    match = re.fullmatch(r'v([0-9]+)\.([0-9]+)\.([0-9]+)', tag.strip())
    return (int(match[1]), int(match[2]), int(match[3])) if match else None


def _valid_sha256_digest(value):
    return isinstance(value, str) and bool(re.fullmatch(r'sha256:[0-9a-f]{64}', value.strip()))


def parse_launcher_tags(payload):
    """Newest release tag and digest->tag map from Docker Hub's repository tags response."""
    if not isinstance(payload, dict) or not isinstance(payload.get('results'), list):
        raise ValueError('unrecognized Docker Hub tags response')
    releases = []
    digests = {}
    digest_by_tag = {}
    for entry in payload['results']:
        if not isinstance(entry, dict) or not isinstance(entry.get('name'), str):
            raise ValueError('unrecognized Docker Hub tag entry')
        tag = entry['name'].strip()
        key = launcher_version_key(tag)
        if key is None:
            continue
        releases.append(tag)
        candidates = []
        if _valid_sha256_digest(entry.get('digest')):
            candidates.append(entry['digest'].strip())
        images = entry.get('images')
        if images is not None:
            if not isinstance(images, list):
                raise ValueError('unrecognized Docker Hub tag images list')
            for img in images:
                if not isinstance(img, dict):
                    raise ValueError('unrecognized Docker Hub tag image entry')
                if img.get('architecture') in (None, '', 'amd64') and _valid_sha256_digest(img.get('digest')):
                    candidates.append(img['digest'].strip())
        if candidates:
            digest_by_tag[tag] = candidates[0]
        for digest in candidates:
            prev = digests.get(digest)
            if prev is None or key > launcher_version_key(prev):
                digests[digest] = tag
    if not releases:
        raise ValueError('Docker Hub response lists no edgelauncher_mainnet release tag')
    newest = max(set(releases), key=launcher_version_key)
    return {'latest': newest, 'latest_digest': digest_by_tag.get(newest, ''), 'digests': digests}


def fetch_launcher_tags(url=LAUNCHER_TAGS_URL, deadline=LAUNCHER_RELEASE_DEADLINE_SECONDS):
    def fetch():
        req = urllib.request.Request(url, headers={'User-Agent': 'nfleet-edgenode-probe/1.0'})
        with urllib.request.urlopen(req, timeout=max(1.0, deadline - 0.5)) as resp:
            raw = resp.read(2 * 1024 * 1024 + 1)
        if len(raw) > 2 * 1024 * 1024:
            raise ValueError('Docker Hub tags response exceeds 2 MiB')
        return json.loads(raw.decode('utf-8'))

    ok, value = _within_deadline({'tags': fetch}, deadline)['tags']
    if not ok:
        raise OSError(value)
    return value


def latest_launcher_release(now_ts, cache_path, fetch=None):
    """Newest published edgelauncher_mainnet release, cached; a failed lookup keeps the last good result."""
    cached = {}
    try:
        loaded = json.loads(Path(cache_path).read_text())
        if isinstance(loaded, dict):
            cached = loaded
    except (OSError, ValueError):
        cached = {}
    attempted = cached.get('attempted_ts')
    ttl = LAUNCHER_RELEASE_RETRY_SECONDS if cached.get('error') else LAUNCHER_RELEASE_TTL_SECONDS
    valid_attempt = isinstance(attempted, int) and not isinstance(attempted, bool) and 0 <= now_ts - attempted < ttl
    if fetch is None or valid_attempt:
        return cached
    result = dict(cached)
    result['attempted_ts'] = now_ts
    try:
        parsed = parse_launcher_tags(fetch())
        result.update({
            'latest': parsed['latest'],
            'latest_digest': parsed['latest_digest'],
            'digests': parsed['digests'],
            'checked_at': _utc_text(now_ts),
            'error': '',
        })
    except Exception as exc:  # noqa: BLE001 - lookup failure is reported in check_error, never fatal
        result['error'] = (str(exc) or type(exc).__name__)[:200]
    _save_state(result, Path(cache_path))
    return result


def parse_launcher_image(image_ref, digests=None):
    """Resolve settings['image'] to (installed_version, sha256_digest, is_official_repo)."""
    if not isinstance(image_ref, str) or not image_ref.strip():
        return '', '', False
    ref = image_ref.strip()
    name_tag, _, digest_part = ref.partition('@')
    digest = digest_part.strip() if _valid_sha256_digest(digest_part) else ''
    slash = name_tag.rfind('/')
    colon = name_tag.rfind(':')
    if colon > slash:
        repo, tag = name_tag[:colon], name_tag[colon + 1:].strip()
    else:
        repo, tag = name_tag, ''
    for prefix in ('docker.io/', 'index.docker.io/'):
        if repo.startswith(prefix):
            repo = repo[len(prefix):]
            break
    official = repo == LAUNCHER_IMAGE_REPO
    known = dict(KNOWN_LAUNCHER_DIGESTS)
    if isinstance(digests, dict):
        for k, v in digests.items():
            if _valid_sha256_digest(k) and launcher_version_key(v) is not None:
                known[k.strip()] = v.strip()
    if official and digest and digest in known:
        version = known[digest]
    elif tag and tag != 'latest':
        version = tag
    elif digest:
        version = 'sha256:' + digest.split(':', 1)[1][:12]
    else:
        version = tag
    return version, digest, official


def launcher_component(image_ref, release=None):
    """Standard nfleet probe component entry for the Theta Edge Node launcher image."""
    release = release if isinstance(release, dict) else {}
    installed, digest, official = parse_launcher_image(image_ref, release.get('digests'))
    if not installed:
        return None
    comp = {
        'name': 'edgelauncher',
        'label': 'Edge Node launcher',
        'version': installed,
        'source': 'docker:' + LAUNCHER_IMAGE_REPO if official else str(image_ref).strip()[:200],
    }
    latest = release.get('latest') if isinstance(release.get('latest'), str) else ''
    latest_key = launcher_version_key(latest)
    if official and latest_key is not None:
        comp['latest'] = latest
        installed_key = launcher_version_key(installed)
        if installed_key is not None:
            comp['update_available'] = latest_key > installed_key
        elif digest and _valid_sha256_digest(release.get('latest_digest')):
            comp['update_available'] = digest != release['latest_digest'].strip()
        else:
            comp['update_available'] = False
    if isinstance(release.get('checked_at'), str) and release['checked_at']:
        comp['checked_at'] = release['checked_at']
    if isinstance(release.get('error'), str) and release['error']:
        comp['check_error'] = release['error'][:200]
    return comp


def _wallet_cache(state, wallet, now_ts):
    """The wallet's last confirmed coins {'wallet', 'fetched_at', 'tfuelwei', 'thetawei'}, or None."""
    cached = state.get('chain_cache')
    if (not isinstance(cached, dict) or cached.get('wallet') != wallet
            or isinstance(cached.get('fetched_at'), bool) or not isinstance(cached.get('fetched_at'), int)
            or cached['fetched_at'] > now_ts
            or any(_whole_wei(cached.get(k)) is None or not isinstance(cached.get(k), str) for k in ('tfuelwei', 'thetawei'))):
        return None
    return cached


def _payout_block(height):
    """theta.GetBlockByHeight's result for the search of a payout (payouts.run_searches). No
    answer, a refusal or a page that is not JSON raises payouts.Later: asked again in the next
    run. An answer in another shape raises ValueError, for the search to name."""
    try:
        return staking.call('theta.GetBlockByHeight', {'height': str(height)})
    except staking.Retry as exc:
        raise payouts.Later(str(exc)[:160]) from exc
    except json.JSONDecodeError as exc:
        raise payouts.Later('not a JSON answer: ' + str(exc)[:80]) from exc
    except OSError as exc:  # urllib.error.URLError is one
        raise payouts.Later((str(exc) or type(exc).__name__)[:160]) from exc


def _chain_height(metrics):
    """The chain's height in this run, kept with a reading of the wallet so that a rise can be
    looked for in the blocks: Theta's finalized height as the partner servers gave it, else the
    node's own. None when neither is known."""
    for key in ('theta_finalized_height', 'block_height'):
        height = metrics.get(key)
        if isinstance(height, int) and not isinstance(height, bool) and height > 0:
            return height
    return None


def _account_answer(wallet, timeout):
    """theta.GetAccount as ('ok', coins), or why not: ('failed', reason) when Theta gave no usable
    answer (no answer, a refusal, an HTML error page), ('unrecognized', reason) for an answer in a
    shape this probe does not know."""
    try:
        return 'ok', _get_account(wallet, timeout)
    except staking.TRANSPORT as exc:
        return 'failed', str(exc) or type(exc).__name__
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        return 'unrecognized', str(exc) or type(exc).__name__


def _balance_line(state, now_ts):
    """balance_lookup: "read 14:02 UTC", or which lookup failed, when and why, and as of when the
    balance is."""
    cached = state.get('chain_cache') if isinstance(state.get('chain_cache'), dict) else {}
    read = cached.get('fetched_at') if _wallet_cache(state, cached.get('wallet'), now_ts) else None
    lookup = state.get('balance_lookup') if isinstance(state.get('balance_lookup'), dict) else {}
    if lookup.get('failed_at') != now_ts:
        return 'read ' + _since(read, now_ts) if read else None
    line = 'lookup failed at %s (%s)' % (_since(now_ts, now_ts), str(lookup.get('error', ''))[:160])
    return line + ('; balance as of ' + _since(read, now_ts) if read else '; never read')


def _wallet_figures(cached, held, lookup_line):
    """The node wallet's figures: coins.tfuelwei and coins.thetawei of theta.GetAccount as whole
    numbers of wei (cached is the last confirmed coins, None for none), each with its as_of and
    held keys, which keep the names they had before 1.5.0."""
    figures = {'balance_lookup': lookup_line}
    for name, coin, stem in (('node_wallet_tfuelwei', 'tfuelwei', 'tfuel_balance'),
                             ('node_wallet_thetawei', 'thetawei', 'theta_balance')):
        if cached is None:
            _put_figure(figures, name, None, HELD_MISSING, None, stem)
        else:
            _put_figure(figures, name, int(cached[coin]), held, cached['fetched_at'], stem)
    return figures


def _no_wallet_figures():
    """The wallet figures of a run that has none: every key sent, None, held for no answer."""
    return _wallet_figures(None, HELD_MISSING, None)


def _held_wallet_figures(state, now_ts):
    """The wallet figures of a run in which no worker named the wallet (edgecore and edgerenderer
    gave no answer and none was saved): the last confirmed coins of the last known wallet, held as
    missing, or no figure. Theta is not asked: this run does not know whose coins to ask for."""
    cached = state.get('chain_cache')
    wallet = cached.get('wallet') if isinstance(cached, dict) else None
    cached = _wallet_cache(state, wallet, now_ts) if isinstance(wallet, str) and wallet else None
    if cached is None:
        return _no_wallet_figures()
    return _wallet_figures(cached, HELD_MISSING,
                           'not asked: no worker named the wallet; balance as of ' + _since(cached['fetched_at'], now_ts))


def _fetch_wallet_chain_info(wallet, state, now_ts, deadline=None):
    """The wallet's figures from the Theta partner RPC, asked at most once a minute, and the warnings.

    Returns ({node_wallet_tfuelwei, node_wallet_thetawei, balance_lookup, and
    tfuel_balance_as_of/_held and theta_balance_as_of/_held}, warnings). When the
    RPC gives no usable answer within the deadline, the last confirmed coins are sent with the time
    they were confirmed (without any, no figure at all) and balance_lookup says why: that is not a
    warning, as Theta's servers miss a call now and then (35 of 13,589 runs on 16 Nov 2026) and a
    warning makes a ready app WARNING for that minute. An answer in a shape this probe does not
    know is one. state['balance_lookup'] keeps when it was last asked and the failure of that run.
    """
    cached = _wallet_cache(state, wallet, now_ts)
    warnings = []
    if cached is not None and now_ts - cached['fetched_at'] < 60:
        held = ''
    else:
        deadline = CHAIN_DEADLINE_SECONDS if deadline is None else deadline
        timeout = max(0.5, deadline - 0.5)
        ok, value = _within_deadline({'account': lambda: _account_answer(wallet, timeout)}, deadline)['account']
        kind, value = value if ok else ('failed', value)
        if kind == 'ok':
            cached = state['chain_cache'] = {'wallet': wallet, 'fetched_at': now_ts,
                                             'tfuelwei': value[0], 'thetawei': value[1]}
            _note_wallet(state, wallet, now_ts, int(value[0]))
            state['balance_lookup'] = {'asked_at': now_ts}
            held = ''
        else:
            # The next run asks again: fetched_at stays the time these coins were confirmed.
            state['balance_lookup'] = {'asked_at': now_ts, 'failed_at': now_ts, 'error': value}
            if kind == 'unrecognized':
                warnings.append("the node wallet's balances %s: the Theta partner RPC: %s" % (
                    'held from ' + _since(cached['fetched_at'], now_ts) if cached else 'missing', value))
            if cached is None:
                figures = _no_wallet_figures()
                figures['balance_lookup'] = _balance_line(state, now_ts)
                return figures, warnings
            held = HELD_MISSING
    return _wallet_figures(cached, held, _balance_line(state, now_ts)), warnings


def observe(settings, running=None, query=rpc, collect_extended=False, state_path=STATE_FILE, restart=None,
            node_age=recover.node_age, config_path=CONFIG, moment=boot_moment, proc=Path('/proc'),
            seed_discover=None, release_fetch=None):
    """One probe run. `restart` is what restarts the node (recover.restart_soon, given by main()
    to a collector run); without it the run decides nothing about a restart and makes none.
    `node_age` says for how many seconds the container has run."""
    collect_extended = collect_extended and os.environ.get('NFLEET_PROBE_MODE') != 'check'
    running = processes() if running is None else running
    expected = {'launcher': '/usr/bin/edgelauncher', 'anycast': '/usr/bin/anycast',
                'core': '/usr/bin/edgecore'}
    for worker in ('encoder', 'renderer'):
        if settings['workers'][worker]:
            expected[worker] = '/usr/bin/edge' + worker
    checks = {name: binary_alive(binary, running) for name, binary in expected.items()}
    all_procs_running = all(checks.values())

    now_ts = int(time.time())
    state = _load_state(state_path)
    # last_probe: the last collector run in which every local check passed on the workers' own
    # answers. answers: each worker's own last answer and when it gave it. bridged: the saved
    # answers this run used, which it does not write back.
    last_probe = state.get('last_probe') if isinstance(state.get('last_probe'), dict) else {}
    answers = state.get('answers') if isinstance(state.get('answers'), dict) else {}
    bridged = {}

    # Fast path for Docker HEALTHCHECK (--health): if all worker processes are alive in /proc
    # and the telemetry collector verified RPCs within the last 180s, skip duplicate RPC calls.
    def attach_components(out):
        image_ref = settings.get('image') if isinstance(settings, dict) else None
        if isinstance(image_ref, str) and image_ref.strip():
            release = latest_launcher_release(
                now_ts,
                Path(state_path).parent / 'launcher_release.json',
                fetch=release_fetch if collect_extended else None,
            )
            comp = launcher_component(image_ref, release)
            if comp is not None:
                out['components'] = [comp]
        return out

    if not collect_extended and all_procs_running and bool(last_probe) and (0 <= now_ts - int(last_probe.get('ts', 0) or 0) <= 180):
        cached_checks = last_probe.get('checks')
        if isinstance(cached_checks, dict) and all(cached_checks.values()):
            cached_identity = str(last_probe.get('wallet', ''))
            return attach_components({
                'ready': True,
                'status': 'ok',
                'identity': cached_identity,
                'checks': cached_checks,
                'metrics': {},
                'events': [],
            })

    addresses = []
    wallet = ''
    metrics = {}
    unanswered = []  # workers whose RPC gave no answer and that have no saved answer left
    core_res = {}
    encoder_local_res = {}
    renderer_res = {}

    for name, port, method in [('core', 17888, 'edgecore.GetStatus'),
                               ('encoder', 17935, 'edgeencoder.GetLocalStatus'),
                               ('renderer', 17936, 'edgerenderer.GetStatus')]:
        if name not in expected:
            continue
        try:
            result = query(port, method)
        except (OSError, ValueError, TypeError):
            # No answer. While the worker's process is alive, its own last answer stands in for
            # BRIDGE_SECONDS after it gave it; this run does not save it again.
            saved = _saved_answer(answers, name, now_ts) if checks.get(name) else None
            if saved is None or not isinstance(saved.get('res'), dict):
                checks[name + '_rpc'] = False
                unanswered.append(name)
                continue
            result = saved['res']
            bridged[name] = saved['ts']
        if name == 'encoder':
            encoder_local_res = result
            valid = (
                all(isinstance(result.get(key), str)
                    for key in ('job_id', 'status', 'block_status', 'progress'))
                and result.get('status') != 'error'
            )
            enc_st = str(result.get('status', '') or '')
            metrics['encoder_status'] = enc_st
            metrics['encoder_job_id'] = (
                result.get('job_id', '')
                if enc_st.strip().lower() in ACTIVE_ENCODER_STATUSES
                else ''
            )
            metrics['encoder_progress'] = result.get('progress', '')
        else:
            address = result.get('address', '')
            valid = isinstance(address, str) and bool(re.fullmatch(r'(?:0x)?[a-fA-F0-9]{40}', address))
            norm_addr = address.lower().removeprefix('0x') if isinstance(address, str) else ''
            addresses.append(norm_addr)
            if valid and not wallet:
                wallet = '0x' + norm_addr
            if name == 'core':
                core_res = result
                valid = valid and result.get('chain_id') == 'mainnet'
            else:
                renderer_res = result
                valid = valid and result.get('is_enabled') is True and result.get('status') == 'ok'
        checks[name + '_rpc'] = bool(valid)
        if name not in bridged:
            # The worker's own answer replaces the saved one. One that fails the check is not
            # kept: an earlier good answer must not stand in after it.
            if valid:
                answers[name] = {'ts': now_ts, 'res': result}
            else:
                answers.pop(name, None)

    checks['shared_identity'] = bool(addresses) and len(set(addresses)) == 1
    ready = all(checks.values())
    # What start.py found at this start and what its supervisor is doing (start.py writes it).
    supervisor_words, blocked = _supervisor_words(
        load_supervisor_state(Path(state_path).parent / SUPERVISOR_STATE.name), checks, os.environ.get('NFLEET_APP_ID', ''))
    local_checks = dict(checks)  # processes and worker RPCs: all that --health and check mode see
    progressing = True
    events = []

    if collect_extended:
        # Supervisor restart reasons are drained by the telemetry collector only, never by --health.
        events.extend(_drain_supervisor_events(Path(state_path).parent / SUPERVISOR_EVENTS.name, now_ts, moment()))
        # What an operator command asked since the last run (recover.py): a `reconnect` is an
        # event, and each one makes the automatic restarts count anew.
        recovery = state.get('recovery') if isinstance(state.get('recovery'), dict) else {}
        restart_event = None
        if restart is not None:
            events.extend(recover.apply_requests(recovery, recover.drain_requests(Path(state_path).parent), now_ts))
        jobs_ledger = state.get('jobs') if isinstance(state.get('jobs'), dict) else {}
        # Jobs Theta lists as failed, jobs that ended without Theta listing them, and jobs the
        # encoder stopped running that Theta has not listed yet.
        failed_ledger = state.get('failed_jobs') if isinstance(state.get('failed_jobs'), dict) else {}
        unlisted_ledger = state.get('unlisted_jobs') if isinstance(state.get('unlisted_jobs'), dict) else {}
        waiting = state.get('jobs_ended') if isinstance(state.get('jobs_ended'), dict) else {}
        # edgenode <= 1.3.8 counted an encoder job failed when GetLocalStatus said "error"
        # ({job_id: when}); they stay counted, so failed_jobs_total does not go down.
        old_failed = state.pop('failed_encoder_jobs', None)
        if isinstance(old_failed, dict):
            for jid, ts in old_failed.items():
                failed_ledger.setdefault('encoder:' + str(jid), {
                    'job_id': str(jid), 'worker': 'encoder', 'source': 'edgeencoder.GetLocalStatus status error',
                    'ts': ts if isinstance(ts, int) and not isinstance(ts, bool) else now_ts})
        # When each worker's ledger was seeded (state files from edgenode < 1.2.2 start the clock now).
        seeded_at = state.get('jobs_seeded_at') if isinstance(state.get('jobs_seeded_at'), dict) else {}
        seeded_at = {w: int(seeded_at.get(w) or now_ts) for w in ('encoder', 'renderer')}
        reward_warnings = []

        # 1. Core block height & P2P peer count, as edgecore answers them. A shape this code does
        # not know is a warning and no figure, never 0.
        sync_warnings = []
        height = None
        if core_res:
            height = _block_height(core_res.get('current_height'))
            if height is None:
                sync_warnings.append('edgecore.GetStatus: unrecognized current_height '
                                     + json.dumps(core_res.get('current_height'), default=str)[:80])
        metrics['block_height'] = height
        metrics['chain_id'] = core_res['chain_id'] if isinstance(core_res.get('chain_id'), str) else None

        peer_count = None
        peers_answered = False
        if checks.get('core_rpc'):
            try:
                peers_res = query(17888, 'edgecore.GetPeers')
                if isinstance(peers_res.get('peers'), list):
                    peer_count = len(peers_res['peers'])
                    peers_answered = True
                    answers['peers'] = {'ts': now_ts, 'count': peer_count}
                else:
                    answers.pop('peers', None)
                    sync_warnings.append('edgecore.GetPeers: unrecognized answer '
                                         + json.dumps(peers_res, sort_keys=True, default=str)[:120])
            except (OSError, ValueError, TypeError):
                saved = _saved_answer(answers, 'peers', now_ts)
                if saved is not None and isinstance(saved.get('count'), int) and not isinstance(saved['count'], bool):
                    peer_count = saved['count']
                    bridged['peers'] = saved['ts']
                else:
                    sync_warnings.append('edgecore.GetPeers ' + _no_answer(answers, 'peers', now_ts))
        metrics['peer_count'] = peer_count
        for name in unanswered:
            sync_warnings.append('the %s RPC %s' % (WORKER_BINARY[name], _no_answer(answers, name, now_ts)))

        # 2. Encoder pending TFUEL, recent jobs, failure tracking & self-healing recovery.
        # pending: this run's readings of each worker that is to run (None: no figure); they are
        # settled against the confirmed ones once the wallet's balance is known (step 4).
        pending = {}
        pending_answers = {}  # each worker's GetStatus answer of this run, for a hold's event
        pending_warnings = []
        encoder_checked = None  # what Theta's recent_jobs of this run held, when they were read
        encoder_listed_ids = set()
        encoder_seeded = bool(state.get('encoder_jobs_seeded')) or any(
            isinstance(v, dict) and v.get('worker', 'encoder') == 'encoder'
            for v in jobs_ledger.values()
        )
        if 'encoder' in expected:
            try:
                cfg_migrated = bool(ensure_encoder_data_path(CONFIG))
            except OSError:
                cfg_migrated = False

            pending['encoder'] = None
            try:
                enc_full = query(17935, 'edgeencoder.GetStatus')
                pending_answers['encoder'] = enc_full
                pending['encoder'], problem = _encoder_pending_reading(enc_full)
                if problem:
                    pending_warnings.append(problem)
                listing = enc_full.get('recent_jobs')
                if not isinstance(listing, list):
                    reward_warnings.append('edgeencoder.GetStatus: unrecognized recent_jobs ' + json.dumps(listing, default=str)[:80])
                else:
                    encoder_checked = _listing_summary('edgeencoder.GetStatus.recent_jobs', listing, 'create_time')
                    for rj in listing:
                        jid = _listed_id(rj)
                        if jid is None:
                            reward_warnings.append('edgeencoder.GetStatus: unrecognized recent job '
                                                   + json.dumps(rj, sort_keys=True, default=str)[:120])
                            continue
                        encoder_listed_ids.add(jid)
                        outcome, problem = _job_outcome('encoder', jid, rj)
                        if outcome is None:
                            reward_warnings.append(problem)
                            continue
                        when = rj.get('failed_at') if outcome == 'failed' else None
                        parsed_ts = _parse_timestamp(when or rj.get('finish_time') or rj.get('create_time'), None)
                        emit = _should_emit(encoder_seeded, seeded_at['encoder'], parsed_ts, now_ts)
                        if outcome == 'failed':
                            _record_failed(failed_ledger, events, 'encoder', jid, parsed_ts, now_ts, emit,
                                           _native_job('encoder', rj))
                            continue
                        if 'reward_tfuelwei' in rj:
                            reward = _reward_wei(rj['reward_tfuelwei'], 'encoder job ' + jid, reward_warnings)
                        else:
                            reward = None
                            reward_warnings.append('encoder job %s: no reward_tfuelwei' % jid)
                        _record_job(jobs_ledger, events, 'encoder', jid, parsed_ts, now_ts, reward, 'completed',
                                    emit, _native_job('encoder', rj))
                    state['encoder_jobs_seeded'] = True
            except (OSError, ValueError, TypeError):
                pass  # no reading: the confirmed figure is sent, held

            active_enc_job = str(encoder_local_res.get('job_id') or '').strip()
            active_enc_status = str(encoder_local_res.get('status') or '').strip().lower()
            prev_enc_job = str(state.get('active_encoder_job_id') or '').strip()
            prev_enc_status = str(state.get('active_encoder_status') or '').strip().lower()

            if active_enc_status == 'error':
                # A failed job the encoder still holds: it is ended so that the encoder takes work
                # again. Whether the job failed is Theta's to say (is_failed in recent_jobs).
                last_rec = int(state.get('last_encoder_recovery_ts', 0) or 0)
                if now_ts - last_rec >= 90 and _terminate_encoder_process():
                    state['last_encoder_recovery_ts'] = now_ts
            elif cfg_migrated and active_enc_status not in ACTIVE_ENCODER_STATUSES:
                _terminate_encoder_process()
            # Which job the encoder runs is followed on its own answers of this run only: no
            # answer, or a saved one, says nothing about a job ending or starting.
            if encoder_local_res and 'encoder' not in bridged:
                running_now = active_enc_status in ACTIVE_ENCODER_STATUSES
                if (prev_enc_job and prev_enc_status in ACTIVE_ENCODER_STATUSES
                        and (prev_enc_job != active_enc_job or not running_now)):
                    # The encoder no longer runs the job it ran: it counts once Theta lists it.
                    key = 'encoder:' + prev_enc_job
                    if not any(key in ledger for ledger in (jobs_ledger, failed_ledger, unlisted_ledger, waiting)):
                        waiting[key] = {
                            'job_id': prev_enc_job, 'worker': 'encoder', 'ended_seen_at': now_ts,
                            'last_answer': state.get('active_encoder_answer'),
                            'ended_with': {k: encoder_local_res.get(k) for k in ('job_id', 'status', 'progress')},
                        }
                if active_enc_job and running_now and (active_enc_job != prev_enc_job
                                                       or prev_enc_status not in ACTIVE_ENCODER_STATUSES):
                    events.append({
                        'type': 'job_started',
                        'id': active_enc_job,
                        'fields': {'worker': 'encoder', 'encoder_state': active_enc_status,
                                   'previous_job': prev_enc_job},
                    })
                state['active_encoder_job_id'] = active_enc_job if running_now else ''
                state['active_encoder_status'] = active_enc_status
                # The encoder's last answer while it ran a job, for a job_ended_unlisted.
                state['active_encoder_answer'] = (
                    {k: encoder_local_res.get(k) for k in ('job_id', 'status', 'progress')} if running_now else None)

        # 3. Renderer pending TFUEL, active jobs & past jobs. Only the renderer's own answer of
        # this run is a reading of its pending: a saved answer standing in for it is not.
        renderer_active_count = 0
        if 'renderer' in expected:
            pending['renderer'] = None
            if renderer_res and 'renderer' not in bridged:
                pending_answers['renderer'] = renderer_res
                pending['renderer'], problem = _renderer_pending_reading(renderer_res)
                if problem:
                    pending_warnings.append(problem)
        renderer_seeded = bool(state.get('renderer_jobs_seeded')) or any(
            isinstance(v, dict) and v.get('worker') == 'renderer'
            for v in jobs_ledger.values()
        )
        if 'renderer' in expected and isinstance(renderer_res, dict) and renderer_res:
            metrics['renderer_status'] = str(renderer_res.get('status', ''))
            cur_jobs = renderer_res.get('current_jobs')
            if isinstance(cur_jobs, list):
                renderer_active_count = len(cur_jobs)
            # Before edgenode 1.2.2 every renderer reward parsed as 0. Rewards of jobs already in the
            # ledger are filled in silently once, so the upgrade does not backfill earnings history.
            rewards_known = bool(state.get('renderer_rewards_parsed'))
            listing = renderer_res.get('past_jobs')
            if not isinstance(listing, list):
                reward_warnings.append('edgerenderer.GetStatus: unrecognized past_jobs ' + json.dumps(listing, default=str)[:80])
                listing = None
            for pj in listing or []:
                jid = _listed_id(pj)
                if jid is None:
                    reward_warnings.append('edgerenderer.GetStatus: unrecognized past job '
                                           + json.dumps(pj, sort_keys=True, default=str)[:120])
                    continue
                outcome, problem = _job_outcome('renderer', jid, pj)
                if outcome is None:
                    reward_warnings.append(problem)
                    continue
                when = pj.get('failed_at') if outcome == 'failed' else None
                parsed_ts = _parse_timestamp(when or pj.get('finished_at') or pj.get('status_updated_at'), None)
                emit = _should_emit(renderer_seeded, seeded_at['renderer'], parsed_ts, now_ts)
                if outcome == 'failed':
                    _record_failed(failed_ledger, events, 'renderer', jid, parsed_ts, now_ts, emit,
                                   _native_job('renderer', pj))
                    continue
                reward = _reward_wei(pj.get('reward'), 'renderer job ' + jid, reward_warnings, wrapped=True)
                if not rewards_known and ('renderer:' + jid) in jobs_ledger:
                    emit = False
                _record_job(jobs_ledger, events, 'renderer', jid, parsed_ts, now_ts, reward,
                            str(pj.get('status') or 'finished'), emit, _native_job('renderer', pj))
            if listing is not None:
                state['renderer_jobs_seeded'] = True
                state['renderer_rewards_parsed'] = True
        # A worker that is to run and gave no answer, its own or a saved one, has no status to show.
        if 'renderer' in expected and not renderer_res:
            metrics['renderer_status'] = None
        if 'encoder' in expected and not encoder_local_res:
            metrics.update(encoder_status=None, encoder_job_id=None, encoder_progress=None)

        _end_unlisted(waiting, unlisted_ledger, (jobs_ledger, failed_ledger), events, now_ts, encoder_checked,
                      encoder_listed_ids)
        _mark_listed_late(events, unlisted_ledger, now_ts)

        # Job totals per worker. What was done in a period nfleet reads from the rise of these
        # running totals, so the probe sends no counts per period.
        enc_total = 0
        ren_total = 0
        for entry in jobs_ledger.values():
            if not isinstance(entry, dict):
                continue
            if entry.get('worker', 'encoder') == 'renderer':
                ren_total += 1
            else:
                enc_total += 1

        enc_status_low = str(metrics.get('encoder_status') or '').strip().lower()
        enc_busy = 1 if enc_status_low in ACTIVE_ENCODER_STATUSES else 0
        active_jobs = enc_busy + renderer_active_count

        # 4. Wallet balances, exact holder stake, and shared staking-wallet payments
        # within CHAIN_DEADLINE_SECONDS. Without a wallet there is nothing to ask for.
        chain_warnings = []
        metrics.update(staking.EMPTY)
        if wallet:
            chain, chain_warnings = _fetch_wallet_chain_info(wallet, state, now_ts)
            metrics.update(chain)
            # DNS and the entire optional scan share a wall-clock budget. A late
            # daemon thread can only mutate its private copy, never the ledger.
            stake_state = copy.deepcopy(state.get('staking', {}))
            # nfleet stores 50 events of a run; one is kept for a restart, two for pending holds
            # and three for payouts (two workers, one transaction found).
            budget = max(0, min(40, 44 - len(events)))
            if state.get('_state_error'):
                outcome = (False, 'Telemetry ledger unreadable: ' + state['_state_error'])
            else:
                outcome = _within_deadline({'staking': lambda: staking.collect(wallet, stake_state, budget)},
                                           STAKING_DEADLINE_SECONDS)['staking']
            if outcome[0]:
                figures, payments, warnings = outcome[1]
                metrics.update(figures)
                events.extend(payments)
                chain_warnings.extend(warnings)
                state['staking'] = stake_state
            elif state.get('_state_error'):
                metrics['receipt_scan_error'] = str(outcome[1])
                chain_warnings.append('Staking and payments unknown: ' + str(outcome[1]))
            else:
                # Theta's servers did not answer in time: the figures the ledger holds, held, on
                # the staking tiles. A lookup that fails is not a warning (staking.py).
                figures, warnings = staking.held(state.get('staking'), now_ts, str(outcome[1]))
                metrics.update(figures)
                chain_warnings.extend(warnings)
            # Theta's servers answered when the balance or the status came back in this run.
            lookup = state.get('balance_lookup') if isinstance(state.get('balance_lookup'), dict) else {}
            account_failed = lookup.get('failed_at') == now_ts
            account_answered = lookup.get('asked_at') == now_ts and not account_failed
            status_failed = not state.get('_state_error') and metrics.get('theta_finalized_height') is None
            silent = _watch_theta(state, now_ts, account_answered or not status_failed,
                                  account_failed or status_failed,
                                  lookup.get('error') if account_failed else metrics.get('receipt_scan_error') or 'no answer')
            if silent:
                chain_warnings.insert(0, silent)
        else:
            metrics.update(_held_wallet_figures(state, now_ts))

        # 4b. Payouts (payouts.py): a rise of the wallet is looked for in the blocks of its time,
        # and what Theta's payout wallet or contract pays there is the payout. The fall of the
        # worker's pending is its check. A rise the blocks do not explain is left to the older
        # rule: a drop of pending that the wallet shows as a rise of the same amount.
        store = state.get('pending') if isinstance(state.get('pending'), dict) else {}
        book = payouts.book_of(state)
        payouts.note_readings(book, pending, now_ts, store)
        # The rewards of the jobs this run listed as live work: one that reached a worker's
        # pending together with a payout stands between the fall and the wallet's rise.
        payouts.note_jobs(book, [(e['fields'].get('worker'), int(e['fields']['reward_tfuelwei'])) for e in events
                                 if e.get('type') == 'job_completed' and 'reward_tfuelwei' in e.get('fields', {})], now_ts)
        cached = _wallet_cache(state, wallet, now_ts) if wallet else None
        history = _wallet_points(state, wallet) if wallet else None
        if history is not None:
            if cached and cached['fetched_at'] == now_ts:
                payouts.note_height(history, now_ts, _chain_height(metrics))
            payouts.plan_searches(book, history, wallet)
            if book['searches'] and not state.get('_state_error'):
                # The block reads share a wall-clock budget, as the staking scan's do: a late
                # thread can only change its own copy, never the ledger.
                work = copy.deepcopy({'book': book, 'history': history})
                outcome = _within_deadline(
                    {'payouts': lambda: payouts.run_searches(work['book'], work['history'], _payout_block)},
                    PAYOUT_SEARCH_DEADLINE_SECONDS)['payouts']
                if outcome[0]:
                    found, search_warnings = outcome[1]
                    book.clear()
                    book.update(copy.deepcopy(work['book']))
                    history.clear()
                    history.update(copy.deepcopy(work['history']))
                    events.extend(found)
                    chain_warnings.extend(search_warnings)
        # The fall of a worker's pending that belongs to a payout read from the ledger, before
        # the older rule looks at the drops that are left.
        checked, again = payouts.check(book, now_ts)
        if again:
            # A payout found and paired in the same run is sent once, with its check.
            paired = {ev['id'] for ev in again}
            events[:] = [ev for ev in events if not (ev.get('type') == 'payout' and ev.get('id') in paired)]
            events.extend(again)
        paid = payouts.match(book, history, wallet, now_ts, cached['fetched_at'] if cached else None)
        events.extend(payouts.event(payout) for payout in paid)
        events.extend(payouts.close_lookups(book))
        # Pending figures: this run's readings against the confirmed ones and the payouts.
        settled, hold_changes = _settle_pending(store, pending, now_ts, {p['part'] for p in paid} | checked)
        state['pending'] = store
        events.extend(_pending_hold_event(c, now_ts, pending_answers.get(c['part'])) for c in hold_changes)
        # The encoder's figure is the number in TFUEL it answered; the renderer's the sum of its
        # amounts in wei, with the list it answered beside it. A held figure sends what it was
        # confirmed with.
        parts = []
        for part in ('encoder', 'renderer'):
            fig = settled.get(part)
            if part == 'renderer':
                metrics['renderer_pending_reported'] = _reported(fig, list)
            if fig is None:
                # A worker that is switched off has no pending figure; its keys are still sent.
                _put_figure(metrics, PENDING_FIGURE[part], None, '', None, part + '_pending_tfuel')
                continue
            parts.append(fig)
            value = fig['wei']
            if part == 'encoder' and value is not None:
                value = _reported(fig, (int, float))
                if value is None:  # a reading of a ledger that kept no answer: the wei it kept, in TFUEL
                    value = _wei_to_tfuel(fig['wei'])
            _put_figure(metrics, PENDING_FIGURE[part], value, fig['held'], fig['ts'], part + '_pending_tfuel')
        # The total is known only when every part is; it is held when any part is, as of the
        # oldest of them.
        if parts and all(p['wei'] is not None for p in parts):
            held_parts = [p for p in parts if p['held']]
            held = ''
            if held_parts:
                held = HELD_MISSING if any(p['held'] == HELD_MISSING for p in held_parts) else HELD_UNCONFIRMED
            _put_figure(metrics, 'pending_tfuelwei', sum(p['wei'] for p in parts), held,
                        min((p['ts'] for p in held_parts), default=now_ts), 'pending_tfuel')
        else:
            _put_figure(metrics, 'pending_tfuelwei', None, HELD_MISSING if parts else '', None, 'pending_tfuel')

        # 5. Chain state: edgecore's own height and peers of this run (never a saved answer)
        # against Theta's latest finalized height, when the staking lookups brought it.
        theta_height = metrics.get('theta_finalized_height')
        if isinstance(theta_height, bool) or not isinstance(theta_height, int):
            theta_height = metrics['theta_finalized_height'] = None
        watch = state.get('chain_watch') if isinstance(state.get('chain_watch'), dict) else {}
        own_height = height if 'core' not in bridged else None
        figures, synced, progressing, sync_reasons, fault = _watch_chain(
            watch, now_ts, own_height, peer_count if peers_answered else None, theta_height)
        state['chain_watch'] = watch
        metrics.update(figures)

        # 5b. Auto-revert any temporary p2p.seeds config back to stock once peering has recovered,
        # and passively snapshot live healthy outbound P2P peers from /proc/net/tcp.
        state_dir = Path(state_path).parent
        if peers_answered and peer_count is not None and peer_count >= 1 and synced is not False:
            restored, restore_err = recover.restore_edgecore_config(
                Path(config_path) / 'edgecore' / 'config.yaml', state_dir)
            if restored:
                events.append(recover.restore_event(now_ts, peer_count, own_height))
            elif restore_err:
                sync_warnings.append('could not restore stock edgecore/config.yaml: ' + restore_err)
            if peer_count >= recover.GOOD_PEERS_MIN_PEERS and fault is None:
                live_peers = recover.read_established_peers(proc)
                if live_peers:
                    recover.save_good_peers(state_dir, live_peers, now_ts)

        # 6. A node whose edgecore has lost its peers restarts itself (recover.py). Everything
        # the decision rests on is of this run: edgecore's own answers, the workers' own word
        # on their jobs, and whether Theta's servers answered.
        if restart is not None:
            def own(name, answer):
                if name not in expected:
                    return False
                return answer if answer and name not in bridged and name not in unanswered else None

            if not peers_answered or own_height is None:
                in_order = None
            else:
                in_order = fault is None and peer_count > 0 and synced is not False
            jobs, jobs_unknown = running_jobs(own('encoder', encoder_local_res), own('renderer', renderer_res))
            enabled = not recover.switched_off(state_dir)
            staked_val = metrics.get('staked_tfuelwei')
            staked = (isinstance(staked_val, (int, float))
                      and not isinstance(staked_val, bool)
                      and staked_val > 0)
            outcome = recover.decide(recovery, now_ts, fault, in_order, jobs, jobs_unknown,
                                     theta_height is not None, enabled, node_age(), staked=staked)
            state['recovery'] = recovery
            metrics['auto_reconnect'] = 'on' if enabled else 'off'
            metrics['reconnect_attempts'] = outcome['attempts']
            metrics['reconnect_status'] = outcome['status']
            if outcome['warn']:
                sync_reasons.append(outcome['status'])
            if outcome['restart']:
                native = {
                    'fault': fault[0], 'fault_since': _utc_text(fault[1]), 'fault_seconds': fault[2],
                    'peer_count': peer_count, 'block_height': own_height, 'blocks_behind': figures['blocks_behind'],
                    'attempt': outcome['attempts'], 'max_attempts': recover.MAX_ATTEMPTS,
                }
                if outcome.get('job_preempted'):
                    native['job_preempted'] = True
                    native['active_jobs_preempted'] = jobs
                if outcome.get('tail_retry'):
                    native['tail_retry'] = True
                restart_event = recover.automatic_event(outcome, now_ts, native)
                events.append(restart_event)
        # Only the collector sends these two checks. chain_synced is left out when the node could
        # not be compared with Theta; chain_progress turns false after STALL_SECONDS.
        if synced is not None:
            checks['chain_synced'] = synced
        checks['chain_progress'] = progressing
        ready = ready and bool(peer_count) and synced is not False and progressing
        metrics['jobs_total'] = enc_total + ren_total
        metrics['encoder_jobs_total'] = enc_total
        metrics['renderer_jobs_total'] = ren_total
        metrics['failed_jobs_total'] = len(failed_ledger)
        metrics['unlisted_jobs_total'] = len(unlisted_ledger)
        metrics['active_jobs'] = active_jobs
        # A worker that is switched off has no RPC to answer: no value, not "no".
        for name in ('core', 'encoder', 'renderer'):
            metrics[name + '_rpc'] = bool(checks.get(name + '_rpc')) if name in expected else None
        # The workers' own answers of this run, beside the figures read from them; None for an
        # answer that did not come (a saved answer standing in is not this run's).
        metrics['core_reported'] = _own_answer('core', core_res, bridged)
        metrics['encoder_local_reported'] = _own_answer('encoder', encoder_local_res, bridged)
        metrics['encoder_reported'] = _answer_for_event(pending_answers.get('encoder'))
        metrics['renderer_reported'] = _answer_for_event(_own_answer('renderer', renderer_res, bridged))
        # The reason the node is not ready comes first: it is what an operator reads in the alert.
        if supervisor_words or sync_reasons or sync_warnings or reward_warnings or chain_warnings or pending_warnings:
            metrics['probe_warning'] = '; '.join(
                part for part in ('; '.join(supervisor_words + sync_reasons + sync_warnings),
                                  _summarize_warnings(reward_warnings) if reward_warnings else '',
                                  '; '.join(pending_warnings),
                                  '; '.join(chain_warnings)) if part)

        # Only the workers' own answers of this run are saved, each with its time; a run that
        # used a saved answer leaves it as it was, so it ends BRIDGE_SECONDS after the worker spoke.
        if all(local_checks.values()) and not {'core', 'encoder', 'renderer'} & set(bridged):
            state['last_probe'] = {'ts': now_ts, 'wallet': wallet, 'checks': local_checks}
        state['answers'] = answers
        state['jobs'] = jobs_ledger
        state['failed_jobs'] = failed_ledger
        state['unlisted_jobs'] = unlisted_ledger
        state['jobs_ended'] = waiting
        state['jobs_seeded_at'] = {w: t for w, t in seeded_at.items() if state.get(w + '_jobs_seeded')}
        saved = not state.get('_state_error') and _save_state(state, state_path)
        if not state.get('_state_error') and not saved:
            metrics['receipt_scan_known'] = False
            metrics['receipt_status'] = 'Ledger save failed'
            metrics['probe_warning'] = '; '.join(filter(None, [metrics.get('probe_warning'), 'Telemetry ledger could not be saved; scan will replay']))
        if restart_event is not None:
            # The restart is asked for only once it is on record: a restart that is not saved
            # would be made again by every run that follows.
            problem = '' if saved else 'the telemetry ledger could not be saved'
            if not problem:
                rollback = None
                try:
                    if peers_answered and peer_count == 0:
                        seed_info, rollback = recover.apply_seed_assist(
                            Path(config_path) / 'edgecore' / 'config.yaml',
                            state_dir=Path(state_path).parent,
                            discover=seed_discover,
                        )
                        if seed_info is not None:
                            restart_event['native']['seed_assist'] = seed_info
                    restart()
                except OSError as exc:
                    if rollback is not None:
                        rollback()
                    problem = str(exc) or type(exc).__name__
            if problem:
                events.remove(restart_event)
                metrics['reconnect_status'] = 'the automatic restart was not made: ' + problem
                metrics['probe_warning'] = '; '.join(filter(None, [metrics.get('probe_warning'), metrics['reconnect_status']]))

    if ready:
        status = 'ok'
    elif blocked:
        # start.py restarts the container no more, or anycast's database is damaged: the node
        # does not come up by itself, whatever else answers.
        status = 'degraded'
    elif checks.get('launcher') and checks.get('core') and checks.get('core_rpc'):
        status = 'connecting' if progressing else 'degraded'
    elif checks.get('launcher') and not bool(last_probe):
        status = 'starting'
    else:
        status = 'degraded'

    # identity is the app's identity for nfleet: the node's wallet.
    return attach_components({
        'ready': ready,
        'status': status,
        'identity': wallet,
        'checks': checks,
        'metrics': metrics,
        'events': events,
    })


def main():
    health_only = '--health' in sys.argv
    lock = None
    ledger_problem = ''
    try:
        collector = not health_only and os.environ.get('NFLEET_PROBE_MODE') != 'check'
        if collector:
            try:
                lock = STATE_FILE.with_suffix('.lock').open('a')
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                collector = False
                ledger_problem = str(exc)
        result = observe(application(), collect_extended=collector,
                         restart=recover.restart_soon if collector else None,
                         release_fetch=fetch_launcher_tags if collector else None)
        if ledger_problem:
            result['metrics'].update(staking.EMPTY)
            result['metrics'].update(receipt_status='Ledger unavailable',
                                     probe_warning='Telemetry ledger unavailable: ' + ledger_problem)
    except (OSError, ValueError, KeyError, TypeError):
        result = {'ready': False, 'status': 'error', 'identity': '', 'checks': {'configuration': False}, 'metrics': {}, 'events': []}
    finally:
        if lock is not None:
            lock.close()
    if not health_only:
        print(json.dumps(result, sort_keys=True))
    return 0 if result['ready'] else 1


if __name__ == '__main__':
    raise SystemExit(main())

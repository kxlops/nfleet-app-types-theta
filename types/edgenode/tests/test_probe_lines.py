#!/usr/bin/env python3
"""The lines this version of the probe prints (tests/fixtures/probe-edgenode-*.json).

Each line is printed here by probe.observe from captured answers, with the clock set: a node
that works (jobs of both workers, no stake), a staked node on its first run (the stake, a
credit to its staking wallet, a checkpoint vote) and the same node while Theta's servers do not
answer it or its workers. `nfleet type pack` holds the manifest to these files; the tests here hold
the files to the probe, and the lines to the manifest and to the captured answers. What is
captured and what is set by the test is in tests/fixtures/README.md.

No test asks a node, Theta or Docker Hub. After a change of the probe:

    EDGENODE_WRITE_FIXTURES=1 unshare -rn python3 -m pytest tests/test_probe_lines.py
"""
from __future__ import annotations

import contextlib
import copy
import functools
import gzip
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

TYPE_DIR = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures"
sys.path.insert(0, str(TYPE_DIR / "runtime"))

import probe  # noqa: E402
import staking  # noqa: E402

MANIFEST = yaml.safe_load((TYPE_DIR / "manifest.yaml").read_text())
COLLECT = staking.collect  # the collector itself: a Node gives it its own Theta
RUNNING = {"/usr/bin/edgelauncher", "/usr/bin/anycast", "/usr/bin/edgecore", "/usr/bin/edgeencoder", "/usr/bin/edgerenderer"}
RFC3339 = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$")
WHOLE = re.compile(r"^\d+$")
HOUR = 3600
BLOCK_SECONDS = 6

# edgenode-0007: the node of captured-jobs.json and captured-pending.json. It has no stake.
NODE_7 = "0x2222222222222222222222222222222222222222"
T_JOBS = 1794801773  # 2026-11-16T04:02:53Z, when its job lists were captured
# edgenode-0003: staked from the shared wallet, and one of the two nodes of the fleet that voted
# at the captured checkpoint 30705201 (captured-checkpoint-votes.json, Addresses index 275).
NODE_3 = "0x3333333333333333333333333333333333333333"
STAKING_WALLET = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
CHECKPOINT = 30705201
T_STAKED = 1794776689  # 2026-11-15T21:04:49Z, 18 s after checkpoint 30705201 (three blocks)
# theta.GetAccount is not captured: its coins in the shape probe._get_account reads them in.
COINS = ("5420000000000000000", "0")


def capture(name):
    return json.loads((FIXTURES / name).read_text())


def block(name):
    with gzip.open(FIXTURES / name, "rt") as f:
        return json.load(f)["response"]["result"]


def settings(app_id):
    """The application of node.json for an app with the manifest's defaults."""
    d = MANIFEST["defaults"]
    return {"name": app_id, "revision": d["application"]["revision"], "image": d["runtime"]["image"],
            "image_id": d["runtime"]["image_id"], "cpus": d["resources"]["cpus"], "cpuset": d["resources"]["cpuset"],
            "memory_bytes": d["resources"]["memory_bytes"], "pids": d["runtime"]["pids"],
            "gpu": d["resources"]["gpu"]["enabled"], "workers": d["application"]["workers"],
            "startup_grace_seconds": d["runtime"]["startup_grace_seconds"]}


class Node:
    """One node, its workers and Theta's servers, all answering from the fixtures; the clock is
    the test's. Every answer is an attribute a line sets before a run; None is no answer."""

    def __init__(self, stack, app_id, address):
        self.app_id, self.address = app_id, address
        self.tmp = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        (self.tmp / "mainnet").mkdir()
        (self.tmp / "proc").mkdir()
        self.state_file = self.tmp / "state" / "telemetry_state.json"
        self.state_file.parent.mkdir()
        self.now = 0
        self.opened = []          # connections a run tried to open: there must be none
        healthy = capture("captured-edgecore-healthy.json")
        self.core = healthy["edgecore.GetStatus"]["response"]["result"]
        self.peers = healthy["edgecore.GetPeers"]["response"]["result"]
        self.encoder_local = capture("captured-reconnect.json")["idle_answers"]["edgeencoder.GetLocalStatus"]
        self.encoder = self.renderer = None
        self.height = 0           # edgecore's current_height
        self.theta_status = None  # theta.GetStatus
        self.stake = None         # the Explorer's stake answer
        self.blocks = {}          # height -> theta.GetBlockByHeight
        self.coins = COINS
        self.theta_down = False   # Theta's servers and the Explorer give no answer
        for p in (patch.object(probe, "CONFIG", self.tmp / "mainnet"),
                  patch.object(probe, "_terminate_encoder_process", lambda proc=None: self.fail("ended the encoder")),
                  patch.object(probe, "_get_account", self.account),
                  patch.object(probe, "_payout_block", lambda height: self.fail("asked Theta for a block of a payout search")),
                  patch.object(probe.time, "time", lambda: self.now),
                  patch.object(probe.staking, "collect", self.collect),
                  patch("urllib.request.urlopen", self.no_network),
                  patch.dict(os.environ, {"NFLEET_APP_ID": app_id})):
            stack.enter_context(p)
        os.environ.pop("NFLEET_PROBE_MODE", None)

    def fail(self, what):
        raise AssertionError("the probe " + what)

    def no_network(self, *args, **kwargs):
        self.opened.append(args[0] if args else kwargs)
        raise OSError("tests do not contact Theta")

    def account(self, wallet, timeout):
        if self.theta_down:
            raise OSError("timed out")
        return self.coins

    def with_address(self, answer):
        return dict(answer, address=self.address)

    def query(self, port, method):
        """The workers' RPCs."""
        if method == "edgecore.GetStatus":
            return dict(self.core, address=self.address, peer_id=self.address,
                        current_height=str(self.height), current_time=str(self.now))
        if method == "edgecore.GetPeers":
            return copy.deepcopy(self.peers)
        answer = {"edgeencoder.GetLocalStatus": self.encoder_local, "edgeencoder.GetStatus": self.encoder,
                  "edgerenderer.GetStatus": self.renderer}[method]
        if answer is None:
            raise OSError("timed out")
        return copy.deepcopy(answer)

    def theta(self, method, params):
        """Theta's partner RPC."""
        if self.theta_down:
            raise OSError("timed out")
        if method == "theta.GetStatus":
            return copy.deepcopy(self.theta_status)
        if method == "theta.GetAllPendingEliteEdgeNodeStakeReturns":
            return capture("captured-pending-returns.json")["response"]["result"]
        if method == "theta.GetStakeRewardDistributionByHeight":
            # The captured answer of a holder without a split, for the block asked about.
            result = capture("captured-reward-split.json")["response"]["result"]
            result["BlockHashStakeRewardDistributionRuleSetPairs"][0]["BlockHash"] = self.theta_status["latest_finalized_block_hash"]
            return result
        if method == "theta.GetBlockByHeight":
            return copy.deepcopy(self.blocks[int(params["height"])])
        raise ValueError(method)

    def explorer(self, holder):
        if self.theta_down:
            raise OSError("timed out")
        return copy.deepcopy(self.stake)

    def collect(self, holder, state, budget):
        return COLLECT(holder, state, budget, query=self.theta, fetch=self.explorer, now=self.now,
                       uniform=lambda low, high: low)

    def run(self, now):
        """One collector run, called as probe.main() calls it."""
        self.now = now
        res = probe.observe(
            settings(self.app_id), running=RUNNING, query=self.query, collect_extended=True, state_path=self.state_file,
            restart=lambda delay=None: self.fail("restarted the node"), node_age=lambda: 24 * HOUR,
            config_path=self.tmp / "mainnet", moment=lambda: {}, proc=self.tmp / "proc",
            release_fetch=lambda: capture("captured-dockerhub-tags.json"))
        if self.opened:
            raise AssertionError("the probe opened a connection: %r" % self.opened[:3])
        return res


def finished_by(jobs, key, ts):
    return [j for j in jobs if probe._parse_timestamp(j[key], None) <= ts]


def working_line(stack):
    """edgenode-0007 at the time its job lists were captured, six hours after a run in which
    Theta listed the jobs finished until then: the six jobs since are this run's events."""
    node = Node(stack, "edgenode-0007", NODE_7)
    jobs = capture("captured-jobs.json")
    encoder, renderer = jobs["edgeencoder.GetStatus"]["result"], jobs["edgerenderer.GetStatus"]["result"]
    # edgecore and Theta's status were captured on edgenode-0001 at 01:03 UTC, both at this height.
    healthy = capture("captured-edgecore-healthy.json")
    status = healthy["theta.GetStatus"]["response"]["result"]
    captured_at, captured_height = int(status["current_time"]), int(status["latest_finalized_block_height"])
    node.stake = {"type": "stake", "body": {"holderRecords": [], "sourceRecords": []}}
    for now in (T_JOBS - 6 * HOUR, T_JOBS):
        node.height = captured_height + (now - captured_at) // BLOCK_SECONDS
        node.theta_status = dict(status, latest_finalized_block_height=str(node.height))
        node.encoder = dict(encoder, recent_jobs=finished_by(encoder["recent_jobs"], "finish_time", now))
        node.renderer = dict(renderer, past_jobs=finished_by(renderer["past_jobs"], "finished_at", now))
        line = node.run(now)
    assert node.encoder == encoder and node.renderer == renderer  # the last run: the answers as captured
    return line


def staked_and_held_lines(stack):
    """edgenode-0003 on its first run, 18 s after the captured checkpoint 30705201 was finalized,
    and ten minutes later while Theta's servers give no answer: not to the probe, and not to the
    encoder and the renderer, whose GetStatus asks them and then gives none either."""
    node = Node(stack, "edgenode-0003", NODE_3)
    pending = capture("captured-pending.json")
    # The workers' answers of edgenode-0007 with this node's address; no job is listed.
    node.encoder = node.with_address(dict(pending["edgeencoder.GetStatus"]["result"], recent_jobs=[]))
    node.renderer = node.with_address(dict(pending["edgerenderer.GetStatus"]["result"], past_jobs=[]))
    # The stake record of edgenode-0001 (the same staking wallet), with this node as its holder.
    node.stake = capture("captured-stake.json")["response"]
    record = node.stake["body"]["holderRecords"][0]
    record.update(holder=NODE_3.lower(), _id=record["_id"].replace(record["holder"], NODE_3.lower()))
    # Checkpoint 30705201 whole, as captured: the credit to the staking wallet and the vote. The
    # seven checkpoints before it are the captured block 36705601 (no credit to the wallet, no
    # vote of this node) at their heights.
    checkpoint = block("captured-wallet-payment.json.gz")
    assert int(checkpoint["height"]) == CHECKPOINT
    node.blocks[CHECKPOINT] = checkpoint
    other = block("captured-payment-block.json.gz")
    for height in range(CHECKPOINT - 700, CHECKPOINT, 100):
        moved = copy.deepcopy(other)
        moved.update(height=str(height), timestamp=str(int(other["timestamp"]) + (height - int(other["height"])) * BLOCK_SECONDS))
        for tx in moved["transactions"]:
            if tx["type"] == 0:
                tx["raw"]["block_height"] = str(height - 1)
        node.blocks[height] = moved
    # Theta's status as captured on 15 Nov, with the checkpoint as its latest finalized block.
    node.theta_status = dict(capture("captured-chain-status.json")["response"]["result"],
                             latest_finalized_block_height=checkpoint["height"],
                             latest_finalized_block_hash=checkpoint["hash"],
                             latest_finalized_block_time=checkpoint["timestamp"])
    node.height = CHECKPOINT + (T_STAKED - int(checkpoint["timestamp"])) // BLOCK_SECONDS
    staked = node.run(T_STAKED)

    node.theta_down = True
    node.encoder = node.renderer = None
    node.height += 600 // BLOCK_SECONDS
    held = node.run(T_STAKED + 600)
    return staked, held


@functools.lru_cache(maxsize=None)
def lines():
    """The probe's whole result of each line, by name."""
    with contextlib.ExitStack() as stack:
        working = working_line(stack)
    with contextlib.ExitStack() as stack:
        staked, held = staked_and_held_lines(stack)
    return {"working": working, "staked": staked, "held": held}


NOTES = {
    "working": "The line of this version of the probe for edgenode-0007 at 2026-11-16T04:02:53Z, when its job lists were captured "
               "(captured-jobs.json): the encoder's and the renderer's answers are the captured ones, unchanged. A run six hours "
               "before saw the lists up to then, so the six jobs finished since are events. edgecore's answers and Theta's status "
               "are those of captured-edgecore-healthy.json (edgenode-0001, 01:03 UTC) with this node's address and the heights "
               "moved to the clock; the node has no stake; theta.GetAccount is not captured. Not a line of a running node: "
               "printed in tests/test_probe_lines.py.",
    "staked": "The line of this version of the probe for a staked node on its first run (an empty ledger), 18 s after checkpoint "
              "30705201 of 15 Nov 2026: the stake, the credit to the shared staking wallet and the node's vote at that checkpoint "
              "are events. The checkpoint is the captured block, whole (captured-wallet-payment.json.gz); the node is "
              "edgenode-0003, which voted at it. Set by the test: the captured stake record of edgenode-0001 with this node as "
              "holder, edgecore's and the workers' answers of other nodes with this node's address, the seven checkpoints before "
              "(the captured block 36705601 at their heights), Theta's status at the checkpoint; theta.GetAccount is not "
              "captured. Not a line of a running node: printed in tests/test_probe_lines.py.",
    "held": "The same node ten minutes later, while Theta's servers and the Explorer do not answer and neither does GetStatus of "
            "the encoder and the renderer: the wallet's balances, the stake, the withdrawals, the reward split and both workers' "
            "pending are held, each with the time of the answer it is held from; the renderer's saved answer stands in for its "
            "check; nothing is an event. Printed in tests/test_probe_lines.py.",
}


def form_of(spec):
    return spec.get("form") or {"reading": "number", "total": "number", "state": "yes_no", "fact": "text"}[spec["nature"]]


class ProbeLineTests(unittest.TestCase):
    maxDiff = None

    def test_probe_fixtures_are_the_lines_the_probe_prints(self):
        """tests/fixtures/probe-edgenode-*.json are what this version prints, to the letter."""
        self.assertEqual(set(lines()), set(NOTES))
        for name, line in lines().items():
            path = FIXTURES / ("probe-edgenode-%s.json" % name)
            expected = dict(line, _note=NOTES[name])
            text = json.dumps(expected, indent=1, sort_keys=True) + "\n"
            if os.environ.get("EDGENODE_WRITE_FIXTURES") == "1":
                path.write_text(text, encoding="utf-8")
            with self.subTest(fixture=path.name):
                self.assertEqual(json.loads(path.read_text(encoding="utf-8")), json.loads(text))
                self.assertEqual(path.read_text(encoding="utf-8"), text)
                # The probe's whole result and the note, and nothing of the machine it was printed on.
                self.assertEqual(set(expected), {"ready", "status", "identity", "checks", "metrics", "events", "components", "_note"})
                self.assertNotIn(tempfile.gettempdir(), text)
        # No other file there is read as a line of this version.
        self.assertEqual({p.name for p in FIXTURES.glob("probe-*.json")}, {"probe-edgenode-%s.json" % n for n in NOTES})

    def test_every_line_is_as_the_manifest_declares(self):
        telemetry = MANIFEST["telemetry"]
        declared = {m["name"]: m for m in telemetry["metrics"]}
        events = {e["name"]: e for e in telemetry["events"]}
        for name, line in lines().items():
            for key, value in line["metrics"].items():
                with self.subTest(line=name, metric=key):
                    if key == "probe_warning":
                        continue
                    self.assertIn(key, declared)
                    spec = declared[key]
                    form = form_of(spec)
                    if value is None:
                        continue
                    if form == "number":
                        self.assertIn(type(value), (int, float))
                        if "scale" in spec:
                            self.assertIs(type(value), int)  # the whole number of the smallest unit
                    elif form == "yes_no":
                        self.assertIs(type(value), bool)
                    elif form == "time":
                        self.assertRegex(value, RFC3339)
                    elif form == "text":
                        self.assertIs(type(value), str)
                        if isinstance(spec.get("expected"), list):
                            self.assertTrue(value)
                    else:
                        self.assertEqual(form, "payload")
                        self.assertIn(type(value), (dict, list))
            for event in line["events"]:
                with self.subTest(line=name, event=event["type"], job=event.get("id")):
                    self.assertIn(event["type"], events)
                    spec = events[event["type"]]
                    fields = {f["name"]: f for f in spec.get("fields", [])}
                    # Only what nfleet reads is at the top of an event; Theta's record is under native.
                    self.assertLessEqual(set(event), {"type", "id", "occurred_at", "fields", "native"})
                    if "occurred_at" in event:
                        self.assertRegex(event["occurred_at"], RFC3339)
                    sent = set(event["fields"])
                    if event["type"] == "staking_wallet_receipt":
                        # Sent with every credit and declared as no field: the same words for each.
                        self.assertEqual(event["fields"]["payment_scope"], "Shared staking wallet")
                        sent -= {"payment_scope"}
                    self.assertLessEqual(sent, set(fields))
                    for field in sent:
                        value, form = event["fields"][field], fields[field].get("form", "number")
                        if form == "number" and "scale" in fields[field]:
                            # An amount: the text of the source's whole number of its smallest unit.
                            self.assertIs(type(value), str, field)
                            self.assertRegex(value, WHOLE, field)
                        elif form == "number":
                            self.assertTrue(type(value) in (int, float) or (type(value) is str and WHOLE.match(value)), field)
                        elif form == "time":
                            self.assertRegex(value, RFC3339, field)
                        else:
                            self.assertIs(type(value), str, field)
                    if spec.get("deduplicate"):
                        self.assertTrue(event.get("id"))
                    if spec.get("amount"):
                        self.assertIn(spec["amount"], event["fields"])
                    # nfleet-node refuses an event over 16 KiB.
                    self.assertLess(len(json.dumps(event, separators=(",", ":"))), 16 * 1024 - 1024)
            with self.subTest(line=name):
                # nfleet-node's limits: 64 KiB for metrics, checks and components as stored (the
                # agent's own fields beside them), 256 KiB for the whole output, 50 events a run.
                stored = {k: line[k] for k in ("metrics", "checks", "components")}
                self.assertLess(len(json.dumps(stored, separators=(",", ":"))), 64 * 1024 - 2048)
                self.assertLess(len(json.dumps(line, sort_keys=True)), 256 * 1024)
                self.assertLessEqual(len(line["events"]), 50)
                self.assertLessEqual(len(line["identity"].encode()), 128)
                # A key that can clear is sent on every run: every line of a collector run has
                # every declared metric, with or without a value.
                self.assertEqual(set(declared) - set(line["metrics"]), set())

    def test_every_declared_metric_has_a_value_in_a_line_but_those_of_what_is_not_the_case(self):
        declared = {m["name"] for m in MANIFEST["telemetry"]["metrics"]}
        valued = {name: {k for k, v in line["metrics"].items() if v is not None} for name, line in lines().items()}
        # Without a value in every line: no node of them stands without peers, has a withdrawal
        # that is to return, or splits its rewards. The three keys are still sent, null.
        nowhere = {"no_peers_since", "next_return_height", "reward_split_beneficiary"}
        self.assertEqual(declared - set().union(*valued.values()), nowhere)
        # Every time a figure is held from is in the held line, and only there.
        held_times = {k for k in declared if k.endswith("_as_of")}
        self.assertEqual(len(held_times), 8)
        self.assertEqual(declared - valued["working"] - valued["staked"], nowhere | held_times)
        self.assertLessEqual(held_times, valued["held"])
        # The working node has no stake: no wallet is watched for it, so nothing of a scan or a vote.
        self.assertEqual(declared - valued["working"] - nowhere - held_times, {
            "staking_wallets_watched", "receipt_coverage_detail", "receipt_coverage_start_time", "receipt_coverage_end_time",
            "receipt_scanned_height", "receipt_backlog_checkpoints", "wallet_receipts_tfuelwei_total", "wallet_receipts_total",
            "checkpoint_votes_total", "checkpoint_votes_24h", "checkpoints_scanned_24h", "last_checkpoint_vote_at",
            "last_checkpoint_vote_height"})
        # What the held line has no value for is what Theta did not answer in that run.
        self.assertEqual(declared - valued["held"] - nowhere, {
            "theta_finalized_height", "blocks_behind", "receipt_backlog_checkpoints", "encoder_reported", "renderer_reported"})
        # Every event the lines carry, by type: the other declared events are printed in the
        # tests of what they report (a failed job, a payout, a restart, a hold).
        sent = {e["type"] for line in lines().values() for e in line["events"]}
        self.assertEqual(sent, {"job_completed", "staking_wallet_receipt", "checkpoint_vote"})

    def test_the_working_line_is_what_the_workers_answered(self):
        line = lines()["working"]
        m = line["metrics"]
        jobs = capture("captured-jobs.json")
        encoder, renderer = jobs["edgeencoder.GetStatus"]["result"], jobs["edgerenderer.GetStatus"]["result"]
        self.assertEqual((line["ready"], line["status"], line["identity"]), (True, "ok", NODE_7.lower()))
        self.assertTrue(all(line["checks"].values()))
        self.assertNotIn("probe_warning", m)
        # Pending: the encoder's number in TFUEL as it answered, the renderer's amount in wei.
        self.assertEqual(m["encoder_pending_tfuel"], encoder["pending_tfuel"])
        self.assertEqual(m["renderer_pending_reported"], renderer["pending_balances"])
        self.assertEqual(m["renderer_pending_tfuelwei"], int(renderer["pending_balances"][0]["amount"]))
        self.assertEqual(m["pending_tfuelwei"], 16855000000000000000 + 2757000000000000000)
        self.assertEqual((m["node_wallet_tfuelwei"], m["node_wallet_thetawei"]), (int(COINS[0]), int(COINS[1])))
        # Every job Theta lists is counted; the six finished in the last six hours are events,
        # each with Theta's reward as the text of its wei and Theta's own record of the job.
        self.assertEqual((m["encoder_jobs_total"], m["renderer_jobs_total"], m["jobs_total"]), (25, 20, 45))
        self.assertEqual((m["failed_jobs_total"], m["unlisted_jobs_total"], m["active_jobs"]), (0, 0, 0))
        listed = {str(j["id"]): j for j in encoder["recent_jobs"] + renderer["past_jobs"]}
        self.assertEqual([(e["type"], e["id"], e["fields"]["worker"]) for e in line["events"]], [
            ("job_completed", "job_hhqnwtfj89sdvpyihe4uenqucarh", "encoder"),
            ("job_completed", "job_5v6ift389yc1jj6jjq6vd3bf9nu8", "encoder"),
            ("job_completed", "job_7938svjpcsntzf55hbyedfixftnv", "encoder"),
            ("job_completed", "63493804", "renderer"),
            ("job_completed", "63492139", "renderer"),
            ("job_completed", "63491527", "renderer")])
        for event in line["events"]:
            job = listed[event["id"]]
            reward = job["reward_tfuelwei"] if event["fields"]["worker"] == "encoder" else job["reward"]["amount"]
            self.assertEqual(event["fields"]["reward_tfuelwei"], reward)
            for key, value in event["native"]["job"].items():
                self.assertEqual(value, job[key], key)
        self.assertEqual(sum(int(e["fields"]["reward_tfuelwei"]) for e in line["events"]), 545000000000000000)
        # The workers' own answers, the job lists left out and counted.
        self.assertEqual(m["encoder_reported"], dict({k: v for k, v in encoder.items() if k != "recent_jobs"},
                                                     left_out={"recent_jobs": 25}))
        self.assertEqual(m["renderer_reported"], dict({k: v for k, v in renderer.items() if k not in ("past_jobs", "current_jobs")},
                                                      left_out={"current_jobs": 0, "past_jobs": 20}))
        self.assertEqual(m["core_reported"]["address"], NODE_7)
        self.assertEqual(m["peer_count"], 24)
        self.assertEqual((m["blocks_behind"], m["block_height"]), (0, m["theta_finalized_height"]))
        # No stake: 0 staked as the Explorer's empty list says, and no wallet to watch for credits.
        self.assertEqual((m["stake_known"], m["eenp_staked"], m["staked_tfuelwei"], m["staking_status"]),
                         (True, False, 0, "No active stake"))
        self.assertEqual((m["stake_records"], m["receipt_status"], m["receipt_scan_known"]), ([], "No staking wallets", True))
        self.assertEqual((m["staking_wallets_watched"], m["wallet_receipts_total"], m["wallet_receipts_tfuelwei_total"]),
                         (None, None, None))
        # The launcher's release, from the captured answer of Docker Hub.
        (component,) = line["components"]
        self.assertEqual((component["name"], component["version"], component["latest"], component["update_available"]),
                         ("edgelauncher", "v1.4.4", "v1.4.4", False))

    def test_the_staked_line_is_what_theta_reported(self):
        line = lines()["staked"]
        m = line["metrics"]
        checkpoint = block("captured-wallet-payment.json.gz")
        self.assertEqual((line["ready"], line["status"], line["identity"]), (True, "ok", NODE_3.lower()))
        self.assertNotIn("probe_warning", m)
        # The stake as the Explorer has it: the whole wei of the record.
        record = capture("captured-stake.json")["response"]["body"]["holderRecords"][0]
        self.assertEqual((m["staked_tfuelwei"], str(m["staked_tfuelwei"])), (500000 * 10 ** 18, record["amount"]))
        self.assertEqual((m["stake_known"], m["eenp_staked"], m["staking_status"]), (True, True, "Elite Edge Node"))
        self.assertEqual((m["withdrawn_tfuelwei"], m["withdrawal_count"], m["reward_split_basis_points"]), (0, 0, 0))
        self.assertEqual(m["staking_wallets_watched"][STAKING_WALLET]["stake_tfuelwei"], record["amount"])
        # The first scan: eight checkpoints up to Theta's finalized height, one credit, one vote.
        self.assertEqual((m["theta_finalized_height"], m["receipt_scanned_height"], m["receipt_backlog_checkpoints"]),
                         (CHECKPOINT, CHECKPOINT, 0))
        self.assertEqual((m["receipt_status"], m["receipt_scan_known"], m["checkpoints_scanned_24h"]), ("current", True, 8))
        credit, vote = line["events"]
        output = checkpoint["transactions"][0]["raw"]["outputs"][3]
        self.assertEqual(output["address"], STAKING_WALLET)
        self.assertEqual(credit["type"], "staking_wallet_receipt")
        self.assertEqual(credit["fields"], {"payment_tfuelwei": "11620795107033639154", "payment_wallet": STAKING_WALLET,
                                            "payment_tx": checkpoint["transactions"][0]["hash"],
                                            "payment_scope": "Shared staking wallet"})
        self.assertEqual(credit["native"]["output"], output)
        self.assertEqual(credit["occurred_at"], "2026-11-15T21:04:31Z")
        self.assertEqual((m["wallet_receipts_tfuelwei_total"], m["wallet_receipts_total"]), (11620795107033639154, 1))
        votes = checkpoint["elite_edge_node_votes"]
        self.assertEqual(votes["Addresses"][275], NODE_3.lower())
        self.assertEqual(vote["type"], "checkpoint_vote")
        self.assertEqual(vote["fields"], {"vote_height": str(CHECKPOINT), "vote_voters": "616"})
        self.assertEqual(vote["native"]["elite_edge_node_votes"]["index"], "275")
        self.assertEqual(vote["native"]["elite_edge_node_votes"]["Multiply"], votes["Multiplies"][275])
        self.assertEqual((m["checkpoint_votes_total"], m["checkpoint_votes_24h"], m["last_checkpoint_vote_height"],
                          m["last_checkpoint_vote_at"]), (1, 1, CHECKPOINT, "2026-11-15T21:04:31Z"))
        # The workers list no job: nothing of them is an event, pending is as they answered.
        self.assertEqual((m["jobs_total"], m["encoder_pending_tfuel"], m["renderer_pending_tfuelwei"]),
                         (0, 16.855, 2757000000000000000))

    def test_the_held_line_holds_each_figure_from_its_last_answer(self):
        staked, line = lines()["staked"]["metrics"], lines()["held"]
        m = line["metrics"]
        at = "2026-11-15T21:04:49Z"  # the staked line's run
        # The node is ready: its own workers are in order, and a lookup that fails is no warning.
        self.assertEqual((line["ready"], line["status"], line["identity"], line["events"]), (True, "ok", NODE_3.lower(), []))
        self.assertNotIn("probe_warning", m)
        for name, stem in (("node_wallet_tfuelwei", "tfuel_balance"), ("node_wallet_thetawei", "theta_balance"),
                           ("staked_tfuelwei", "staked_tfuel"), ("withdrawn_tfuelwei", "withdrawn_tfuel"),
                           ("reward_split_basis_points", "reward_split_percent"),
                           ("encoder_pending_tfuel", "encoder_pending_tfuel"),
                           ("renderer_pending_tfuelwei", "renderer_pending_tfuel"), ("pending_tfuelwei", "pending_tfuel")):
            self.assertEqual((m[name], m[stem + "_as_of"], m[stem + "_held"]), (staked[name], at, "missing"), name)
            self.assertEqual((staked[stem + "_as_of"], staked[stem + "_held"]), (None, ""), name)
        self.assertEqual((m["encoder_pending_tfuel"], m["renderer_pending_tfuelwei"]), (16.855, 2757000000000000000))
        self.assertEqual(m["renderer_pending_reported"], staked["renderer_pending_reported"])
        # The renderer's saved answer stands in for its check, and the encoder's own status still
        # answers; neither worker's GetStatus is this run's answer.
        self.assertEqual((line["checks"]["renderer_rpc"], line["checks"]["encoder_rpc"]), (True, True))
        self.assertEqual((m["renderer_rpc"], m["encoder_rpc"], m["renderer_status"]), (True, True, "ok"))
        self.assertEqual((m["renderer_reported"], m["encoder_reported"]), (None, None))
        self.assertEqual(m["encoder_local_reported"], staked["encoder_local_reported"])
        # Theta gave no finalized height: the node is not compared, and the scan stays where it was.
        self.assertIsNone(m["theta_finalized_height"])
        self.assertIsNone(m["blocks_behind"])
        self.assertNotIn("chain_synced", line["checks"])
        self.assertEqual(m["block_height"], staked["block_height"] + 100)
        self.assertEqual((m["receipt_status"], m["receipt_scan_known"], m["receipt_scanned_height"]), ("lookup failed", False, CHECKPOINT))
        self.assertEqual((m["wallet_receipts_tfuelwei_total"], m["checkpoint_votes_total"]), (11620795107033639154, 1))
        for lookup in ("balance_lookup", "staking_lookup"):
            self.assertIn("timed out", m[lookup], lookup)
            self.assertIn("21:14 UTC", m[lookup], lookup)


if __name__ == "__main__":
    unittest.main()

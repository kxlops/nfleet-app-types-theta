#!/usr/bin/env python3
"""Theta EdgeCloud candidate pool, as seen from this fleet (`nfleet type tool edgecloud:market`).

Fetches Theta's public /community/nodes?env=prod once and prints, for every GPU model this fleet's
edgecloud apps run, the pool nodes with that GPU: shard, availability, and the hourly price as the
customer pays it and as the operator receives it. This fleet's nodes are marked, and listed even when
they are missing from the pool. Machine ids, GPU models and shards come from each app's latest probe
sample in the workspace telemetry database.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sqlite3
import sys
import urllib.request

import yaml

COMMUNITY_NODES_URL = "https://controller.thetaedgecloud.com/community/nodes?env=prod"
PRICE_UNITS_PER_USD = 10000  # onthetaedgecloud.com/price-hr is in 1/10,000 USD per hour
CUSTOMER_MARKUP = 1.3  # pool labels carry the customer price; the operator receives it divided by this


def fleet_nodes(workspace: Path) -> list[dict]:
    """This fleet's edgecloud apps with machine id, GPU model and shard from their latest probe sample."""
    apps = []
    for app_yaml in sorted((workspace / "apps").glob("*/app.yaml")):
        doc = yaml.safe_load(app_yaml.read_text(encoding="utf-8")) or {}
        if doc.get("type") == "edgecloud" and str(doc.get("status") or "").upper() != "ARCHIVED":
            apps.append(str(doc.get("id") or app_yaml.parent.name))
    db = workspace / ".data/nfleet/telemetry.db"
    if not apps or not db.is_file():
        return [{"app_id": a} for a in apps]
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    out = []
    try:
        for app_id in apps:
            row = conn.execute(
                "SELECT metrics_json FROM app_metrics WHERE app_id=? AND metrics_json LIKE '%\"machine_id\"%'"
                " ORDER BY collected_at DESC LIMIT 1",
                (app_id,),
            ).fetchone()
            metrics = json.loads(row[0]) if row and row[0] else {}
            out.append(
                {
                    "app_id": app_id,
                    "machine_id": str(metrics.get("machine_id") or "").lower(),
                    "gpu_model": str(metrics.get("gpu_model") or ""),
                    "shard": str(metrics.get("shard") or ""),
                }
            )
    finally:
        conn.close()
    return out


def fetch_pool(url: str = COMMUNITY_NODES_URL, timeout: float = 15.0) -> list[dict]:
    req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "nfleet-edgecloud-market"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    nodes = body.get("body") if isinstance(body, dict) else body
    return [n for n in nodes or [] if isinstance(n, dict)]


def shard_of(node: dict) -> str:
    raw = str(node.get("shard") or node.get("cluster") or "").lower()
    return raw.rsplit("-", 1)[-1] if raw else ""


def usd(value: object, divisor: float) -> str:
    try:
        return f"${float(value) / divisor:.3f}"
    except (TypeError, ValueError):
        return "-"


def render(pool: list[dict], fleet: list[dict]) -> str:
    by_machine = {f["machine_id"]: f for f in fleet if f.get("machine_id")}
    lines = []
    shard_counts: dict[str, int] = {}
    for n in pool:
        shard_counts[shard_of(n)] = shard_counts.get(shard_of(n), 0) + 1
    shards = ", ".join(f"{s} ({c})" for s, c in sorted(shard_counts.items(), key=lambda kv: (-kv[1], kv[0])))
    lines.append(f"Candidate pool: {len(pool)} nodes on {shards or 'no shards'}")
    missing = [f["app_id"] for f in fleet if not f.get("machine_id")]
    if missing:
        lines.append(f"No probe sample with a machine id yet: {', '.join(missing)}")
    for gpu in sorted({f["gpu_model"] for f in fleet if f.get("gpu_model")}):
        peers = [n for n in pool if str(n.get("label_nvidia_com_gpu_product") or "") == gpu]
        listed = {str(n.get("node") or "").lower() for n in peers}
        lines.append("")
        lines.append(f"{gpu}: {len(peers)} in pool")
        header = f"  {'NODE':<32}  {'SHARD':<5}  {'AVAIL%':>6}  {'CUSTOMER/h':>10}  {'OPERATOR/h':>10}  FLEET"
        lines.append(header)
        rows = sorted(peers, key=lambda n: float(n.get("label_onthetaedgecloud_com_price_hr") or 0))
        for n in rows:
            node = str(n.get("node") or "").lower()
            price = n.get("label_onthetaedgecloud_com_price_hr")
            mine = by_machine.get(node)
            lines.append(
                f"  {node:<32}  {shard_of(n):<5}  {str(n.get('availability') or '-'):>6}  "
                f"{usd(price, PRICE_UNITS_PER_USD):>10}  {usd(price, PRICE_UNITS_PER_USD * CUSTOMER_MARKUP):>10}  "
                f"{'<- ' + mine['app_id'] if mine else ''}"
            )
        for f in fleet:
            if f.get("gpu_model") == gpu and f.get("machine_id") and f["machine_id"] not in listed:
                lines.append(f"  {f['machine_id']:<32}  {f.get('shard') or '-':<5}  {'-':>6}  {'-':>10}  {'-':>10}  <- {f['app_id']} (not in pool)")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--workspace", default=os.environ.get("NFLEET_WORKSPACE", "."), help="nfleet workspace (default NFLEET_WORKSPACE)")
    args, _ = parser.parse_known_args()
    fleet = fleet_nodes(Path(args.workspace))
    if not fleet:
        print(f"No edgecloud apps in {args.workspace}/apps", file=sys.stderr)
        return 1
    print(render(fetch_pool(), fleet))
    return 0


if __name__ == "__main__":
    sys.exit(main())

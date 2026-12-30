#!/usr/bin/env python3
"""Persistent SQLite storage and deduplication for EdgeCloud observations.

Assumes the current schema below. Databases imported from edgecloud-docker
(`.local/observations.sqlite3`) are migrated once by `tools/convert.py`
(`migrate_observations_db`) when the archive is converted.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3

DAY = timedelta(days=1)
MIN_INTERVAL = timedelta(minutes=1)
START_FLOOR = datetime(2024, 1, 1, tzinfo=timezone.utc)
BASE_TABLES_SCHEMA = """
CREATE TABLE IF NOT EXISTS status_snapshots (
  identity TEXT NOT NULL, observed_at TEXT NOT NULL, wallet_address TEXT NOT NULL, machine_id TEXT NOT NULL,
  price_hr TEXT, current_month_jobs_reward_usd TEXT, current_month_deployments_reward_usd TEXT,
  current_month_total_reward_usd TEXT, payload_sha256 TEXT NOT NULL, payload_json TEXT NOT NULL,
  PRIMARY KEY (identity, observed_at)
);
CREATE TABLE IF NOT EXISTS pending_snapshots (
  identity TEXT NOT NULL, observed_at TEXT NOT NULL, pending_usd TEXT, pending_jobs_usd TEXT,
  pending_deployments_usd TEXT, payload_sha256 TEXT NOT NULL, payload_json TEXT NOT NULL,
  PRIMARY KEY (identity, observed_at)
);
CREATE TABLE IF NOT EXISTS records (
  identity TEXT NOT NULL, kind TEXT NOT NULL, record_id TEXT NOT NULL, first_seen_at TEXT NOT NULL,
  last_seen_at TEXT NOT NULL, event_time TEXT, start_time TEXT, end_time TEXT, reward_usd TEXT,
  service_name TEXT, state TEXT, payload_sha256 TEXT NOT NULL, payload_json TEXT NOT NULL,
  reward_changed_at TEXT,
  PRIMARY KEY (identity, kind, record_id)
);
CREATE INDEX IF NOT EXISTS idx_records_event_time ON records (identity, kind, event_time);
CREATE TABLE IF NOT EXISTS sync_checkpoints (
  identity TEXT NOT NULL, kind TEXT NOT NULL, covered_start_at TEXT NOT NULL, covered_end_at TEXT NOT NULL,
  updated_at TEXT NOT NULL, PRIMARY KEY (identity, kind)
);
CREATE TABLE IF NOT EXISTS nfleet_emitted_events (
  identity TEXT NOT NULL, kind TEXT NOT NULL, record_id TEXT NOT NULL, emitted_at TEXT NOT NULL,
  payload_sha256 TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (identity, kind, record_id)
);
CREATE TABLE IF NOT EXISTS source_outcomes (
  identity TEXT NOT NULL, source TEXT NOT NULL, attempted_at TEXT NOT NULL,
  last_success_at TEXT, error_class TEXT NOT NULL, http_status INTEGER, failure_count INTEGER NOT NULL,
  PRIMARY KEY (identity, source)
);
CREATE TABLE IF NOT EXISTS history_sync_policy (
  identity TEXT NOT NULL, kind TEXT NOT NULL, window_seconds INTEGER NOT NULL, next_attempt_at TEXT NOT NULL,
  cursor_at TEXT, target_at TEXT,
  PRIMARY KEY (identity, kind)
);
"""


def iso_z(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_z(value: str) -> datetime:
    s = value.strip()
    if len(s) >= 19 and s[10] == " ":
        s = s[:10] + "T" + s[11:]
    if not s.endswith("Z") and "+" not in s[10:] and "-" not in s[10:]:
        s += "+00:00"
    else:
        s = s.replace("Z", "+00:00")
    return datetime.fromisoformat(s).astimezone(timezone.utc)


def rfc3339(value: datetime) -> str:
    """A time as RFC 3339 in UTC, with the fraction of a second the source gave."""
    utc = value.astimezone(timezone.utc)
    text = utc.strftime("%Y-%m-%dT%H:%M:%S")
    if utc.microsecond:
        text += f".{utc.microsecond:06d}".rstrip("0")
    return text + "Z"


_DECIMAL_TEXT = re.compile(r"^-?[0-9]+(\.[0-9]+)?$")


def norm_ts(value: object) -> str | None:
    if value is None:
        return None
    s = str(value).strip()
    if not s or s.startswith("0001-01-01") or s.startswith("1970-01-01T00:00:00") or s.startswith("1970-01-01 00:00:00"):
        return None
    if len(s) >= 19 and s[10] == " ":
        s = s[:10] + "T" + s[11:]
    if "T" in s and not s.endswith("Z") and "+" not in s[10:] and "-" not in s[10:]:
        s += "Z"
    return s


def canonical_json(data: object) -> str:
    return json.dumps(data, sort_keys=True, separators=(",", ":"))


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def dec_str(value: object) -> str:
    return "0" if value in (None, "") else str(Decimal(str(value)))


class UnreadableRecord(ValueError):
    """A record of Theta's whose amount the ledger cannot read: it is not stored, and never as 0."""


def record_key(kind: str, item: dict) -> str:
    if kind == "jobs":
        key = item.get("id")
        if key:
            return str(key)
    else:
        key = item.get("resourceId") or item.get("id")
        if key:
            base = str(key)
            if "@" in base:
                return base
            start_at = norm_ts(
                item.get("start_time")
                or item.get("startTime")
                or item.get("create_time")
                or item.get("assigned_time")
            )
            return f"{base}@{start_at}" if start_at else base
    raise RuntimeError(f"EdgeCloud {kind} record is missing its identifier")


def record_fields(kind: str, item: dict) -> tuple[str | None, str | None, str | None, str, str | None, str | None]:
    start_at = norm_ts(
        item.get("start_time")
        or item.get("startTime")
        or item.get("create_time")
        or item.get("assigned_time")
    )
    end_at = norm_ts(
        item.get("end_time")
        or item.get("stopTime")
        or item.get("success_time")
        or item.get("update_time")
    )
    event_at = norm_ts(item.get("success_time") or item.get("error_time")) or end_at or start_at
    service = (
        item.get("service_name")
        or item.get("name")
        or item.get("template")
        or item.get("container_image")
        or item.get("containerImage")
    )
    state = item.get("status") or item.get("state")
    if not state:
        if item.get("success_time") or end_at:
            state = "completed"
        elif item.get("error_time"):
            state = "failed"
        elif start_at:
            state = "running"
    # Theta gives reward_usd as a decimal text ("0.007", "4.911680") or a JSON number. Any other
    # shape stops the ledger with a plain message, which the probe sends as a warning: an amount
    # the ledger cannot read is never counted as 0.
    reward = item.get("reward_usd")
    try:
        if isinstance(reward, (bool, dict, list)):
            raise ValueError
        reward_s = dec_str(reward)
        if not Decimal(reward_s).is_finite():
            raise ValueError
    except Exception:
        raise UnreadableRecord(f"EdgeCloud {kind} record {record_key(kind, item)}: reward_usd is not a decimal amount: {reward!r}"[:200]) from None
    return event_at, start_at, end_at, reward_s, service, state


class Store:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path, timeout=10.0)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript(BASE_TABLES_SCHEMA)
        cols = {r[1] for r in self.conn.execute("PRAGMA table_info(records)").fetchall()}
        if "reward_changed_at" not in cols:
            self.conn.execute("ALTER TABLE records ADD COLUMN reward_changed_at TEXT")

    def close(self) -> None:
        self.conn.close()

    def source_outcome(self, identity: str, source: str) -> dict:
        row = self.conn.execute(
            "SELECT attempted_at, last_success_at, error_class, http_status, failure_count "
            "FROM source_outcomes WHERE identity=? AND source=?", (identity, source),
        ).fetchone()
        return dict(zip(("attempted_at", "last_success_at", "error_class", "http_status", "failure_count"), row)) if row else {
            "attempted_at": None, "last_success_at": None, "error_class": "", "http_status": None, "failure_count": 0,
        }

    def record_source_outcome(self, identity: str, source: str, attempted_at: str,
                              error_class: str = "", http_status: int | None = None, *,
                              incomplete: bool = False, success_at: str | None = None,
                              new_streak: bool = False) -> dict:
        """One outcome per actual call, never a cache read or an RPC lock wait."""
        prev = self.source_outcome(identity, source)
        # Replayed samples and a backwards clock step must not inflate a failure streak or
        # move the last verified success backwards.
        if prev["attempted_at"] and attempted_at <= prev["attempted_at"]:
            return prev
        # success_at with an error: some windows were read before the failure, so the streak starts anew.
        # So it does when the caller says the earlier failures were of another kind (new_streak).
        failures = 0 if not error_class else 1 if success_at or new_streak else prev["failure_count"] + 1
        success_at = success_at or (prev["last_success_at"] if error_class or incomplete else attempted_at)
        if incomplete:
            error_class, http_status, failures = prev["error_class"], prev["http_status"], prev["failure_count"]
        self.conn.execute(
            "INSERT OR REPLACE INTO source_outcomes VALUES (?,?,?,?,?,?,?)",
            (identity, source, attempted_at, success_at, error_class, http_status, failures),
        )
        self.conn.commit()
        return self.source_outcome(identity, source)

    def history_policy(self, identity: str, kind: str) -> dict:
        row = self.conn.execute(
            "SELECT window_seconds, next_attempt_at, cursor_at, target_at FROM history_sync_policy WHERE identity=? AND kind=?",
            (identity, kind),
        ).fetchone()
        return dict(zip(("window_seconds", "next_attempt_at", "cursor_at", "target_at"), row)) if row else {
            "window_seconds": 3600 if kind == "jobs" else 86400, "next_attempt_at": None,
            "cursor_at": None, "target_at": None,
        }

    def save_history_policy(self, identity: str, kind: str, window_seconds: int, next_attempt_at: str,
                            cursor_at: str | None = None, target_at: str | None = None) -> None:
        self.conn.execute("INSERT OR REPLACE INTO history_sync_policy VALUES (?,?,?,?,?,?)",
                          (identity, kind, window_seconds, next_attempt_at, cursor_at, target_at))
        self.conn.commit()

    def maintain(self, now: datetime, snapshot_days: int = 7) -> dict:
        """Bound the database: drop per-minute status/pending snapshots older than snapshot_days
        (always keeping the newest row per identity), then checkpoint and truncate the WAL so live
        backups copy a quiescent file. records, sync_checkpoints and nfleet_emitted_events are never
        pruned here."""
        snap_cutoff = iso_z((now - timedelta(days=snapshot_days)).replace(microsecond=0))
        removed = {}
        for table in ("status_snapshots", "pending_snapshots"):
            cur = self.conn.execute(
                f"DELETE FROM {table} WHERE observed_at < ? AND observed_at < "
                f"(SELECT MAX(observed_at) FROM {table} t2 WHERE t2.identity = {table}.identity)",
                (snap_cutoff,),
            )
            removed[table] = cur.rowcount
        self.conn.commit()
        try:
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except sqlite3.Error:
            pass
        return removed

    def save_status(self, identity: str, now_s: str, status: dict) -> None:
        raw = canonical_json(status)
        self.conn.execute(
            "INSERT OR REPLACE INTO status_snapshots VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                identity,
                now_s,
                status["wallet_address"].lower(),
                status["machine_id"],
                str(status.get("price_hr") or ""),
                dec_str(status.get("current_month_jobs_reward")),
                dec_str(status.get("current_month_deployments_reward")),
                dec_str(status.get("current_month_total_reward")),
                sha256_text(raw),
                raw,
            ),
        )

    def save_pending(self, identity: str, now_s: str, pending: dict) -> None:
        body = pending.get("body") or {}
        raw = canonical_json(pending)
        self.conn.execute(
            "INSERT OR REPLACE INTO pending_snapshots VALUES (?,?,?,?,?,?,?)",
            (
                identity,
                now_s,
                dec_str(body.get("pending_usd")),
                dec_str(body.get("pending_jobs_usd")),
                dec_str(body.get("pending_deployments_usd")),
                sha256_text(raw),
                raw,
            ),
        )

    def latest_status(self, identity: str | None = None) -> tuple[str, dict] | None:
        if identity:
            row = self.conn.execute(
                "SELECT observed_at, payload_json FROM status_snapshots WHERE identity=? ORDER BY observed_at DESC LIMIT 1",
                (identity,),
            ).fetchone()
        else:
            row = self.conn.execute(
                "SELECT observed_at, payload_json FROM status_snapshots ORDER BY observed_at DESC LIMIT 1"
            ).fetchone()
        if not row:
            return None
        try:
            payload = json.loads(row[1])
            return (str(row[0]), payload) if isinstance(payload, dict) else None
        except Exception:
            return None

    def latest_pending(self, identity: str) -> tuple[str, dict] | None:
        row = self.conn.execute(
            "SELECT observed_at, payload_json FROM pending_snapshots WHERE identity=? ORDER BY observed_at DESC LIMIT 1",
            (identity,),
        ).fetchone()
        if not row:
            return None
        try:
            payload = json.loads(row[1])
            return (str(row[0]), payload) if isinstance(payload, dict) else None
        except Exception:
            return None

    def upsert_records(self, identity: str, kind: str, items: list[dict], now_s: str) -> tuple[int, int]:
        inserted = revised = 0
        for item in items:
            rid = record_key(kind, item)
            raw = canonical_json(item)
            digest = sha256_text(raw)
            event_at, start_at, end_at, reward_s, service, state = record_fields(kind, item)
            row = self.conn.execute(
                "SELECT first_seen_at, payload_sha256, reward_usd, reward_changed_at FROM records WHERE identity=? AND kind=? AND record_id=?",
                (identity, kind, rid),
            ).fetchone()
            reward_dec = Decimal(reward_s)
            if row is None or not row[0]:
                inserted += 1
                first_seen = now_s
                reward_changed_at = (event_at or now_s) if reward_dec > 0 else None
            else:
                first_seen = row[0]
                if row[1] != digest:
                    revised += 1
                prev_reward = Decimal(row[2] or "0")
                prev_changed_at = row[3]
                if reward_dec > prev_reward:
                    reward_changed_at = now_s
                else:
                    reward_changed_at = prev_changed_at
            self.conn.execute(
                """
                INSERT OR REPLACE INTO records (
                  identity, kind, record_id, first_seen_at, last_seen_at,
                  event_time, start_time, end_time, reward_usd, service_name,
                  state, payload_sha256, payload_json, reward_changed_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    identity, kind, rid, first_seen, now_s, event_at, start_at, end_at,
                    reward_s, service, state, digest, raw, reward_changed_at,
                ),
            )
        return inserted, revised

    def checkpoint(self, identity: str, kind: str) -> tuple[datetime, datetime] | None:
        row = self.conn.execute(
            "SELECT covered_start_at, covered_end_at FROM sync_checkpoints WHERE identity=? AND kind=?",
            (identity, kind),
        ).fetchone()
        return None if row is None else (parse_z(row[0]), parse_z(row[1]))

    def checkpoint_updated_at(self, identity: str, kind: str) -> datetime | None:
        row = self.conn.execute(
            "SELECT updated_at FROM sync_checkpoints WHERE identity=? AND kind=?",
            (identity, kind),
        ).fetchone()
        return None if row is None or not row[0] else parse_z(str(row[0]))

    def save_checkpoint(self, identity: str, kind: str, start: datetime, end: datetime, now_s: str) -> None:
        self.conn.execute(
            "INSERT OR REPLACE INTO sync_checkpoints VALUES (?,?,?,?,?)",
            (identity, kind, iso_z(start), iso_z(end), now_s),
        )

    def summary(self, identity: str, kind: str, since_s: str | None = None) -> dict:
        sql = "SELECT reward_usd, event_time FROM records WHERE identity=? AND kind=?"
        args: list[str] = [identity, kind]
        if since_s is not None:
            sql += " AND event_time>=?"
            args.append(since_s)
        rows = self.conn.execute(sql, args).fetchall()
        total = sum((Decimal(r[0] or "0") for r in rows), Decimal("0"))
        times = [r[1] for r in rows if r[1]]
        return {
            "count": len(rows),
            "reward_usd": str(total),
            "earliest_event_time": min(times, default=None),
            "latest_event_time": max(times, default=None),
        }

    def latest_paid_event_time(self, identity: str) -> str | None:
        """Most recent paid activity: completed job/deployment event_time or positive reward revision."""
        row = self.conn.execute(
            """
            SELECT MAX(event_time), MAX(reward_changed_at) FROM records
            WHERE identity=?
              AND reward_usd IS NOT NULL AND CAST(reward_usd AS REAL) > 0
            """,
            (identity,),
        ).fetchone()
        if not row:
            return None
        candidates: list[tuple[datetime, str]] = []
        for raw in (row[0], row[1]):
            if not raw:
                continue
            s = str(raw).strip()
            if not s:
                continue
            try:
                candidates.append((parse_z(s), s))
            except Exception:
                pass
        if not candidates:
            return None
        return max(candidates, key=lambda pair: pair[0])[1]

    def latest_service(self, identity: str) -> str:
        row = self.conn.execute(
            """
            SELECT service_name FROM records
            WHERE identity=? AND kind='jobs' AND service_name IS NOT NULL AND service_name != ''
            ORDER BY COALESCE(event_time, last_seen_at) DESC
            LIMIT 1
            """,
            (identity,),
        ).fetchone()
        if row and row[0]:
            return str(row[0])
        row = self.conn.execute(
            """
            SELECT service_name FROM records
            WHERE identity=? AND service_name IS NOT NULL AND service_name != ''
            ORDER BY COALESCE(event_time, last_seen_at) DESC
            LIMIT 1
            """,
            (identity,),
        ).fetchone()
        return str(row[0]) if row and row[0] else ""

    def claim_unemitted_events(self, identity: str, now_s: str, limit: int = 40) -> tuple[list[dict], list[str]]:
        """The ledger's records nfleet has not been sent yet, or that changed since, as events.

        Each event has what nfleet lists in `fields` and Theta's own record beside them under
        `source`. `reward_usd` is Theta's amount as Theta wrote it: its decimal text ("0.007",
        "4.911680"), or its JSON number. A record without a reward has no `reward_usd`; a reward
        in any other shape is left out and named in the warnings, never sent as 0.
        Returns (events, warnings).
        """
        rows = self.conn.execute(
            """
            SELECT r.kind, r.record_id, r.event_time, r.service_name, r.state, COALESCE(r.payload_sha256, ''), r.payload_json
            FROM records r
            LEFT JOIN nfleet_emitted_events e
              ON e.identity = r.identity AND e.kind = r.kind AND e.record_id = r.record_id
            WHERE r.identity = ?
              AND (e.record_id IS NULL OR COALESCE(e.payload_sha256, '') != COALESCE(r.payload_sha256, ''))
            ORDER BY COALESCE(r.event_time, r.first_seen_at) ASC
            LIMIT ?
            """,
            (identity, limit),
        ).fetchall()
        events: list[dict] = []
        warnings: list[str] = []
        for kind, record_id, event_time, service_name, state, payload_sha256, payload_json in rows:
            try:
                source = json.loads(payload_json)
            except Exception:
                source = None
            fields: dict = {
                "worker": str(kind),
                "service": str(service_name or kind),
                "status": str(state or "completed"),
            }
            if isinstance(source, dict):
                reward = source.get("reward_usd")
                if isinstance(reward, str) and _DECIMAL_TEXT.match(reward.strip()):
                    fields["reward_usd"] = reward.strip()
                elif isinstance(reward, (int, float)) and not isinstance(reward, bool) and reward == reward and abs(reward) != float("inf"):
                    fields["reward_usd"] = reward
                elif reward is not None:
                    warnings.append(f"{kind} {record_id}: reward_usd is not a decimal amount: {reward!r}"[:200])
            else:
                warnings.append(f"{kind} {record_id}: the ledger's record is not readable"[:200])
            try:
                occurred = rfc3339(parse_z(str(norm_ts(event_time)))) if norm_ts(event_time) else now_s
            except Exception:
                occurred = now_s
            event: dict = {
                "type": "job_completed",
                "id": str(record_id),
                "occurred_at": occurred,
                "fields": fields,
            }
            if isinstance(source, dict):
                event["source"] = source
            events.append(event)
            self.conn.execute(
                """
                INSERT OR REPLACE INTO nfleet_emitted_events (identity, kind, record_id, emitted_at, payload_sha256)
                VALUES (?,?,?,?,?)
                """,
                (identity, kind, record_id, now_s, payload_sha256),
            )
        return events, warnings

#!/usr/bin/env python3
"""Interval splitting and incremental synchronization for EdgeCloud RPC records."""

from __future__ import annotations

from datetime import datetime
from typing import Callable

from observation_store import DAY, MIN_INTERVAL, START_FLOOR, Store, iso_z, parse_z, record_key

Fetcher = Callable[[str, datetime, datetime, int, int], dict]
RewardFetcher = Callable[[datetime, datetime], dict]

MAX_RPC_SPAN = DAY * 30


def collect_interval(
    fetch_page: Fetcher,
    kind: str,
    start: datetime,
    end: datetime,
    page_size: int = 25,
    max_pages: int = 20,
) -> tuple[list[dict], int]:
    if end <= start:
        return [], 0
    if end - start > MAX_RPC_SPAN:
        mid = start + (end - start) / 2
        left_items, left_splits = collect_interval(fetch_page, kind, start, mid, page_size, max_pages)
        right_items, right_splits = collect_interval(fetch_page, kind, mid, end, page_size, max_pages)
        merged = {record_key(kind, item): item for item in left_items}
        for item in right_items:
            merged[record_key(kind, item)] = item
        return list(merged.values()), 1 + left_splits + right_splits

    first = fetch_page(kind, start, end, 0, page_size)
    total = int(first.get("total") or 0)
    items = list(first.get(kind) or [])
    if total == 0:
        return [], 0
    if total <= max_pages * page_size:
        seen = {record_key(kind, item): item for item in items}
        page = 1
        while not bool(first.get("last")) and len(seen) < total and page < max_pages:
            first = fetch_page(kind, start, end, page, page_size)
            batch = list(first.get(kind) or [])
            if not batch:
                break
            for item in batch:
                seen[record_key(kind, item)] = item
            page += 1
        if len(seen) == total or bool(first.get("last")):
            return list(seen.values()), 0
    if end - start <= MIN_INTERVAL:
        raise RuntimeError(
            f"Interval {iso_z(start)}..{iso_z(end)} still exceeds pagination cap for {kind} (total={total})"
        )
    mid = start + (end - start) / 2
    left_items, left_splits = collect_interval(fetch_page, kind, start, mid, page_size, max_pages)
    right_items, right_splits = collect_interval(fetch_page, kind, mid, end, page_size, max_pages)
    merged = {record_key(kind, item): item for item in left_items}
    for item in right_items:
        merged[record_key(kind, item)] = item
    return list(merged.values()), 1 + left_splits + right_splits


def find_earliest_nonempty_start(
    fetch_page: Fetcher,
    fetch_rewards: RewardFetcher,
    kind: str,
    end: datetime,
    max_lookback_windows: int = 3,
) -> datetime | None:
    key = "jobs_reward_usd" if kind == "jobs" else "deployments_reward_usd"
    win_end = end
    earliest_hit: tuple[datetime, datetime] | None = None
    for _ in range(max_lookback_windows):
        if win_end <= START_FLOOR:
            break
        win_start = max(START_FLOOR, win_end - MAX_RPC_SPAN)
        rewards = fetch_rewards(win_start, win_end)
        total = int(fetch_page(kind, win_start, win_end, 0, 1).get("total") or 0)
        if total > 0 or str(rewards.get(key) or "0") not in ("0", "0.0"):
            earliest_hit = (win_start, win_end)
            win_end = win_start
        else:
            if earliest_hit is not None:
                break
            win_end = win_start

    if earliest_hit is None:
        return None
    low, high = earliest_hit
    while high - low > DAY:
        mid = low + (high - low) / 2
        if int(fetch_page(kind, low, mid, 0, 1).get("total") or 0) > 0:
            high = mid
        else:
            low = mid
    return max(START_FLOOR, low - DAY)


def sync_kind(
    store: Store,
    identity: str,
    kind: str,
    now: datetime,
    now_s: str,
    status_items: list[dict],
    fetch_page: Fetcher,
    fetch_rewards: RewardFetcher,
    overlap_days: int = 1,
) -> dict:
    existing_summary = store.summary(identity, kind)
    ins0, rev0 = store.upsert_records(identity, kind, status_items, now_s)
    state = store.checkpoint(identity, kind)
    if state is None:
        if existing_summary["count"] > 0 and existing_summary["latest_event_time"]:
            try:
                earliest_dt = (
                    parse_z(str(existing_summary["earliest_event_time"]))
                    if existing_summary["earliest_event_time"]
                    else (now - DAY)
                )
                latest_dt = parse_z(str(existing_summary["latest_event_time"]))
                covered_start = earliest_dt
                start = max(now - MAX_RPC_SPAN, min(now - DAY, latest_dt - DAY * overlap_days))
            except Exception:
                start = find_earliest_nonempty_start(fetch_page, fetch_rewards, kind, now) or (now - DAY)
                covered_start = start
        else:
            start = find_earliest_nonempty_start(fetch_page, fetch_rewards, kind, now) or (now - DAY)
            covered_start = start
    else:
        covered_start, covered_end = state
        start = max(covered_start, covered_end - DAY * overlap_days)
    items, splits = collect_interval(fetch_page, kind, start, now)
    ins1, rev1 = store.upsert_records(identity, kind, items, now_s)
    store.save_checkpoint(identity, kind, min(covered_start, start), now, now_s)
    return {
        "scan_start": iso_z(start),
        "scan_end": now_s,
        "fetched": len(items),
        "inserted": ins0 + ins1,
        "revised": rev0 + rev1,
        "splits": splits,
    }


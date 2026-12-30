#!/usr/bin/env python3
"""Interval splitting and incremental synchronization for EdgeCloud RPC records."""

from __future__ import annotations

from datetime import datetime
from datetime import timedelta
import time
from typing import Callable

from observation_store import DAY, MIN_INTERVAL, START_FLOOR, Store, iso_z, parse_z, record_key

Fetcher = Callable[[str, datetime, datetime, int, int], dict]
RewardFetcher = Callable[[datetime, datetime], dict]

MAX_RPC_SPAN = DAY * 30
MAX_HISTORY_WINDOW = 86400
MIN_HISTORY_WINDOW = 60
MAX_HISTORY_CALLS = 64
MAX_HISTORY_WINDOWS = 64
CATCHUP_WINDOWS = 8
RECENT_WINDOW = 3600  # longer than the longest wait between two syncs (30 minutes and jitter)


class HistoryBudgetExceeded(Exception):
    """No more RPC work is allowed in this batch."""


class HistoryPacingLimit(HistoryBudgetExceeded):
    """The next permitted start is beyond this batch. Preserve the window size."""


class HistoryWindowTooLarge(Exception):
    """A smaller interval is needed to fit the bounded page count."""


def checked_page(payload: dict, kind: str) -> tuple[int, list[dict]]:
    """Do not turn missing data or an incomplete last page into empty coverage."""
    if not isinstance(payload, dict) or type(payload.get("total")) is not int or payload["total"] < 0:
        raise ValueError("invalid history page total")
    items = payload.get(kind)
    if not isinstance(items, list) or any(not isinstance(item, dict) for item in items):
        raise ValueError("invalid history page records")
    if type(payload.get("last")) is not bool:
        raise ValueError("invalid history page marker")
    if len(items) > payload["total"]:
        raise ValueError("history page exceeds its total")
    return payload["total"], items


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

    def first_page(size: int):
        result = fetch_page(kind, start, end, 0, size)
        count, rows = checked_page(result, kind)
        if kind == "jobs":
            if result.get("page", 0) != 0 or result.get("first", True) is not True:
                raise ValueError("unexpected first history page")
            for key, bound in (("start", start), ("end", end)):
                if key in result and result[key] != iso_z(bound):
                    raise ValueError("jobs interval differs from request")
        return result, count, rows

    first, total, items = first_page(page_size)
    if total == 0:
        # The client also represents zero pages as max_page=-1: page 0 is then
        # first=True and last=False. This captured shape is a complete empty answer.
        zero_pages = (type(first.get("max_page")) is int and first["max_page"] == -1
                      and type(first.get("page")) is int and first["page"] == 0
                      and first.get("first") is True)
        if first["last"] is not True and not zero_pages:
            raise ValueError("inconsistent empty history page")
        return [], 0
    seen = {record_key(kind, item): item for item in items}
    if first.get("last") is True and len(seen) != total:
        raise ValueError("incomplete last history page")
    if kind == "jobs":
        # The client can return response page zero for multiple RPC page numbers.
        # Re-read a partial first page at its reported total, never infer page offsets.
        if len(seen) != len(items) or not items:
            raise ValueError("invalid first jobs page")
        if len(seen) < total:
            if total > max_pages * page_size or total <= page_size:
                raise HistoryWindowTooLarge()
            whole, new_total, rows = first_page(total)
            if new_total != total:
                raise ValueError("history total changed during read")
            if len(rows) < total and not whole["last"]:
                raise HistoryWindowTooLarge()
            complete = {record_key(kind, row): row for row in rows}
            if not whole["last"] or len(complete) != total or not seen.keys() <= complete.keys():
                raise ValueError("incomplete or inconsistent jobs interval")
            return list(complete.values()), 0
        if not first["last"]:
            raise ValueError("history total contradicts final page marker")
        return list(seen.values()), 0
    if total <= max_pages * page_size:
        page = 1
        while not bool(first.get("last")) and len(seen) < total and page < max_pages:
            first = fetch_page(kind, start, end, page, page_size)
            page_total, batch = checked_page(first, kind)
            if page_total != total or not batch:
                raise ValueError("history pagination changed or ended before its total")
            previous_count = len(seen)
            for item in batch:
                seen[record_key(kind, item)] = item
            if len(seen) == previous_count:
                raise ValueError("history pagination made no progress")
            page += 1
        if bool(first.get("last")) and len(seen) != total:
            raise ValueError("incomplete last history page")
        if len(seen) == total:
            if first.get("last") is not True:
                raise ValueError("history total contradicts final page marker")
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


def sync_kind(store: Store, identity: str, kind: str, now: datetime, now_s: str,
                      status_items: list[dict], fetch_page: Fetcher, fetch_rewards: RewardFetcher | None = None, *,
                      deadline: float | None = None,
                      window_seconds: int = MAX_HISTORY_WINDOW, stats: dict | None = None,
                      cursor_at: str | None = None, target_at: str | None = None,
                      read_recent: bool = False,
                      smaller_may_help: Callable[[Exception], bool] = lambda exc: False) -> dict:
    """Commit only complete windows; restart an unfinished window without losing its prefix.

    read_recent reads the newest records first, for a run without a live status to give them
    (status_items). Like those they are recorded at once and never advance the coverage. When that
    read fails and a smaller one may not, the windows are still read and recent_error has the failure."""
    deadline = deadline if deadline is not None else time.monotonic() + 20.0
    stats = stats if stats is not None else {}
    stats.update(calls=0, windows=0, window_seconds=max(MIN_HISTORY_WINDOW, min(MAX_HISTORY_WINDOW, window_seconds)),
                 cursor_at=cursor_at, target_at=target_at)
    inserted, revised = store.upsert_records(identity, kind, status_items, now_s)
    stats.update(inserted=inserted, revised=revised)
    state = store.checkpoint(identity, kind)
    if state is None:
        oldest = store.summary(identity, kind)["earliest_event_time"]
        start = min(now - DAY, parse_z(oldest)) if oldest else now - DAY
        covered_start = covered_end = max(START_FLOOR, start)
    else:
        covered_start, covered_end = state
    if covered_end > now:
        return dict(stats, complete=False, budget_exhausted=False)
    if cursor_at and target_at:
        cursor, target = parse_z(cursor_at), parse_z(target_at)
        if target > now:
            return dict(stats, complete=False, budget_exhausted=False)
    else:
        window = timedelta(seconds=stats["window_seconds"])
        cursor = max(covered_start, covered_end - timedelta(seconds=1)) if now - covered_end > window else max(covered_start, now - DAY)
        target = now

    def page(start: datetime, end: datetime, number: int, size: int) -> dict:
        if stats["calls"] >= MAX_HISTORY_CALLS or time.monotonic() >= deadline:
            raise HistoryBudgetExceeded()
        stats["calls"] += 1
        try:
            payload = fetch_page(kind, start, end, number, size)
            total, _ = checked_page(payload, kind)
            if number == 0 and total > 8 * 25:
                raise HistoryWindowTooLarge()
            return payload
        except HistoryBudgetExceeded:
            stats["calls"] -= 1
            raise
        except TimeoutError as exc:
            if str(exc) == "edgecloud RPC lock busy":
                stats["calls"] -= 1
            raise

    def interval(start: datetime, end: datetime) -> list[dict]:
        return collect_interval(lambda _kind, low, high, number, size: page(low, high, number, size),
                                kind, start, end, max_pages=8)[0]

    try:
        if read_recent:
            newest = []
            try:
                newest = interval(now - timedelta(seconds=RECENT_WINDOW), now)
            except HistoryBudgetExceeded:
                raise
            except Exception as exc:
                if not (isinstance(exc, HistoryWindowTooLarge) or smaller_may_help(exc)):
                    raise
                stats["recent_error"] = exc
            added, changed = store.upsert_records(identity, kind, newest, now_s)
            stats["inserted"] += added
            stats["revised"] += changed
            store.conn.commit()
        window_limit = CATCHUP_WINDOWS if now - covered_end > DAY else MAX_HISTORY_WINDOWS
        while stats["windows"] < window_limit:
            window = timedelta(seconds=stats["window_seconds"])
            # A durable scan cursor preserves both the unfinished catch-up and the normal
            # day of overlap. It is separate from the contiguous coverage watermark.
            start = cursor
            end = min(target, start + window)
            stats.update(cursor_at=iso_z(cursor), target_at=iso_z(target))
            if end <= start:
                return dict(stats, complete=covered_end >= now, budget_exhausted=False)
            try:
                items = interval(start, end)
            except HistoryWindowTooLarge:
                if stats["window_seconds"] <= MIN_HISTORY_WINDOW:
                    raise
                stats["window_seconds"] = max(MIN_HISTORY_WINDOW, stats["window_seconds"] // 2)
                continue
            added, changed = store.upsert_records(identity, kind, items, now_s)
            stats["inserted"] += added
            stats["revised"] += changed
            if end > covered_end:
                covered_end = end
                store.save_checkpoint(identity, kind, covered_start, covered_end, now_s)
            store.conn.commit()
            stats["windows"] += 1
            if end >= target:
                if target < now:
                    cursor, target = max(covered_start, end - timedelta(seconds=1)), now
                else:
                    stats.update(cursor_at=None, target_at=None)
                    return dict(stats, complete=True, budget_exhausted=False)
            else:
                cursor = end - timedelta(seconds=1)
            stats.update(cursor_at=iso_z(cursor), target_at=iso_z(target))
    except HistoryPacingLimit:
        return dict(stats, complete=False, budget_exhausted=True)
    except HistoryBudgetExceeded:
        stats["window_seconds"] = max(MIN_HISTORY_WINDOW, stats["window_seconds"] // 2)
        return dict(stats, complete=False, budget_exhausted=True)
    return dict(stats, complete=False, budget_exhausted=False)


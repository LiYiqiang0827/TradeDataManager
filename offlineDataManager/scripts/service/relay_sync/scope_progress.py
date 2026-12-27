"""Fair, resumable scheduling helpers for per-security history scopes."""
from __future__ import annotations

import json
import re


def progress_by_scope(seen):
    """Index each API/security by its latest attempted partition timestamp."""
    latest = {}
    for (api, day, variant), (state, checked) in seen.items():
        key = (api, variant)
        current = latest.get(key)
        if current is None or checked > current[1]:
            latest[key] = (day, checked, state)
    return latest


def fair_scope_order(api, choices, progress):
    """Serve never-attempted or least-recently-served securities first."""
    return sorted(
        choices,
        # Stable ties preserve the master's active/delisted ordering.
        key=lambda choice: progress.get((api, choice[0]), ("", "", ""))[1],
    )


def annual_batch(dates, index, start, end, seen, api, variant, limit):
    """Return a bounded contiguous date slice that never crosses a year or gap."""
    if index < 0 or index >= len(dates):
        return ()
    first = dates[index]
    if not start <= first <= end:
        return ()
    year = first[:4]
    batch = []
    for offset, day in enumerate(dates[index:index + max(1, int(limit))]):
        if day[:4] != year or not start <= day <= end:
            break
        if (api, day, variant) in seen:
            if offset == 0:
                # The caller selected this existing partition because its
                # cooldown permits a revision or retry. Keep it as a one-day job.
                return (day,)
            break
        batch.append(day)
    return tuple(batch)


def _day(value):
    digits = re.sub(r"[^0-9]", "", str(value or ""))
    return digits[:8] if len(digits) >= 8 else ""


def completed_window_counts(db, api, dates):
    """Count distinct accepted request windows, split into recent and earlier."""
    recent_days = tuple(dates[:3])
    if not recent_days:
        return 0, 0
    recent_floor = min(recent_days)
    recent, earlier = set(), set()
    rows = db.execute(
        """SELECT e.variant,e.params,e.state FROM events e JOIN
           (SELECT max(id) id FROM events WHERE api=? GROUP BY api,day,variant) latest
           ON latest.id=e.id WHERE e.state IN ('ok','no_event')""",
        (api,),
    ).fetchall()
    for variant, raw, state in rows:
        key = (variant, raw)
        if key in recent or key in earlier:
            continue
        try:
            params = json.loads(raw)
        except (TypeError, ValueError):
            continue
        lo, hi = _day(params.get("start_date")), _day(params.get("end_date"))
        if lo and hi:
            if any(lo <= day <= hi for day in recent_days):
                recent.add(key)
            elif hi < recent_floor:
                earlier.add(key)
            continue
        target = ""
        for field in ("trade_date", "date", "ann_date", "report_date", "period", "month", "week"):
            target = _day(params.get(field))
            if target:
                break
        if target in recent_days:
            recent.add(key)
        elif target and target < recent_floor:
            earlier.add(key)
    return len(recent), len(earlier)


def earlier_turn(db, api, dates, recent_candidate_available):
    """Interleave an earlier window after each three completed request windows."""
    if not recent_candidate_available:
        return True
    recent, earlier = completed_window_counts(db, api, dates)
    return recent + earlier > 0 and (recent + earlier) % 4 == 3


def older_candidate(scopes, dates, seen, api, clock, eligible_check, limit, recent_count=3):
    """Choose a missing older window only for a scope with recent accepted data."""
    for variant, start, end in scopes:
        if not any(
            (api, day, variant) in seen and seen[(api, day, variant)][0] in {"ok", "no_event"}
            for day in dates[:recent_count]
        ):
            continue
        for index in range(min(recent_count, len(dates)), len(dates)):
            day = dates[index]
            if not start <= day <= end or not eligible_check(seen.get((api, day, variant)), day):
                continue
            batch = annual_batch(dates, index, start, end, seen, api, variant, limit)
            if batch:
                return variant, batch, index
    return None

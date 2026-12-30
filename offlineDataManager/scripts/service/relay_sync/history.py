"""Resumable pre-baseline history. All writes use the normal verified relay store."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta
import fcntl
import json
import os
from pathlib import Path
import shutil
import sqlite3
import time

from . import (archive, financial_history, history_batch, history_lanes, history_pool,
               local_coverage, ordered_history, replay, supplement)
from .auction import BASE, MIN_DISK, START, Guard, credentials, outside_daily, save_json
from .history_lock import OVERSEAS_SHARED, history_slot
from . import staging
from .monitor import is_running, quota, read_db
from .page_limits import SOURCE_START
from .plan import SNAP, MONTHS, EVENTS, calendar, catalog, dated_jobs, default_names, plan, ymd
from .store import CST, Store, encode, fetch_partition, now, read
from .supplement import SPECS, Request, build_request, collect, publish
from .transport import (AUCTION_APIS, Client, RelayError, SUPPLEMENT_CAP, SUPPLEMENT_RPM,
                        HISTORY_CAP, HISTORY_RPM, HISTORY_GATE_WAIT)

DAY = timedelta(days=1)
PERIODS = MONTHS | {"cn_schedule", "cn_gdp"}
MEMBERS = {"ts_member": "ts_index", "dc_member": "dc_daily"}
CALENDARS = {"us_tradecal", "hk_tradecal"}
MARKETS = OVERSEAS_SHARED | {"hk_daily"}
PREFERRED = ("hk_daily", "us_daily", "hk_tradecal", "us_tradecal",
             "hk_adjfactor", "us_adjfactor", "hk_daily_adj", "us_daily_adj")
FIRST = ("ts_index", "dc_daily", "cn_gdp", "cn_cpi", "us_tycr", "moneyflow_ths",
         "fund_daily", "index_global", "income_vip", "anns_d")
STOP = {"rate", "state", "budget", "deferred", "archive_offline", "low_disk", "stage_unavailable"}


def historical_apis():
    return set(default_names(catalog())) - SNAP - AUCTION_APIS


def bounds(db):
    # The daily service owns first_day and everything after it. Never move its cursor.
    row = db.execute("SELECT value FROM settings WHERE name='first_day'").fetchone()
    if not row:
        raise RelayError("missing_baseline")
    cutoff = datetime.strptime(row[0], "%Y%m%d").date() - DAY
    if cutoff < START or cutoff >= datetime.now(CST).date():
        raise RelayError("invalid_baseline")
    return cutoff


def load_checkpoints(db, names, end):
    accepted, previous = set(), {}
    for name in names:
        for day, variant in db.execute(
            "SELECT day,variant FROM heads WHERE api=? AND day BETWEEN '2015' AND ?",
            (name, end),
        ):
            accepted.add((name, day, variant))
        for day, variant, state, at in db.execute(
            "SELECT day,variant,state,checked_at FROM events WHERE api=? "
            "AND day BETWEEN '2015' AND ? ORDER BY id", (name, end),
        ):
            if variant.startswith(("manual-", "extra-")):
                continue
            previous[name, day, variant] = (state, at)
    return accepted, previous


def ready(prev, clock):
    if not prev:
        return True
    state, at = prev
    # Leave empty, rejected and quarantined partitions visible for review.
    if state not in {"deferred", "transient", "rate", "budget", "state", "dependency"}:
        return False
    return clock - datetime.fromisoformat(at) >= timedelta(minutes=30)


def empty_review(db, key, prior):
    name, day, variant = key
    if not prior or prior[0] != "empty" or name not in SOURCE_START:
        return False
    if day < SOURCE_START[name]:
        from .history_bounds import read_bounds
        verified = read_bounds(db, name).get(name, {}).get("floor")
        if not verified or day < verified:
            return False
    return db.execute(
        "SELECT COUNT(*) FROM events WHERE api=? AND day=? AND variant=? AND state='empty'",
        key).fetchone()[0] == 1


def member_recheck(db, key, prior, clock):
    # One follow-up per isolated historical snapshot. Daily retries are independent.
    if key[0] != "ts_member" or key[2] or not prior or prior[0] != "quarantine_count":
        return False
    if clock - datetime.fromisoformat(prior[1]) < timedelta(minutes=30):
        return False
    return db.execute(
        "SELECT count(*) FROM events WHERE api=? AND day=? AND variant=? "
        "AND state='quarantine_count' AND digest IS NOT NULL", key
    ).fetchone()[0] == 1


def order(names, served):
    # Re-sort by real checkpoint times on each pass and after every restart.
    def ranked(priority):
        rank = {name: i for i, name in enumerate(priority)}
        return lambda n: (served.get(n, ""), rank.get(n, len(rank)), n)
    market = sorted(names & MARKETS, key=ranked(PREFERRED))
    rest = sorted(names - MARKETS, key=ranked(FIRST))
    # The first two positions always include both markets on the first pass.
    if market:
        yield market.pop(0)
    while market or rest:
        if market:
            yield market.pop(0)
        for _ in range(min(3, len(rest))):
            yield rest.pop(0)


def factor_review(db, clock):
    """A large disparity triggers one small-page check, never a completeness verdict."""
    pairs = db.execute("""
        SELECT h.day, f.checked_at FROM heads h
        JOIN events f ON f.id=h.event_id
        JOIN heads d ON d.api='us_daily' AND d.day=h.day AND d.variant=''
        JOIN events bars ON bars.id=d.event_id
        WHERE h.api='us_adjfactor' AND h.variant='' AND h.day BETWEEN '20150101' AND ?
          AND f.n * 100 < bars.n * 95
          AND NOT EXISTS (SELECT 1 FROM events e WHERE e.api=h.api AND e.day=h.day
                          AND e.variant='' AND e.id>h.event_id)
        ORDER BY h.day DESC""", (ymd(bounds(db)),))
    for day, at in pairs:
        if clock - datetime.fromisoformat(at) >= timedelta(minutes=30):
            return day


def validate_factor_review(store, job, fields, rows):
    import pandas as pd

    old = read(job.name, job.day, root=store.root)
    daily = read("us_daily", job.day, root=store.root)
    if not rows or set(fields) != set(old.columns):
        raise RelayError("factor_schema")
    new = pd.DataFrame(rows, columns=fields)[old.columns]
    if (len(new) != len(daily) or set(new.ts_code) != set(daily.ts_code)
            or new.isna().any().any() or len(new) <= len(old)):
        raise RelayError("factor_coverage")
    before = old.set_index("ts_code")
    after = new.set_index("ts_code")
    if not before.index.isin(after.index).all() or not before.equals(after.loc[before.index]):
        raise RelayError("factor_conflict")


def backlog(db, root, clock, *, names=None, disabled=(), batch_limit=None, session=None, parallel=False, bound=None):
    """Count all main targets. Prefetch only independent dates of a single API."""
    end = bounds(db)
    names = (historical_apis() | OVERSEAS_SHARED) if names is None else set(names)
    calpath = root.parent / "db_cn_basic.db"
    days, gaps = calendar(calpath, START, end)
    if gaps:
        raise RelayError("calendar_gap")
    natural = [ymd(end - DAY * i) for i in range((end - START).days + 1)]
    opened = sorted(days, reverse=True)
    periods = defaultdict(dict)
    # Reuse the production planner for month lag, quarterly bounds and parameter keys.
    if names & PERIODS:
        jobs, gaps = plan(catalog(), sorted(names & PERIODS), end, end, START, calpath, [])
        if gaps:
            raise RelayError("calendar_gap")
        for job in jobs:
            if job.day >= "2015":
                periods[job.name][job.day] = job
    accepted, previous = load_checkpoints(
        db, names | CALENDARS | set(MEMBERS.values()), ymd(end)[:4] + "Z"
    )
    # Use only pre-baseline attempts to rotate work. Daily activity must not starve history.
    served = {}
    disabled = set(disabled)
    for (api, d, _), (state, at) in previous.items():
        if len(d) != 8 or d <= ymd(end):
            served[api] = max(at, served.get(api, ""))
            if (state in {"permission", "invalid", "fields", "schema"}
                    and clock - datetime.fromisoformat(at) < DAY):
                disabled.add(api)
    queue, stats = [], {}
    # Do not let small pre-existing spot checks determine the initial priority.
    # After the first round, last checkpoint time enforces fairness.
    started = db.execute("SELECT value FROM settings WHERE name='history_started'").fetchone()
    served = {n: at for n, at in served.items() if started and at >= started[0]}
    session = {} if session is None else session
    # Verified HK/US calendars fit a full year. Preserve the smaller request
    # for normal rotation and halve on rejection in the ordered queue.
    calendar_width = min(366, batch_limit or 366) if parallel and bound else 31
    for name in order(names, served):
        if name in PERIODS:
            dates = sorted(periods[name], reverse=True)
        else:
            dates = natural if name in EVENTS or name in OVERSEAS_SHARED else opened
        original = len(dates)
        if bound:
            from .history_bounds import oldest_windows, prioritize
            if name in PERIODS:
                # Keep the existing full multi-year month/quarter request.
                from .history_batch import RANGES
                if name not in RANGES:
                    dates = sorted(dates)
            elif name in CALENDARS or name in ("new_share", "stock_st"):
                floor = bound.get("floor", "")
                dates = oldest_windows([d for d in dates if d >= floor],
                                       calendar_width if name in CALENDARS else 366)
            else:
                dates = prioritize(dates, bound)
        variants = ("",) if name in PERIODS or name in OVERSEAS_SHARED else tuple(
            j.variant for j in dated_jobs(name, end, [])
        )
        counts = Counter()
        prefetch = parallel and len(names) == 1 and name in history_pool.INDEPENDENT
        since = SOURCE_START.get(name) if prefetch and not bound else None
        if len(dates) < original:
            counts["before_source"] = original - len(dates)
        if since and any(api == name and d < since for api, d, _ in accepted):
            since = None
        probed = set()
        chosen = None
        if name == "us_adjfactor" and name not in disabled:
            review = factor_review(db, clock)
            if review:
                req = build_request(name, SPECS[name], (review,))
                chosen = Request(req.job, req.key, req.dates, "factor_review")
        for i, day in enumerate(dates):
            if since and day < since:
                quarter = (day[:4], (int(day[4:6])-1)//3)
                if quarter in probed:
                    counts["before_source"] += 1
                    continue
                probed.add(quarter)
            for variant in variants:
                key = name, day, variant
                prior = previous.get(key)
                if key in accepted:
                    counts["published"] += 1
                    continue
                if name in MARKETS - CALENDARS:
                    cal = name[:2] + "_tradecal"
                    if (cal, day, "") not in accepted:
                        counts[prior[0] if prior else "await_calendar"] += 1
                        continue
                    if (cal, day) not in session:
                        frame = read(cal, day, root=root)
                        if (len(frame) != 1 or str(frame.iloc[0]["cal_date"]) != day
                                or str(frame.iloc[0]["is_open"]) not in {"0", "1"}):
                            raise RelayError("calendar_schema")
                        session[cal, day] = str(frame.iloc[0]["is_open"]) == "1"
                    if not session[cal, day]:
                        counts["closed"] += 1
                        continue
                counts[prior[0] if prior else "unattempted"] += 1
                if chosen or name in disabled or (prefetch and len(queue) >= history_pool.WINDOW):
                    continue
                review_empty = prefetch and empty_review(db, key, prior)
                if not review_empty and not ready(prior, clock) and not member_recheck(db, key, prior, clock):
                    continue
                if name in MEMBERS and (MEMBERS[name], day, "") not in accepted:
                    continue
                if name in OVERSEAS_SHARED:
                    batch = [day]
                    if name in CALENDARS:
                        for older in dates[i+1:i+calendar_width]:
                            if (older >= batch[-1] or older[:4] != day[:4] or (name, older, "") in previous
                                    or (name, older, "") in accepted):
                                break
                            batch.append(older)
                    chosen = build_request(name, SPECS[name], tuple(batch))
                else:
                    job = periods[name][day] if name in PERIODS else next(
                        j for j in dated_jobs(name, datetime.strptime(day, "%Y%m%d").date(), [])
                        if j.variant == variant
                    )
                    chosen = Request(job, "", (day,), "main")
                    if review_empty:
                        chosen = Request(job, "", (day,), "empty_review")
                    elif batch_limit is not None:
                        from .history_batch import batch
                        chosen = batch(chosen, dates[i:i+batch_limit], accepted, previous, batch_limit)
                    if prefetch:
                        queue.append(chosen)
                        chosen = None
        if chosen:
            if name == "hk_adjfactor" and parallel and bound and bound.get("state") == "verified":
                chosen = history_batch.hk_factor_pages(
                    db, chosen, session, accepted, previous, bound.get("floor"), batch_limit or 3)
            queue.append(chosen)
        if (bound and bound.get("state") == "awaiting_publication" and queue
                and queue[0].job.day == bound["candidate"]):
            # Replan with the confirmed floor before filling a parallel window.
            del queue[1:]
        stats[name] = dict(counts)
    return queue, stats


class HistoryGuard(Guard):
    def __init__(self, client, root, control, until, report):
        super().__init__(client, root, control, until)
        self.report = report
        self.fast_history = getattr(client, "fast_history", False) is True

    def check(self):
        super().check()
        if (self.control / "history.pause").exists() or (self.control / "supplement.pause").exists():
            raise RelayError("deferred")
        if staging.enabled(self.root):
            staging.check(self.root)
            return
        try:
            cold = archive.location(self.root)
            if cold is None or not cold.is_file():
                raise RelayError("archive_offline")
            if shutil.disk_usage(cold).free < 18 * 1024**3:
                raise RelayError("low_disk")
        except (OSError, ValueError):
            raise RelayError("archive_offline") from None

    def before_reserve(self):
        # Yield every second supplement slot while a competing batch is running.
        # Check the guard again after sleeping, including during retry loops.
        self.check()
        if is_running(self.control, "supplement.lock"):
            wait = getattr(self, "next_slot", 0) - time.monotonic()
            if wait > 0:
                time.sleep(wait)
                self.check()

    def fetch(self, *args, **kwargs):
        # A second page confirms a multi-page request. Near rotation the
        # previous deadline could discard pages 1-24 before the long-job
        # allowance kicked in. Extend this request once, never revive an
        # expired guard. run() restores the rotation deadline in finally.
        # Each boundary check has its own durable cursor. Let these yield at
        # rotation so a lone probe cannot keep all other API lanes waiting.
        extend = not self.report.get("boundary_probe")
        if extend and self.report.get("pages") == 1:
            self.check()
            self.until = max(self.until, time.monotonic() + 25 * 60)
        result = super().fetch(*args, **kwargs)
        self.next_slot = time.monotonic() + 120 / SUPPLEMENT_RPM
        self.report["pages"] += 1
        if extend and self.report["pages"] == 25:
            self.until = max(self.until, time.monotonic() + 90 * 60)
        self.report["at"] = now()
        history_lanes.checkpoint(self.control / "history.json", self.report)
        self.check()
        return result


def execute(store, guarded, req, meta):
    job = req.job
    if req.kind == "history_range":
        from .history_batch import execute as execute_batch
        return execute_batch(store, guarded, req, meta)
    if req.kind == "main":
        return fetch_partition(store, guarded, job, meta)
    fields, buckets, pages = collect(guarded, req, meta)
    if job.name in CALENDARS and not buckets:
        raise RelayError("calendar_gap")
    if job.name in MARKETS - CALENDARS and buckets:
        idx = fields.index("ts_code")
        for rows in buckets.values():
            if len({row[idx] for row in rows}) != len(rows):
                raise RelayError("duplicate")
    if req.kind == "factor_review":
        validate_factor_review(store, job, fields, buckets.get(job.day))
    guarded.check()
    return publish(store, req, fields, buckets, pages)


def still_needed(db, req, *, clock=None):
    clock = clock or datetime.now(CST)
    if req.job.name in ("index_daily", "index_weight"):
        root = Path(db.execute("PRAGMA database_list").fetchone()[2]).parent
        local = local_coverage.index_coverage(root, req.job.name).get(req.job.variant, ())
        if any(day in local for day in req.dates):
            return False
    if req.kind == "factor_review":
        return (req.job.name == "us_adjfactor" and not req.job.variant
                and req.dates == (req.job.day,) and factor_review(db, clock) == req.job.day)
    for day in req.dates:
        key = (req.job.name, day, req.job.variant)
        if db.execute("SELECT 1 FROM heads WHERE api=? AND day=? AND variant=?", key).fetchone():
            if req.job.name == "margin" and not req.job.variant:
                root = Path(db.execute("PRAGMA database_list").fetchone()[2]).parent
                if day in replay.margin_review(db, root, clock)[1]:
                    continue
            return False
        prev = db.execute("SELECT state,checked_at FROM events WHERE api=? AND day=? AND variant=? "
                          "ORDER BY id DESC LIMIT 1", key).fetchone()
        if req.kind == "empty_review" and empty_review(db, key, prev):
            continue
        if req.job.name in replay.RULES and (replay.retry_empty(day, prev, clock)
                                             or replay.retry_legacy_schema(req.job.name, prev, clock)):
            continue
        if not ready(prev, clock) and not member_recheck(db, key, prev, clock):
            return False
    return True


def combined_plan(db, root, clock, *, disabled=(), include_replay=True):
    queue, stats = backlog(db, root, clock, disabled=disabled)
    if not include_replay:
        return queue, stats, {}
    extra, extended = replay.candidates(db, root, clock)
    merged = []
    for req in extra:
        if req.job.name not in disabled:
            merged.append(req)
            merged.extend(queue[:3])
            del queue[:3]
    return merged + queue, stats, extended


def run(store, client, control, report, limit=None, *, include_replay=False, ordered=False, targets=None):
    fast = ordered and getattr(client, "fast_history", False) is True
    sequence = ordered_history.Queue(parallel=fast, targets=targets) if ordered else None
    if ordered:
        report.update(mode="ordered", fast=fast, coverage={}, extended={})
    meta = catalog()
    # A parallel restart idles every lane during launchd's interval and
    # the full cross-volume preflight. Amortize both over a longer pass.
    # The per-request pause, disk, quota and daily guards still run.
    parallel = fast and targets is not None and limit is None
    minutes = 25
    if parallel:
        minutes = (report.coordinator.pass_minutes if isinstance(report, history_lanes.LaneReport)
                   else history_lanes.PASS_MINUTES)
    deadline = time.monotonic() + minutes * 60
    guard = HistoryGuard(client, store.root, control, deadline, report)
    denied = set()
    replanned = set()
    financial_transients = 0
    rejected_days = Counter()
    client.before_reserve = guard.before_reserve
    guard.check()
    with store.db:
        store.db.execute("INSERT OR IGNORE INTO settings VALUES ('history_started',?)", (now(),))
    while time.monotonic() < deadline:
        guard.check()
        clock = datetime.now(CST)
        budget = quota(control, clock)
        if budget.get("supplement_remaining", 0) <= 0:
            return "budget"
        for scope, kind, until in budget["gates"]:
            if not scope:
                # Keep the ordered queue across a short shared rejection. The
                # transport enforces the actual gate again before every call.
                if (parallel and getattr(client, "history_dispatch", None) is not None
                        and kind in {"rate", "transient"}
                        and 0 < until - clock.timestamp() <= HISTORY_GATE_WAIT):
                    while (left := until - time.time()) > 0:
                        time.sleep(min(1, left))
                        guard.check()
                    continue
                # The ledger applies a 1–2 second shared pause after isolated
                # transport errors. Do not retire parallel lanes for that pause.
                # _reserve rechecks the gate before every actual request.
                if (targets is not None and kind == "transient"
                        and 0 < until - clock.timestamp() <= 2):
                    time.sleep(until - clock.timestamp())
                    guard.check()
                    continue
                return kind
            denied.add(scope)
        if sequence:
            if is_running(control, "supplement.lock"):
                return "deferred"
            try:
                queue = sequence.next(store, clock, denied, report, guard=guard, meta=meta)
            except RelayError as exc:
                if targets is None or exc.kind != "transient" or not sequence.current:
                    raise
                # Preserve the interrupted range probe. Another API can
                # use this lane unless the shared server gate is closed.
                name = sequence.current[1]
                denied.add(name)
                report["blocked"][name] = exc.kind
                report["outcomes"][exc.kind] += 1
                if report["outcomes"][exc.kind] - financial_transients >= 3:
                    return exc.kind
                continue
        else:
            queue, stats, extended = combined_plan(store.db, store.root, clock, disabled=denied,
                                                   include_replay=include_replay)
            report.update(coverage=stats, extended=extended)
        report.update(coverage_at=now(), ready=len(queue), state="running",
                      history_end=ymd(bounds(store.db)))
        if not queue:
            return "review"
        if (fast and queue[0].job.name in history_pool.INDEPENDENT
                and queue[0].kind not in history_batch.PAGE_KINDS):
            name = queue[0].job.name
            if limit:
                queue = queue[:limit - sum(report["outcomes"].values())]
            report["pace"] = budget.get("history_pace", {}).get(name)
            with history_lanes.worker_budget(report, len(queue)):
                state = history_pool.run(store, client, guard, queue, meta[name], still_needed, report)
            if not state and sequence and name in history_batch.PAGED and sequence.width == 1:
                # Exact-day fallback was consumed. Re-evaluate the next gap
                # in the range planner, even if this day had no source rows.
                sequence.width = 12
            if state in STOP or (state == "transient" and
                                 (targets is None or report["outcomes"]["transient"] - financial_transients >= 3)):
                return state
            if state == "transient" and name not in replanned:
                # The failed day is on its own backoff. Preserve this API's
                # priority for other dates once before yielding its lane.
                replanned.add(name)
            elif state:
                denied.add(name)
            if limit and sum(report["outcomes"].values()) >= limit:
                return "limited"
            continue
        count = 0
        report.update(workers=1, inflight=0)
        for req in queue:
            guard.check()
            job = req.job
            with history_slot(control, job.name) as acquired:
                extra = sequence and ordered_history.supplemental(job.name)
                financial = req.kind == "financial_batch"
                paged = req.kind in history_batch.PAGE_KINDS
                if not acquired or ((not extra or paged) and not still_needed(store.db, req)):
                    continue
                report.update(at=now(), active=list(job.id), pages=0,
                              batch_codes=len(req.spans) if financial else 1,
                              batch_start=req.dates[-1], batch_size=len(req.dates))
                history_lanes.checkpoint(control / "history.json", report)
                try:
                    # Give grouped constituent calls a full slot, including near rotation.
                    if job.name in MEMBERS:
                        guard.until = max(deadline, time.monotonic() + 40 * 60)
                    if financial:
                        state = financial_history.execute(store, guard, req, meta[job.name],
                                                          sequence.financial, report)
                    elif paged:
                        contract = replay.meta(job.name) if job.name in replay.RULES else meta[job.name]
                        state = history_batch.publish_pages(store, guard, req, contract)
                    elif extra:
                        try:
                            state = supplement.execute(store, guard, req, meta[job.name], report)
                        except RelayError as exc:
                            if not fast or job.name != "factor_value" or exc.kind != "page_overlap":
                                raise
                            count_rows = history_batch.recover_factor_overlap(store, guard, req, meta[job.name])
                            report["accepted_rows"] = report.get("accepted_rows", 0) + count_rows
                            state = "ok"
                    elif job.name in replay.RULES:
                        state = replay.execute(store, guard, req)
                    else:
                        state = execute(store, guard, req, meta[job.name])
                except RelayError as exc:
                    state = exc.kind
                    if state in STOP:
                        return state
                    if financial and parallel and state == "transient":
                        # A failed issuer window must not retire the whole lane.
                        # The ledger still enforces shared cooldowns and quota.
                        financial_history.note_failure(store, req, state, report)
                        sequence.financial.errors += 1
                        count += 1
                        report["outcomes"][state] += 1
                        financial_transients += 1
                        if sequence.financial.errors >= 3:
                            denied.add(job.name)
                        elif sequence.financial.split(req):
                            report["range_retry"] = state
                        history_lanes.checkpoint(control / "history.json", report)
                        continue
                    if financial and state not in {"permission", "transient", "state"}:
                        if sequence.financial.split(req):
                            report.update(range_retry=state, active=None)
                            count += 1
                            continue
                        # A malformed security must not suspend all other issuers.
                        # Preserve the failure separately from actual day outcomes.
                        financial_history.note_failure(store, req, state, report)
                        sequence.financial.errors += 1
                        count += 1
                        report["outcomes"][state] += 1
                        if limit and sum(report["outcomes"].values()) >= limit:
                            return "limited"
                        continue
                    if (sequence and fast and job.name in CALENDARS and len(req.dates) > 1
                            and state in {"calendar_gap", "invalid", "scope_date", "truncated", "oversize"}):
                        sequence.width = max(1, len(req.dates) // 2)
                        report.update(range_retry=state, active=None)
                        count += 1
                        continue
                    if sequence and (paged or req.kind == "history_range") and state in {
                            "invalid", "incomplete_range", "scope_date", "scope_idx_type", "scope_limit_type",
                            "scope_factor_name", "scope_type",
                            "duplicate", "duplicate_key",
                            "page_overlap", "fields", "schema", "truncated", "oversize"}:
                        # Retry a smaller contiguous window, ultimately an exact date.
                        # An invalid range is not evidence about any single session.
                        if isinstance(exc, history_batch.StockConnectGaps) and exc.cuts:
                            # Keep only channel-specific split hints in this lane. Re-fetch
                            # every segment with the original validation and blank checks.
                            sequence.connect_cuts.setdefault(job.variant, set()).update(exc.cuts)
                        else:
                            sequence.width = 1 if req.kind == "st_pages" else max(1, len(req.dates) // 2)
                        report.update(range_retry=state, active=None)
                        count += 1
                        continue
                    if financial:
                        financial_history.note_failure(store, req, state, report)
                    elif isinstance(exc, supplement.DuplicateHoldingsPage):
                        # An audit can verify the original response without spending
                        # another request. Keep the failure and leave heads unchanged.
                        guard.check()
                        store.record(job, state, n=exc.count, pages=1, payload=exc.payload)
                    else:
                        store.record(job, state, pages=report["pages"])
                finally:
                    guard.until = deadline
                if sequence and fast and job.name in CALENDARS and state == "ok":
                    sequence.width = min(366, 2 * sequence.width)
                if sequence and fast and job.name == "hk_adjfactor" and state in {"ok", "no_event"}:
                    sequence.width = 3
                ceiling = history_batch.LONG_SPAN.get(
                    job.name, history_batch.SMALL_FEEDS.get(job.name, ("", 90))[1])
                blank_review = paged and state == "empty" and job.name in history_batch.EMPTY_REVIEW
                exact_blank = state == "no_event" and (
                    job.name in history_batch.POSITIVE_ONLY or job.name in {"limit_list_ths", "limit_list", "kpl_concept"})
                # Missing ranks are date-local. A durable rejection is skipped
                # by ready(), so continue with the next unattempted window.
                rank_gap = (fast and job.name == "ggt_top10"
                            and state in {"key_rank", "quarantine_rank"})
                if (sequence and (state == "ok" or blank_review or exact_blank or rank_gap)
                        and job.name in history_batch.PAGED and sequence.width < ceiling):
                    # Retry a larger gap after the problematic dates have
                    # passed. One empty stretch must not pin a lane to 1 day.
                    sequence.width = min(ceiling, max(12, sequence.width * 2))
                # A missing board, hot-list ticker or duplicate affects
                # only a durable, single-date checkpoint. Preserve the
                # full validation and API-wide stop for other failures.
                isolated = fast and len(req.dates) == 1 and (
                    (job.name in MEMBERS and state == "empty_chunk")
                    or (job.name == "suspend" and state == "review_scope")
                    or (job.name == "ts_member" and state == "quarantine_count")
                    or (job.name == "dc_member" and state == "quarantine_boards")
                    or (job.name in {"dc_hot", "ths_hot"} and state == "missing_code" and job.variant)
                    or (job.name == "factor_value" and bool(job.variant) and state == "page_overlap")
                    or (job.name == "ccass_hold" and not job.variant and state == "duplicate_key")
                    or (job.name in {"ccass_hold", "fut_wsr", "stk_trend_kofia"}
                        and state in {"duplicate", "page_overlap"}))
                rejected_days[job.name] = rejected_days[job.name] + 1 if isolated else 0
                isolated = isolated and rejected_days[job.name] < 8
                if state == "transient" and targets is not None and job.name not in replanned:
                    replanned.add(job.name)
                elif not (blank_review or rank_gap or isolated) and state not in {"ok", "no_event"}:
                    denied.add(job.name)
                    if sequence:
                        report["blocked"][job.name] = state
                count += 1
                report["outcomes"][state] += 1
                if sequence and (financial or job.name in ordered_history.SPARSE_TURNS):
                    sequence.completed(job.name, state)
                report.update(at=now(), active=None, last=[*job.id, state])
                history_lanes.checkpoint(control / "history.json", report)
                if limit and sum(report["outcomes"].values()) >= limit:
                    return "limited"
                # Retain the original lane-wide cap for non-financial failures.
                # Earlier issuer retries are bounded separately by the planner.
                if report["outcomes"]["transient"] - financial_transients >= 3:
                    return "transient"
        if not count:
            return "deferred"
    return "deferred"


def recover_idle_wal(root, control):
    """Only at startup under history.lock. Leave busy readers and writers alone."""
    if shutil.disk_usage(root).free >= MIN_DISK:
        return
    if (not outside_daily(datetime.now(CST))
            or any((control / flag).exists() for flag in ("history.pause", "supplement.pause"))
            or any(is_running(control, key) for key in archive.LOCKS if key != "history.lock")):
        return
    path = root / "catalog.sqlite3"
    wal = root / "catalog.sqlite3-wal"
    if wal.is_file():
        try:
            with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=rw",
                                         uri=True, timeout=0)) as db:
                busy, frames, done = db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
                if not busy and frames == done and frames >= 0:
                    # SQLite alone decides whether the WAL can be reset.
                    # With no busy timeout, a pinned reader defers the reset.
                    db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        except sqlite3.OperationalError as exc:
            if getattr(exc, "sqlite_errorcode", None) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise
    if shutil.disk_usage(root).free < MIN_DISK:
        raise RelayError("low_disk")


def startup_checkpoint(path, report):
    """Keep the last coverage audit visible while daily owns the writer.

    Carried counts are display-only. No jobs, blocked APIs, active cursors
    or attempt counters are copied into the next scheduler run.
    """
    if report.get("state") in {"planning", "deferred", "low_disk", "stage_unavailable", "archive_offline"} and not (
            "coverage" in report or "extended" in report):
        try:
            previous = json.loads(path.read_text())
        except (OSError, ValueError):
            previous = {}
        if isinstance(previous, dict):
            stamp = previous.get("coverage_as_of") or previous.get("coverage_at") or previous.get("at")
            carried = {k: previous[k] for k in ("coverage", "extended")
                       if isinstance(previous.get(k), dict) and previous[k]}
            if carried and isinstance(stamp, str) and stamp:
                report = dict(report, coverage_as_of=stamp, **carried)
    save_json(path, report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", action="store_true")
    parser.add_argument("--limit", type=int, choices=range(1, 501), metavar="1..500")
    args = parser.parse_args()
    os.umask(0o077)
    root = Path(os.environ.get("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase")) / "offline/tushare_relay"
    control = BASE / ".runtime/relay_control"
    if not root.is_absolute() or not (root / "catalog.sqlite3").is_file():
        raise ValueError("missing catalog")
    if args.plan:
        with read_db(root / "catalog.sqlite3") as db:
            if (control / "history.ordered").is_file():
                from types import SimpleNamespace
                report = dict(mode="ordered", coverage={}, extended={})
                fast = (control / "history.fast").is_file()
                multi = fast and args.limit is None and (control / "history.parallel").is_file()
                targets = ordered_history.Targets()
                batches = [ordered_history.Queue(parallel=fast, targets=targets).next(
                    SimpleNamespace(db=db, root=root), datetime.now(CST), set(), report)
                    for _ in range(history_lanes.LANES if multi else 1)]
                print(encode(dict(report, next=[q[0].job.id for q in batches if q],
                                  batch_size=sum(len(r.dates) for q in batches for r in q))))
                return 0
            queue, stats, extended = combined_plan(db, root, datetime.now(CST))
            print(encode(dict(history_end=ymd(bounds(db)), coverage=stats, extended=extended,
                              next=[q.job.id for q in queue])))
        return 0
    with (control / "history.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 75
        ordered = (control / "history.ordered").is_file()
        fast = ordered and (control / "history.fast").is_file()
        report = dict(started=now(), outcomes=Counter(), state="planning", active=None,
                      fast=fast, mode="ordered" if ordered else "rotation")
        try:
            if fast and args.limit is None and (control / "history.parallel").is_file():
                report["parallel"] = history_lanes.LANES
            recover_idle_wal(root, control)
            HistoryGuard(None, root, control, time.monotonic() + 60, report).check()
            startup_checkpoint(control / "history.json", report)
            audit_start = time.monotonic()
            clock = datetime.now(CST)
            if not (staging.enabled(root) and local_coverage.reusable_audit(root, control, clock)):
                local_coverage.preflight(root, control, clock)
            if report.get("parallel"):
                return history_lanes.run_parallel(root, control, run, history_pool.WORKERS,
                                                  preflight_seconds=time.monotonic() - audit_start)
            with closing(Store(root, require_archive=True)) as store, closing(Client(
                credentials(control.parent / "relay.url"), credentials(control.parent / "relay.token"),
                control, supplement=True, fast_history=fast,
                rpm=HISTORY_RPM if fast else SUPPLEMENT_RPM,
                daily_cap=HISTORY_CAP if fast else SUPPLEMENT_CAP,
            )) as client:
                report["state"] = run(store, client, control, report, args.limit, include_replay=True,
                                      ordered=ordered)
        except RelayError as exc:
            report["state"] = exc.kind
        except Exception as exc:
            report["state"] = type(exc).__name__
        report.update(at=now(), active=None, inflight=0)
        startup_checkpoint(control / "history.json", report)
        print(report["at"], report["state"], dict(report["outcomes"]), flush=True)
        return 0 if report["state"] in {"deferred", "limited", "review"} else 2


if __name__ == "__main__":
    # launchd runs this module with -m. The ordered planner imports .history
    # lazily after preflight. Keep it on the same code as the running worker
    # even if an update lands while the disks are being checked.
    import sys
    if __spec__ is not None:
        sys.modules.setdefault(__spec__.name, sys.modules[__name__])
    raise SystemExit(main())

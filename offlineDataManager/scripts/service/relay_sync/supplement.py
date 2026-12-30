"""Supplemental Tushare backfill and daily catch-up using TDM's published catalog."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import time

from . import archive, page_limits, staging
from .auction import BASE, START, Guard, credentials, save_json, sessions
from .plan import catalog, default_names, ymd
from .remaining_specs import SPECS, VARIANTS
from .scope_sources import ADJUSTED_OVERSEAS, FINANCIAL, OVERSEAS, SOURCES, live_slot, scopes
from .history_lock import OVERSEAS_SHARED, history_slot
from .store import CST, Job, Store, encode, now, read
from .transport import LOCAL_BARS, Client, RelayError, SUPPLEMENT_CAP, SUPPLEMENT_RPM

# Both families use compact, per-security coverage in ordered history.
OVERSEAS_WINDOWS = ADJUSTED_OVERSEAS | OVERSEAS | {"us_etf_daily"}
BLOCK = {"manual_review"}
STOP = {"rate", "budget", "state", "archive_offline", "low_disk", "deferred"}
# Avoid letting one large cross section occupy the first pass.
FIRST = ("hk_tradecal", "us_tradecal", "margin_mkt_m", "sdr_reserves", "monetary_policy",
         "balancesheet", "cashflow", "fut_basic", "broker_recommend", "opt_undl", "mkt_idx_bmk", "wz_index", "gz_index",
         "us_pce", "us_pmi", "us_unemployment", "fut_wsr", "fut_holding", "opt_mkt_d")
DAY = timedelta(days=1)


@dataclass(frozen=True)
class Request:
    job: Job
    key: str
    dates: tuple[str, ...]
    kind: str


def period_dates(kind, calendar, cutoff, today, opened):
    if kind in ("snapshot", "realtime_no_history"):
        return (ymd(today),)
    if kind == "weekly":
        friday = cutoff - DAY * ((cutoff.weekday() - 4) % 7)
        return tuple(ymd(friday - DAY * offset) for offset in range(0, (friday - START).days + 1, 7))
    if kind == "annual":
        return tuple(f"{year}1231" for year in range(cutoff.year - 1, START.year - 1, -1))
    if calendar == "SSE" and kind not in ("monthly", "report_period"):
        return tuple(reversed(opened))
    if kind in ("monthly", "report_period"):
        out = []
        # Only completed months or quarters; late releases are rechecked below.
        end = cutoff.replace(day=1) - DAY
        while end >= START:
            if kind == "monthly" or end.month in (3, 6, 9, 12):
                out.append(ymd(end))
            end = end.replace(day=1) - DAY
        return tuple(out)
    return tuple(ymd(cutoff - DAY * i) for i in range((cutoff - START).days + 1))


def build_request(name, spec, days, variant="", fixed=None):
    day = days[0]
    iso = lambda value: datetime.strptime(value, "%Y%m%d").date().isoformat()
    values = dict(spec.params)
    if spec.kind == "weekly":
        values["week"] = datetime.strptime(day, "%Y%m%d").strftime("%G%V")
    if spec.kind == "symbol_date":
        values["start_date"] = iso(days[-1]) + " 00:00:00"
        values["end_date"] = iso(day) + " 23:59:59"
    values.update(fixed or {})
    params = {k: v.replace("{day}", day).replace("{month}", day[:6]).replace("{year}", day[:4]).replace("{iso}", iso(day))
              if isinstance(v, str) else v for k, v in values.items()}
    if spec.kind == "date_range" and "start_date" in params:
        params["start_date"] = params["start_date"].replace(day, days[-1]).replace(iso(day), iso(days[-1]))
    if any("{" in str(v) for v in params.values()):
        raise ValueError("unresolved request parameter")
    if spec.kind not in ("snapshot", "realtime_no_history") and not spec.date_key:
        raise ValueError("missing source date")
    # Include listing dates and venue so reused ticker symbols are distinguishable.
    fields = "ts_code,name,enname,classify,list_status,list_date,delist_date,exchange" if name == "us_basic" else ""
    return Request(Job(name, day, params, variant, fields=fields, optional=True), spec.date_key, days, spec.kind)


def latest(db, name=None):
    if name is not None:
        # Only the order within one partition matters. Stream events_key
        # instead of sorting all securities and dates by global event id.
        return {(name, d, v): (s, t) for d, v, s, t in db.execute(
            "SELECT day,variant,state,checked_at FROM events WHERE api=? ORDER BY day,variant,id", (name,))}
    # A versioned, per-partition checkpoint. Failed attempts never advance heads.
    return {(name, day, variant): (state, checked) for name, day, variant, state, checked
            in db.execute("SELECT api,day,variant,state,checked_at FROM latest")
            if name in SPECS}


def eligible(previous, day, kind, clock):
    if not previous:
        return True
    state, checked = previous
    elapsed = (clock - datetime.fromisoformat(checked)).total_seconds()
    if state in ("deferred", "rate"):
        return elapsed >= 1800
    if state in STOP or state == "transient":
        return True
    if state not in ("ok", "no_event", "empty"):
        return elapsed >= 86400 * 3
    if kind in ("snapshot", "realtime_no_history"):
        return state != "ok" and elapsed >= 6 * 3600
    # Include late disclosures and revisions, but never replay old history daily.
    age = (clock.date() - datetime.strptime(day, "%Y%m%d").date()).days
    if kind in ("report_period", "monthly"):
        return age <= 180 and elapsed >= 86400
    if state in ("no_event", "empty"):
        return age <= 7 and elapsed >= 86400
    return age <= 2 and elapsed >= 86400


def next_theme(db, dates, seen, clock, waiting, *, history_only=False):
    # The unfiltered response exceeds 400 pages. Never project today's
    # constituents or theme list onto another trading day.
    name = "dc_concept_cons"
    masters = {d for d, in db.execute("SELECT day FROM heads WHERE api='dc_concept' AND variant=''")}
    if not masters.intersection(dates):
        waiting[name] = "needs_dc_concept"
        return
    root = Path(db.execute("PRAGMA database_list").fetchone()[2]).parent
    for i, day in enumerate(dates):
        if day not in masters:
            continue
        previous = seen.get((name, day, ""))
        if history_only and previous and previous[0] == "ok":
            continue
        if previous and previous[0] != "page_limit" and not eligible(previous, day, "daily_date", clock):
            continue
        frame = read("dc_concept", day, root=root)
        if (frame.empty or not {"trade_date", "theme_code"} <= set(frame)
                or not frame.trade_date.astype(str).eq(day).all()
                or not frame.theme_code.map(lambda c: isinstance(c, str) and 0 < len(c.strip()) <= 120).all()):
            waiting[name] = "invalid_dc_concept"
            return
        choices = sorted(set(frame.theme_code), key=lambda c: ((name, day, c) in seen, c))
        for code in choices:
            previous = seen.get((name, day, code))
            if history_only and previous and previous[0] == "ok":
                continue
            if eligible(previous, day, "daily_date", clock):
                return i, day, code


def legacy_indicator(db, spec, cutoff):
    # Before the versioned projection was deployed, the default response
    # omitted update_flag. Revisit one legacy partition per normal rotation.
    # Only successful heads are eligible. A failed retry keeps the old head.
    root = Path(db.execute("PRAGMA database_list").fetchone()[2]).parent
    for day, code in db.execute(
        """SELECT e.day,e.variant FROM heads h JOIN events e ON e.id=h.event_id
           WHERE h.api='fina_indicator' AND e.checked_at<'2026-12-27T10:30:00+08:00'
             AND h.day<=? AND h.variant<>'' AND e.id=(
               SELECT max(id) FROM events WHERE api=h.api AND day=h.day AND variant=h.variant)
           ORDER BY e.n DESC,e.id""", (ymd(cutoff),)
    ):
        if archive.historical(day):
            continue
        frame = read("fina_indicator", day, code, root=root)
        if "update_flag" not in frame:
            return build_request("fina_indicator", spec, (day,), code, {"ts_code": code})


def policy_retry_days(db, seen):
    # A duplicate invalidates the entire response, not necessarily every
    # publication date. Split only the affected span after its usual cooldown.
    split = set()
    for day, checked, params in db.execute(
        "SELECT day,checked_at,params FROM events WHERE api='npr' AND state='duplicate' ORDER BY id"
    ):
        start = json.loads(params).get("start_date", "")[:10]
        end = datetime.strptime(day, "%Y%m%d").date()
        for i in range(31):
            current = end - DAY * i
            if not start or current.isoformat() < start:
                break
            key = ("npr", ymd(current), "")
            split.add(key[1])
            if key not in seen or seen[key][1] < checked:
                seen[key] = ("duplicate", checked)
    return split


def candidates(db, clock, opened, cutoff, specs=None, waiting=None, *, history_only=False, bound=None):
    """Offer each API work in rotation. Never build the full code × date product."""
    waiting = {} if waiting is None else waiting
    sources = {}
    specs = SPECS if specs is None else specs
    seen = latest(db, next(iter(specs))) if len(specs) == 1 else latest(db)
    if history_only and "fina_mainbz_vip" in specs:
        # The 100-row reader could not finish a 40,000+ row report within
        # 400 pages. Allow one immediate attempt with the larger pager.
        for day, variant in db.execute("""
                SELECT day,variant FROM events WHERE api='fina_mainbz_vip' AND state='page_limit'
                GROUP BY day,variant HAVING count(*)=1 AND max(pages)=400"""):
            key = "fina_mainbz_vip", day, variant
            if (seen.get(key) or (None,))[0] == "page_limit":
                seen.pop(key)
    if history_only and "stk_factor_pro" in specs:
        # The old 100-row reader recorded a generic schema error before any
        # page was accepted. Allow one retry with the pinned large projection.
        # New schema_* failures, repeated attempts and published heads stand.
        for day, in db.execute("""
                SELECT day FROM events WHERE api='stk_factor_pro' AND variant=''
                GROUP BY day HAVING count(*)=1 AND max(state)='schema' AND max(pages)=0"""):
            seen.pop(("stk_factor_pro", day, ""), None)

    def partition_eligible(previous, day, spec):
        if history_only and previous:
            if previous[0] == "ok":
                return False
            # Single-day source collisions stay visible. Leave rechecks to
            # the review process and keep filling dates never requested.
            if name == "factor_value" and previous[0] == "page_overlap":
                return False
            if name == "ccass_hold" and previous[0] == "duplicate_key":
                return False
            if (name in {"ccass_hold", "fut_wsr", "stk_trend_kofia"}
                    and previous[0] in {"duplicate", "page_overlap"}):
                return False
        if spec.kind == "snapshot" and previous:
            state, checked = previous
            elapsed = (clock - datetime.fromisoformat(checked)).total_seconds()
            if state in ("ok", "no_event", "empty"):
                return elapsed >= 6 * 3600
        return eligible(previous, day, spec.kind, clock)

    spans = defaultdict(list)
    if (set(specs) & (FINANCIAL | OVERSEAS_WINDOWS | {"stk_rewards", "margin_coll"}) and db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                             "AND name='financial_windows'").fetchone()):
        for name, code, lo, hi, checked in db.execute(
                "SELECT api,variant,lo,hi,checked_at FROM financial_windows"):
            if name in specs:
                spans[name,code].append((lo,hi,checked))

    by_api = {}
    for (api, day, variant), (state, checked) in seen.items():
        # An old unscoped request rejected by the source does not block a new
        # company-specific contract. Keep the original event for audit.
        if not variant and api in SOURCES and state == "invalid":
            continue
        if not variant and api in ("dc_concept_cons", "ccass_hold_detail") and state == "page_limit":
            # Local page ceiling applies to the unscoped query only.
            continue
        if not variant and api == "us_basic" and state == "duplicate":
            # Keep the rejected unfiltered snapshot separate from class-specific jobs.
            continue
        attempt = (checked, state)
        if api not in by_api or attempt > by_api[api]:
            by_api[api] = attempt
    if history_only:
        # Backoff is based on the last actual attempt above. Protect the
        # published version even if the most recent revision had failed.
        # Filter by the indexed head key before fetching event timestamps.
        for name in specs:
            for day, variant, at in db.execute(
                    "SELECT h.day,h.variant,e.checked_at FROM heads h JOIN events e ON e.id=h.event_id "
                    "WHERE h.api=?", (name,)):
                seen[name, day, variant] = ("ok", at)
    from .scope_progress import progress_by_scope
    scope_progress = progress_by_scope(seen)
    cache = {}
    queue = []
    for name, spec in specs.items():
        if name in LOCAL_BARS:
            continue
        if spec.kind in BLOCK:
            waiting[name] = spec.reason
            continue
        if spec.kind == "realtime_no_history" and not live_slot(name, clock, opened, db):
            waiting[name] = "outside_confirmed_session"
            continue
        # A duplicate in one classification need not suppress other classes.
        # Keep the original API-wide backoff for access, schema and source errors.
        last, state = by_api.get(name, ("", ""))
        # A duplicated holding on one day must not stall every other date.
        # Keep normal partition backoff and API-wide service gates intact.
        independent = (name in VARIANTS or (history_only and name in {
            "hk_hold", "ccass_hold", "fut_wsr", "stk_trend_kofia"}))
        independent = independent and state in {"duplicate", "page_overlap"}
        if history_only and name == "factor_value" and state == "page_overlap":
            independent = True
        if history_only and name == "ccass_hold" and state == "duplicate_key":
            independent = True
        if history_only and name == "ths_member" and state == "truncated":
            # A late empty page after a successful day blocks just that
            # partition. Two consecutive failures retain the API backoff.
            recent = db.execute("SELECT state,pages FROM events WHERE api=? AND variant='' "
                                "ORDER BY id DESC LIMIT 2", (name,)).fetchall()
            independent = (len(recent) == 2 and recent[0][0] == "truncated"
                           and recent[0][1] > 1 and recent[1][0] == "ok")
        if last and not independent and state not in ("ok", "no_event", "empty", "transient", *STOP):
            if (clock - datetime.fromisoformat(last)).total_seconds() < 86400:
                waiting[name] = state
                continue
        key = spec.kind, spec.calendar
        if key not in cache:
            cache[key] = period_dates(*key, cutoff, clock.date(), opened)
        dates = cache[key]
        if name == "top10_cb_holders":
            dates = tuple(day for day in dates if day.endswith(("0630", "1231")))
        if name == "hk_tradecal" and cutoff < clock.date():
            dates = (ymd(clock.date()), *dates)
        if history_only and bound:
            from .history_bounds import oldest_windows, prioritize
            if bound["method"] == "security":
                # annual_batch selects one contiguous block per security,
                # respecting its listing/delisting boundaries.
                dates = tuple(reversed(dates))
            elif bound["method"] in {"window", "period"}:
                dates = oldest_windows(dates, 31 if spec.kind == "date_range" else 1)
            else:
                dates = prioritize(dates, bound)
        if name == "ccass_hold_detail":
            from .page_recovery import next_detail
            root = Path(db.execute("PRAGMA database_list").fetchone()[2]).parent
            req, _ = next_detail(db, root)
            if req:
                queue.append(((bool(last), last, len(FIRST), name, req.job.variant), req))
            else:
                waiting[name] = "needs_ccass_hold"
            continue
        if name == "dc_concept_cons":
            theme = next_theme(db, dates, seen, clock, waiting, history_only=history_only)
            if theme:
                i, day, code = theme
                req = build_request(name, spec, (day,), code, {"theme_code": code})
                queue.append(((bool(last), last, len(FIRST), name, code), req))
            continue
        if name == "fina_indicator":
            retry = legacy_indicator(db, spec, cutoff)
            if retry:
                queue.append(((bool(last), last, len(FIRST), name, retry.job.variant), retry))
                continue
        if name in SOURCES:
            from .scope_progress import (
                annual_batch, earlier_turn, fair_scope_order, older_candidate,
            )

            choices = scopes(name, db, sources, ymd(clock.date()))
            if not choices:
                waiting[name] = "needs_" + SOURCES[name][0]
                continue
            ordered = fair_scope_order(name, choices, scope_progress)
            limit = 120 if name in FINANCIAL or name in OVERSEAS else {"symbol_date": 4, "date_range": 31}.get(spec.kind, 1)
            if name == "fut_index_daily" or (history_only and name == "cyq_chips"):
                limit = 366

            normal = None
            for variant, start, end in ordered:
                for i, day in enumerate(dates):
                    if spec.kind != "snapshot" and not start <= day <= end:
                        continue
                    if any(lo <= day <= hi and not eligible(("no_event", at), day, spec.kind, clock)
                           for lo, hi, at in spans.get((name, variant), ())):
                        continue
                    if not partition_eligible(seen.get((name, day, variant)), day, spec):
                        continue
                    batch = ((day,) if spec.kind == "snapshot" else
                             annual_batch(dates, i, start, end, seen, name, variant, limit))
                    if not batch:
                        continue
                    normal = (variant, batch, i)
                    break
                if normal:
                    break

            # Every fourth accepted window is reserved for an older gap in a
            # scope that already has recent accepted data. When no recent work
            # remains, history proceeds without waiting for the cadence.
            recent_span = min(5, len(dates))
            recent_available = bool(normal and normal[2] < recent_span)
            chosen = normal
            if not (history_only and bound) and spec.kind != "snapshot" and earlier_turn(db, name, dates, recent_available):
                older = older_candidate(
                    ordered, dates, seen, name, clock,
                    lambda previous, day: partition_eligible(previous, day, spec), limit,
                    recent_count=recent_span,
                )
                if older:
                    old_code, old_batch, _ = older
                    if name not in OVERSEAS_WINDOWS or not any(
                            lo <= old_batch[0] <= hi for lo, hi, _ in spans.get((name, old_code), ())):
                        chosen = older
            if chosen:
                variant, batch, _ = chosen
                if name in OVERSEAS_WINDOWS:
                    # Keep an eligible recent revision, but never expand a
                    # routine update into a previously verified history range.
                    windows = spans.get((name, variant), ())
                    for i, day in enumerate(batch):
                        if any(lo <= day <= hi for lo, hi, _ in windows):
                            batch = batch[:max(i, 1)]
                            break
                if history_only and bound:
                    batch = tuple(sorted(batch, reverse=True))
                req = build_request(name, spec, batch, variant, {SOURCES[name][1]: variant})
                rank = FIRST.index(name) if name in FIRST else len(FIRST)
                queue.append(((bool(last), last, rank, name, variant), req))
            continue
        split = policy_retry_days(db, seen) if name == "npr" else set()
        param, variants = VARIANTS.get(name, ("", [""]))
        for variant in variants:
            for i, day in enumerate(dates):
                if not partition_eligible(seen.get((name, day, variant)), day, spec):
                    continue
                batch = [day]
                if spec.kind == "date_range" and day not in split:
                    for d in dates[i+1:i+31]:
                        if d >= batch[-1] or d[:4] != day[:4] or (name, d, variant) in seen:
                            break
                        batch.append(d)
                fixed = {param: variant} if param else {}
                req = build_request(name, spec, tuple(batch), variant, fixed)
                rank = FIRST.index(name) if name in FIRST else len(FIRST)
                queue.append(((bool(last), last, rank, name, variant), req))
                break
    return [r for _, r in sorted(queue, key=lambda x: (x[1].kind != "realtime_no_history", x[0]))]


# Larger pages are still subject to the same per-API and shared request quotas.
# Probe the next offset on a short response as the relay may impose a lower cap.
LARGE_PAGES = {"ccass_hold_detail": 6000, "ccass_hold": 5000, "us_daily": 6000,
               "us_daily_adj": 8000, "us_adjfactor": 15000}


class DuplicateHoldingsPage(RelayError):
    """Keep the rejected first page for local review, never as a complete day."""

    def __init__(self, fields, rows):
        super().__init__("duplicate")
        self.payload = encode([fields, rows]).encode()
        self.count = len(rows)


def collect(client, req, meta, max_pages=400, *, store=None):
    """Validate the whole response before publishing even one date."""
    job = req.job
    if job.name == "us_etf_daily" and (not job.variant or job.variant != job.params.get("ts_code")):
        raise RelayError("scope_ts_code")
    # The CZCE multi-page endpoint can repeat rows between offsets.
    # Its documented 10k contract fits a complete exchange in a single call.
    size = 10000 if job.name == "fut_basic" else min(1000, meta["page"])
    if req.kind != "factor_review":
        size = LARGE_PAGES.get(job.name, size)
    if req.kind == "history_range":
        size = {"stock_st": 5000, "stk_premarket": 6000}.get(job.name, size)
    default = size
    if req.kind != "factor_review":
        size = page_limits.page_size(client, job.name, size)
    # The AUM feed reorders equal sort keys between pages. Use the tested
    # daily page size for ordinary updates too, retaining all overlap checks.
    if job.name == "fund_aum_amc_kofia" and req.kind == "daily_date":
        size = page_limits.PAGES[job.name][0]
    financial = req.kind == "financial_batch"
    if financial and job.name not in {"margin_coll", "us_etf_daily"}:
        # Overseas line items support 10k pages. For indicators use the
        # financial target and keep checking for a shorter source cap.
        size = (max(size, page_limits.FINANCIAL_TARGET) if job.name in OVERSEAS
                else page_limits.FINANCIAL_TARGET)
    requested_codes = {code for code, _, _ in req.spans} if financial else set()
    fields = None
    # Default projections can omit quote identifiers or report versions.
    # Ask for the catalogued columns and verify the response on every page.
    # The wide factor endpoints have returned schema errors partway through
    # collection. Pin the requested fields and retain strict per-page checks.
    factors = {"fund_factor_pro", "stk_factor_pro"}
    from .replay import PINNED_REPLAY
    pinned = factors | PINNED_REPLAY
    full_projection = {"bc_bestotcqt", "bc_otcqt", "fut_wsr", "npr"} | pinned
    requested = ",".join(meta["columns"]) if job.name in full_projection else job.fields
    if job.name == "fina_indicator":
        # Request the version and other key fields first, retaining the full projection.
        requested = ",".join(dict.fromkeys([*meta["key"], *meta["columns"]]))
    seen = set()
    offset = 0
    buckets = defaultdict(list)
    more = False
    live = req.kind == "realtime_no_history"
    requested_days = set(req.dates)
    last_row = None
    for index in range(max_pages):
        if isinstance(client, ProgressGuard):
            client.page_checkpoint(index, len(seen))
        rpm = min(10, meta["rpm"])
        if (store is not None and job.name == "tdx_member" and not job.variant
                and req.dates == (job.day,) and len(seen) > 100000):
            from .tdx_tail import complete
            rows, calls = complete(store, client, job, fields, buckets[job.day], rpm)
            return fields, {job.day: rows}, index + calls
        if live:
            cols, rows, hint = client.fetch(job.name, job.params, rpm=rpm, fields=requested)
        else:
            cols, rows, hint, size = page_limits.fetch_page(
                client, job, requested, rpm, offset, size, default
            )
        if job.name in pinned and isinstance(client, ProgressGuard):
            # Before the HTTP call pages_seen counts completed pages only.
            # Include the received page if validation rejects its schema.
            client.progress["pages_seen"] = index + 1
        if not rows:
            if (job.name in {"ths_member", "index_weight", "cyq_chips"}
                    and more and hint is False and seen and len(seen) % size == 0):
                # A full final page can advertise another page. Require the
                # same last row at a shifted offset and a definitive short end.
                if page_limits.confirmed_tail(client, job, requested, rpm, len(seen), fields,
                                              last_row):
                    index += 1
                    break
            if hint or more:
                raise RelayError("truncated")
            break
        if live and (hint or len(rows) >= size):
            raise RelayError("truncated")
        if not cols or len(set(cols)) != len(cols) or len(rows) > size:
            if job.name in pinned:
                raise RelayError("schema_page_size" if len(rows) > size else "schema_columns")
            raise RelayError("schema")
        if job.name in full_projection and not set(meta["columns"]).issubset(cols):
            raise RelayError("fields")
        if fields is None:
            fields = cols
            if not set(cols).intersection(meta["columns"]) or (req.key and req.key not in cols):
                raise RelayError("fields")
            if "ts_code" in meta["columns"] and "ts_code" not in cols:
                raise RelayError("fields")
        if fields != cols:
            if job.name in pinned:
                raise RelayError("schema_order" if set(fields) == set(cols) else "schema_change")
            raise RelayError("schema")
        pos = {k: i for i, k in enumerate(fields)}
        # Offsets count source records, including identical copies. Never
        # accept an overlap with an earlier page as evidence of a complete day.
        offset += len(rows)
        holdings = (job.name == "ccass_hold" and not job.variant
                    and req.dates == (job.day,) and job.params == {"trade_date": job.day}
                    and {"trade_date", "ts_code", "name", "shareholding", "hold_nums", "hold_ratio"} <= pos.keys())
        disclosures = (job.name in {"repurchase", "pledge_detail"} and not job.variant
                       and req.kind == "history_range" and req.key == "ann_date"
                       and {"ts_code", "ann_date"} <= pos.keys())
        rewards = (financial and job.name == "stk_rewards" and req.key == "end_date"
                   and set(job.params) == {"ts_code"}
                   and {"ts_code", "ann_date", "end_date", "name", "title", "reward", "hold_vol"} <= pos.keys())
        dedup = (holdings or disclosures or rewards) and set(meta["columns"]) <= pos.keys()
        page_seen = set()
        for row in rows:
            if len(row) != len(cols):
                raise RelayError("schema_width" if job.name in pinned else "schema")
            digest = hashlib.sha256(encode(row).encode()).digest()
            if digest in seen:
                if dedup and digest in page_seen:
                    continue
                if (index == 0 and job.name == "ccass_hold" and not job.variant
                        and req.dates == (job.day,) and job.params == {"trade_date": job.day}
                        and getattr(client, "fast_history", False) is True
                        and {"trade_date", "ts_code"} <= pos.keys()
                        and all(len(r) == len(cols) and r[pos["trade_date"]] == job.day
                                and r[pos["ts_code"]] for r in rows)):
                    raise DuplicateHoldingsPage(cols, rows)
                raise RelayError("duplicate" if index == 0 else "page_overlap")
            if dedup:
                page_seen.add(digest)
            seen.add(digest)
            if len(seen) > 400000:
                raise RelayError("row_limit")
            if "ts_code" in pos and row[pos["ts_code"]] in ("", None):
                raise RelayError("missing_code")
            if live:
                for k in ("trade_time", "time"):
                    if k in pos:
                        value = str(row[pos[k]])
                        if len(value) >= 10 and re.sub(r"[^0-9]", "", value)[:8] != job.day:
                            raise RelayError("stale_live")
            for k in ("exchange", "ts_code", "theme_code", "classify", "opt_code", "freq", "type", "curr_type", "list_status", "factor_name", "index_type"):
                if k not in job.params:
                    continue
                column = "code" if job.name == "rt_fut_min" and k == "ts_code" else k
                if column not in pos and (k in {"freq", "type"} and k not in meta["columns"]):
                    continue
                if financial and k == "ts_code":
                    if column not in pos or row[pos[column]] not in requested_codes:
                        raise RelayError("scope_ts_code")
                    continue
                if column not in pos or str(row[pos[column]]).upper() != str(job.params[k]).upper():
                    raise RelayError("scope_" + k)
            day = job.day
            if req.key:
                source = str(row[pos[req.key]])
                raw = re.sub(r"[-/]", "", source.split(" ")[0].split("T")[0])
                if req.kind == "weekly":
                    if raw != job.params["week"]:
                        raise RelayError("scope_week")
                elif req.kind == "annual":
                    if raw != day[:4]:
                        raise RelayError("scope_year")
                elif req.kind == "monthly":
                    if raw != day[:6]:
                        raise RelayError("scope_month")
                elif req.kind == "st_pages" and job.name == "st":
                    if not re.fullmatch(r"[0-9]{8}", raw):
                        raise RelayError("scope_date")
                    try:
                        datetime.strptime(raw, "%Y%m%d")
                    except ValueError:
                        raise RelayError("scope_date") from None
                    day = raw
                elif financial and (job.name in {"fina_indicator", "stk_rewards"} or (
                        job.name in {"cashflow", "express"} and req.key == "ann_date"
                        and set(job.params) == {"ts_code"})):
                    # Full issuer history is partitioned by announcement date
                    # for indicators, or report date for management compensation.
                    if not re.fullmatch(r"[0-9]{8}", raw):
                        raise RelayError("scope_date")
                    day = raw
                elif raw not in requested_days:
                    raise RelayError("scope_date")
                else:
                    day = raw
            buckets[day].append(row)
        if (dedup and holdings and index == 0 and getattr(client, "fast_history", False) is True
                and len({row[pos["ts_code"]] for row in rows}) != len(page_seen)):
            # Preserve the original evidence when a code has distinct records.
            raise DuplicateHoldingsPage(cols, rows)
        last_row = rows[-1]
        more = hint is True
        if not more and len(rows) < size:
            if page_limits.probe_short(len(rows), size, default, hint):
                continue
            # Range requests may span entire years. A daily market cross
            # section can end on an explicit, non-capped final page.
            if (req.kind == "history_range" and job.name == "stk_premarket"
                    and size == 8000 and hint is False and len(rows) > 2500):
                break
            if req.kind == "history_range":
                continue
            if job.name not in LARGE_PAGES or (hint is False and len(rows) < 100):
                break
    else:
        raise RelayError("page_limit")
    if job.name in ("fut_inv_weekly", "balancesheet", "income", "cashflow", "fina_indicator") and buckets:
        # Keep factory/warehouse totals and original/revised reports distinct.
        # Conflicts within one source version must still block publication.
        discriminator = "fut_name" if job.name == "fut_inv_weekly" else "update_flag"
        if job.name == "fina_indicator" and "update_flag" not in fields:
            raise RelayError("fields_missing_update_flag")
        if not set(meta["key"]).issubset(fields):
            raise RelayError("fields_missing_key" if job.name == "fina_indicator" else "fields")
        key_positions = [fields.index(k) for k in meta["key"]]
        marker = fields.index(discriminator)
        for rows in buckets.values():
            if discriminator == "fut_name":
                if any(not str(row[marker] or "").strip() for row in rows):
                    raise RelayError("fields")
            elif any(row[marker] is None or not str(row[marker]).strip() for row in rows):
                raise RelayError("fields_empty_update_flag" if job.name == "fina_indicator" else "fields")
            keys = {tuple(str(row[i]).strip() if i == marker else row[i] for i in key_positions)
                    for row in rows}
            if len(keys) != len(rows):
                raise RelayError("duplicate")
    if job.name in LARGE_PAGES and buckets:
        keys = ["ts_code", "col_participant_id"] if job.name == "ccass_hold_detail" else ["ts_code"]
        if not set(keys).issubset(fields):
            raise RelayError("fields")
        indices = [fields.index(k) for k in keys]
        for rows in buckets.values():
            identities = {tuple(r[i] for i in indices) for r in rows}
            if job.name == "ccass_hold_detail" and job.variant.startswith("disclosed-"):
                # One named row can have a null participant ID. Keep that
                # source row unchanged, but never merge multiple missing IDs.
                unnamed = [r for r in rows if r[indices[1]] in (None, "")]
                if unnamed:
                    if len(unnamed) != 1 or "col_participant_name" not in fields or not str(
                            unnamed[0][fields.index("col_participant_name")] or "").strip():
                        raise RelayError("duplicate_key")
                    identities = {(code, pid if pid not in ("", None) else ("unassigned",))
                                  for code, pid in identities}
            if any(None in key or "" in key for key in identities) or len(identities) != len(rows):
                raise RelayError("duplicate_key")
    if job.name in {"hk_hold", "stk_ah_comparison"} and buckets and getattr(client, "fast_history", False) is True:
        keys = ("ts_code", "hk_code") if job.name == "stk_ah_comparison" else ("ts_code", "exchange", "code")
        if not set(keys).issubset(fields):
            raise RelayError("fields")
        indices = [fields.index(k) for k in keys]
        for rows in buckets.values():
            identities = {tuple(row[i] for i in indices) for row in rows}
            if len(identities) != len(rows) or any(v in (None, "") for key in identities for v in key):
                raise RelayError("duplicate_key")
    if job.name in factors and buckets:
        code = fields.index("ts_code")
        if any(len({row[code] for row in rows}) != len(rows) for rows in buckets.values()):
            raise RelayError("duplicate_key")
    if job.name == "fut_index_daily" and buckets:
        if not job.variant or job.params.get("ts_code") != job.variant or "close" not in fields:
            raise RelayError("scope_ts_code")
        if any(len(rows) != 1 for rows in buckets.values()):
            raise RelayError("duplicate_key")
    if job.name == "us_etf_daily" and any(len(rows) != 1 for rows in buckets.values()):
        raise RelayError("duplicate")
    if job.name == "ths_member" and buckets and getattr(client, "fast_history", False) is True:
        # The same security can be in multiple boards. A changed weight or
        # name cannot legitimize a second copy of the same membership.
        if not {"ts_code", "con_code"}.issubset(fields):
            raise RelayError("fields")
        board, member = fields.index("ts_code"), fields.index("con_code")
        for rows in buckets.values():
            keys = {(row[board], row[member]) for row in rows}
            if len(keys) != len(rows) or any(not str(v or "").strip() for key in keys for v in key):
                raise RelayError("duplicate_key")
    if job.name in {"kpl_concept", "dc_concept"} and buckets and getattr(client, "fast_history", False) is True:
        key = "theme_code" if job.name == "dc_concept" else "ts_code"
        if key not in fields or "name" not in fields:
            raise RelayError("fields")
        idx = fields.index(key)
        for rows in buckets.values():
            codes = {row[idx] for row in rows}
            if len(codes) != len(rows) or any(not str(code or "").strip() for code in codes):
                raise RelayError("duplicate_key")
    if job.name == "dc_concept_cons" and buckets:
        # Date and theme are fixed by the validated request. A second row
        # for one security violates the key even if its reason differs.
        codes = [row[fields.index("ts_code")] for row in buckets[job.day]]
        if len(codes) != len(set(codes)):
            raise RelayError("duplicate")
    if job.name in ("fut_basic", "opt_basic") and buckets:
        instruments = [row[fields.index("ts_code")] for row in buckets[job.day]]
        if len(instruments) != len(set(instruments)):
            raise RelayError("duplicate_contract")
    if req.kind == "symbol_date":
        stamps = [row[fields.index("trade_time")] for rows in buckets.values() for row in rows]
        if len(set(stamps)) != len(stamps):
            raise RelayError("duplicate_time")
    if req.key == "cal_date" and buckets:
        if set(buckets) != set(req.dates) or any(len(rows) != 1 for rows in buckets.values()):
            raise RelayError("calendar_gap")
        if "is_open" not in fields or any(str(rows[0][fields.index("is_open")]) not in {"0", "1"}
                                          for rows in buckets.values()):
            raise RelayError("calendar_schema")
    return fields, buckets, index + 1


def publish(store, req, fields, buckets, pages):
    jobs = [replace(req.job, day=d) for d in req.dates]
    for job in jobs:
        prior = store.published(job)
        if prior and job.name == "fina_indicator":
            previous = read(job.name, job.day, job.variant, root=store.root)
            if not set(previous.columns).issubset(fields or ()):
                raise RelayError("fields_lost_columns")
        if prior and len(buckets.get(job.day, ())) < prior[0] * 0.8:
            raise RelayError("shrink")
    for job in jobs:
        rows = buckets.get(job.day)
        if rows:
            store.save(job, fields, rows, pages)
        else:
            # Observation only: a missing feed is not a verified historical day.
            store.record(job, "no_event", pages=pages)
    return "ok" if buckets else "no_event"


class ProgressGuard(Guard):
    def page_checkpoint(self, index, row_count):
        if (self.control / "supplement.pause").exists():
            raise RelayError("deferred")
        self.progress.update(at=now(), pages_seen=index, staged_rows=row_count)
        save_json(self.control / "supplement.json", self.progress)


def request_guard(bound, db, job, seconds):
    # The shared request budget can push large paginated queries past a
    # 25-minute rotation. Grant one request enough time for the 400-page
    # ceiling. Explicit CLI deadlines and all per-page safeguards still apply.
    # CCASS detail is capped locally at 5 rpm, half the constituent
    # query rate. 50 pages therefore represent the same minimum work.
    # Main business reports vary greatly by type. A large regional
    # response must not extend the deadline for the other report types.
    minutes = 90
    if job.name == "fina_mainbz_vip" and job.variant in ("P", "D", "I", "S"):
        threshold = 100
    elif not job.variant and job.name in ("tdx_member", "etf_sz_cons"):
        # These lists typically need 85–98 pages at 10 rpm. Avoid losing
        # the entire in-flight response near the end of the rotation.
        threshold, minutes = 70, 20
    elif not job.variant:
        threshold = {"dc_concept_cons": 100, "ths_member": 100, "ccass_hold_detail": 50}.get(job.name)
    else:
        return bound
    if seconds is not None or threshold is None:
        return bound
    large = db.execute(
        "SELECT 1 FROM latest WHERE api=? AND variant=? AND pages>=? "
        "AND state IN ('deferred','rate','ok') LIMIT 1", (job.name, job.variant, threshold)
    ).fetchone()
    if not large and job.name == "fina_mainbz_vip":
        # A rotation can cut off even a long report before page 100.
        # Give only that unfinished period/type the existing long retry slot.
        large = db.execute(
            "SELECT 1 FROM latest WHERE api=? AND day=? AND variant=? "
            "AND state='deferred' AND pages>0", job.id
        ).fetchone()
    if not large:
        return bound
    extended = ProgressGuard(bound.client, bound.root, bound.control, max(bound.until, time.monotonic() + minutes * 60))
    extended.progress = bound.progress
    return extended


def published_since(db, req, queued_at):
    """Return true when another queue recorded any requested partition after planning."""
    for day in req.dates:
        row = db.execute(
            "SELECT state,checked_at FROM events WHERE api=? AND day=? AND variant=? ORDER BY id DESC LIMIT 1",
            (req.job.name, day, req.job.variant),
        ).fetchone()
        if row and row[0] in {"ok", "no_event"} and row[1] > queued_at:
            return True
    return False


def execute(store, guard, req, meta, summary):
    job = req.job
    if job.name == "tdx_member":
        fields, buckets, pages = collect(guard, req, meta, store=store)
        if len(buckets.get(job.day, ())) > 100000:
            job = replace(job, params=dict(job.params, review_scope="large_snapshot"))
            req = replace(req, job=job)
    else:
        fields, buckets, pages = collect(guard, req, meta)
    if job.name == "ccass_hold_detail":
        from .page_recovery import validate
        summary_frame = read("ccass_hold", job.day, root=store.root)
        total = summary_frame.loc[summary_frame.ts_code == job.params["ts_code"], "hold_nums"]
        if len(total) != 1:
            raise RelayError("participant_count")
        validate(req, buckets, int(total.iloc[0]))
    guard.check()
    state = publish(store, req, fields, buckets, pages)
    summary["accepted_rows"] = summary.get("accepted_rows", 0) + sum(map(len, buckets.values()))
    summary["accepted_partitions"] = summary.get("accepted_partitions", 0) + len(buckets)
    return state


def run(store, client, control, summary, seconds):
    meta = catalog()
    if set(SPECS) != set(meta) - set(default_names(meta)) - {"etf_mins"}:
        raise ValueError("supplement catalog differs")
    deadline = time.monotonic() + (25 * 60 if seconds is None else seconds)
    clock = datetime.now(CST)
    cutoff = clock.date() - DAY * int((clock.hour, clock.minute) < (21, 30))
    bound = ProgressGuard(client, store.root, control, deadline)
    bound.progress = summary
    bound.check()
    # Read the trading calendar cached by the priority workers. Do not create
    # a second set of calendar requests for this queue.
    from .auction import checked_days
    opened = []
    for year in range(START.year, cutoff.year + 1, 6):
        file = control / f"auction_sse_{year}_{year+5}.json"
        if not file.is_file():
            return "calendar_wait"
        rows = json.loads(file.read_text())
        end = min(date(year + 5, 12, 31), cutoff)
        if not rows or max(row[1] for row in rows) < ymd(end):
            return "calendar_wait"
        opened.extend(checked_days([r for r in rows if r[1] <= ymd(end)], date(year, 1, 1), end))
    opened.sort()
    summary.update(cutoff=ymd(cutoff), latest_sse=opened[-1], state="running",
                   kinds=dict(Counter(s.kind for s in SPECS.values())),
                   blocked={n: s.reason for n, s in SPECS.items() if s.kind in BLOCK})
    while time.monotonic() < deadline:
        waiting = {}
        actual = datetime.now(CST)
        current = actual.date() - DAY * int((actual.hour, actual.minute) < (21, 30))
        if current != cutoff:
            return "deferred"
        queued_at = now()
        jobs = candidates(store.db, actual, opened, cutoff, waiting=waiting)
        summary["blocked"] = waiting
        summary["ready_apis"] = len({r.job.name for r in jobs})
        summary["eligible_requests"] = len(jobs)
        if not jobs:
            return "idle"
        denied = set()
        executed = False
        for req in jobs:
            if (control / "supplement.pause").exists():
                return "deferred"
            if req.job.name in denied or (req.job.name, req.job.variant) in denied:
                continue
            bound.check()
            job = req.job
            if req.kind == "realtime_no_history" and not live_slot(job.name, datetime.now(CST), opened, store.db):
                continue
            if archive.historical(job.day) and not staging.enabled(store.root):
                try:
                    cold = archive.location(store.root)
                    if not cold or not cold.is_file():
                        return "archive_offline"
                    if shutil.disk_usage(cold).free < 18 * 1024**3:
                        return "low_disk"
                except (OSError, ValueError):
                    return "archive_offline"
            if datetime.now(CST).date() != clock.date():
                return "day_changed"
            summary.update(at=now(), active=list(job.id), pages_seen=0, staged_rows=0)
            save_json(control / "supplement.json", summary)
            try:
                with history_slot(control, job.name) as acquired:
                    if not acquired:
                        summary["lock_skipped"] = summary.get("lock_skipped", 0) + 1
                        summary.update(at=now(), active=None, staged_rows=0)
                        save_json(control / "supplement.json", summary)
                        continue
                    if (job.name in OVERSEAS_SHARED or job.name == "ccass_hold_detail") and published_since(store.db, req, queued_at):
                        summary["published_since_queue_skipped"] = summary.get("published_since_queue_skipped", 0) + 1
                        summary.update(at=now(), active=None, staged_rows=0)
                        save_json(control / "supplement.json", summary)
                        continue
                    executed = True
                    guard = request_guard(bound, store.db, job, seconds)
                    state = execute(store, guard, req, meta[job.name], summary)
            except RelayError as exc:
                state = exc.kind
                if state in ("deferred", "rate") and summary.get("pages_seen", 0) > 0:
                    # A large uncommitted response must not monopolize the
                    # beginning of every new run. Re-read later from page one.
                    store.record(job, state, pages=summary["pages_seen"])
                if state not in STOP:
                    if job.name in VARIANTS and state in {"duplicate", "page_overlap"}:
                        denied.add((job.name, job.variant))
                    else:
                        denied.add(job.name)
                    store.record(job, state, pages=summary.get("pages_seen", 0))
            summary["outcomes"][state] += 1
            summary.update(at=now(), active=None, last=[*job.id, state], staged_rows=0)
            save_json(control / "supplement.json", summary)
            if state in STOP or state == "transient":
                return state
        if not executed:
            return "deferred"
    return "deferred"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-minutes", type=int, choices=range(1, 61),
                        help="Hard deadline in minutes (default: 25, large theme requests up to 90 extra)")
    parser.add_argument("--list", action="store_true", help="show plans without network or writes")
    args = parser.parse_args()
    if args.list:
        for name, spec in sorted(SPECS.items()):
            print(name, spec.kind, spec.calendar, spec.date_key, spec.scope, spec.reason, sep="\t")
        return 0
    os.umask(0o077)
    root = Path(os.environ.get("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase")) / "offline/tushare_relay"
    control = BASE / ".runtime/relay_control"
    if not root.is_absolute() or not (root / "catalog.sqlite3").is_file():
        raise ValueError("missing relay catalog")
    if (control / "history.ordered").is_file():
        # The ordered history worker is the sole owner of backfill in this mode.
        return 0
    with (control / "supplement.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 75
        summary = dict(started=now(), state="planning", outcomes=Counter(),
                       accepted_rows=0, accepted_partitions=0)
        try:
            with closing(Store(root)) as store, closing(Client(
                credentials(control.parent / "relay.url"), credentials(control.parent / "relay.token"),
                control, supplement=True, rpm=SUPPLEMENT_RPM, daily_cap=SUPPLEMENT_CAP,
            )) as client:
                summary["state"] = run(store, client, control, summary,
                                       args.max_minutes * 60 if args.max_minutes else None)
        except RelayError as exc:
            summary["state"] = exc.kind
        except Exception as exc:
            summary["state"] = type(exc).__name__
        summary.update(at=now(), active=None)
        save_json(control / "supplement.json", summary)
        print(summary["at"], summary["state"], dict(summary["outcomes"]), flush=True)
        return 0 if summary["state"] in {"idle", "deferred", "day_changed"} else 2


if __name__ == "__main__":
    raise SystemExit(main())

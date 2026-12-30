"""Verified calendar ranges for the ordered backfill, never the daily cursor."""
from dataclasses import replace
from datetime import date, datetime, timedelta
import hashlib
from math import ceil

from . import history_write, page_limits, replay
from .auction import START
from .page_limits import VIP_ANNOUNCEMENTS
from .plan import calendar, ymd

from .store import KEYS, MIN_ROWS, check, encode, read, validate_fields
from .supplement import Request, collect, publish, scopes
from .transport import RelayError

# (returned date, single-date parameter, range suffix, maximum target count)
RANGES = {
    "new_share": ("ipo_date", None, "date", 366),
    "stock_st": ("trade_date", "trade_date", "date", 20),
    "cn_gdp": ("quarter", "q", "q", 60),
    **{n: ("month", "m", "m", 144)
       for n in ("cn_cpi", "cn_ppi", "cn_m", "cn_pmi", "sf_month")},
}


def batch(req, dates, accepted, previous, limit=None):
    job = req.job
    if job.name == "stk_premarket" and not job.variant and limit != 1:
        # A full-market day already contains thousands of stocks. Enlarge
        # the page, probe the tail and fall back to the regular pager on error.
        return Request(job, "trade_date", req.dates, "history_range")
    if job.name not in RANGES or job.variant or job.id in previous:
        return req
    key, _, suffix, width = RANGES[job.name]
    days = [job.day]
    for d in dates[1:min(width, limit or width)]:
        ident = job.name, d, ""
        if ident in accepted or ident in previous:
            break
        if suffix == "date" and d[:4] != job.day[:4]:
            break
        days.append(d)
    if len(days) == 1:
        return req
    params = {"start_" + suffix: days[-1], "end_" + suffix: days[0]}
    return Request(replace(job, params=params), key, tuple(days), "history_range")


def hk_factor_pages(db, req, sessions, accepted, previous, floor, width):
    """Pack adjacent confirmed Hong Kong sessions, newest first, within one tier."""
    job = req.job
    if width < 2 or job.id in previous or not floor:
        return req
    recent = db.execute("""
        SELECT e.n FROM heads h JOIN events e ON e.id=h.event_id
        WHERE h.api='hk_adjfactor' AND h.variant='' AND h.day>? AND e.n>0
        ORDER BY h.day LIMIT 3""", (job.day,)).fetchall()
    limit = page_limits.PAGES[job.name][0]
    peak = max((n for n, in recent), default=limit // 2)
    cap = min(width, 3, max(2, limit // peak))
    days = [job.day]
    cursor = date.fromisoformat(job.day)
    while len(days) < cap:
        cursor -= timedelta(days=1)
        day = ymd(cursor)
        if day < floor or day[:4] != job.day[:4]:
            break
        key = job.name, day, ""
        if key in previous or key in accepted or ("hk_tradecal", day, "") not in accepted:
            break
        opened = sessions.get(("hk_tradecal", day))
        if opened is None:
            break
        if opened:
            days.append(day)
    if len(days) < 2:
        return req
    params = {"start_date": days[-1], "end_date": days[0]}
    return Request(replace(job, params=params), "trade_date", tuple(days), "market_pages")


def execute(store, guard, req, meta):
    fields, buckets, pages = collect(guard, req, meta)
    name = req.job.name
    single = "trade_date" if name == "stk_premarket" else RANGES[name][1]
    # Never infer a year of empty IPO observations from an empty range.
    if not buckets or (single and set(buckets) != set(req.dates)):
        raise RelayError("incomplete_range")
    pos = {k: i for i, k in enumerate(fields)}
    validate_fields(req.job, fields)
    for d, rows in buckets.items():
        params = {single: d} if single else {"start_date": d, "end_date": d}
        job = replace(req.job, day=d, params=params)
        if single in ("m", "q") and len(rows) != 1:
            raise RelayError("duplicate_key")
        seen = set()
        for row in rows:
            check(job, pos, row)
            ident = tuple(row[pos[k]] for k in KEYS.get(name, ("ts_code",))) if single not in (
                "m", "q") else tuple(row)
            if ident in seen:
                raise RelayError("duplicate_key")
            seen.add(ident)
    guard.check()
    return publish(store, req, fields, buckets, pages)


# Use the regular limit/offset loop over a contiguous gap, then split by the
# returned date. Never cross a published day or a hot/cold storage boundary.
MARKET = {"stk_premarket", "stk_nineturn", "bak_daily"}
# Upper bounds on the number of adjacent dates. For liquid series target
# nearly three pages, leaving room for a variable daily cross-section.
# Only a sizing hint from direct probes. The live source still has to
# confirm each empty interval before any no_event can be recorded.
LENDING = {"slb_len": "20250725", "slb_len_mm": "20250725",
           "slb_sec": "20240930", "slb_sec_detail": "20240710"}
# Mainland sessions without a Stock Connect trade require a separate check.
CONNECT = {"ggt_top10": 150, "moneyflow_hsgt": 366, "hsgt_top10": 90}
# Positions are dated by the source, including some weekends. An absent
# date in a bulk response is not a negative checkpoint.
POSITIVE_ONLY = set(CONNECT) | {"hk_hold", "stk_ah_comparison"}
SESSIONS = {
    **CONNECT, "stock_hsgt": 9, "stk_ah_comparison": 12,
    "margin_mkt_d": 366, "margin_secs": 8, "margin": 366,
    "idx_factor_pro": 7, "moneyflow_dc": 8, "index_dailybasic": 240,
    "sw_daily": 60, "sz_daily_info": 366, "moneyflow_cnt_ths": 60,
    "moneyflow_ind_dc": 18, "moneyflow_ind_ths": 270, "moneyflow_mkt_dc": 366,
    "slb_len": 366, "slb_len_mm": 100, "slb_sec": 77, "slb_sec_detail": 10,
    "limit_step": 180, "limit_cpt_list": 145, "stk_shock": 150,
    "dc_daily": 7, "moneyflow_ths": 8,
    "hm_detail": 25, "tdx_daily": 15, "dc_index": 96,
    "ci_daily": 9, "ths_daily": 8, "kpl_concept": 25, "limit_list_ths": 64,
    "ts_daily": 4, "ts_index": 4, "limit_list": 60, "factor_value": 2,
}
GROUP_FIELD = {"dc_index": "idx_type", "limit_list_ths": "limit_type",
               "factor_value": "factor_name", "stock_hsgt": "type"}
EMPTY_REVIEW = {"stock_hsgt": 64, "dc_index": 64, "moneyflow_ths": 16, "limit_list_ths": 64, "limit_list": 60}
LONG_SPAN = {"margin_mkt_d": 4000, "moneyflow_mkt_dc": 3000, "slb_len": 5000}
DISCLOSURES = {"repurchase": 180, "stk_holdernumber": 75, "stk_managers": 120}
SMALL_FEEDS = {"daily_info": ("trade_date", 120), "idx_anns": ("ann_date", 180),
               "index_global": ("trade_date", 120), "stk_account": ("date", 366),
               "vix_index": ("trade_date", 365), "hk_hold": ("trade_date", 4),
               **{n: ("trade_date", cap) for n, cap in SESSIONS.items()},
               **{n: ("ann_date", cap) for n, cap in DISCLOSURES.items()}}
PAGED = MARKET | VIP_ANNOUNCEMENTS | {"st"} | set(SMALL_FEEDS)
PAGE_KINDS = {"market_pages", "event_pages", "st_pages"}


def target_days(db, name, day, width, variant=""):
    """Budget three pages from nearby completed sessions, exempt empty days."""
    cap = min(width, SMALL_FEEDS[name][1] if name in SMALL_FEEDS else 12 if name in MARKET else 90)
    if name == "factor_value" or (name not in SESSIONS and name not in DISCLOSURES):
        return cap
    if name in EMPTY_REVIEW:
        # Probe a larger gap only close to a confirmed run of blank days.
        when = date.fromisoformat(day)
        nearby = db.execute("""
            SELECT count(DISTINCT day) FROM events WHERE api=? AND variant=?
            AND state='empty' AND day BETWEEN ? AND ?""",
            (name, variant, ymd(when - timedelta(days=14)), ymd(when + timedelta(days=14)))).fetchone()[0]
        if nearby >= 3:
            return min(width, EMPTY_REVIEW[name])
    if name == "moneyflow_dc":
        # The daily market is slightly larger than 6,000. Share a single
        # short tail across the entire batch, even for a large cross-section.
        return cap
    samples = []
    for op, direction in (("<", "DESC"), (">", "ASC")):
        samples.extend(r[0] for r in db.execute(f"""
            SELECT e.n FROM heads h JOIN events e ON e.id=h.event_id
            WHERE h.api=? AND h.variant=? AND h.day {op} ? AND e.n>0
            ORDER BY h.day {direction} LIMIT 6""", (name, variant, day)))
    if not samples:
        return min(cap, {"sw_daily": 9, "slb_sec": 12, "ths_daily": 4}.get(name, cap))
    limit = page_limits.PAGES.get(name, (page_limits.TESTED_PAGES.get(name, 1000),))[0]
    if name == "ths_daily":
        # Early sessions have around 1,050 rows. Eight fit in three
        # 3,000-row requests. Avoid larger windows for dense recent dates.
        cap = min(cap, max(4, int(2.95 * limit * len(samples) / sum(samples))))
    if name == "slb_sec":
        # Expand sparse lending sessions to about one page. Dense periods
        # retain the existing three-page budget and twelve-day ceiling.
        cap = min(cap, max(12, limit // max(samples)))
    if name in {"tdx_daily", "hm_detail", "kpl_concept", "stk_ah_comparison"}:
        # Unstable sorting across pages can duplicate rows or leak other
        # dates. Target one full page, retaining offset checks on overflow.
        density = sum(samples) / len(samples) if name == "tdx_daily" else max(samples)
        return min(cap, max(2, int(limit / density)))
    if name in {"dc_daily", "moneyflow_ths", "dc_index", "ci_daily", "ths_daily",
                "ts_daily", "ts_index"} and cap >= 2:
        # Slight changes in market size can push the last few rows onto
        # another page. Choose the most sessions per estimated request.
        pages_per_day = 1.004 * sum(samples) / (len(samples) * limit)
        return max(range(2, cap + 1), key=lambda n: (n / ceil(n * pages_per_day), n))
    if name == "sw_daily":
        # Multi-page replies have changed schema across offsets. Aim for a
        # nearly full 4k page and keep validating any unexpected overflow.
        return min(cap, max(2, limit * len(samples) // sum(samples)))
    return min(cap, max(2, round(2.90 * limit * len(samples) / sum(samples))))


def _blank_month_starts(db, job, days, attempted, cap):
    """Skip isolated monthly probes inside pre-publication review windows."""
    if job.name not in {"stock_hsgt", "limit_list_ths"} or cap < 32:
        return set()
    first = db.execute("SELECT min(day) FROM heads WHERE api=? AND variant=?",
                       (job.name, job.variant)).fetchone()[0]
    if not first or days[-1] >= first:
        return set()
    # Never cross a retry, a prior range or a published date. Restrict
    # this to a single, empty, exact-day request on the first session.
    isolated = {day for i, day in enumerate(days[1:-1], 1)
                if days[i-1][:6] != day[:6] and day in attempted
                and days[i-1] not in attempted and days[i+1] not in attempted}
    if not isolated:
        return set()
    probes = db.execute("""
        SELECT day,params FROM events WHERE api=? AND variant=? AND day BETWEEN ? AND ?
        GROUP BY day HAVING count(*)=1 AND state IN ('empty','no_event')
        AND pages=1 AND n=0 AND digest IS NULL""",
        (job.name, job.variant, days[0], days[-1]))
    return {day for day, params in probes if day in isolated and
            params == encode({"trade_date": day, GROUP_FIELD[job.name]: job.variant})}


class StockConnectGaps(RelayError):
    """Retry on both sides of observed gaps without accepting partial dates."""

    def __init__(self, dates, buckets):
        super().__init__("incomplete_range")
        # Dates are newest first. Each cut starts a different run of sessions.
        self.cuts = {newer for newer, older in zip(dates, dates[1:])
                     if (newer in buckets) != (older in buckets)}


def paged(store, req, end, width, bound, *, connect_cuts=()):
    job = req.job
    name = job.name
    if name in GROUP_FIELD:
        if not job.variant or job.params.get(GROUP_FIELD[name]) != job.variant:
            return None
    elif job.variant:
        return None
    if (name not in PAGED or width < 2 or len(req.dates) != 1
            or req.kind == "empty_review" or job.day > ymd(end)
            or bound.get("state") == "awaiting_publication"):
        return None
    year = int(job.day[:4])
    if name == "factor_value" and (year != 2015 or "ts_code" in job.params):
        return None
    first = START if name == "st" else date(year, 1, 1)
    last = end if name == "st" else min(date(year, 12, 31), end)
    if name in LONG_SPAN:
        first = START if year < 2026 else date(2026, 1, 1)
        last = min(date(2025, 12, 31), end) if year < 2026 else end
    attempted = {row[0] for row in store.db.execute(
        "SELECT DISTINCT day FROM events WHERE api=? AND variant=? AND day BETWEEN ? AND ?",
        (name, job.variant, ymd(first), ymd(last)))}
    if job.day in attempted:
        return None
    floor = bound.get("floor", "")
    if name in MARKET or name in SESSIONS or name == "daily_info":
        opened, gaps = calendar(store.root.parent / "db_cn_basic.db", first, last)
        if gaps:
            raise RelayError("calendar_gap")
        days = sorted(d for d in opened if d >= floor)
        if name == "factor_value":
            span = next(((a, z) for code, a, z in scopes(name, store.db, {}, ymd(end))
                         if code == job.variant), None)
            if not span:
                return None
            days = [d for d in days if span[0] <= d <= span[1]]
    else:
        days = [d for i in range((last - first).days + 1)
                if (d := ymd(first + timedelta(days=i))) >= floor]
    if name in {"margin", "hsgt_top10"}:
        # The original DB already has most of the history. Never step over
        # a locally present day when expanding a review date into a range.
        repairs = set(replay.gaps_from_audit(replay.legacy_audit()).get(name, ()))
        if job.day not in repairs:
            return None
        attempted.update(d for d in days if d not in repairs)
    quiet_tail = name in LENDING and job.day > LENDING[name]
    if quiet_tail:
        days = [d for d in days if d > LENDING[name]]
    if job.day not in days:
        return None
    if name == "st":
        # The upstream ignores start_date for this small event series. Read
        # the complete feed once, but publish only still-unattempted days.
        missing = tuple(d for d in reversed(days) if d not in attempted)
        if len(missing) < 2:
            return None
        return Request(replace(job, day=missing[0], params={"start_date": days[0]}),
                       "pub_date", missing, "st_pages")

    i = days.index(job.day)
    if name in LONG_SPAN:
        cap = min(width, LONG_SPAN[name])
    else:
        cap = width if quiet_tail else target_days(store.db, name, job.day, width, job.variant)
    probes = _blank_month_starts(store.db, job, days, attempted, cap)
    attempted.difference_update(probes)
    cuts = connect_cuts if name == "stock_hsgt" else ()
    lo = hi = i
    while lo > 0 and hi - lo + 1 < cap and days[lo - 1] not in attempted and days[lo] not in cuts:
        lo -= 1
    while (hi + 1 < len(days) and hi - lo + 1 < cap
           and days[hi + 1] not in attempted and days[hi + 1] not in cuts):
        hi += 1
    if name == "kpl_concept":
        # Older replies can include a full snapshot on each closed day.
        # Budget calendar days and keep the original target inside the gap.
        while lo < hi and (date.fromisoformat(days[hi]) - date.fromisoformat(days[lo])).days >= cap:
            if hi > i:
                hi -= 1
            else:
                lo += 1
    # Keep the probe in the wire range only if it joins two untried
    # stretches. Its checkpoint is excluded from validation targets and
    # writes. A new row on that day fails collect() and forces a split.
    if days[lo] in probes:
        lo += 1
    if days[hi] in probes:
        hi -= 1
    if lo == hi:
        return None
    dates = tuple(d for d in reversed(days[lo:hi + 1]) if d not in probes)
    # A newer published day or a gap boundary requires a fixed end.
    open_tail = (name in MARKET and hi == len(days) - 1 and last == end and not store.db.execute(
        "SELECT 1 FROM heads WHERE api=? AND day>? LIMIT 1", (name, days[hi])).fetchone())
    params = {"start_date": days[lo]}
    if name in GROUP_FIELD:
        params[GROUP_FIELD[name]] = job.variant
    if not open_tail:
        params["end_date"] = days[hi]
    if name == "index_dailybasic":
        # A bare range is rejected. The relay accepts the two boundary
        # dates with an explicit range. Without both bounds it ignores dates.
        params["trade_date"] = days[lo] + "," + days[hi]
    if name == "stk_nineturn":
        for key, suffix in (("start_date", " 00:00:00"), ("end_date", " 23:59:59")):
            if key in params:
                params[key] = datetime.strptime(params[key], "%Y%m%d").date().isoformat() + suffix
        params["freq"] = "daily"
    kind, key = (("market_pages", "trade_date") if name in MARKET else ("event_pages", "ann_date"))
    if name in SMALL_FEEDS:
        key = SMALL_FEEDS[name][0]
    return Request(replace(job, day=dates[0], params=params), key, dates, kind)


def confirm_quiet(guard, req, meta):
    """Verify an empty lending range against the last source row and a day spot check."""
    name = req.job.name
    first, last = req.dates[-1], req.dates[0]
    rpm = min(10, meta["rpm"])
    fields, rows, _ = guard.fetch(name, dict(start_date=ymd(START), end_date=last,
                                             limit=1, offset=0), fields="", rpm=rpm)
    if len(rows) != 1 or "trade_date" not in fields or len(fields) != len(rows[0]):
        raise RelayError("incomplete_range")
    anchor = str(rows[0][fields.index("trade_date")])
    if not (len(anchor) == 8 and anchor.isdigit() and ymd(START) <= anchor < first):
        raise RelayError("incomplete_range")
    try:
        next_day = ymd(date.fromisoformat(anchor) + timedelta(days=1))
    except ValueError:
        raise RelayError("scope_date") from None
    for params in (dict(start_date=next_day,
                        end_date=last), dict(trade_date=req.dates[len(req.dates)//2])):
        _, rows, more = guard.fetch(name, dict(params, limit=1, offset=0), fields="", rpm=rpm)
        if rows or more:
            raise RelayError("incomplete_range")


def confirm_blank_market(store, guard, req, meta):
    """Keep blank market sessions in review even after corroborating the range."""
    name, variant = req.job.name, req.job.variant
    anchor = store.db.execute("SELECT max(day) FROM heads WHERE api=? AND variant=?",
                              (name, variant)).fetchone()[0]
    if not anchor or anchor in req.dates:
        raise RelayError("incomplete_range")
    field = GROUP_FIELD.get(name)
    def sample(**params):
        if field:
            params[field] = variant
        return guard.fetch(name, dict(params, limit=1, offset=0), fields="", rpm=min(10, meta["rpm"]))
    # A valid positive control for this exact feed and variant is required.
    cols, rows, _ = sample(trade_date=anchor)
    if (len(rows) != 1 or len(cols) != len(rows[0]) or "trade_date" not in cols
            or str(rows[0][cols.index("trade_date")]) != anchor
            or (field and (field not in cols or rows[0][cols.index(field)] != variant))):
        raise RelayError("incomplete_range")
    mid = len(req.dates) // 2
    for query in (dict(start_date=req.dates[-1], end_date=req.dates[mid]),
                  dict(start_date=req.dates[mid-1], end_date=req.dates[0]),
                  dict(trade_date=req.dates[mid])):
        _, rows, more = sample(**query)
        if rows or more:
            raise RelayError("incomplete_range")


def collect_themes(store, guard, req, meta):
    """Validate all calendar snapshots, publishing only requested SSE sessions."""
    start = date.fromisoformat(req.dates[-1])
    end = date.fromisoformat(req.dates[0])
    if (req.job.params.get("start_date") != ymd(start) or req.job.params.get("end_date") != ymd(end)
            or not 0 < (end - start).days < SESSIONS["kpl_concept"]):
        raise RelayError("scope_date")
    opened, gaps = calendar(store.root.parent / "db_cn_basic.db", start, end)
    if gaps:
        raise RelayError("calendar_gap")
    if opened != set(req.dates):
        raise RelayError("incomplete_range")
    # Some periods have weekend and holiday snapshots, others omit them.
    # Keep these rows in pagination, date bounds and per-day key validation.
    days = tuple(ymd(end - timedelta(days=i)) for i in range((end - start).days + 1))
    fields, buckets, pages = collect(guard, replace(req, dates=days), meta)
    return fields, {d: rows for d, rows in buckets.items() if d in opened}, pages


def _missing_ranks(job, pos, buckets):
    """Keep malformed Stock Connect rankings separate from complete days."""
    if job.name != "ggt_top10":
        return set()
    if not {"market_type", "rank", "ts_code"}.issubset(pos):
        raise RelayError("fields")
    rejected = set()
    for day, rows in buckets.items():
        exact = replace(job, day=day, params={"trade_date": day})
        for row in rows:
            try:
                check(exact, pos, row)
            except RelayError as exc:
                if exc.kind != "key_rank":
                    raise
                rejected.add(day)
    return rejected


def _rank_text(value):
    # In a mixed page with nulls the relay sends integral ranks as 1.0.
    # Compare without rounding or changing the original published payload.
    return str(int(value)) if isinstance(value, float) and value.is_integer() else str(value)


def recover_factor_overlap(store, guard, req, meta):
    """Verify a single-session overlap against its already published neighbor."""
    job = req.job
    if (job.name != "factor_value" or not job.variant or req.dates != (job.day,)
            or not job.day.startswith("2015") or req.key != "trade_date"
            or job.params != {"factor_name": job.variant, "trade_date": job.day}
            or store.published(job)):
        raise RelayError("page_overlap")
    end = date.fromisoformat(job.day)
    sessions, gaps = calendar(store.root.parent / "db_cn_basic.db", end - timedelta(days=14), end)
    if gaps or job.day not in sessions or len(sessions) < 2:
        raise RelayError("page_overlap")
    previous = max(sessions - {job.day})
    prior = replace(job, day=previous)
    if not store.published(prior):
        raise RelayError("page_overlap")
    old = read(job.name, previous, job.variant, root=store.root)
    if len(old) != 2500 or old.isna().any().any():
        raise RelayError("page_overlap")
    params = dict(factor_name=job.variant, start_date=previous, end_date=job.day)
    replies = []
    for query, expected in ((job.params, 2500), (params, 5000)):
        fields, rows, more = guard.fetch(job.name, dict(query, limit=6000, offset=0),
                                         rpm=min(10, meta["rpm"]), fields="")
        if (more is not False or len(rows) != expected or len(fields) != len(set(fields))
                or set(fields) != set(meta["columns"]) or set(fields) != set(old.columns)
                or not {"ts_code", "trade_date", "factor_name", "factor_value"} <= set(fields)):
            raise RelayError("page_overlap")
        pos = {k: i for i, k in enumerate(fields)}
        groups = {}
        for row in rows:
            if (len(row) != len(fields) or not row[pos["ts_code"]] or row[pos["factor_value"]] is None
                    or row[pos["factor_name"]] != job.variant):
                raise RelayError("page_overlap")
            day = row[pos["trade_date"]]
            group = groups.setdefault(day, {})
            code = row[pos["ts_code"]]
            if code in group:
                raise RelayError("page_overlap")
            group[code] = row
        replies.append((fields, groups))
    (one, single), (two, pair) = replies
    if (one != two or set(single) != {job.day} or set(pair) != {previous, job.day}
            or single[job.day] != pair[job.day]
            or sorted(map(encode, old[two].values.tolist())) != sorted(map(encode, pair[previous].values()))):
        raise RelayError("page_overlap")
    rows = list(pair[job.day].values())
    obj = history_write.pack(job.day, job.variant, two, rows)
    history_write.commit(store, guard, replace(job, params=params), [obj], 1)
    if store.published(job) != (len(rows), obj[3]):
        raise RelayError("page_overlap")
    return len(rows)


def publish_pages(store, guard, req, meta):
    job = req.job
    if job.name == "kpl_concept":
        fields, buckets, pages = collect_themes(store, guard, req, meta)
    else:
        fields, buckets, pages = collect(guard, req, meta)
    if not buckets:
        review = job.name in EMPTY_REVIEW
        if (not review and job.name not in LENDING) or len(req.dates) < 5:
            raise RelayError("incomplete_range")
        client = getattr(guard, "client", guard)
        tracking = getattr(client, "track_pages", False) is True
        if tracking:
            client.track_pages = False
        try:
            if review:
                confirm_blank_market(store, guard, req, meta)
            else:
                confirm_quiet(guard, req, meta)
        finally:
            if tracking:
                client.track_pages = True
        # A checked empty never creates a data head or extends actual dates.
        for i in range(0, len(req.dates), 64):
            empty = [history_write.pack(day, job.variant, (), ()) for day in req.dates[i:i + 64]]
            history_write.commit(store, guard, job, empty, pages + (4 if review else 3),
                                 review_empty=review)
        return "empty" if review else "no_event"
    validate_fields(job, fields)
    if job.name == "hk_adjfactor" and not set(meta["columns"]).issubset(fields):
        raise RelayError("fields")
    if job.name in replay.RULES and not set(meta["columns"]).issubset(fields):
        raise RelayError("fields")
    if job.name in {"bak_daily", "stk_account"} and not set(meta["columns"]).issubset(fields):
        raise RelayError("fields")
    pos = {col: i for i, col in enumerate(fields)}
    if req.kind == "st_pages":
        # An incomplete series must not turn historical gaps into no_event.
        for d, digest in store.db.execute(
                "SELECT day,digest FROM published WHERE api='st' AND variant='' AND day BETWEEN ? AND ?",
                (job.params["start_date"], req.dates[0])):
            payload = encode([fields, sorted(buckets.get(d, ()), key=encode)]).encode()
            if hashlib.sha256(payload).hexdigest() != digest:
                raise RelayError("incomplete_range")
        buckets = {d: buckets[d] for d in req.dates if d in buckets}
        if not buckets:
            raise RelayError("incomplete_range")
    if job.name in POSITIVE_ONLY:
        # A gap stays eligible for the original day request.
        req = replace(req, dates=tuple(d for d in req.dates if d in buckets))
    strict = (req.kind == "market_pages" or job.name == "daily_info" or
              (job.name in SESSIONS and job.name not in LENDING) or
              (job.name == "slb_sec" and len(req.dates) > 12))
    if strict and set(buckets) != set(req.dates):
        if job.name == "stock_hsgt" and set(buckets) < set(req.dates):
            raise StockConnectGaps(req.dates, buckets)
        raise RelayError("incomplete_range")
    if job.name in {"sw_daily", "index_dailybasic", "moneyflow_dc", "idx_factor_pro",
                    "margin_secs", "sz_daily_info", "moneyflow_ind_dc", "moneyflow_cnt_ths",
                    "dc_daily", "moneyflow_ths", "dc_index", "tdx_daily", "ci_daily", "ths_daily",
                    "moneyflow_ind_ths", "ts_daily", "ts_index", "stock_hsgt", "stk_ah_comparison"}:
        if "ts_code" not in pos:
            raise RelayError("fields")
        counts = list(map(len, buckets.values()))
        if min(counts) < max(counts) * 0.8:
            raise RelayError("incomplete_range")
    if job.name == "factor_value":
        # The relay silently clipped longer ranges below 6,000 rows even
        # with has_more=false. Only accept balanced, single-page pairs.
        counts = list(map(len, buckets.values()))
        if ("factor_value" not in pos or "ts_code" not in pos or len(counts) != 2
                or pages != 1 or sum(counts) >= 5900 or min(counts) < 0.95 * max(counts)):
            raise RelayError("incomplete_range")
    group = GROUP_FIELD.get(job.name)
    if group and (not job.variant or job.params.get(group) != job.variant or group not in pos):
        raise RelayError("fields")
    rejected = _missing_ranks(job, pos, buckets)
    for day, rows in buckets.items():
        if day in rejected:
            continue
        if group and any(row[pos[group]] != job.variant for row in rows):
            raise RelayError("scope_" + group)
        if job.name in SESSIONS or job.name == "vix_index":
            keys = {"ggt_top10": KEYS["ggt_top10"], "moneyflow_hsgt": KEYS["moneyflow_hsgt"],
                    "hsgt_top10": ("market_type", "rank"), "stk_ah_comparison": ("ts_code", "hk_code"),
                    "margin": ("exchange_id",), "moneyflow_ind_dc": ("ts_code", "content_type"),
                    "slb_sec_detail": ("ts_code", "tenor"),
                    "hm_detail": ("ts_code", "hm_name", "hm_orgs"),
                    "stk_shock": ("ts_code", "period", "reason")}.get(job.name)
            if not keys:
                keys = ("ts_code",) if "ts_code" in pos else ("trade_date",)
            if not set(keys).issubset(pos):
                raise RelayError("fields")
            identities = {tuple(r[pos[k]] for k in keys) for r in rows}
            # A security can have multiple notices on one day. Some bonds
            # have no reason text. Preserve it as returned, as on exact days.
            required = 1 if job.name == "stk_shock" else len(keys)
            if len(identities) != len(rows) or any(v in (None, "") for key in identities for v in key[:required]):
                raise RelayError("duplicate_key")
            if job.name in {"ggt_top10", "hsgt_top10"}:
                # The same stock can rank in both markets. A page boundary
                # may split a ranking, so verify it only after reassembly.
                markets = {m for m, _ in identities}
                rank_text = _rank_text if job.name == "ggt_top10" else str
                if (len(markets) > 2 or len(rows) != 10 * len(markets)
                        or any({rank_text(rank) for m, rank in identities if m == market}
                               != {str(i) for i in range(1, 11)} for market in markets)
                        or len({(r[pos["market_type"]], r[pos["ts_code"]]) for r in rows}) != len(rows)):
                    raise RelayError("incomplete_range")
            if job.name in {"sw_daily", "dc_daily", "tdx_daily", "ts_index"} and len(rows) < MIN_ROWS[job.name]:
                raise RelayError("incomplete_range")
        if req.kind == "market_pages" or job.name in {"index_global", "daily_info"}:
            if "ts_code" not in pos:
                raise RelayError("fields")
            if len({row[pos["ts_code"]] for row in rows}) != len(rows):
                raise RelayError("duplicate_key")
        if req.kind == "market_pages":
            # Detect a partial final session even on an explicit short tail.
            if len(rows) < 0.8 * max(map(len, buckets.values())):
                raise RelayError("incomplete_range")
        if job.name not in {"stk_nineturn", "bak_daily"}:
            exact = replace(job, day=day, params={req.key: day})
            for row in rows:
                check(exact, pos, row)
    if rejected:
        # Only after all pages and other days pass validation. Keep the
        # source response for review, never create a head or a no_event.
        for day in sorted(rejected):
            guard.check()
            store.isolate(replace(job, day=day), fields, buckets[day], pages, "rank")
        req = replace(req, dates=tuple(d for d in req.dates if d not in rejected))
    # Check for pause/rotation between publication chunks of a long event
    # feed. Every committed day is a durable restart point.
    for i in range(0, len(req.dates), 64):
        guard.check()
        chunk = [history_write.pack(day, job.variant, fields, buckets.get(day))
                 for day in req.dates[i:i + 64]]
        history_write.commit(store, guard, job, chunk, pages)
    return "quarantine_rank" if rejected else "ok"

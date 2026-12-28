"""Verified calendar ranges for the ordered backfill, never the daily cursor."""
from dataclasses import replace
from datetime import date, datetime, timedelta
import hashlib

from . import history_write
from .auction import START
from .page_limits import VIP_ANNOUNCEMENTS
from .plan import calendar, ymd

from .store import KEYS, check, encode, validate_fields
from .supplement import Request, collect, publish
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
SMALL_FEEDS = {"daily_info": ("trade_date", 120), "idx_anns": ("ann_date", 180),
               "index_global": ("trade_date", 120), "stk_account": ("date", 366)}
PAGED = MARKET | VIP_ANNOUNCEMENTS | {"st"} | set(SMALL_FEEDS)
PAGE_KINDS = {"market_pages", "event_pages", "st_pages"}


def paged(store, req, end, width, bound):
    job = req.job
    name = job.name
    if (name not in PAGED or width < 2 or job.variant or len(req.dates) != 1
            or req.kind == "empty_review" or job.day > ymd(end)
            or bound.get("state") == "awaiting_publication"):
        return None
    year = int(job.day[:4])
    first = START if name == "st" else date(year, 1, 1)
    last = end if name == "st" else min(date(year, 12, 31), end)
    attempted = {row[0] for row in store.db.execute(
        "SELECT DISTINCT day FROM events WHERE api=? AND variant='' AND day BETWEEN ? AND ?",
        (name, ymd(first), ymd(last)))}
    if job.day in attempted:
        return None
    floor = bound.get("floor", "")
    if name in MARKET or name == "daily_info":
        opened, gaps = calendar(store.root.parent / "db_cn_basic.db", first, last)
        if gaps:
            raise RelayError("calendar_gap")
        days = sorted(d for d in opened if d >= floor)
    else:
        days = [d for i in range((last - first).days + 1)
                if (d := ymd(first + timedelta(days=i))) >= floor]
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
    cap = min(width, SMALL_FEEDS[name][1] if name in SMALL_FEEDS else 12 if name in MARKET else 90)
    lo = hi = i
    while lo > 0 and hi - lo + 1 < cap and days[lo - 1] not in attempted:
        lo -= 1
    while hi + 1 < len(days) and hi - lo + 1 < cap and days[hi + 1] not in attempted:
        hi += 1
    if lo == hi:
        return None
    dates = tuple(reversed(days[lo:hi + 1]))
    # A newer published day or a gap boundary requires a fixed end.
    open_tail = (name in MARKET and hi == len(days) - 1 and last == end and not store.db.execute(
        "SELECT 1 FROM heads WHERE api=? AND day>? LIMIT 1", (name, days[hi])).fetchone())
    params = {"start_date": days[lo]}
    if not open_tail:
        params["end_date"] = days[hi]
    if name == "stk_nineturn":
        for key, suffix in (("start_date", " 00:00:00"), ("end_date", " 23:59:59")):
            if key in params:
                params[key] = datetime.strptime(params[key], "%Y%m%d").date().isoformat() + suffix
        params["freq"] = "daily"
    kind, key = (("market_pages", "trade_date") if name in MARKET else ("event_pages", "ann_date"))
    if name in SMALL_FEEDS:
        key = SMALL_FEEDS[name][0]
    return Request(replace(job, day=dates[0], params=params), key, dates, kind)


def publish_pages(store, guard, req, meta):
    fields, buckets, pages = collect(guard, req, meta)
    job = req.job
    if not buckets:
        raise RelayError("incomplete_range")
    validate_fields(job, fields)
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
    if (req.kind == "market_pages" or job.name == "daily_info") and set(buckets) != set(req.dates):
        raise RelayError("incomplete_range")
    for day, rows in buckets.items():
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
    # Check for pause/rotation between publication chunks of a long event
    # feed. Every committed day is a durable restart point.
    for i in range(0, len(req.dates), 64):
        guard.check()
        chunk = [history_write.pack(day, job.variant, fields, buckets.get(day))
                 for day in req.dates[i:i + 64]]
        history_write.commit(store, guard, job, chunk, pages)
    return "ok"

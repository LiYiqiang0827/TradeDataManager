"""Verified calendar ranges for the ordered backfill, never the daily cursor."""
from dataclasses import replace

from .store import KEYS, check, validate_fields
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

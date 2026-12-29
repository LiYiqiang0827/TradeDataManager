"""Source-date discovery for the ordered history queue only.

A probe never publishes data. A range hit, including a truncated first page,
is only a witness of existence. Confirm the preceding interval independently
and require a published partition before excluding any date from the queue.
"""
from __future__ import annotations

from datetime import datetime, timedelta
import json

from . import replay, supplement
from .auction import START
from .history_lock import history_slot
from .page_limits import PAGES, SOURCE_START
from .plan import EVENTS, MONTHS, calendar, dated_jobs, ymd
from .store import encode, now
from .transport import LOCAL_BARS, RelayError

PREFIX = "history_bounds:v1:"
DAY = timedelta(days=1)
# Range parameters filter a different field than the production partition.
DIFFERENT_DATE = {"fina_indicator_vip", "top10_holders", "top10_floatholders",
                  "fund_portfolio", "share_float"}
# These endpoints need day-specific constituents or grouped identities.
DEPENDENT = {"dc_concept_cons", "ccass_hold_detail", "ts_member", "dc_member"}
# Only dense, mainland equity feeds where long-listed symbols are relevant.
SYMBOL = {"bak_basic", "bak_daily", "stk_premarket", "stk_factor", "stk_factor_pro",
          "cyq_perf", "moneyflow", "margin_detail"}
PERIODS = MONTHS | {"cn_gdp", "cn_schedule"}
INTERRUPT = {"rate", "budget", "deferred", "archive_offline", "low_disk", "state",
             "transient", "permission"}


def strategy(name, meta):
    """Return the applicable method and the source column for a global range."""
    if name in LOCAL_BARS:
        return "derived", ""
    if name in replay.RULES:
        if not replay.RULES[name][1]:
            return "snapshot", ""
        if name in replay.SCOPED:
            return "security", ""
        if name in replay.RANGE_FEEDS:
            return "range", replay.RULES[name][1]
        if name in replay.LEGACY:
            return "local_gaps", ""
        if name == "shibor":
            return "window", ""
        return "calendar", ""
    if name in DEPENDENT:
        return "dependency", ""
    if name in supplement.SOURCES:
        return "security", ""
    if name == "bak_basic":
        return "symbols", "trade_date"
    if name in PERIODS:
        return "period", ""
    if name in supplement.SPECS:
        spec = supplement.SPECS[name]
        if spec.kind in {"annual", "monthly", "weekly", "report_period"}:
            return "period", ""
        if spec.kind == "date_range":
            # These planners publish complete validated windows themselves.
            return "window", ""
        if name in supplement.VARIANTS or name in {"fund_aum_amc_kofia", "stk_trend_kofia"}:
            return "calendar", ""
        key = spec.date_key
    else:
        jobs = list(dated_jobs(name, START, []))
        if len(jobs) != 1:
            return "calendar", ""
        key = next(iter(jobs[0].params))
        key = {"stk_surv": "surv_date", "stk_alert": "start_date",
               "new_share": "ipo_date"}.get(name, key)
    if (name in DIFFERENT_DATE or key not in meta["columns"] or
            not {"start_date", "end_date"} <= meta["params"].keys()):
        return "calendar", ""
    return "range", key


def _valid(db, name, floor):
    # This query also invalidates cached bounds when a manual repair supplies
    # earlier data, or a new unresolved error appears in the excluded prefix.
    if not floor or len(floor) != 8 or not floor.isdigit() or floor < ymd(START):
        return False
    first = db.execute("SELECT min(day) FROM heads WHERE api=? AND day>=?",
                       (name, ymd(START))).fetchone()[0]
    if name in replay.LEGACY:
        original = replay.legacy_audit().get(name, {}).get("first")
        if not original:
            return False
        first = min(first or original, original)
    if first != floor:
        return False
    return not db.execute("""
        SELECT 1 FROM events e WHERE api=? AND day>=? AND day<?
        AND state NOT IN ('empty','no_event')
        AND id=(SELECT max(id) FROM events WHERE api=e.api AND day=e.day AND variant=e.variant)
        LIMIT 1""", (name, ymd(START), floor)).fetchone()


def _earlier_archive_start(db, name, record):
    """Accept an earlier audited first day only after a complete range probe."""
    if (name not in replay.LEGACY or record.get("method") != "range"
            or record["state"] != "awaiting_publication"):
        return ""
    hit = record.get("candidate", "")
    original = replay.legacy_audit().get(name, {})
    first = original.get("first")
    counts = original.get("day_counts", {})
    if not first or not first < hit or not counts.get(first) or not counts.get(hit):
        return ""
    # Never skip a gap on an unconfirmed candidate or an interrupted scan.
    checks = record.get("checks", {})
    if checks.get(f"{hit}-{hit}-8") != hit:
        return ""
    for lo, hi in _ranges(START, _date(hit) - DAY, 91):
        if checks.get(f"{ymd(lo)}-{ymd(hi)}-8") != "":
            return ""
    return first if _valid(db, name, first) else ""


def read_bounds(db, name=None):
    sql = "SELECT name,value FROM settings WHERE name "
    query = db.execute(sql + "= ?", (PREFIX + name,)) if name else db.execute(sql + "GLOB ?", (PREFIX+"*",))
    result = {}
    for k, raw in query:
        api = k[len(PREFIX):]
        record = json.loads(raw)
        candidate = record.get("candidate", "")
        floor = ""
        if record["state"] in {"verified", "awaiting_publication"}:
            if _valid(db, api, candidate):
                floor = candidate
                record["state"] = "verified"
            elif record["state"] == "verified":
                record["state"] = "conflict"
            elif (earlier := _earlier_archive_start(db, api, record)):
                floor = earlier
                record.update(state="verified", evidence="earlier_archive")
        result[api] = dict(record, floor=floor)
    return result


def _save(db, name, record):
    record["at"] = now()
    with db:
        db.execute("INSERT OR REPLACE INTO settings(name,value) VALUES (?,?)",
                   (PREFIX + name, encode(record)))


def _date(raw):
    try:
        return datetime.strptime(raw, "%Y%m%d").date()
    except (ValueError, TypeError):
        raise RelayError("scope_date") from None


def _ranges(lo, hi, width):
    while lo <= hi:
        end = min(lo + DAY * (width - 1), hi)
        yield lo, end
        lo = end + DAY


def _locate(lookup, end):
    """Search existence over prefixes, including sparse and reverse-sorted feeds."""
    for lo, hi in _ranges(START, end, 365):
        hit = lookup(lo, hi)
        if not hit:
            continue
        # A full page may be in any order. A hit tightens the upper bound
        # only. Never discard even one earlier day based on its position.
        while lo < hit:
            mid = lo + DAY * (((hit - lo).days - 1) // 2)
            earlier = lookup(lo, mid)
            if earlier:
                hit = earlier
            else:
                lo = mid + DAY
        # Use a second tiling, a different page size and a positive control.
        # A backend ignoring end_date or silently truncating a large span
        # must not be allowed to invent a start date.
        if lookup(hit, hit, True) != hit:
            raise RelayError("unconfirmed_day")
        if hit > START and lookup(max(START, hit - 90 * DAY), hit, True) != hit:
            raise RelayError("unconfirmed_range")
        for left, right in _ranges(START, hit - DAY, 91):
            if lookup(left, right, True):
                raise RelayError("earlier_data")
        return ymd(hit)
    return ""


def _query(guard, name, key, meta, params, size, *, code=""):
    fields = key + (",ts_code" if code else "")
    cols, rows, more = guard.fetch(name, dict(params, limit=size, offset=0),
                                    fields=fields, rpm=min(meta["rpm"], 10))
    if len(rows) > size or (not rows and more):
        raise RelayError("truncated")
    if not rows:
        return [], False
    if len(cols) != len(set(cols)) or key not in cols or (code and "ts_code" not in cols):
        raise RelayError("fields")
    values = []
    for row in rows:
        if len(row) != len(cols) or (code and row[cols.index("ts_code")] != code):
            raise RelayError("scope_ts_code" if code else "schema")
        raw = str(row[cols.index(key)]).split(" ")[0].split("T")[0].replace("-", "")
        if len(raw) != 8 or not raw.isdigit():
            raise RelayError("scope_date")
        values.append(_date(raw))
    return values, more


def _discover(db, guard, name, key, meta, end, record):
    attempts = record.setdefault("checks", {})

    def lookup(lo, hi, review=False):
        limit = min(8 if review else 64, PAGES.get(name, (meta["page"],))[0])
        tag = f"{ymd(lo)}-{ymd(hi)}-{limit}"
        if tag not in attempts:
            values, _ = _query(guard, name, key, meta,
                               {"start_date": ymd(lo), "end_date": ymd(hi)}, limit)
            if any(not lo <= d <= hi for d in values):
                raise RelayError("scope_date")
            attempts[tag] = ymd(min(values)) if values else ""
            _save(db, name, record)
        return _date(attempts[tag]) if attempts[tag] else None

    if record["method"] == "range":
        try:
            return _locate(lookup, end)
        except RelayError as exc:
            if name not in SYMBOL or exc.kind not in {"invalid", "scope_date", "truncated"}:
                raise
            record.update(method="symbols", range_error=exc.kind)
            _save(db, name, record)
    # Two long-listed stocks help locate a dense market series. Even matching
    # histories are not proof that no other instrument has earlier records.
    symbols = ("000001.SZ", "600000.SH")
    for code in symbols:
        if code not in attempts:
            size = PAGES.get(name, (meta["page"],))[0]
            values, more = _query(guard, name, key, meta, {"ts_code": code}, size, code=code)
            days = [d for d in values if START <= d <= end]
            if not days or more is not False or len(values) >= size:
                raise RelayError("partial_symbol")
            attempts[code] = ymd(min(days))
            _save(db, name, record)
    return min(attempts[code] for code in symbols)


def _local(db, name, root):
    """Reuse a completed prefix. Only single-scope daily contracts qualify."""
    row = db.execute("SELECT min(day) FROM heads WHERE api=? AND variant='' AND day>=?",
                     (name, ymd(START))).fetchone()
    first = row[0]
    if not first or not _valid(db, name, first):
        return ""
    daily = (supplement.SPECS[name].calendar != "SSE"
             if name in supplement.SPECS else name in EVENTS)
    start = START
    if name == "bak_basic" and first >= SOURCE_START[name]:
        # The official year and four separate earlier quarter checks were
        # already used by the legacy queue. Do not repeat the completed sweep.
        quarters = {(int(d[4:6]) - 1) // 3 for d, in db.execute(
            "SELECT day FROM events WHERE api=? AND day LIKE '2015%' AND state='empty'", (name,))}
        if len(quarters) == 4:
            start = _date(SOURCE_START[name])
    end = _date(first) - DAY
    if end < start:
        return first
    inspected = {day for day, in db.execute("""
        SELECT day FROM events WHERE api=? AND variant='' AND day>=? AND day<?
        AND state IN ('no_event','empty') GROUP BY day
        HAVING max(state='no_event') OR count(*)>=2""", (name, ymd(start), first))}
    if daily:
        return first if all(ymd(start + i * DAY) in inspected
                            for i in range((end - start).days + 1)) else ""
    days, gaps = calendar(root.parent / "db_cn_basic.db", start, end)
    return first if not gaps and days <= inspected else ""


def prepare(store, name, meta, guard, end, *, pending=True):
    """Once per API on entry to its lane. Resume interrupted probes by window."""
    db = store.db
    method, key = strategy(name, meta)
    if method not in {"range", "symbols"}:
        return {"method": method, "state": "inline", "floor": "", "candidate": ""}
    old = read_bounds(db, name).get(name)
    if old and old["state"] == "verified":
        return old
    if name in replay.LEGACY:
        # Only check for earlier source history where the cross-disk audit
        # actually identified a gap preceding the first original record.
        entry = replay.legacy_audit().get(name, {})
        first = entry.get("first")
        if first and not any(d < first for d in entry.get("missing_dates", []) + entry.get("review_dates", [])):
            return {"method": "local_gaps", "state": "inline", "floor": "", "candidate": ""}
    if not old or old["state"] != "probing":
        known = _local(db, name, store.root) if name not in replay.RULES else ""
        if known:
            record = dict(method=method, candidate=known, state="verified", evidence="catalog")
            _save(db, name, record)
            return dict(record, floor=known)
    if old and old["state"] != "probing":
        return old
    if not pending or guard is None:
        return old or {}
    record = old or dict(method=method, state="probing", candidate="", through=ymd(end))
    with history_slot(guard.control, name) as held:
        if not held:
            raise RelayError("deferred")
        if (name == "us_daily_adj" and record.get("reason") == "transient"
                and not record.get("checks") and not record.get("candidate")):
            # A full US market year can time out even with limit=64. Resume
            # with the paginated open-session jobs instead of retrying the
            # initial probe on every pass. Never infer a floor from a timeout.
            record.update(method="calendar", state="fallback", order="oldest_first")
            _save(db, name, record)
            return read_bounds(db, name)[name]
        guard.report.update(pages=0, state="running", active=None, workers=1, inflight=1,
                            boundary_probe=True,
                            batch_size=0, batch_start=ymd(START))
        deadline = guard.until
        # Boundary probes intentionally request tiny samples, not download pages.
        client = getattr(guard, "client", None)
        tracking = getattr(client, "track_pages", False) is True
        if tracking:
            client.track_pages = False
        try:
            candidate = _discover(db, guard, name, key, meta, _date(record["through"]), record)
            record.pop("reason", None)
            record.update(candidate=candidate, state="sample" if candidate else "fallback")
            if record["method"] == "range" and candidate:
                record["state"] = "awaiting_publication"
        except RelayError as exc:
            record["reason"] = exc.kind
            if exc.kind in INTERRUPT:
                _save(db, name, record)
                raise
            record["state"] = "fallback"
        finally:
            if tracking:
                client.track_pages = True
            guard.until = deadline
            guard.report.pop("boundary_probe", None)
            guard.report.update(inflight=0, pages=0)
    _save(db, name, record)
    return read_bounds(db, name)[name]


def prioritize(dates, bound):
    """Never certify a date from a sample. Schedule real year/month/day checks."""
    if not bound:
        return dates
    floor = bound.get("floor")
    if floor:
        return [d for d in dates if d >= floor]
    if bound.get("order") == "oldest_first":
        return sorted(dates)
    candidate = bound.get("candidate", "")
    if bound.get("state") == "awaiting_publication" and candidate in dates:
        return [candidate, *(d for d in dates if d > candidate), *(d for d in dates if d < candidate)]
    if bound.get("method") not in {"range", "symbols", "calendar"}:
        return dates
    # Preserve the days between samples. They still need to be downloaded.
    asc = sorted(dates)
    selected = {}
    if candidate in dates:
        selected[candidate] = None
    for length in (4, 6):
        last = None
        for day in asc:
            if day[:length] != last:
                selected[day] = None
                last = day[:length]
    return list(dict.fromkeys([*selected, *asc]))


def oldest_windows(dates, width):
    """Oldest block first. Preserve descending order inside each request."""
    from itertools import groupby
    result = []
    for _, year in groupby(sorted(dates), key=lambda d: d[:4]):
        rows = list(year)
        for i in range(0, len(rows), width):
            result.extend(reversed(rows[i:i+width]))
    return tuple(result)

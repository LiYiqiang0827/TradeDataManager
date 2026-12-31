"""Batched statements and collateral data. The public partition is still (API, date, security)."""
from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
import json
from pathlib import Path

from . import history_write, supplement
from .auction import START
from .plan import ymd
from .scope_sources import ADJUSTED_OVERSEAS, ADJUSTMENT_EVENTS, FINANCIAL, OVERSEAS
from .store import CST, Job, now, read
from .transport import RelayError

# Leave room for amendments. Dense series keep smaller issuer groups.
WIDTH = dict(income=100, balancesheet=100, cashflow=100, fina_audit=400,
             forecast=300, express=1100, fina_indicator=60, fina_mainbz=30, stk_rewards=96, margin_coll=32)
# The relay rejects comma-separated symbols for HK/US adjustment events.
# Fetch one security's complete contiguous gap, up to the listed interval.
ADJUSTED_PRICES = ADJUSTED_OVERSEAS - ADJUSTMENT_EVENTS
DAILY_PRICES = ADJUSTED_PRICES | {"us_etf_daily"}
WIDTH.update(dict.fromkeys(DAILY_PRICES | ADJUSTMENT_EVENTS, 1))
# HK/US statements return one row per line item, indicators per report.
# Size the groups separately. Pagination still follows actual row counts.
WIDTH.update({name: 10 if name.startswith("hk_") else 5 for name in OVERSEAS})
# Most symbols in the US income universe were absent from five-name
# responses. Pack the initial scan more densely, keeping individual retries.
# For US indicators, the verified 48-issuer page matched two 24-issuer
# reads after applying each issuer's own listing window.
WIDTH.update(hk_fina_indicator=48, us_fina_indicator=48, us_income=64)
# A 32-issuer check returned all previously published rows in five and seven
# pages respectively. Keep single-issuer retries for omitted companies.
WIDTH.update(us_balancesheet=32, us_cashflow=32)
CHUNK = 12
# Missing names stay pending until individually queried. Bound only the
# first wave of retries for short extensions to already checked history.
RECENT_SINGLES = 4
RETRY_KEY = "history_financial_retries:v1:"
DAY = timedelta(days=1)


def parse(day):
    return date.fromisoformat(day)


def dates(lo, hi):
    a, b = parse(lo), parse(hi)
    return tuple(ymd(b - DAY*i) for i in range((b-a).days+1))


@dataclass(frozen=True)
class Batch:
    job: Job
    key: str
    dates: tuple[str, ...]
    spans: tuple[tuple[str, str, str], ...]
    kind: str = "financial_batch"


def request(name, spans):
    lo = min(s for _, s, _ in spans)
    hi = max(e for _, _, e in spans)
    params = dict(ts_code=",".join(c for c, _, _ in spans))
    if name not in {"fina_indicator", "stk_rewards"}:
        params.update(start_date=lo, end_date=hi)
    # Indicator queries use full security history. A prior year's report may
    # have been announced inside this window, including later corrections.
    return Batch(Job(name, hi, params, spans[0][0], optional=True),
                 supplement.SPECS[name].date_key, dates(lo, hi), tuple(spans))


def has_windows(db):
    return bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                           "AND name='financial_windows'").fetchone())


def pending(db, name, cutoff):
    """Subtract durable windows and contiguous runs of old day checkpoints."""
    end = ymd(cutoff)
    covered = defaultdict(list)
    if has_windows(db):
        for code, lo, hi in db.execute(
                "SELECT variant,lo,hi FROM financial_windows WHERE api=?", (name,)):
            covered[code].append((lo, hi))
    # Use old records only for the original date semantics. Indicator ranges
    # were historically filtered by period instead of announcement date.
    if name not in {"fina_indicator", "stk_rewards", "margin_coll"}:
        # New sparse positive rows must not make the old, dense runs look
        # incomplete when the same stock is planned on a later launch.
        exclude = """ AND NOT EXISTS (
            SELECT 1 FROM financial_windows w WHERE w.api=e.api AND w.variant=e.variant
            AND e.day BETWEEN w.lo AND w.hi)""" if covered else ""
        legacy = """SELECT e.variant,min(e.day),max(e.day),count(DISTINCT e.day) FROM events e
            WHERE e.api=? AND e.variant<>'' AND e.state IN ('ok','no_event')
            AND e.day BETWEEN ? AND ?""" + exclude + " GROUP BY e.variant"
        for code, lo, hi, n in db.execute(legacy, (name, ymd(START), end)):
            if n == (parse(hi)-parse(lo)).days + 1:
                covered[code].append((lo, hi))
                continue
            # A legacy retry can leave multiple disjoint ranges.
            sql = """SELECT DISTINCT e.day FROM events e WHERE e.api=? AND e.variant=?
                AND e.day BETWEEN ? AND ? AND e.state IN ('ok','no_event')""" + exclude + " ORDER BY e.day"
            run = None
            for day, in db.execute(sql, (name, code, lo, hi)):
                if run is None or parse(day) != parse(run[1]) + DAY:
                    run = (day, day)
                    covered[code].append(run)
                else:
                    run = (run[0], day)
                    covered[code][-1] = run
    stocks = supplement.scopes(name, db, {}, end)
    if not stocks:
        raise RelayError("needs_local_stock")
    remaining = []
    for code, listed, retired in stocks:
        lo, hi = max(ymd(START), listed), min(end, retired)
        if lo > hi:
            continue
        for start, stop in sorted(covered[code]):
            if start > hi:
                break
            if start > lo:
                remaining.append((code, lo, ymd(parse(start)-DAY)))
            if stop >= hi:
                lo = None
                break
            if stop >= lo:
                lo = ymd(parse(stop)+DAY)
        if lo is not None and lo <= hi:
            remaining.append((code, lo, hi))
    return sorted(remaining, key=lambda r: (r[2] != end, r[1], r[2], r[0]))


def _quoted_symbols(db, day):
    root = Path(db.execute("PRAGMA database_list").fetchone()[2]).parent
    frame = read("us_daily", day, root=root)
    if not {"close", "ts_code"}.issubset(frame.columns):
        return set()
    return set(frame.loc[frame["close"].notna(), "ts_code"])


def _us_quote_order(db, spans, cutoff):
    """Use published prices only to order work, never to certify or trim coverage."""
    if len(spans) < 2:
        return spans
    first, last = db.execute("""
        SELECT min(day),max(day) FROM heads WHERE api='us_daily' AND variant=''
        AND day BETWEEN ? AND ?""", (ymd(START), ymd(cutoff))).fetchone()
    if not first or first == last:
        return spans
    return _prioritize(spans, _quoted_symbols(db, first) & _quoted_symbols(db, last))


def _prioritize(spans, preferred):
    # Keep a turn for unconfirmed symbols even with a large priority backlog.
    dense, other = deque(), deque()
    for span in spans:
        (dense if span[0] in preferred else other).append(span)
    result = []
    while dense:
        for _ in range(min(7, len(dense))):
            result.append(dense.popleft())
        if other:
            result.append(other.popleft())
    result.extend(other)
    return result


class Plan:
    def __init__(self, db, name, cutoff, *, recent_limit=None):
        self.name = name
        self.todo = deque()
        self.retry = deque()
        self.hk_years = deque()
        self.hk_turns = 0
        self.width = {"stk_rewards": 6, "fina_mainbz": 4}.get(name, WIDTH[name])
        self.good = 0
        self.blank_groups = 0
        self.errors = 0
        self.cooling = 0
        failures = set()
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                      "AND name='financial_attempts'").fetchone():
            since = (datetime.now(CST) - timedelta(hours=6)).isoformat()
            failures.update(db.execute("""
                SELECT codes,lo FROM financial_attempts WHERE api=? AND checked_at>=?
                AND instr(codes,',')=0 AND reason NOT IN ('permission','transient','state')""",
                (name, since)))
        self.db = db
        self.us_sessions = {}
        self.etf_calendar = (None, None)
        if name == "us_etf_daily":
            self.etf_calendar = db.execute("""
                SELECT min(day),max(day) FROM heads WHERE api='us_tradecal'
                AND variant='' AND day BETWEEN ? AND ?""", (ymd(START), ymd(cutoff))).fetchone()
        self.known_rows = defaultdict(dict)
        if name not in {"margin_coll", "us_etf_daily"}:
            for code, day, n in db.execute("""
                    SELECT h.variant,h.day,e.n FROM heads h JOIN events e ON e.id=h.event_id
                    WHERE h.api=?""", (name,)):
                self.known_rows[code][day] = n
        group = []
        members = set()
        estimated = 0
        spans = pending(db, name, cutoff)
        if name.startswith("us_") and name in ADJUSTED_OVERSEAS:
            spans = _us_quote_order(db, spans, cutoff)
        elif name.startswith("us_") and name in OVERSEAS:
            # A published sibling statement is a scheduling hint only. It
            # cannot prove this report exists or close any missing window.
            peers = set()
            for source in OVERSEAS:
                if source.startswith("us_") and source != name:
                    peers.update(code for code, in db.execute(
                        "SELECT DISTINCT variant FROM heads WHERE api=? AND variant<>''", (source,)))
            # A quoted issuer can be missing from every statement feed. Give
            # its historical gaps a turn alongside known statement issuers.
            # A quote supplies no evidence of statement or date coverage.
            latest = db.execute("""
                SELECT max(day) FROM heads WHERE api='us_daily' AND variant=''
                AND day BETWEEN ? AND ?""", (ymd(START), ymd(cutoff))).fetchone()[0]
            if latest:
                peers.update(_quoted_symbols(db, latest))
            spans = _prioritize(spans, peers)
        # A new cutoff can add 5,000+ one-day gaps to each already backfilled
        # statement feed. Rotate only this recent work, oldest gap first. Older
        # history, explicit retries within a turn and daily jobs stay intact.
        self.remaining_recent = 0
        recent = 0
        first = ymd(cutoff - 6 * DAY)
        if name == "fina_mainbz" and spans and all(lo >= first for _, lo, _ in spans):
            self.width = WIDTH[name]
        domestic = name in FINANCIAL | {"stk_rewards", "margin_coll"}
        self.short = set()
        self.unconfirmed = set()
        extensions = set()
        hints = set()
        waiting = []
        last = ymd(cutoff)
        if (domestic or name in OVERSEAS) and has_windows(db):
            row = db.execute("SELECT value FROM settings WHERE name=?", (RETRY_KEY + name,)).fetchone()
            if row:
                hints = {tuple(span) for span in json.loads(row[0])}
            if recent_limit is not None:
                # A new listing or a genuine historical gap keeps its original
                # priority. Never trim a window based on a retry hint.
                extensions = {(code, ymd(parse(hi) + DAY)) for code, hi in db.execute(
                    "SELECT variant,hi FROM financial_windows WHERE api=? AND hi BETWEEN ? AND ?",
                    (name, ymd(cutoff - 7 * DAY), ymd(cutoff - DAY)))}
        for span in spans:
            if span[:2] in failures:
                self.cooling += 1
                continue
            extending = span[:2] in extensions and span[2] == last
            if recent_limit is not None and span[1] >= first and (domestic or extending):
                if recent >= recent_limit:
                    self.remaining_recent += 1
                    continue
                recent += 1
                if extending:
                    self.short.add(span)
            if span in hints:
                # Only spans still pending in the fresh catalog can reach this
                # branch. A hint never supplies coverage or an inferred result.
                waiting.append(span)
                continue
            # Roughly 244 trading sessions per calendar year. This affects
            # packing only. All responses still use the full offset loop.
            weight = (((parse(span[2]) - parse(span[1])).days + 1) * 244 / 365
                      if name == "margin_coll" else 0)
            if (len(group) == WIDTH[name] or span[0] in members
                    or (len(group) >= 2 and estimated + weight > 6000)):
                self.todo.append(tuple(group))
                group, members, estimated = [], set(), 0
            estimated += weight
            group.append(span)
            members.add(span[0])
        if group:
            self.todo.append(tuple(group))
        if not self.remaining_recent:
            self.short.clear()
        if self.short:
            self._retry_singles(waiting)
        else:
            # On a revisit, finish the previously deferred singles first.
            self.todo.extendleft((span,) for span in reversed(waiting))

    def _retry_singles(self, spans):
        for span in spans:
            if span in self.short:
                self.unconfirmed.add(span)
                if len(self.unconfirmed) > RECENT_SINGLES:
                    self.remaining_recent += 1
                    continue
            self.retry.append((span,))

    def known(self, code, lo, hi):
        if self.name == "us_etf_daily":
            return dict(self.db.execute("""
                SELECT h.day,e.n FROM heads h JOIN events e ON e.id=h.event_id
                WHERE h.api='us_etf_daily' AND h.variant=? AND h.day BETWEEN ? AND ?""",
                (code, lo, hi)))
        if self.name != "margin_coll":
            return {d:n for d,n in self.known_rows.get(code, {}).items() if lo <= d <= hi}
        # Dense daily series use an issuer index, not a copy of every day in RAM.
        return dict(self.db.execute("""
            SELECT e.day,e.n FROM events e JOIN heads h ON h.api=e.api AND h.day=e.day
            AND h.variant=e.variant AND h.event_id=e.id
            WHERE e.api='margin_coll' AND e.variant=? AND e.day BETWEEN ? AND ?""",
            (code, lo, hi)))

    def next(self):
        if self.errors >= 8:
            return None
        work = self.todo if self.todo else self.retry
        if self.hk_years:
            # A missing adjustment history can need twelve separate checks.
            # Give the oldest outstanding year a turn even on a long queue.
            if not self.todo or self.hk_turns >= 3:
                work = self.hk_years
                self.hk_turns = 0
            else:
                self.hk_turns += 1
        if not work:
            return None
        spans = work.popleft()
        if len(spans) > self.width:
            work.appendleft(spans[self.width:])
            spans = spans[:self.width]
        if self.name in DAILY_PRICES:
            # A full cold interval normally fits in a single page.
            # Finish the same issuer on the hot tier before rotating.
            (code, lo, hi), = spans
            if lo < "20260101" <= hi:
                work.appendleft(((code, "20260101", hi),))
                hi = "20251231"
            # The calendar may end a few days before the latest ETF quotes.
            # Schedule that tail separately so one unknown weekend does not
            # force a whole year through the 31-day fallback. Neither side
            # gains coverage until fetched and validated.
            first, last = self.etf_calendar
            if (first and first <= lo <= last < hi and (parse(hi) - parse(last)).days <= 31
                    and (parse(last) - parse(lo)).days >= 31):
                work.appendleft(((code, ymd(parse(last) + DAY), hi),))
                hi = last
            spans = ((code, lo, hi),)
        return request(self.name, spans)

    def _schedule_windows(self, windows):
        # A single thin US symbol can require 144 monthly checks. Keep one
        # child up front for a durable checkpoint and rotate its siblings
        # behind pending work. The same validations apply to every child.
        if self.name.startswith("hk_") and self.name in ADJUSTMENT_EVENTS:
            self.todo.appendleft(windows[0])
            self.hk_years.extend(windows[1:])
        elif self.name.startswith("us_") and self.name in DAILY_PRICES | ADJUSTMENT_EVENTS and self.todo:
            self.todo.appendleft(windows[0])
            self.todo.extend(windows[1:])
        else:
            self.todo.extendleft(reversed(windows))

    def split(self, req):
        if self.name in DAILY_PRICES and req.dates[0][:4] == req.dates[-1][:4]:
            # An incomplete single year still requires bounded rechecks.
            if len(req.dates) <= 31:
                return False
            (code, lo, hi), = req.spans
            chunks = [req.dates[i:i + 31] for i in range(0, len(req.dates), 31)]
            self._schedule_windows([((code, days[-1], days[0]),) for days in reversed(chunks)])
            return True
        if len(req.spans) == 1 and self.name in supplement.OVERSEAS_WINDOWS:
            (code, lo, hi), = req.spans
            if lo[:4] == hi[:4]:
                return False
            # A blank or rejected long request cannot certify a decade.
            # Each bounded calendar year gets a separate checkpoint.
            self._schedule_windows([
                ((code, max(lo, f"{year}0101"), min(hi, f"{year}1231")),)
                for year in range(int(lo[:4]), int(hi[:4]) + 1)])
            return True
        if len(req.spans) < 2:
            return False
        mid = len(req.spans)//2
        self.todo.extendleft((req.spans[mid:], req.spans[:mid]))
        self.width = min(self.width, mid)
        self.good = 0
        return True

    def accepted(self, unresolved, issuers, rows):
        # Sparse event APIs often omit securities without announcements.
        # Recheck those individually after the high-throughput work.
        self._retry_singles(unresolved)
        # During the US revisit, a whole day of empty batches can exhaust
        # the run before the first individual check. Confirm one missing
        # issuer between batches so a restart can resume from a real window.
        # The first pass can have short extensions and older gaps together.
        # Only the actual short extensions are subject to the retry cap.
        if (self.name in OVERSEAS and self.name.startswith("us_")
                and self.short.isdisjoint(unresolved)):
            self.blank_groups = self.blank_groups + 1 if not rows and unresolved else 0
            # Multi-year checks may need one request per year. Space those
            # checks between groups instead of exhausting the whole retry list.
            if self.blank_groups and (self.blank_groups >= 4 or
                                      all(lo == hi for _, lo, hi in unresolved)):
                self.todo.appendleft(self.retry.popleft())
                self.blank_groups = 0
        self.errors = 0
        if (self.name in {"us_income", "us_balancesheet", "us_cashflow"}
                and issuers + len(unresolved) > 1 and rows > 10000):
            # Use the density of the entire requested batch, including absent
            # names. Leave room for revisions on the next 10k page.
            estimate = max(1, round(9000 * (issuers + len(unresolved)) / rows))
            self.width = min(self.width, estimate)
            self.good = 0
            return
        if self.name == "fina_mainbz":
            # A 5,000-row request has been returning 150 line items per page.
            # Aim for twelve pages between durable issuer checkpoints. This
            # is a packing target only, never a limit on response pagination.
            if issuers and rows:
                estimate = max(1, round(12 * 150 * issuers / rows))
                self.width = min(WIDTH[self.name], self.width * 2, estimate)
            return
        if self.name == "stk_rewards":
            # This relay has returned 4,000 with a 5,000 request. Count even
            # pre-2015 rows: a rewards request always returns the full history.
            # Exclude missing issuers and single-name retries from sizing.
            if issuers >= 2 and rows:
                estimate = max(1, round(3800 * issuers / rows))
                self.width = min(WIDTH[self.name], self.width * 2, estimate)
                self.good = 0
                return
        self.good += 1
        if self.good >= 3:
            self.width = min(WIDTH[self.name], self.width*2)
            self.good = 0


def chunks(ready, dense):
    if not dense:
        for i in range(0, len(ready), CHUNK):
            yield ready[i:i + CHUNK]
        return
    # Collateral positions can produce 5,600 distinct day/security objects.
    # Release the shared publication lock after each half-year.
    for code, lo, hi, by_day, known in ready:
        start = parse(lo)
        while start <= parse(hi):
            stop = min(start + 182 * DAY, parse(hi))
            a, b = ymd(start), ymd(stop)
            yield [(code, a, b, {d:r for d,r in by_day.items() if a <= d <= b}, known)]
            start = stop + DAY


def _verify_etf_gaps(root, sessions, days, buckets):
    """A long ETF response may omit only confirmed exchange closures.

    A missing session, suspension or unknown calendar requires the smaller
    annual / 31-day checks. Cache calendar reads for this lane only.
    """
    for day in days:
        if day in buckets:
            continue
        if day not in sessions:
            try:
                frame = read("us_tradecal", day, root=root)
            except KeyError:
                raise RelayError("incomplete_range") from None
            if (len(frame) != 1 or str(frame.iloc[0].get("cal_date")) != day
                    or str(frame.iloc[0].get("is_open")) not in {"0", "1"}):
                raise RelayError("calendar_schema")
            sessions[day] = str(frame.iloc[0]["is_open"]) == "1"
        if sessions[day]:
            raise RelayError("incomplete_range")


def execute(store, guard, req, meta, plan, report):
    name = req.job.name
    try:
        fields, buckets, pages = supplement.collect(guard, req, meta)
    except RelayError as exc:
        if (exc.kind != "scope_date" or name not in {"cashflow", "express"}
                or req.key != "ann_date" or "start_date" not in req.job.params):
            raise
        # A report filed after delisting can leak through date filters.
        # Discard the entire ranged response. Re-fetch full issuer histories
        # and apply the original per-issuer announcement windows locally.
        guard.check()
        req = replace(req, job=replace(req.job, params={"ts_code": req.job.params["ts_code"]}))
        fields, buckets, pages = supplement.collect(guard, req, meta)
        if not buckets:
            raise RelayError("incomplete_range")
        report["announcement_rechecks"] = report.get("announcement_rechecks", 0) + 1
    prices = name in DAILY_PRICES
    if prices and not buckets and len(req.dates) > 31:
        raise RelayError("incomplete_range")
    if name == "us_etf_daily" and len(req.dates) > 31:
        _verify_etf_gaps(store.root, plan.us_sessions, req.dates, buckets)
    adjustment = name in ADJUSTMENT_EVENTS
    if (not buckets and len(req.spans) == 1 and (adjustment or name in OVERSEAS)
            and req.dates[-1][:4] != req.dates[0][:4]):
        raise RelayError("incomplete_range")
    by_code = defaultdict(lambda: defaultdict(list))
    if buckets:
        if prices:
            required = {"trade_date", "ts_code", "open", "high", "low", "close"}
        elif adjustment:
            required = {"trade_date", "ts_code", "adj_factorA", "adj_factorB"}
        elif name in OVERSEAS and not name.endswith("_fina_indicator"):
            required = {"ts_code", "end_date", "ind_name", "ind_value"}
        elif name == "margin_coll":
            required = {"trade_date", "ts_code", "qty", "guar_ratio"}
        else:
            required = {"ts_code", "end_date"}
        if not required.issubset(fields):
            raise RelayError("fields")
        pos = fields.index("ts_code")
        for day, rows in buckets.items():
            try:
                parse(day)
            except ValueError:
                raise RelayError("scope_date") from None
            for row in rows:
                items = by_code[row[pos]][day]
                if (prices or adjustment or name == "margin_coll") and items:
                    raise RelayError("duplicate_key")
                items.append(row)
    if len(req.spans) > 500 and by_code and all(
            c not in by_code for c, _, _ in req.spans[500:]):
        # A relay may only process the first 500 symbols. Retry as smaller
        # groups rather than issuing hundreds of single-security probes.
        raise RelayError("incomplete_range")
    unresolved, ready = [], []
    total = 0
    for code, lo, hi in req.spans:
        by_day = {d:r for d,r in by_code[code].items() if lo <= d <= hi}
        if prices and lo[:4] != hi[:4]:
            # Reject a silently capped prefix/suffix, missing year or long
            # internal gap before publishing even the first durable chunk.
            # Suspensions and holidays can trigger the safer annual retry.
            days = sorted(by_day)
            if not days or {day[:4] for day in days} != {day[:4] for day in req.dates}:
                raise RelayError("incomplete_range")
            edges = [parse(lo), *map(parse, days), parse(hi)]
            if any((b - a).days > 10 for a, b in zip(edges, edges[1:])):
                raise RelayError("incomplete_range")
        if not by_day and len(req.spans) > 1:
            unresolved.append((code, lo, hi))
            continue
        known = plan.known(code, lo, hi)
        if any(len(by_day.get(day, ())) < n for day,n in known.items()):
            raise RelayError("incomplete_range")
        ready.append((code, lo, hi, by_day, known))
    for group in chunks(ready, prices or name == "margin_coll"):
        guard.check()
        pending_windows, objects = [], []
        for code, lo, hi, by_day, known in group:
            pending_windows.append((code, lo, hi))
            for day, rows in by_day.items():
                if day in known:
                    continue
                objects.append(history_write.pack(day, code, fields, rows))
                total += len(rows)
        history_write.commit(store, guard, req.job, objects, pages, windows=pending_windows)
    plan.accepted(unresolved, len(ready), sum(map(len, buckets.values())))
    if unresolved and plan.short.intersection(unresolved):
        # The next owner rebuilds from committed windows. For the same gap,
        # repeat only the single-name checks, never the failed group probe.
        # Keep at most one bounded turn of hints per API, including on restart.
        from .history_lanes import _WRITE
        with _WRITE:
            guard.check()
            with store.db:
                store.db.execute("INSERT OR REPLACE INTO settings(name,value) VALUES (?,?)",
                                 (RETRY_KEY + name, json.dumps(sorted(plan.unconfirmed))))
        report["recent_single_deferrals"] = max(0, len(plan.unconfirmed) - RECENT_SINGLES)
    report["accepted_rows"] = report.get("accepted_rows", 0) + total
    report["financial_windows"] = report.get("financial_windows", 0) + len(ready)
    # Full-history replies can contain only out-of-window announcements.
    # A missing issuer in a multi-stock query is still pending a single retry.
    return "ok" if unresolved or any(item[3] for item in ready) else "no_event"


def note_failure(store, req, state, report):
    with store.db:
        store.db.execute("""CREATE TABLE IF NOT EXISTS financial_attempts(
            api TEXT, codes TEXT, lo TEXT, hi TEXT, checked_at TEXT, reason TEXT, pages INTEGER)""")
        store.db.execute("INSERT INTO financial_attempts VALUES(?,?,?,?,?,?,?)",
                         (req.job.name, req.job.params["ts_code"], req.dates[-1], req.dates[0],
                          now(), state, report.get("pages", 0)))
    report.setdefault("blocked", {})[req.job.name] = state
    report.update(active=None, range_retry=state)

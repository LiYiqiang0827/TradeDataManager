"""Loopback-only, read-only monitor of the ordered relay history catalog."""
from __future__ import annotations

from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime, timedelta
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import sqlite3
from threading import Lock
import time

from . import history as h, replay, supplement, staging
from .auction import BASE, START
from .history_bounds import read_bounds, strategy
from .monitor import read_db, quota, is_running
from .ordered_history import GROUPS
from .page_limits import PAGES, SOURCE_START
from .store import CST
from .transport import HISTORY_RPM, LOCAL_BARS

PORT = 18763
CONTROL = BASE / ".runtime/relay_control"
OFFLINE = Path(os.environ.get("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase")) / "offline"
NAMES = [n for _, names in GROUPS for n in names.split()]
META = h.catalog()
MAIN = h.historical_apis()
ASSETS = Path(__file__).with_name("dashboard")


def load(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


@lru_cache(maxsize=2)
def targets(offline, cutoff):
    """Dates or date × group. Don't estimate unknown universes by date span."""
    path = offline / "db_cn_basic.db"
    days, gaps = h.calendar(path, START, cutoff)
    if gaps or not days:
        return {}
    opened = sorted(days)
    natural = [h.ymd(START + h.DAY * i) for i in range((cutoff - START).days + 1)]
    goals = {}
    calendars = {}
    periods, _ = h.plan(META, sorted(h.PERIODS), cutoff, cutoff, START, path, [])
    for name in NAMES:
        if name in LOCAL_BARS:
            continue
        variants = [""]
        unit = "交易日"
        if name in h.PERIODS:
            ds = [r.day for r in periods if r.name == name and r.day >= "2015"]
            unit = "季度" if name == "cn_gdp" else "月"
        elif name in MAIN - h.MARKETS:
            ds = natural if name in h.EVENTS else opened
            variants = [j.variant for j in h.dated_jobs(name, cutoff, [])]
            if name in h.EVENTS:
                unit = "自然日"
        elif (name in h.SPECS and name not in supplement.SOURCES and
              name not in {"dc_concept_cons", "ccass_hold_detail"} and
              h.SPECS[name].calendar in {"SSE", "natural"}):
            spec = h.SPECS[name]
            key = spec.kind, spec.calendar
            if key not in calendars:
                calendars[key] = supplement.period_dates(*key, cutoff, cutoff, opened)
            ds = calendars[key]
            variants = supplement.VARIANTS.get(name, ("", [""]))[1]
            unit = {"annual": "年", "monthly": "月", "report_period": "报告期",
                    "weekly": "周"}.get(spec.kind, "交易日" if spec.calendar == "SSE" else "自然日")
        else:
            continue
        if not variants:
            continue
        if len(variants) > 1:
            unit += " × 分组"
        # This cache predates the per-snapshot verification of source limits.
        goals[name] = (frozenset(ds), frozenset(variants), unit)
    return goals


def _before(day, floor):
    # YYYYMM and YYYYQn have the same length but different units.
    if not floor or day >= floor or len(day) != len(floor):
        return False
    return (len(day) in (6, 8) and day.isdigit() and floor.isdigit()) or (
        len(day) == 6 and day[4] == floor[4] == "Q" and day[5] in "1234" and floor[5] in "1234"
    )


@lru_cache(maxsize=8192)
def _day_bit(day):
    return 1 << (h.financial_history.parse(day) - START).days


def _span_bits(lo, hi):
    return (_day_bit(hi) << 1) - _day_bit(lo)


class Publications:
    """Summarize current heads inside the same read transaction as the event index."""

    def __init__(self):
        self.cursor = 0
        self.count = 0
        self.totals = {}
        self.days = {}
        self.positive = {}
        self.scoped = {}
        self.recent = {}
        self.since = ""

    def refresh(self, db, bits, now):
        # Store.record replaces a head by INSERT OR REPLACE. A replacement
        # allocates a new rowid but doesn't increase the number of partitions.
        # Any non-append change invalidates all cached publication totals.
        since = (now - timedelta(hours=1)).isoformat()
        count = db.execute("SELECT count(*) FROM heads").fetchone()[0]
        if self.cursor and (since < self.since or count < self.count or
                db.execute("SELECT count(*) FROM heads WHERE rowid>?", (self.cursor,)).fetchone()[0]
                != count - self.count):
            self.__init__()
        self.since = since
        self.recent = {k: v for k, v in self.recent.items() if k[1] >= since}
        for cursor, name, day, var, n, stamp in db.execute("""
                SELECT h.rowid,e.api,e.day,e.variant,e.n,e.checked_at FROM heads h
                JOIN events e ON e.id=h.event_id WHERE h.rowid>? ORDER BY h.rowid""", (self.cursor,)):
            self.cursor = cursor
            self.add(bits, name, day, var, n, stamp)
        self.count = count

    def add(self, bits, name, day, var, n, stamp):
        if name not in META and name not in replay.RULES:
            return
        if stamp >= self.since:
            speed = self.recent.setdefault((name, stamp), [0, 0])
            speed[0] += n
            speed[1] += 1
        if day < "2015" or var.lower().startswith(("manual-", "extra-")):
            return
        total = self.totals.setdefault(name, [0, 0, "", ""])
        total[0] += n
        total[1] += 1
        if day not in bits:
            bits[day] = 1 << len(bits)
        key = name, var
        self.days[key] = self.days.get(key, 0) | bits[day]
        if n:
            if var:
                self.scoped[name] = max(stamp, self.scoped.get(name, ""))
            self.positive[key] = self.positive.get(key, 0) | bits[day]
            if not total[2] or day < total[2]:
                total[2] = day
            if day > total[3]:
                total[3] = day

    def apply(self, index, rows, goals):
        for name, (n, count, first, last) in self.totals.items():
            if name not in rows:
                continue
            r = rows[name]
            r.update(rows=n, count=count)
            if first and not r["snapshot"]:
                r["start"] = min(r["start"] or first, first)
                r["end"] = max(r["end"], last)
        masks = {}
        for key, mask in self.days.items():
            name, var = key
            r = rows.get(name)
            if not r:
                continue
            overlap = mask & index.no_event.get(key, 0)
            r["empty"] -= overlap.bit_count()
            if r["goal"] and var in goals[name][1]:
                if name not in masks:
                    masks[name] = sum(index.bits.get(d, 0) for d in goals[name][0])
                hits = masks[name] & self.positive.get(key, 0)
                r["hits"] += hits.bit_count()
                r["checked"] += (hits & ~overlap).bit_count()


class EventIndex:
    """One writer per monitor. Bitsets keep per-partition storage bounded."""

    def __init__(self):
        self.published = Publications()
        self.tail = None
        self.identity = None
        self.bits = {}
        self.statements = {}
        self.issuers = set()
        self.no_event = {}
        self.errors = {}
        self.last = {}

    def refresh(self, db, identity=None, *, now=None):
        columns = "id,api,day,variant,state,checked_at"
        if self.tail and (identity != self.identity or tuple(db.execute(
                f"SELECT {columns} FROM events WHERE id=?", (self.tail[0],)).fetchone() or ()) != self.tail):
            self.__init__()
        self.identity = identity
        cursor = self.tail[0] if self.tail else 0
        try:
            # A cold build can stream both tables once. Random lookups from
            # millions of heads into the larger events table stall the UI.
            accepted = None
            clock = now or datetime.now(CST)
            if not cursor:
                accepted = defaultdict(lambda: bytearray(8192))
                self.published.since = (clock - timedelta(hours=1)).isoformat()
                for rowid, event_id in db.execute("SELECT rowid,event_id FROM heads ORDER BY rowid"):
                    self.published.cursor = rowid
                    self.published.count += 1
                    if event_id is not None:
                        accepted[event_id >> 13][event_id & 8191] = 1
            projection = columns + ",n" if accepted is not None else columns
            for event in db.execute(f"SELECT {projection} FROM events WHERE id>? ORDER BY id", (cursor,)):
                event_id, name, day, var, state, at = event[:6]
                self.tail = tuple(event[:6])
                if accepted is not None and accepted[event_id >> 13][event_id & 8191]:
                    self.published.add(self.bits, name, day, var, event[6], at)
                if day < "2015" or var.lower().startswith(("manual-", "extra-")):
                    continue
                self.last[name] = max(at, self.last.get(name, ""))
                group = name, var
                key = name, day, var
                if name in h.financial_history.WIDTH and var and state in ("ok", "no_event"):
                    if state == "ok":
                        self.issuers.add(group)
                    if name not in {"fina_indicator", "stk_rewards", "margin_coll"}:
                        self.statements[group] = self.statements.get(group, 0) | _day_bit(day)
                if state == "no_event":
                    if day not in self.bits:
                        self.bits[day] = 1 << len(self.bits)
                    self.no_event[group] = self.no_event.get(group, 0) | self.bits[day]
                elif group in self.no_event:
                    self.no_event[group] &= ~self.bits.get(day, 0)
                if state in ("ok", "no_event"):
                    self.errors.pop(key, None)
                else:
                    self.errors[key] = state, at
            if accepted is None:
                self.published.refresh(db, self.bits, clock)
        except Exception:
            self.__init__()
            raise

    def apply_statements(self, db, rows, cutoff):
        """Count a company only after its full listed interval has been checked."""
        end = h.ymd(cutoff)
        sources, goals = {}, {}
        missing_classes = []
        eq_scope = False
        spans = self.statements.copy()
        if h.financial_history.has_windows(db):
            for name, code, lo, hi, stamp in db.execute(
                    "SELECT api,variant,lo,hi,checked_at FROM financial_windows"):
                if name in rows:
                    key = name, code
                    spans[key] = spans.get(key, 0) | _span_bits(lo, hi)
                    rows[name]["last"] = max(rows[name]["last"], stamp)
        for name in h.financial_history.WIDTH:
            if name not in rows:
                continue
            # The adjustment-event denominator is the corresponding published
            # security master, never the mainland statement universe.
            source = supplement.SOURCES[name][0]
            if source not in goals:
                stocks = supplement.scopes(name, db, sources, end)
                goals[source] = {code: _span_bits(max(lo, h.ymd(START)), min(hi, end))
                                 for code, lo, hi in stocks if max(lo, h.ymd(START)) <= min(hi, end)}
                if source == "us_basic":
                    # ADR/GDR/PF alone must not imply full stock coverage
                    # when the ordinary-share partition failed validation.
                    eq_scope = any(r.get("source_rows") for r in sources.get(source, []))
                    present = {r.get("classify") for r in sources.get(source, []) if r.get("ts_code")}
                    missing_classes = [v for v in supplement.VARIANTS[source][1] if v not in present]
            if source == "us_basic" and missing_classes:
                rows[name]["missingClasses"] = missing_classes
            if source == "us_basic" and eq_scope:
                rows[name]["eqScope"] = True
            goal = goals[source]
            if not goal:
                continue
            completed = [(name, code) for code, mask in goal.items()
                         if spans.get((name, code), 0) & mask == mask]
            rows[name].update(unit="只股票", goal=len(goal), checked=len(completed),
                              hits=sum(k in self.issuers for k in completed))

    def apply_empty(self, goals, rows):
        masks = {}
        for (name, var), mask in self.no_event.items():
            if name not in rows:
                continue
            rows[name]["empty"] += mask.bit_count()
            if name in goals and var in goals[name][1]:
                if name not in masks:
                    masks[name] = sum(self.bits.get(d, 0) for d in goals[name][0])
                rows[name]["checked"] += (mask & masks[name]).bit_count()


def review_index(data):
    """Bind each decision to the exact response. A new attempt needs fresh evidence."""
    result = {}
    if not isinstance(data, dict) or not isinstance(data.get("items"), list):
        return result
    for record in data["items"]:
        if not isinstance(record, dict) or not isinstance(record.get("note"), str) or not record["note"]:
            continue
        if record.get("status") not in {"已复核有缺口", "等待更新", "已修复"}:
            continue
        if not isinstance(record.get("events"), list):
            continue
        for stamp in record["events"]:
            if isinstance(stamp, list) and len(stamp) == 5 and all(isinstance(k, str) for k in stamp):
                result[tuple(stamp)] = record
    return result


def rows_for(db, goals, legacy, events=None, *, reviews=None):
    if events is None:
        events = EventIndex()
        events.refresh(db)
    bounds = read_bounds(db)
    goals = goals.copy()
    rows = {}
    for index, name in enumerate(NAMES, 1):
        dates, variants, unit = goals.get(name, ((), (), "分区"))
        # An explicit empty floor revokes a formerly assumed source start.
        floor = bounds[name]["floor"] if name in bounds else SOURCE_START.get(name, "")
        if name in LOCAL_BARS:
            floor = ""
        if floor and dates:
            dates = frozenset(day for day in dates if not _before(day, floor))
            goals[name] = dates, variants, unit
        meta = META[name] if name in META else replay.meta(name)
        page, doc = PAGES.get(name, (None, None))
        old = legacy.get(name, {}) if name in replay.LEGACY or name == "index_basic" else {}
        snapshot = (meta.get("mode") == "snapshot" or name in h.SNAP or
                    getattr(h.SPECS.get(name), "kind", "") == "snapshot")
        # A collection timestamp is not a historical observation date.
        start = end = ""
        if not snapshot and old.get("rows") and old.get("first") and old.get("last"):
            start, end = old["first"], old["last"]
        rows[name] = dict(api=name, title=meta["title"], index=index, goal=len(dates)*len(variants),
                          unit=unit, count=0, rows=0, empty=0, checked=0, hits=0, errors=0,
                          start=start, end=end, last=events.last.get(name, ""), error="", dates=[], page=page, doc=doc, calls=0,
                          legacy=old.get("rows"), since=floor, snapshot=snapshot,
                          startMethod=bounds.get(name, {}).get("method") or strategy(name, meta)[0],
                          startState=bounds.get(name, {}).get("state", ""),
                          localBars=name in LOCAL_BARS, rateRows=0)
    # bak_basic gets one smaller-page retry. A reviewed empty before a
    # later published day closes that task, but never creates a data row.
    reviewed = {day for day, in db.execute("""
        SELECT day FROM events WHERE api='bak_basic' AND variant='' AND state='empty'
        AND day < (SELECT max(day) FROM heads WHERE api='bak_basic' AND variant='')
        GROUP BY day HAVING count(*) >= 2""")}
    # Use the heads in this read transaction. An error or no_event after
    # publication never removes a valid version or counts that partition twice.
    events.apply_empty(goals, rows)
    events.published.apply(events, rows, goals)
    # The stock/industry groups may begin on different dates. Only remove
    # verified leading blanks. Earlier real publications revoke that boundary.
    for name, bound in bounds.items():
        if name not in rows or not bound.get("floor") or not bound.get("variantStarts"):
            continue
        r = rows[name]
        dates, variants, _ = goals.get(name, ((), (), ""))
        for var, first in bound["variantStarts"].items():
            if first != db.execute("SELECT min(day) FROM heads WHERE api=? AND variant=?",
                                   (name, var)).fetchone()[0]:
                continue
            r.setdefault("variantStarts", {})[var] = first
            if var in variants:
                skip = [day for day in dates if day < first]
                r["goal"] -= len(skip)
                mask = sum(events.bits.get(day, 0) for day in skip)
                r["checked"] -= (mask & events.no_event.get((name, var), 0)).bit_count()
    for key, (state, at) in sorted(events.errors.items()):
        name, day, var = key
        r = rows.get(name)
        if not r:
            continue
        if state == "empty" and not (events.published.days.get((name, var), 0) & events.bits.get(day, 0)):
            if _before(day, r.get("variantStarts", {}).get(var, r["since"])):
                continue
            if name == "bak_basic" and not var and day in reviewed and day in goals.get(name, ((),))[0]:
                r["checked"] += 1
                continue
        # A rejected market-wide request cannot be retried under the current
        # per-symbol contract. Require newer, real scoped data before retiring
        # that diagnostic. It never counts towards checked or published days.
        obsolete = not var and (
            (name in supplement.SOURCES and state == "invalid") or
            (name in {"dc_concept_cons", "ccass_hold_detail"} and state == "page_limit"))
        if obsolete and events.published.scoped.get(name, "") > at:
            r["superseded"] = r.get("superseded", 0) + 1
            continue
        r["errors"] += 1
        decision = reviews.get((*key, state, at)) if reviews else None
        if decision:
            r["reviewedErrors"] = r.get("reviewedErrors", 0) + 1
            r["reviewStatus"] = decision["status"]
            r["reviewNote"] = decision["note"]
        if len(r["dates"]) < 12 and day not in r["dates"]:
            r["dates"].append(day)
        if at > r.get("errorAt", ""):
            r.update(errorAt=at, error=state)
    return rows


def speeds(db, ledger, now, rows, *, published=None):
    # One-minute rolling buckets anchored at the snapshot time. Rows are
    # current accepted partitions only. Retried HTTP attempts count separately.
    series = [[0,0,0] for _ in range(60)]
    if published is None:
        samples = db.execute("SELECT api,checked_at,n,1 FROM published WHERE checked_at>=?",
                             ((now - timedelta(hours=1)).isoformat(),))
    else:
        samples = ((name, stamp, n, parts) for (name, stamp), (n, parts) in published.recent.items())
    for name, checked, count, parts in samples:
        if name in rows:
            i = int((now - datetime.fromisoformat(checked)).total_seconds() // 60)
            if 0 <= i < 60:
                series[i][0] += count
                series[i][1] += parts
                if i == 0:
                    rows[name]["rateRows"] += count
    for name, stamp in ledger.execute(
            "SELECT api,at FROM calls WHERE pool='supplement' AND at>?", (now.timestamp()-3600,)):
        i = int((now.timestamp()-stamp)//60)
        if name in rows and 0 <= i < 60:
            series[i][2] += 1
            if i == 0:
                rows[name]["calls"] += 1
    return series[::-1]


def paging_15m(ledger, now, rows):
    """Count successful historical responses, independently of published rows."""
    for row in rows.values():
        row["paging15m"] = row["lastPage"] = None
    if not ledger.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='history_pages'").fetchone():
        return None

    def metrics(sample):
        return dict(sample, avgRows=sample["rows"] / sample["pages"],
                    utilization=sample["rows"] / sample["limit"])

    end = now.timestamp()
    totals = Counter()
    for name, n, limit, pages, full, empty, tail, lim, off, received in ledger.execute("""
            WITH samples AS (
                SELECT api, n, lim, off, ROW_NUMBER() OVER (
                    PARTITION BY api ORDER BY at DESC, rowid DESC) AS seq
                FROM history_pages
                WHERE at > ? AND at <= ? AND lim > 0 AND off >= 0 AND n >= 0)
            SELECT api, SUM(n), SUM(lim), COUNT(*), SUM(n >= lim),
                   SUM(n = 0 AND off = 0), SUM(n = 0 AND off > 0),
                   MAX(CASE WHEN seq=1 THEN lim END), MAX(CASE WHEN seq=1 THEN off END),
                   MAX(CASE WHEN seq=1 THEN n END)
            FROM samples GROUP BY api""", (end - 900, end)):
        if name not in rows or name in LOCAL_BARS:
            continue
        sample = dict(rows=n, limit=limit, pages=pages, full=full, empty=empty, emptyTail=tail)
        rows[name]["paging15m"] = metrics(sample)
        rows[name]["lastPage"] = dict(limit=lim, offset=off, rows=received)
        totals.update(sample)
    # Aggregate row limits first. Averaging percentages biases small pages.
    return metrics(totals) if totals else None


def snapshot(offline=OFFLINE, control=CONTROL, *, events=None):
    now = datetime.now(CST)
    cutoff = now.date() - timedelta(days=int((now.hour, now.minute) < (21, 30)))
    goals = targets(offline, cutoff)
    status = load(control/"history.json")
    q = quota(control, now)
    locked = is_running(control,"history.lock")
    parallel = status.get("parallel", 1)
    lanes = [dict(api=r["api"], slot=r.get("slot",1), workers=r.get("workers",0))
             for r in status.get("lanes", [status]) if locked and r.get("state") == "running"
             and r.get("api") in NAMES and r["api"] not in LOCAL_BARS]
    active = lanes[0]["api"] if lanes else None
    root = offline / "tushare_relay"
    legacy = load(control/"legacy_coverage.json").get("apis", {})
    check = load(control/"history_presence.json")
    prior = check.get("apis", {})
    with read_db(root/"catalog.sqlite3") as db, read_db(control/"relay_quota.sqlite3") as ledger:
        db.execute("BEGIN")
        if events is None:
            events = EventIndex()
        info = (root / "catalog.sqlite3").stat()
        events.refresh(db, (info.st_dev, info.st_ino), now=now)
        decisions = load(control/"partition_reviews.json")
        reviews = review_index(decisions)
        rows = rows_for(db, goals, legacy, events, reviews=reviews)
        events.apply_statements(db, rows, cutoff)
        if locked:
            for lane in status.get("lanes", [status]):
                name = lane.get("api")
                if name in h.financial_history.WIDTH and lane.get("active") and lane.get("batch_codes"):
                    rows[name]["batchCodes"] = lane["batch_codes"]
        series = speeds(db, ledger, now, rows, published=events.published)
        paging = paging_15m(ledger, now, rows)
    gates = [g for g in q["gates"] if not g[0] or (parallel == 1 and g[0] == active)]
    paused = any((control/(k+".pause")).exists() for k in ("supplement","history"))
    try:
        cold = h.archive.location(root)
        free = int(shutil.disk_usage(cold).free/2**30) if cold and cold.is_file() else None
    except (ValueError, OSError):
        free = None
    try:
        stage = staging.status(root)
    except (OSError, sqlite3.Error, h.RelayError):
        stage = {"enabled": True, "error": True}
    if paused:
        state = "已暂停"
    elif stage.get("error"):
        state = "暂存库异常"
    elif free is None and not stage["enabled"]:
        state = "外盘离线"
    elif gates:
        state = "等待重试"
    elif locked:
        state = "下载中" if status.get("state") == "running" else "准备中"
    elif is_running(control):
        state = "日更中"
    else:
        state = {"budget":"额度用尽","review":"等待核验","low_disk":"空间不足",
                 "deferred":"等待调度","rate":"等待调度","limited":"本轮结束"}.get(
                     status.get("state"),"等待调度" if not status else "检查任务")
    live = {r["api"] for r in lanes} if state == "下载中" else set()
    for name, r in rows.items():
        old = prior.get(name, {})
        if check.get("at") and name not in LOCAL_BARS:
            r.update(internal=old.get("internal", 0), external=old.get("external", 0),
                     originalKeys=old.get("original_keys"))
        blocked = status.get("blocked", {}).get(name)
        # An old pass may still list a partition that has since been repaired.
        # Only accept decisions for that same scheduler pass and reason.
        if blocked and status.get("started"):
            decision = reviews.get((name, "", "", blocked, status["started"]))
            if decision:
                blocked = None
                r.setdefault("reviewNote", decision["note"])
                r.setdefault("reviewStatus", decision["status"])
        if name in LOCAL_BARS:
            label = "日线合成"
        elif name in live:
            label = "下载中"
        elif (r["errors"] > r.get("reviewedErrors", 0) or r.get("missingClasses")
              or (blocked and blocked != r["error"])):
            label = "待复核"
            r["error"] = r["error"] or blocked
        elif r.get("reviewStatus"):
            label = r["reviewStatus"]
        elif r["goal"] and r["checked"] == r["goal"]:
            label = "已覆盖" if r["hits"] == r["goal"] else "已查完"
            if name == "bak_basic" and r["hits"]:
                label = "下载结束"
        else:
            label = "排队中"
        r["status"] = label
    groups = [dict(name=title, items=[rows[k] for k in names.split()]) for title,names in GROUPS]
    return dict(time=now.isoformat(), cutoff=h.ymd(cutoff), stage=stage, groups=groups, active=active, state=state,
                series=series, paging15m=paging, running=locked, workers=status.get("workers",0) if locked else 0,
                parallel=parallel, lanes=lanes if live else [],
                preflight=dict(at=check.get("at"), tables=check.get("original_tables"),
                               internal=sum(v.get("internal", 0) for v in prior.values()),
                               external=sum(v.get("external", 0) for v in prior.values())),
                pace=HISTORY_RPM if parallel > 1 else (min(q["history_pace"][active]["rpm"], 5 if
                          META.get(active, {}).get("rpm",5) == 5 else HISTORY_RPM)
                      if active in q.get("history_pace",{}) else None),
                cap=q.get("supplement_cap",0), used=q.get("supplement_calls",0),
                mode=status.get("fast", False), disk=free, local=int(shutil.disk_usage(root).free/2**30),
                retry=max((g[2] for g in gates),default=None),
                last=status.get("at"), window=status.get("batch_size",0),
                daily=load(control/"daily.json").get("failed_or_unfinished"))


class StatusCache:
    """Coalesce requests without holding the HTTP lock during a cold rebuild."""
    def __init__(self, executor):
        self.executor = executor
        self.events = EventIndex()
        self.lock = Lock()
        self.future = None
        self.expiry = 0

    def build(self):
        # Start the TTL when the worker finishes, even for an unattended warm-up.
        try:
            result = json.dumps(snapshot(events=self.events), ensure_ascii=False).encode()
            with self.lock:
                self.payload = result
                self.expiry = time.monotonic() + 3
            return result
        finally:
            with self.lock:
                self.future = None

    def get(self, timeout=2):
        with self.lock:
            if time.monotonic() < self.expiry:
                return self.payload
            if self.future is None:
                self.future = self.executor.submit(self.build)
            future = self.future
        return future.result() if wait([future], timeout=timeout).done else None


def preparing(control=CONTROL):
    """Serve live HTTP activity while the full catalog is being verified."""
    now = datetime.now(CST)
    status = load(control / "history.json")
    active = is_running(control, "history.lock")
    lanes = {lane["api"]: lane for lane in status.get("lanes", [status])
             if active and lane.get("state") == "running" and lane.get("api") in NAMES}
    with read_db(control / "relay_quota.sqlite3") as ledger:
        calls = dict(ledger.execute(
            "SELECT api,count(*) FROM calls WHERE pool='supplement' AND at>? AND at<=? GROUP BY api",
            (now.timestamp() - 60, now.timestamp())))
        pages = dict(ledger.execute(
            "SELECT api,sum(n) FROM history_pages WHERE at>? AND at<=? GROUP BY api",
            (now.timestamp() - 60, now.timestamp())))
    return dict(preparing=True, time=now.isoformat(), last=status.get("at"),
                calls=sum(calls.values()), received=sum(pages.values()),
                lanes=[dict(api=name, calls=calls.get(name, 0), received=pages.get(name, 0),
                            group=title, day=(lanes[name].get("active") or ["", ""])[1])
                       for title, names in GROUPS for name in names.split() if name in lanes])


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.headers.get("Host") not in {f"127.0.0.1:{PORT}", f"localhost:{PORT}"}:
            return self.send_error(403)
        path = self.path.split("?")[0]
        code = 200
        if path == "/api/status":
            try:
                data = self.server.status.get()
                if data is None:
                    code = 202
                    try:
                        data = json.dumps(preparing(), ensure_ascii=False).encode()
                    except (OSError, sqlite3.Error, KeyError, IndexError):
                        data = b'{"preparing":true}'
            except Exception:
                return self.send_error(503)
            mime = "application/json"
        elif path in {"/", "/app.js", "/style.css"}:
            data = (ASSETS / ("index.html" if path == "/" else path[1:])).read_bytes()
            mime = {"/":"text/html", "/app.js":"text/javascript", "/style.css":"text/css"}[path]
        else:
            return self.send_error(404)
        self.send_response(code)
        self.send_header("Content-Type",mime+"; charset=utf-8")
        self.send_header("Cache-Control","no-store")
        self.send_header("X-Content-Type-Options","nosniff")
        self.send_header("Content-Security-Policy",
                         "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'")
        self.send_header("Content-Length",str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def main():
    with ThreadingHTTPServer(("127.0.0.1",PORT),Handler) as server, ThreadPoolExecutor(1) as executor:
        server.status = StatusCache(executor)
        server.status.get(timeout=0)
        server.serve_forever()


if __name__ == "__main__":
    main()

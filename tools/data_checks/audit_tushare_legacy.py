"""Audit the 22 legacy Tushare tables without contacting upstream or changing data.

Run with .venv/bin/python -B tools/data_checks/audit_tushare_legacy.py.
Date ranges are inclusive, consecutive on the indicated calendar. Only complete
absence of an expected daily partition counts as missing. Observed rows do not
establish symbol-level completeness or upstream availability.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta
import json
from pathlib import Path
import sys
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

PROJECT = Path(__file__).resolve().parents[2]
if __name__ == "__main__":
    sys.path.insert(0, str(PROJECT))

from coreClient._paths import offline_data_dir
from coreClient.history_reader import connect_readonly

SHANGHAI = ZoneInfo("Asia/Shanghai")
REPORT = PROJECT / ".runtime" / "relay_control" / "legacy_coverage.json"
# (table suffix, expected frequency, optional partition dimension)
TABLES = {
    "basic": {
        "margin": ("margin", "daily", "exchange_id"),
        "margin_detail": ("margin_detail", "daily", None),
        "cyq_perf": ("cyq_perf", "daily", None),
        "adj_factor": ("adj_factor", "daily", None),
        "daily": ("day", "daily", None),
        "daily_basic": ("daily_basic", "daily", None),
        "stk_limit": ("stk_limit", "daily", None),
        "suspend_d": ("suspend", "event", None),
        "moneyflow": ("moneyflow", "daily", None),
    },
    "kpl": {
        "block_trade": ("block_trade", "event", None),
        "kpl_concept_cons": ("kpl_concept_cons", "natural_snapshot", None),
        "kpl_list": ("kpl_list", "event", None),
        "limit_list_d": ("limit_list", "event", None),
        "top_inst": ("top_inst", "event", None),
        "top_list": ("top_list", "event", None),
        "ggt_daily": ("ggt_daily", "connect", None),
        "hsgt_top10": ("hsgt_top10", "connect", "market_type"),
    },
    "news": {
        "cctv_news": ("cctv_news", "natural_event", None),
        "major_news": ("major_news", "natural_event", "src"),
        "news": ("news", "natural_event", "src"),
    },
}
# Include even entirely absent feeds. Names match offline_downloader.NEWS_SRC_LIST.
NEWS_FEEDS = ("sina", "wallstreetcn", "10jqka", "eastmoney", "yuncaijing",
              "fenghuang", "jinrongjie", "cls", "yicai")


def _day(value):
    value = str(value).replace("-", "")
    if len(value) != 8 or not value.isdigit():
        raise ValueError(f"Invalid date {value!r}")
    return datetime.strptime(value, "%Y%m%d").date()


def _key(day):
    return day.strftime("%Y%m%d")


def _ranges(expected, wanted):
    ranges = []
    new = True
    for day in expected:
        if day not in wanted:
            new = True
            continue
        if new:
            ranges.append({"start": day, "end": day, "count": 0})
        ranges[-1]["end"] = day
        ranges[-1]["count"] += 1
        new = False
    return ranges


def _summary(counts, expected, policy, calendar):
    first, last = min(counts, default=None), max(counts, default=None)
    absent = set(expected).difference(counts)
    # The exchange calendar itself is authoritative for every civil date.
    # Product inceptions can postdate 2015. Probe prior history separately.
    if policy == "calendar":
        missing = absent
    elif policy == "daily" and first:
        missing = {d for d in absent if d >= first}
    else:
        missing = set()
    review = absent - missing
    return {
        "policy": policy, "calendar": calendar, "rows": sum(counts.values()),
        "first": first, "last": last, "days": len(counts), "expected_days": len(expected),
        "day_counts": dict(sorted(counts.items())),
        "missing_dates": sorted(missing), "missing_ranges": _ranges(expected, missing),
        "review_dates": sorted(review), "review_ranges": _ranges(expected, review),
        "outside_calendar": sorted(set(counts).difference(expected)),
    }


def _calendar(db, dates):
    states = {"SSE": {}, "SZSE": {}}
    valid_dates = set(dates)
    for day, market, flag in db.execute(
        "SELECT cal_date,exchange,is_open FROM tbl_cn_tradecal WHERE cal_date>=? AND cal_date<=?",
        (dates[0], dates[-1]),
    ):
        if str(day) not in valid_dates or str(flag) not in {"0", "1"}:
            raise ValueError(f"Invalid trade calendar row for {market} {day}")
        states.setdefault(market, {})[str(day)] = int(flag)
    groups, total = {}, Counter()
    for market, mapping in states.items():
        counts = {d: 1 for d in mapping}
        total.update(counts)
        groups[market] = _summary(counts, dates, "calendar", "natural")
        groups[market]["open_dates"] = sorted(d for d, flag in mapping.items() if flag)
    coverage = _summary(total, dates, "calendar", "natural")
    domestic = [states[x] for x in ("SSE", "SZSE")]
    coverage.update(
        group_column="exchange", groups=groups,
        inconsistent_dates=[d for d in dates if all(d in m for m in domestic)
                            and domestic[0][d] != domestic[1][d]],
        unknown_dates=[d for d in dates if not all(d in m for m in domestic)],
    )
    sessions = sorted(set(groups["SSE"]["open_dates"]) | set(groups["SZSE"]["open_dates"]))
    return coverage, sessions


def _distribution(db, table, column, group, start, end, timestamp):
    # Group on the native indexed date in each tier before merging the tiny
    # histograms. An unbounded UNION ALL would also project all news bodies.
    fmt = date.isoformat if timestamp else _key
    lo, hi = fmt(start), fmt(end + timedelta(days=1))
    bounds = [lo, hi]
    spec = getattr(db, "tables", {}).get(table)
    if spec and lo < spec[1] < hi:
        bounds.insert(1, spec[1])
    day = f"substr({column},1,10)" if timestamp else column
    select = f"{day},{group}" if group else day
    sql = (f"SELECT {select},COUNT(*) FROM {table} WHERE {column}>=? AND {column}<? "
           f"GROUP BY {select}")
    totals, groups = Counter(), defaultdict(Counter)
    for lower, upper in zip(bounds, bounds[1:]):
        for row in db.execute(sql, (lower, upper)):
            key = _key(_day(row[0]))
            totals[key] += row[-1]
            if group:
                groups[str(row[1])][key] += row[-1]
    return totals, groups


def news_coverage(root, start, end):
    """Recount all natural-day news feeds from both tiers."""
    begin, finish = _day(start), _day(end)
    days = [_key(begin + timedelta(days=i)) for i in range((finish - begin).days + 1)]
    path = Path(root) / "db_cn_news.db"
    result = {}
    with closing(connect_readonly(path)) as db:
        for api, (suffix, policy, group) in TABLES["news"].items():
            if not policy.startswith("natural"):
                raise ValueError("news refresh needs a natural calendar")
            table = "tbl_" + suffix
            counts, groups = _distribution(db, table, "datetime", group, begin, finish,
                                           api != "cctv_news")
            item = _summary(counts, days, policy, "natural")
            item.update(database=path.name, table=table, date_column="datetime")
            if group:
                labels = sorted(set(groups).union(NEWS_FEEDS if api == "news" else ()))
                item.update(group_column=group, groups={
                    label: _summary(groups[label], days, policy, "natural") for label in labels})
            result[api] = item
    return result


def audit(root, start="20150101", end=None):
    """Return a complete in-memory report. Propagate unavailable disk/schema errors."""
    root = Path(root)
    now = datetime.now(SHANGHAI)
    begin = _day(start)
    finish = _day(end) if end is not None else now.date() - timedelta(days=1)
    if begin > finish:
        raise ValueError("start must not exceed end")
    dates = [_key(begin + timedelta(days=i)) for i in range((finish - begin).days + 1)]
    apis = {}
    for family, specs in TABLES.items():
        if family == "news":
            apis.update(news_coverage(root, dates[0], dates[-1]))
            continue
        path = root / f"db_cn_{family}.db"
        with closing(connect_readonly(path)) as db:
            if family == "basic":
                calendar, sessions = _calendar(db, dates)
                apis["trade_cal"] = dict(calendar, database=path.name, table="tbl_cn_tradecal")
            for api, (suffix, policy, group) in specs.items():
                table = "tbl_cn_" + suffix
                column = "trade_date"
                counts, groups = _distribution(db, table, column, group, begin, finish, False)
                natural = policy.startswith("natural")
                expected = dates if natural else sessions
                kind = "natural" if natural else "SSE|SZSE"
                if policy == "connect":
                    kind = "SSE|SZSE proxy only"
                item = _summary(counts, expected, policy, kind)
                item.update(database=path.name, table=table, date_column=column)
                if group:
                    item.update(group_column=group, groups={})
                    required = {"margin": ("SSE", "SZSE"),
                                "hsgt_top10": ("1", "3")}.get(api, ())
                    for label in sorted(set(groups).union(required)):
                        days, mode, name = expected, policy, kind
                        if api == "margin":
                            market = calendar["groups"].get(label)
                            if market:
                                days, name = market["open_dates"], label
                            else:
                                mode, name = "market_review", "SSE|SZSE proxy only"
                        item["groups"][label] = _summary(groups[label], days, mode, name)
                apis[api] = item
    with closing(connect_readonly(root / "db_cn_index.db")) as db:
        markets = dict(db.execute("SELECT market,COUNT(*) FROM tbl_cn_index_basic GROUP BY market"))
        apis["index_basic"] = {
            "database": "db_cn_index.db", "table": "tbl_cn_index_basic", "policy": "snapshot",
            "rows": sum(markets.values()), "market_counts": markets,
            "review": "Verify pagination by market. Snapshot has no historical date key.",
        }
    return {
        "generated_at": now.isoformat(), "start": dates[0], "end": dates[-1],
        "notes": [
            "Ranges are inclusive and consecutive on their calendar. Use *_dates for exact requests.",
            "Review means probe upstream, not proven missing. No-event days may be valid.",
            "Connect does not follow the complete domestic calendar. BSE needs its own calendar.",
            "Check trade_cal.groups and per-source or per-market groups even when overall counts are positive.",
            "Dates with rows are not validated for per-symbol coverage, uniqueness or pagination.",
        ],
        "apis": apis,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=offline_data_dir())
    parser.add_argument("--start", default="20150101")
    parser.add_argument("--end")
    parser.add_argument("--output", type=Path, default=REPORT)
    args = parser.parse_args()
    output = args.output
    if output.suffix.lower() != ".json":
        parser.error("--output must be a JSON file")
    result = audit(args.root, args.start, args.end)
    output.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent, delete=False) as f:
        json.dump(result, f, ensure_ascii=False, separators=(",", ":"))
        f.write("\n")
    Path(f.name).replace(output)
    for api, item in result["apis"].items():
        print(api, item["rows"], item.get("first"), item.get("last"),
              "missing", len(item.get("missing_dates", [])), "review", len(item.get("review_dates", [])))
    print(output)


if __name__ == "__main__":
    main()

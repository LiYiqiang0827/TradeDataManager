"""Independent Tushare source partitions for wider coverage and discontinued series."""
from __future__ import annotations

from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta
from itertools import product
import re

from coreClient.history_reader import connect_readonly
from .auction import START
from .plan import ymd, calendar
from .store import CST, Job, read
from .transport import LOCAL_BARS, RelayError


# Full stock bar projection observed in both relay samples.
STOCK_BAR_COLUMNS = "ts_code amount change close high low open pct_chg pre_close vol"

MONEYFLOW_COLUMNS = (
    "ts_code buy_elg_amount buy_elg_vol buy_lg_amount buy_lg_vol buy_md_amount buy_md_vol "
    "buy_sm_amount buy_sm_vol net_mf_amount net_mf_vol sell_elg_amount sell_elg_vol "
    "sell_lg_amount sell_lg_vol sell_md_amount sell_md_vol sell_sm_amount sell_sm_vol"
)
PINNED_REPLAY = frozenset({"weekly", "monthly", "moneyflow"})

# Minimal required response fields. The store retains all source columns.
RULES = {
    "shibor": ("上海银行间同业拆放利率", "date", "on 1w 2w 1m 3m 6m 9m 1y"),
    "fund_share": ("基金规模", "trade_date", "ts_code fd_share"),
    "fund_nav": ("基金净值", "nav_date", "ts_code ann_date unit_nav"),
    "index_basic": ("指数基础信息", "", "ts_code name market"),
    "index_daily": ("指数日线", "trade_date", "ts_code close"),
    "index_dailybasic": ("大盘指数每日指标", "trade_date", "ts_code total_mv"),
    "index_weight": ("指数成分和权重", "trade_date", "index_code con_code weight"),
    "limit_step": ("涨停股票连板天梯", "trade_date", "ts_code nums"),
    "limit_list_ths": ("同花顺涨跌停榜单", "trade_date", "ts_code limit_type"),
    "dc_hot": ("东方财富热榜", "trade_date", "ts_code rank rank_time"),
    "ths_hot": ("同花顺热榜", "trade_date", "ts_code rank rank_time"),
    "idx_mins": ("指数历史分钟", "trade_time", "ts_code open close"),
    "cb_mins": ("可转债历史分钟", "trade_time", "ts_code open close"),
    "index_monthly": ("指数月线", "trade_date", "ts_code close"),
    "index_weekly": ("指数周线", "trade_date", "ts_code close"),
    "weekly": ("股票周线", "trade_date", STOCK_BAR_COLUMNS),
    "monthly": ("股票月线", "trade_date", STOCK_BAR_COLUMNS),
    "stk_week_month_adj": ("每日更新周月复权行情", "trade_date", "ts_code freq end_date close"),
    "stk_weekly_monthly": ("每日更新周月行情", "trade_date", "ts_code freq end_date close"),
    "bak_daily": ("备用行情", "trade_date", "ts_code close"),
    "slb_len_mm": ("做市借券交易汇总", "trade_date", "ts_code lent_qnt"),
    "slb_sec": ("转融券交易汇总", "trade_date", "ts_code lent_qnt"),
    "slb_sec_detail": ("转融券交易明细", "trade_date", "ts_code tenor lent_qnt"),
    "stk_account": ("股票开户数据", "date", "weekly_new total"),
    "limit_list": ("旧版涨跌停统计", "trade_date", "ts_code close"),
    "suspend": ("旧版停复牌信息", "suspend_date", "ts_code resume_date"),
    "concept_detail": ("概念股关系快照", "", "id concept_name ts_code"),
    "hs_const": ("沪深股通成分区间", "", "ts_code hs_type in_date out_date is_new"),
    "index_member": ("申万行业成分区间", "", "index_code con_code in_date out_date is_new"),
}
LEGACY = {
    "margin": ("融资融券汇总", "trade_date", "exchange_id rzye"),
    "moneyflow": ("个股资金流向", "trade_date", MONEYFLOW_COLUMNS),
    "margin_detail": ("融资融券明细", "trade_date", "ts_code rzye"),
    "cyq_perf": ("筹码分布指标", "trade_date", "ts_code his_low"),
    "kpl_list": ("开盘啦榜单", "trade_date", "ts_code"),
    "kpl_concept_cons": ("开盘啦题材成分", "trade_date", "ts_code con_code"),
    "limit_list_d": ("涨跌停列表", "trade_date", "ts_code"),
    "suspend_d": ("停复牌", "trade_date", "ts_code suspend_type"),
    "ggt_daily": ("港股通日成交", "trade_date", "buy_amount"),
    "hsgt_top10": ("沪深股通十大成交股", "trade_date", "ts_code market_type"),
    "news": ("新闻快讯", "datetime", "content"),
    "major_news": ("长篇通讯", "pub_time", "src title"),
    "cctv_news": ("新闻联播", "date", "title content"),
}
RULES.update(LEGACY)
# Additional range parameters from source contracts or verified relay
# queries. Publications retain their original day keys.
RANGE_FEEDS = frozenset("""
    suspend_d cyq_perf bak_daily stk_account index_dailybasic margin margin_detail moneyflow
    slb_len_mm slb_sec slb_sec_detail kpl_list limit_list_d limit_list limit_step hsgt_top10 fund_share
    fund_nav
""".split())


def gaps_from_audit(data):
    """Use real holes and review samples. Never mutate the original archive."""
    result = {}
    for name in LEGACY:
        entry = data.get(name, {})
        holes = set(entry.get("missing_dates", []))
        review = set(entry.get("review_dates", []))
        if name in {"margin", "news", "hsgt_top10"}:
            for group in entry.get("groups", {}).values():
                holes.update(group.get("missing_dates", []))
                # An auxiliary market cannot invalidate all complete historical
                # SSE/SZSE dates before its own first reported observation.
                first = group.get("first") if name == "margin" and group.get("policy") == "market_review" else None
                review.update(d for d in group.get("review_dates", []) if not first or d >= first)
        counts = entry.get("day_counts", {})
        if name == "moneyflow":
            baseline = data.get("daily", {}).get("day_counts", {})
            holes.update(d for d, n in counts.items() if n < 0.9 * baseline.get(d, 0))
        if name == "margin_detail":
            days = sorted(counts)
            for i, d in enumerate(days[1:], 1):
                neighbors = [counts[days[i-1]]]
                if i+1 < len(days):
                    neighbors.append(counts[days[i+1]])
                if counts[d] < 0.9*min(neighbors):
                    holes.add(d)
        result[name] = sorted(holes, reverse=True) + sorted(review-holes, reverse=True)
    return result


def legacy_audit():
    import json
    from .auction import BASE
    path = BASE / ".runtime/relay_control/legacy_coverage.json"
    if not path.exists():
        return {}
    return json.loads(path.read_text())["apis"]


SCOPED = {"idx_mins", "cb_mins", "index_daily", "index_weight"}
SEEDS = {"slb_len_mm": "20230601", "slb_sec": "20230601", "slb_sec_detail": "20230601",
         "limit_list": "20210506", "stk_account": "20180831", "suspend": "20190603"}
PREFERRED = ("shibor", "margin", "moneyflow", "limit_step", "index_basic", "slb_sec", "index_daily", "fund_share",
             "idx_mins", "cb_mins", "index_weight", "fund_nav")
DAY = timedelta(days=1)


def meta(name):
    title, key, required = RULES[name]
    params = set().union(*(args for _, args in variants(name)))
    if name == "index_member":
        params.add("index_code")
    if name in RANGE_FEEDS:
        params.update(("start_date", "end_date"))
    if name in SCOPED or name in {"shibor", "news", "major_news"}:
        params.update(("start_date", "end_date"))
        if name in SCOPED:
            params.add("index_code" if name == "index_weight" else "ts_code")
        if name in {"cb_mins", "idx_mins"}:
            params.add("freq")
        if name == "news":
            params.add("src")
    elif key:
        params.add(key)
    return dict(title=title, tier="历史扩展", mode="snapshot" if not key else "replay",
                params={k: k for k in sorted(params)},
                columns={k: k for k in ([key] if key else []) + required.split()},
                key=[key] if key else [], rpm=5, page=1000,
                note="独立保存原始字段和单位，按实际分组及日期核实范围。")


def variants(name):
    if name == "index_basic":
        return [(v, {"market": v}) for v in ("SSE", "SZSE", "CSI", "CICC", "SW", "MSCI", "OTH")]
    if name == "hs_const":
        return [(k + "-" + v, dict(hs_type=k, is_new=v)) for k, v in product(("SH", "SZ"), "YN")]
    if name == "index_member":
        return [(v, dict(is_new=v)) for v in "YN"]
    if name == "limit_list_ths":
        return [(v, dict(limit_type=v)) for v in ("涨停池", "连扳池", "冲刺涨停", "炸板池", "跌停池")]
    if name in {"stk_week_month_adj", "stk_weekly_monthly"}:
        return [(v, dict(freq=v)) for v in ("week", "month")]
    if name in {"dc_hot", "ths_hot"}:
        markets = ("A股市场", "ETF基金", "港股市场", "美股市场") if name == "dc_hot" else (
            "热股", "ETF", "可转债", "行业板块", "概念板块", "期货", "港股", "热基", "美股")
        rankings = ("人气榜", "飙升榜") if name == "dc_hot" else ("",)
        return [("-".join(filter(None, (m, r, v))), dict(market=m, is_new=v, **({"hot_type": r} if r else {})))
                for m, r, v in product(markets, rankings, "YN")]
    return [("", {})]


def period_ends(opened, cutoff, monthly):
    # A mid-week or mid-month cutoff is not a completed period.
    result, known = [], set()
    for day in opened:
        d = datetime.strptime(day, "%Y%m%d").date()
        key = day[:6] if monthly else d.isocalendar()[:2]
        boundary = (d.replace(day=1) + timedelta(days=32)).replace(day=1)-DAY if monthly else d + DAY*(4-d.weekday())
        if boundary <= cutoff and key not in known:
            result.append(day)
            known.add(key)
    return result


def instruments(db, root, name, cache):
    is_cb = name == "cb_mins"
    key = "cb" if is_cb else "index"
    if key in cache:
        return cache[key]
    rows = {}
    if not is_cb and (root.parent / "db_cn_index.db").exists():
        with closing(connect_readonly(root.parent / "db_cn_index.db")) as con:
            rows.update({code: (d or "20150101", "99991231") for code, d in
                         con.execute("SELECT ts_code,list_date FROM tbl_cn_index_basic") if code})
    source = "cb_basic" if is_cb else "index_basic"
    for variant, day in db.execute("SELECT variant, max(day) FROM heads WHERE api=? GROUP BY variant", (source,)):
        for r in read(source, day, variant, root=root).itertuples(index=False):
            code = str(r.ts_code)
            lo = str(getattr(r, "list_date", ""))
            hi = str(getattr(r, "delist_date", ""))
            if not re.fullmatch(r"[A-Za-z0-9_-]+\.[A-Za-z]+", code):
                continue
            if is_cb and not re.fullmatch(r"\d{8}", lo):
                continue
            rows[code] = (lo if re.fullmatch(r"\d{8}", lo) else "20150101",
                          hi if re.fullmatch(r"\d{8}", hi) else "99991231")
    cache[key] = rows
    return rows


def scoped_request(db, root, name, days, states, cache):
    from .supplement import Request
    from .local_coverage import index_coverage
    codes = instruments(db, root, name, cache)
    existing = index_coverage(root, name)
    priority = ("000001.SH", "000300.SH", "000905.SH", "000852.SH", "399001.SZ", "399006.SZ")
    last = {}
    for (day, code), (state, at) in states.items():
        last[code] = max(at, last.get(code, ""))
    def rank(code):
        return (last.get(code, ""), codes[code][1] < days[0],
                priority.index(code) if code in priority else len(priority), code)
    # Alternate breadth with the next earlier window of an already visited code.
    ordered = sorted(codes, key=rank)
    from .scope_progress import earlier_turn
    if last and earlier_turn(db, name, days, True):
        ordered.sort(key=lambda c: c not in last)
    for code in ordered:
        start, end = codes[code]
        if end < days[-1] or start > days[0]:
            continue
        window = []
        minutes = name in ("idx_mins", "cb_mins")
        size = 4 if minutes else (20 if name == "index_weight" else 180)
        original = existing.get(code, ())
        sequence = reversed(days) if cache.get("oldest") else days
        for day in sequence:
            if not start <= day <= end or (day, code) in states or day in original:
                if window:
                    break
                continue
            if window and day[:4] != window[0][:4]:
                break
            window.append(day)
            if len(window) >= size:
                break
        if not window:
            continue
        window.sort(reverse=True)
        hi, lo = window[0], window[-1]
        if minutes:
            iso = lambda d: datetime.strptime(d, "%Y%m%d").date().isoformat()
            params = dict(ts_code=code, freq="1min", start_date=iso(lo)+" 00:00:00",
                          end_date=iso(hi)+" 23:59:59")
        else:
            params = {"index_code" if name == "index_weight" else "ts_code": code,
                      "start_date": lo, "end_date": hi}
        return Request(Job(name, hi, params, code, optional=True), RULES[name][1],
                       tuple(window), "symbol_date" if minutes else "date_range")
    return None


def industry_groups(db, root, day, states):
    """Rotate current and former members using verified SW classifications."""
    codes = {}
    for level in ("L1", "L2", "L3"):
        latest = db.execute(
            "SELECT max(day) FROM heads WHERE api='index_classify' AND variant=? AND day<=?",
            (level, day),
        ).fetchone()[0]
        if not latest:
            continue
        frame = read("index_classify", latest, level, root=root)
        for item in frame.itertuples(index=False):
            code = str(item.index_code)
            if str(item.level) == level and re.fullmatch(r"[0-9]{6}\.SI", code):
                codes.setdefault(code, level)
    last = {}
    for (_, label), (_, at) in states.items():
        last[label] = max(at, last.get(label, ""))
    groups = [(code + "-" + flag, dict(index_code=code, is_new=flag))
              for code in sorted(codes, key=lambda c: (codes[c], c)) for flag in "YN"]
    # Today's first job must not keep resetting to the same code at midnight.
    return sorted(groups, key=lambda pair: last.get(pair[0], ""))


def pick(db, root, name, dates, states, cache):
    from .supplement import Request
    key = RULES[name][1]
    if name in SCOPED:
        return scoped_request(db, root, name, dates, states, cache)
    groups = variants(name)
    if name == "index_member":
        groups = industry_groups(db, root, dates[0], states)
    if name in {"dc_hot", "ths_hot"}:
        groups = [(label, args) for label, args in groups if label not in cache.get("hot_hold", ())]
        if not groups:
            return None
    if name == "news":
        groups = [(v, dict(src=v)) for v in sorted(cache["audit"][name]["groups"])]
    if name in SEEDS and not cache.get("oldest"):
        # Grow out in both directions from a known historic observation.
        from bisect import bisect_left
        asc = dates[::-1]
        i = bisect_left(asc, SEEDS[name])
        dates = [d for j in range(max(i, len(asc)-i)) for p in (i+j, i-j-1)
                 if 0 <= p < len(asc) for d in (asc[p],)]
    for i, day in enumerate(dates):
        for label, static in groups:
            if (day, label) in states:
                continue
            if name == "news":
                group = cache["audit"][name]["groups"][label]
                if day not in group["review_dates"] and day not in group["missing_dates"]:
                    continue
            params = dict(static)
            kind = "daily_date" if key else "snapshot"
            window = [day]
            if name == "shibor":
                for older in dates[i+1:i+91]:
                    if older >= window[-1] or older[:4] != day[:4] or (older, label) in states:
                        break
                    window.append(older)
                params.update(start_date=window[-1], end_date=day)
                kind = "date_range"
            elif name in {"news", "major_news"}:
                iso = datetime.strptime(day, "%Y%m%d").date().isoformat()
                params.update(start_date=iso+" 00:00:00", end_date=iso+" 23:59:59")
            elif key:
                params[key] = day
            return Request(Job(name, day, params, label, optional=True), key, tuple(window), kind)
    return None


def retry_legacy_schema(name, previous, clock):
    # Only legacy, unclassified failures. The pinned projection records a
    # specific error on a second failure, so it cannot enter this path again.
    return (name in PINNED_REPLAY and previous is not None
            and previous[0] == "schema" and clock - datetime.fromisoformat(previous[1]) >= DAY)


def retry_empty(day, previous, clock):
    # A late publication can replace a recent empty observation only once.
    if not previous or previous[0] != "no_event":
        return False
    first_check = datetime.fromisoformat(previous[1])
    business_day = datetime.strptime(day, "%Y%m%d").date()
    return (first_check.date() <= business_day + 2 * DAY
            and 3 <= (clock.date() - business_day).days <= 7)


def margin_review(db, root, clock):
    """Keep a late venue visible even if another exchange already published."""
    cutoff = clock.date() - DAY * int((clock.hour, clock.minute) < (21, 30))
    missing, due = {}, []
    for day, event_id in db.execute(
        "SELECT day,event_id FROM heads WHERE api='margin' AND variant='' AND day BETWEEN ? AND ? "
        "ORDER BY day DESC", (ymd(cutoff - 7 * DAY), ymd(cutoff))
    ):
        frame = read("margin", day, root=root)
        venues = {"SSE", "SZSE"} - set(frame.exchange_id)
        if not venues:
            continue
        missing[day] = sorted(venues)
        last_id, checked = db.execute(
            "SELECT id,checked_at FROM events WHERE api='margin' AND variant='' AND day=? "
            "ORDER BY id DESC LIMIT 1", (day,)
        ).fetchone()
        # One retry once the third evening has passed. A later failure
        # remains visible, and does not trigger an unbounded retry loop.
        release = datetime.strptime(day, "%Y%m%d").replace(hour=21, minute=30, tzinfo=CST) + 3 * DAY
        if last_id == event_id and datetime.fromisoformat(checked) < release <= clock:
            due.append(day)
    return missing, due


def candidates(db, root, clock, *, names=None, bound=None):
    today = clock.date()
    cutoff = today - DAY * int((clock.hour, clock.minute) < (21, 30))
    sessions, gaps = calendar(root.parent / "db_cn_basic.db", START, cutoff)
    if gaps or not sessions:
        raise RelayError("calendar_gap")
    opened = sorted(sessions, reverse=True)
    natural = [ymd(cutoff - DAY*i) for i in range((cutoff-START).days+1)]
    periods = {m: period_ends(opened, cutoff, m) for m in (True, False)}
    needs_legacy = names is None or not set(names).isdisjoint(LEGACY)
    cache, jobs, statuses = {"audit": legacy_audit() if needs_legacy else {}}, [], {}
    repairs = gaps_from_audit(cache["audit"])
    for name, (_, key, _) in RULES.items():
        if name in LOCAL_BARS or (names is not None and name not in names):
            continue
        states = {}
        for day, variant, state, at in db.execute(
            "SELECT day,variant,state,checked_at FROM events WHERE api=? ORDER BY id", (name,)
        ):
            if not variant.startswith(("extra-", "manual-")):
                states[day, variant] = state, at
        for day, variant in db.execute("SELECT day,variant FROM heads WHERE api=?", (name,)):
            if (day, variant) in states:
                states[day, variant] = "ok", states[day, variant][1]
        at, state = max(((a, s) for s, a in states.values()), default=("", ""))
        statuses[name] = {"published": sum(s == "ok" for s, _ in states.values()),
                          "no_event": sum(s == "no_event" for s, _ in states.values()),
                          "errors": sum(s not in {"ok","no_event"} for s, _ in states.values())}
        # The old, all-industry page overlap does not invalidate a new,
        # individual index scope. Keep the original failure in the audit.
        old_overlap = name == "index_member" and state == "page_overlap" and any(
            label in {"Y", "N"} and record == (state, at) for (_, label), record in states.items()
        )
        # A verified blank range remains pending review, without freezing
        # the remaining dates. A missing ticker blocks only its ranking group.
        isolated = ((name in {"limit_list_ths", "limit_list"} and state == "empty")
                    or (name == "suspend" and state == "review_scope"))
        if name in {"dc_hot", "ths_hot"}:
            cache["hot_hold"] = {label for (_, label), (s, stamp) in states.items()
                                 if label and s == "missing_code" and clock - datetime.fromisoformat(stamp) < DAY}
            if cache["hot_hold"]:
                statuses[name]["held_variants"] = sorted(cache["hot_hold"])
                isolated = state == "missing_code"
        if at and not old_overlap and not isolated and state not in {"ok", "no_event", "transient", "deferred"} and (
                clock-datetime.fromisoformat(at) < DAY):
            statuses[name]["blocked"] = state
            continue
        states = {k: (s, a) for k, (s, a) in states.items()
                  if s not in {"transient", "deferred", "rate", "budget", "state", "dependency"}
                  or clock - datetime.fromisoformat(a) < timedelta(minutes=30)}
        states = {k: value for k, value in states.items() if not retry_empty(k[0], value, clock)
                  and not retry_legacy_schema(name, value, clock)}
        if name in LEGACY:
            dates = [d for d in repairs[name] if natural[-1] <= d <= natural[0]]
            if name == "margin":
                missing, due = margin_review(db, root, clock)
                statuses[name]["recent_missing_venues"] = missing
                dates = due + [d for d in dates if d not in due]
                for day in due:
                    states.pop((day, ""), None)
            statuses[name]["review_dates"] = len(dates)
            if not dates:
                continue
        elif not key:
            dates = [ymd(today)]
        elif name in ("index_weekly", "weekly", "index_monthly", "monthly"):
            dates = periods[name.endswith("monthly")]
        elif name in ("stk_account", "fund_nav", "shibor", "index_weight", "dc_hot", "ths_hot"):
            dates = natural
        else:
            dates = opened
        if bound:
            from .history_bounds import oldest_windows, prioritize
            cache["oldest"] = True
            if name == "shibor":
                dates = oldest_windows(dates, 91)
            elif name in LEGACY:
                # A local observation earlier than the relay always wins.
                first = cache["audit"].get(name, {}).get("first")
                floor = min(bound.get("floor", ""), first or "")
                dates = sorted(d for d in dates if d >= floor)
                if bound.get("candidate") in dates:
                    dates.remove(bound["candidate"])
                    dates.insert(0, bound["candidate"])
                if not dates:
                    continue
            elif name not in SCOPED:
                dates = prioritize(dates, bound)
        req = pick(db, root, name, dates, states, cache)
        if req is not None:
            rank = PREFERRED.index(name) if name in PREFERRED else len(PREFERRED)
            jobs.append(((at, rank, name), req))
    return [r for _, r in sorted(jobs, key=lambda x: x[0])], statuses


def execute(store, client, req):
    from .supplement import collect, publish
    job = req.job
    if req.kind == "snapshot" and job.day != ymd(datetime.now(CST).date()):
        raise RelayError("deferred")
    contract = meta(job.name)
    wire = req
    if (job.name == "index_daily" and job.variant and req.kind == "date_range"
            and job.params.get("ts_code") == job.variant and req.dates
            and job.params.get("start_date") == min(req.dates)
            and job.params.get("end_date") == max(req.dates)):
        # Some indices trade on non-SSE dates. Accept actual observations
        # inside this exact wire interval, never synthesize closed-day events.
        from .financial_history import dates
        wire = replace(req, dates=tuple(dates(min(req.dates), max(req.dates))))
    try:
        fields, buckets, count = collect(client, wire, contract)
    except RelayError as exc:
        if exc.kind != "duplicate" or job.name != "suspend" or req.dates != (job.day,):
            raise
        from .verified_snapshots import retry_suspend
        return retry_suspend(store, client, job, contract)
    if wire is not req and buckets.keys() - set(req.dates):
        from .local_coverage import index_coverage
        covered = index_coverage(store.root, job.name).get(job.variant, ())
        extra = {d for d in buckets if d not in req.dates and d not in covered
                 and not store.published(replace(job, day=d))}
        req = replace(req, dates=tuple(sorted(set(req.dates) | extra, reverse=True)))
    if buckets:
        if not set(contract["columns"]) <= set(fields):
            raise RelayError("fields")
        if job.name == "margin":
            rows = buckets[job.day]
            venues = {row[fields.index("exchange_id")] for row in rows}
            if len(venues) != len(rows) or not all(venues):
                raise RelayError("duplicate_key")
            if store.published(job):
                previous = read("margin", job.day, root=store.root)
                if not set(previous.exchange_id) <= venues or not set(previous.columns) <= set(fields):
                    raise RelayError("shrink")
        for col in ("index_code", "hs_type", "is_new", "market", "limit_type"):
            if col not in job.params or col not in fields:
                continue
            if any(str(r[fields.index(col)]) != job.params[col] for rows in buckets.values() for r in rows):
                raise RelayError("scope_" + col)
        if job.name in {"index_weight", "index_daily", "index_basic", "weekly", "monthly",
                        "index_weekly", "index_monthly", "bak_daily", "fund_share", "margin_detail",
                        "moneyflow", "cyq_perf"}:
            key = "con_code" if job.name == "index_weight" else "ts_code"
            for rows in buckets.values():
                if len({row[fields.index(key)] for row in rows}) != len(rows):
                    raise RelayError("duplicate_key")
    client.check()
    if req.kind == "snapshot" and job.day != ymd(datetime.now(CST).date()):
        raise RelayError("deferred")
    return publish(store, req, fields, buckets, count)

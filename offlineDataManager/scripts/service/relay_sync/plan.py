"""Date rules for the daily service. No inference of exchange sessions from weekdays."""

from __future__ import annotations
from datetime import date, datetime, timedelta
from contextlib import closing
import json, sqlite3
from pathlib import Path
from .store import Job
from .transport import LOCAL_BARS
from . import expanded as ex

CATALOG_FILE = Path(__file__).with_name("catalog.json")


def catalog():
    data = json.loads(CATALOG_FILE.read_text())
    if len(data) != 256:
        raise ValueError("incomplete catalog")
    data["stock_basic"] = {
        "title": "退市股票",
        "rpm": 10,
        "page": 1000,
        "mode": "snapshot",
        "tier": "扩覆盖",
    }
    return data


ADDITIONS = """stock_basic etf_limit margin_secs cb_daily repo_daily stk_premarket
    fx_midrate hm_detail limit_cpt_list ths_daily ci_daily daily_info sz_daily_info
    moneyflow_cnt_ths moneyflow_dc moneyflow_ind_dc moneyflow_ind_ths moneyflow_mkt_dc
    moneyflow_ths cb_basic hm_list aichain_ind""".split()
FIELDS = {
    # The default payload omits the time window, making separate trades look identical.
    "stk_holdertrade": (
        "ts_code,ann_date,holder_name,holder_type,in_de,change_vol,change_ratio,"
        "after_share,after_ratio,avg_price,total_share,begin_date,close_date"
    ),
    "anns_d": "ann_date,ts_code,name,title,url,rec_time",
    "disclosure_date": "ts_code,ann_date,end_date,pre_date,actual_date,modify_date",
    "etf_share_size": "trade_date,ts_code,etf_name,total_share,total_size,exchange,nav,close",
    "stock_basic": "ts_code,name,market,exchange,list_status,list_date,delist_date",
}
EVENTS = set(
    "fund_portfolio income_vip balancesheet_vip cashflow_vip fina_indicator_vip dividend anns_d disclosure_date".split()
)
MONTHS = set("cn_m cn_cpi cn_ppi cn_pmi sf_month".split())
SNAP = set(
    "bse_mapping namechange etf_basic etf_index index_classify index_member_all stock_basic shibor_lpr cb_basic hm_list aichain_ind".split()
)
MONTHS.update(ex.MONTHLY)
SNAP.update(ex.SNAPSHOTS)
EVENTS.update(ex.ANNOUNCED, ex.NATURAL)
SPECIAL = set(ex.SESSIONS) | {"dc_index", "yc_cb", "stk_auction_tick"}


def ymd(d):
    return d.strftime("%Y%m%d")


def calendar(path, start, end):
    if start > end:
        return set(), []
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        table = dict(
            db.execute(
                """SELECT cal_date,is_open FROM tbl_cn_tradecal
                WHERE exchange='SSE' AND cal_date BETWEEN ? AND ?""",
                (ymd(start), ymd(end)),
            )
        )
    dates = [ymd(start + timedelta(days=i)) for i in range((end - start).days + 1)]
    return {d for d in dates if table.get(d) == 1}, [d for d in dates if table.get(d) not in (0, 1)]


def default_names(meta):
    return list(
        dict.fromkeys(
            [n for n, v in meta.items() if v["tier"] == "首批"] + ADDITIONS + list(ex.CONTRACTS)
        )
    )


def month_shift(d, diff):
    n = d.year * 12 + d.month - 1 + diff
    return date(n // 12, n % 12 + 1, 1)


def dated_jobs(name, day, tick_codes):
    daystr = ymd(day)

    def job(p, tag="", optional=False):
        return Job(name, daystr, p, tag, FIELDS.get(name, ""), optional)

    if name in ex.NATURAL:
        if name == "new_share":
            yield job(dict(start_date=daystr, end_date=daystr), optional=True)
        else:
            key = "trade_date" if name == "stk_surv" else ex.NATURAL[name].split()[0]
            yield job({key: daystr}, optional=True)
    elif name == "stock_hsgt":
        for channel in ("HK_SZ", "HK_SH", "SZ_HK", "SH_HK"):
            yield job(dict(trade_date=daystr, type=channel), channel)
    elif name == "hk_basic":
        yield job(dict(list_status="L"), "L")
    elif name == "ci_index_member":
        yield job(dict(is_new="Y"), "Y")
    elif name in ex.SESSIONS:
        yield job(dict(trade_date=daystr), optional=name in ex.SPARSE)
    elif name == "stock_company":
        for exchange in ("SSE", "SZSE", "BSE"):
            yield job(dict(exchange=exchange), exchange)
    elif name == "fund_basic":
        for market in ("E", "O"):
            yield job(dict(market=market), market)
    elif name in EVENTS:
        yield job({"ann_date": daystr}, optional=True)
        if name == "dividend":
            yield job({"imp_ann_date": daystr}, "implementation", True)
    elif name == "stk_auction_tick":
        for symbol in tick_codes:
            yield job(
                dict(ts_code=symbol, start_date=f"{day} 09:15:00", end_date=f"{day} 09:30:00"), symbol
            )
    elif name == "dc_index":
        for typ in ("概念板块", "行业板块", "地域板块"):
            yield job(dict(trade_date=daystr, idx_type=typ), typ)
    elif name == "yc_cb":
        for typ in ("0", "1"):
            yield job(dict(trade_date=daystr, ts_code="1001.CB", curve_type=typ), typ)
    elif name == "index_classify":
        for level in ("L1", "L2", "L3"):
            yield job(dict(src="SW2021", level=level), level)
    elif name == "index_member_all":
        for flag in ("Y", "N"):
            yield job(dict(is_new=flag), flag)
    elif name == "stock_basic":
        yield job(dict(list_status="D"), "D")
    elif name == "etf_basic":
        for flag in ("L", "D", "P"):
            yield job(dict(list_status=flag), flag, flag != "L")
    elif name in SNAP:
        yield job({})
    else:
        yield job({"trade_date": daystr}, optional=name in ("hm_detail", "limit_cpt_list"))


def plan(meta, names, today, cutoff, start, calendar_path, tick_codes):
    """cutoff is the last finished session date, today is the observation date."""
    sessions, missing = calendar(calendar_path, start, cutoff)
    horizon = today if cutoff >= today - timedelta(days=1) else cutoff
    jobs = []
    for n in names:
        if n in LOCAL_BARS:
            continue
        if n in SNAP:
            # Current lists have no historical as-of parameter.
            jobs.extend(dated_jobs(n, today, tick_codes))
        elif n in MONTHS or n == "cn_schedule":
            m = month_shift(start, -2 if n != "cn_schedule" else 0)
            last = month_shift(horizon, -1 if n != "cn_schedule" else 0)
            while m <= last:
                key = m.strftime("%Y%m")
                param = "month" if n in ex.MONTHLY else "m"
                jobs.append(Job(n, key, {param: key}, optional=m == last and n != "cn_schedule"))
                m = month_shift(m, 1)
        elif n == "cn_gdp":
            q = month_shift(start, -((start.month - 1) % 3) - 6)
            while month_shift(q, 3) <= horizon:
                key = f"{q.year}Q{(q.month-1)//3+1}"
                jobs.append(Job(n, key, {"q": key}, optional=month_shift(q, 6) > horizon))
                q = month_shift(q, 3)
        elif (
            n in EVENTS
            or n in SPECIAL
            or (n in default_names(meta) and meta[n]["mode"] == "trade_date")
        ):
            for i in range((cutoff - start).days + 1):
                ds = start + timedelta(days=i)
                if n not in EVENTS and ymd(ds) not in sessions:
                    continue
                if (n == "etf_share_size" or n in ex.LAGGED) and ds >= today:
                    continue
                jobs.extend(dated_jobs(n, ds, tick_codes))
        else:
            raise ValueError("no reviewed schedule for " + n)
    return jobs, missing

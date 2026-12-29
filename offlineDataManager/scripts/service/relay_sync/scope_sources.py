"""Resolve request scopes only from published reference data and the local stock master."""
from __future__ import annotations

from pathlib import Path
import re

from .monitor import read_db
from .store import read

# name -> published source, value used as the partition variant
FINANCIAL = {"income", "balancesheet", "cashflow", "express", "forecast", "fina_indicator", "fina_audit", "fina_mainbz"}
OVERSEAS = {market + "_" + name for market in ("hk", "us")
            for name in ("income", "balancesheet", "cashflow", "fina_indicator")}
ADJUSTED_OVERSEAS = {
    f"{market}_{series}_{direction}"
    for market in ("hk", "us")
    for series in ("adjfactor", "daily_adj")
    for direction in ("forward", "backward")
}
# These are sparse ex-date events, unlike the adjusted daily price series.
ADJUSTMENT_EVENTS = frozenset(n for n in ADJUSTED_OVERSEAS if "_adjfactor_" in n)
# Official index list https://tushare.pro/document/2?doc_id=468
NANHUA = """NHAI.NH NHCI.NH NHECI.NH NHFI.NH NHII.NH NHMI.NH NHNFI.NH NHPMI.NH A.NH AG.NH
AL.NH AP.NH AU.NH BB.NH BU.NH C.NH CF.NH CS.NH CU.NH CY.NH
ER.NH FB.NH FG.NH FU.NH HC.NH I.NH J.NH JD.NH JM.NH JR.NH
L.NH LR.NH M.NH ME.NH NI.NH P.NH PB.NH PP.NH RB.NH RM.NH
RO.NH RS.NH RU.NH SC.NH SF.NH SM.NH SN.NH SP.NH SR.NH TA.NH
TC.NH V.NH WR.NH WS.NH Y.NH ZN.NH""".split()
SOURCES = {
    "fut_index_daily": ("nanhua", "ts_code"),
    **{n: ("local_stock", "ts_code") for n in FINANCIAL},
    **{n: (n[:2] + "_basic", "ts_code") for n in OVERSEAS | ADJUSTED_OVERSEAS},
    "aichain_data": ("aichain_ind", "ts_code"),
    "factor_value": ("factor_list", "factor_name"),
    "cyq_chips": ("local_stock", "ts_code"),
    "margin_coll": ("local_stock", "ts_code"),
    "stk_rewards": ("local_stock", "ts_code"),
    "top10_cb_holders": ("cb_basic", "ts_code"),
    "ft_mins": ("fut_basic", "ts_code"),
    "opt_basic": ("opt_undl", "exchange"),
    "etf_sh_cons": ("etf_basic", "ts_code"),
    "us_etf_daily": ("us_etf_basic", "ts_code"),
    "opt_mins": ("opt_basic", "ts_code"),
    "hk_mins": ("hk_basic", "ts_code"),
    "rt_sw_k": ("sw_daily", "ts_code"),
    "rt_cb_k": ("cb_basic", "ts_code"),
    "rt_hk_k": ("hk_basic", "ts_code"),
    "rt_fut_min": ("fut_daily", "ts_code"),
    "rt_fut_min_daily": ("fut_daily", "ts_code"),
    **{key: ("cb_basic", "ts_code") for key in ("cb_price_chg", "cb_rate", "cb_rating")},
    **{key: ("etf_basic", "ts_code") for key in (
        "rt_etf_k", "rt_etf_min", "rt_etf_min_daily", "rt_etf_sz_iopv")},
}


def live_slot(api, clock, opened, db):
    day = clock.strftime("%Y%m%d")
    # Same-day observations only. Use the common daytime session, never night
    # session approximations or a past observation relabelled as today's.
    minute = clock.hour * 60 + clock.minute
    if not (580 <= minute < 675 or 811 <= minute < 895):
        return False
    if api == "rt_hk_k":
        # Use a day actually opened by the HK market. An unconfirmed day waits.
        if not db.execute("SELECT 1 FROM heads WHERE api='hk_tradecal' AND day=?", (day,)).fetchone():
            return False
        path = Path(db.execute("PRAGMA database_list").fetchone()[2]).parent
        session = read("hk_tradecal", day, root=path)
        return len(session) == 1 and str(session.iloc[0]["is_open"]) == "1"
    if day in opened:
        return True
    # Historical backfill stops at yesterday before the evening cut-off.
    # The live-session decision needs today's independently published calendar.
    path = db.execute("PRAGMA database_list").fetchone()[2]
    basic = Path(path).parent.parent / "db_cn_basic.db"
    if not path or not basic.is_file():
        return False
    with read_db(basic) as cal:
        return bool(cal.execute(
            "SELECT 1 FROM tbl_cn_tradecal WHERE exchange='SSE' AND cal_date=? AND is_open=1",
            (day,),
        ).fetchone())


def _day(value, default):
    v = str(value).replace("-", "")[:8]
    return v if re.fullmatch(r"[12]\d{7}", v) else default


def universe(db, root, source):
    if source == "local_stock":
        with read_db(root.parent / "db_cn_basic.db") as stocks:
            rows = stocks.execute("SELECT ts_code,list_date FROM tbl_cn_basic").fetchall()
        current = [{"ts_code": code, "list_date": start} for code, start in rows]
        delisted = db.execute("SELECT max(day) FROM heads WHERE api='stock_basic' AND variant='D'").fetchone()[0]
        if delisted:
            current.extend(read("stock_basic", delisted, "D", root=root).to_dict("records"))
        return current
    versions = db.execute(
        "SELECT variant,max(day) FROM heads WHERE api=? AND variant NOT LIKE 'manual-%' "
        "AND variant NOT LIKE 'extra-%' GROUP BY variant", (source,)
    ).fetchall()
    result = []
    if source == "us_basic":
        # A verified code projection is for planning only, never a replacement
        # for the issuer master. Prefer the raw class when available as of then.
        day = db.execute("SELECT max(day) FROM heads WHERE api='us_basic_scope' "
                         "AND variant='EQ'").fetchone()[0]
        if day and day > dict(versions).get("EQ", ""):
            result.extend(read("us_basic_scope", day, "EQ", root=root).to_dict("records"))
    for variant, day in versions:
        result.extend(read(source, day, variant, root=root).to_dict("records"))
    return result


def scopes(name, db, cache, today):
    source, field = SOURCES[name]
    if source == "nanhua":
        return [(code, "20150101", "99991231") for code in NANHUA]
    if source not in cache:
        path = db.execute("PRAGMA database_list").fetchone()[2]
        if not path:
            return []
        root = Path(path).parent
        if source == "local_stock" and not (root.parent / "db_cn_basic.db").is_file():
            return []
        cache[source] = universe(db, root, source)
    if name == "etf_sh_cons" and "fund_basic_E" not in cache:
        # The ETF master omits delisting dates. Bound historical queries with
        # the exchange fund master, retaining codes with unknown end dates.
        day = db.execute("SELECT max(day) FROM heads WHERE api='fund_basic' AND variant='E'").fetchone()[0]
        root = Path(db.execute("PRAGMA database_list").fetchone()[2]).parent
        cache["fund_basic_E"] = {
            row.ts_code: _day(row.delist_date, "99991231")
            for row in read("fund_basic", day, "E", root=root).itertuples(index=False)
            if getattr(row, "status", None) == "D" and hasattr(row, "delist_date")
        } if day else {}
    rows = {}
    for r in cache[source]:
        # A commodity option's opt_code can include a contract month.
        # opt_undl identifies products, so use its distinct exchanges instead.
        code = r.get(field)
        if not isinstance(code, str) or not code.strip() or len(code) > 120:
            continue
        if name == "opt_basic" and not re.fullmatch(r"[A-Z]{2,8}", code):
            continue
        if name == "etf_sh_cons" and not code.endswith(".SH"):
            continue
        if name == "rt_etf_sz_iopv" and not code.endswith(".SZ"):
            continue
        if name in ("rt_fut_min", "rt_fut_min_daily") and not re.search(r"\d", code):
            continue
        start = _day(r.get("list_date", r.get("start_date", r.get("value_date"))), "20150101")
        end = _day(r.get("delist_date", r.get("maturity_date")), "99991231")
        if name == "us_etf_daily":
            # Never backfill before a verified listing or past a delisting.
            if r.get("list_status") not in ("L", "D") or not _day(r.get("list_date"), ""):
                continue
            if r.get("list_status") == "D" and end == "99991231":
                continue
            if end < start:
                continue
        if name == "etf_sh_cons":
            start = _day(r.get("list_date"), _day(r.get("setup_date"), start))
            if r.get("list_status") == "D":
                end = cache["fund_basic_E"].get(code, end)
        if name.startswith("rt_") and (r.get("list_status", "L") != "L" or not start <= today <= end):
            continue
        if source == "us_basic" and code in rows:
            _, lo, hi = rows[code]
            start, end = min(start, lo), max(end, hi)
        rows[code] = (code, start, end)
    if name == "etf_sh_cons":
        listed = {r.get("ts_code") for r in cache[source] if r.get("list_status") == "L"}
        return sorted(rows.values(), key=lambda row: (row[0] not in listed, row[2] < today, row[0]))
    return sorted(rows.values(), key=lambda row: (row[2] < today, row[0]))

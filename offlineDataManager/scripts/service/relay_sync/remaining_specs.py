"""Explicit date, scope and snapshot contracts for supplemental feeds."""
from dataclasses import dataclass
from .plan import catalog, default_names
from .scope_sources import ADJUSTED_OVERSEAS, FINANCIAL, OVERSEAS, SOURCES


@dataclass(frozen=True)
class Spec:
    name: str
    kind: str
    date_key: str
    calendar: str
    params: dict
    scope: str
    reason: str


# For variant feeds each value is its own independently versioned partition.
VARIANTS = {
    "libor": ("curr_type", "USD EUR JPY GBP CHF".split()),
    "fut_basic": ("exchange", "CFFEX DCE CZCE SHFE INE GFEX".split()),
    "fut_trade_cal": ("exchange", "CFFEX DCE CZCE SHFE INE".split()),
    "ci_index_weight_d": ("index_type", ["l1", "l2", "l3"]),
    "fut_weekly_monthly": ("freq", ["week", "month"]),
    "fina_mainbz_vip": ("type", ["P", "D", "I", "S"]),
    "us_basic": ("classify", ["EQ", "ADR", "GDR", "PF"]),
    "us_etf_basic": ("list_status", ["L", "D", "P"]),
}
def rule(api, meta):
    def make(kind, key, params, cal="natural", note="按返回日期逐分区校验，空响应另记。"):
        scope = SOURCES[api][0] if api in SOURCES else VARIANTS[api][0] if api in VARIANTS else "default"
        return Spec(meta["title"], kind, key, cal, params, scope, note)

    if api.startswith("rt_"):
        query = {"ts_code": "{code}"}
        if "freq" in meta["params"]:
            query["freq"] = "1MIN"
        return make("realtime_no_history", "", query, "snapshot", "仅按当天实采时间及证券记快照，不回放。")
    if api == "us_etf_daily":
        return make("date_range", "trade_date",
                    dict(ts_code="{code}", start_date="{day}", end_date="{day}"), "other",
                    "按美股ETF清单及上市区间逐代码获取。未指定代码的响应混有普通股，禁止用于ETF回测。")
    if api in ADJUSTED_OVERSEAS:
        return make("date_range", "trade_date",
                    dict(ts_code="{code}", start_date="{day}", end_date="{day}"), "other",
                    "按单一证券代码查询。日线按交易日分区，复权因子按除权除息日分区。")
    if api in FINANCIAL or api in OVERSEAS:
        key = "end_date" if api in OVERSEAS or api == "fina_mainbz" else "ann_date"
        return make("date_range", key, dict(ts_code="{code}", start_date="{day}", end_date="{day}"),
                    note="按公司代码请求，按源公告日期或报告期分区，不能互为替代。")
    if api in {"ft_mins", "opt_mins", "hk_mins"}:
        return make("symbol_date", "trade_time", dict(ts_code="{code}", freq="1min",
                    start_date="{start_date}", end_date="{end_date}"), "other",
                    "需要合约或港股历史清单、独立交易时段及分钟权限。")
    if api in {"cb_price_chg", "cb_rating", "cb_rate"}:
        return make("snapshot", "", dict(ts_code="{code}"), "snapshot",
                    "按转债代码采集完整事件集快照，事件日期与抓取日期分开。")
    if api == "fut_index_daily":
        return make("date_range", "trade_date",
                    dict(ts_code="{code}", start_date="{day}", end_date="{day}"), "other",
                    "按南华指数代码分别查询，交易日分区，空响应仅代表本次区间未返回。")
    if api == "fut_weekly_detail":
        return make("weekly", "week", {"week": "{week}"}, note="按报告周查询并核对周编号。")
    if api == "aichain_data":
        return make("date_range", "obs_date", dict(ts_code="{code}", start_date="{day}", end_date="{day}"))
    if api == "dc_concept_cons":
        return Spec(meta["title"], "daily_date", "trade_date", "SSE",
                    dict(theme_code="{code}", trade_date="{day}"), "dc_concept",
                    "仅按同日已发布的东财题材代码请求。每个题材独立发布，不能代表全市场。")
    if api == "factor_value":
        return make("daily_date", "trade_date", dict(factor_name="{code}", trade_date="{day}"), "SSE")
    if api in ("cyq_chips", "margin_coll"):
        return make("date_range", "trade_date", dict(ts_code="{code}", start_date="{day}", end_date="{day}"), "SSE")
    if api == "stk_nineturn":
        return make("daily_date", "trade_date", dict(freq="daily", trade_date="{iso} 00:00:00"), "SSE")
    if api == "opt_basic":
        return make("snapshot", "", dict(exchange="{code}"), "snapshot",
                    "按交易所查询期权合约清单，保留各交易所的实际采集时间。")
    if api == "etf_sh_cons":
        return make("date_range", "trade_date", dict(ts_code="{code}", start_date="{day}", end_date="{day}"), "SSE")
    if api in {"mkt_idx_bmk", "opt_undl", "us_basic", "fut_basic", "us_etf_basic"}:
        return make("snapshot", "", {}, "snapshot", "仅保留实际采集日快照和版本。")
    if api in {"broker_recommend", "margin_mkt_m", "opt_mkt_m", "sdr_reserves"}:
        return make("monthly", "month", {"month": "{month}"}, note="按完整自然月请求，月末为分区日。")
    if api == "fintech_award":
        return make("annual", "year", {"year": "{year}"}, note="按完整年度请求，年末为分区日。")
    if api == "top10_cb_holders":
        return make("report_period", "end_date", {"ts_code": "{code}", "period": "{day}"},
                    note="按转债代码查询半年报和年报，报告期末不代表公告日期。")
    if api == "stk_rewards":
        return make("report_period", "end_date", {"ts_code": "{code}", "end_date": "{day}"},
                    note="按公司代码和报告期请求，保留公告日与报告期的区别。")
    if api == "pledge_stat":
        return make("report_period", "end_date", {"end_date": "{day}"})
    if api == "npr":
        return make("date_range", "pubtime", {"start_date": "{iso} 00:00:00", "end_date": "{iso} 23:59:59"})
    ranges = {"monetary_policy": "pub_date", "us_job_offers": "ts_date",
              "wz_index": "date", "gz_index": "date", "libor": "date",
              "fut_trade_cal": "cal_date", "hk_tradecal": "cal_date", "us_tradecal": "cal_date"}
    if api in {"fund_aum_amc_kofia", "stk_trend_kofia"}:
        # Multi-day queries produced duplicate rows. Keep offset and
        # duplicate checks intact, but isolate each source date.
        return make("daily_date", "trade_date", {"start_date": "{day}", "end_date": "{day}"})
    if api in ranges or api.endswith("_kofia") or api in (
        "us_bp", "us_hs", "us_rs", "us_ppi", "us_unemployment", "us_pmi", "us_pce"
    ):
        return make("date_range", ranges.get(api, "trade_date"),
                    {"start_date": "{day}", "end_date": "{day}"})
    if api == "cb_share":
        return make("daily_date", "publish_date", {"ann_date": "{day}"})
    if api == "csrc_fund_new":
        return make("daily_date", "report_date", {"report_date": "{day}"})
    if "ann_date" in meta["params"] and "ann_date" in meta["columns"]:
        return make("daily_date", "ann_date", {"ann_date": "{day}"})
    if "period" in meta["params"] and "end_date" in meta["columns"]:
        return make("report_period", "end_date", {"period": "{day}"},
                    note="按报告期末请求，不能用作公告可见时点。")
    if "trade_date" in meta["params"] and "trade_date" in meta["columns"]:
        other = api.startswith(("us_", "hk_", "opt_", "ft_", "fut_", "ccass_", "bc_"))
        return make("daily_date", "trade_date", {"trade_date": "{day}"}, "other" if other else "SSE")
    raise ValueError(f"unclassified API {api}")


_meta = catalog()
APIS = tuple(sorted(set(_meta) - set(default_names(_meta)) - {"etf_mins"}))
SPECS = {name: rule(name, _meta[name]) for name in APIS}

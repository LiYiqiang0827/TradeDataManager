"""Reviewed batch feeds. Only describe the public daily partitions here."""

# Events may have several disclosures/transactions for the same security.
# Never deduplicate by security or turn an empty event date into zero.
ANNOUNCED = {
    "stk_holdernumber": "ts_code end_date holder_num",
    "stk_holdertrade": "ts_code holder_name in_de change_vol",
    "repurchase": "ts_code proc vol",
    "share_float": "ts_code float_date float_share",
    "forecast_vip": "ts_code end_date type",
    "express_vip": "ts_code end_date revenue",
    "top10_holders": "ts_code end_date holder_name hold_amount",
    "top10_floatholders": "ts_code end_date holder_name hold_amount",
    "pledge_detail": "ts_code holder_name pledge_amount",
    "cb_call": "ts_code call_type is_call",
    "cb_issue": "ts_code issue_size",
    "fund_div": "ts_code div_proc",
    "stk_seasoned": "ts_code first_ann_date",
    "idx_anns": "title source url",
}
# Natural-day events are keyed by the source date, not by SSE market hours.
NATURAL = {
    "research_report": "trade_date title inst_csname report_type",
    "hk_daily": "trade_date ts_code open close amount",
    "us_tycr": "date y2 y10 y30",
    "us_trycr": "date y5 y10 y30",
    "us_tbr": "date w4_bd w13_bd",
    "us_tltr": "date ltc cmt",
    "us_trltr": "date ltr_avg",
    "hibor": "date on 3m",
    "shibor_quote": "date bank on_b on_a",
    "st": "pub_date ts_code st_type imp_date",
    "new_share": "ipo_date ts_code sub_code",
    "report_rc": "report_date ts_code report_title org_name",
    "eco_cal": "date country event",
    "stk_surv": "surv_date ts_code fund_visitors",
    "irm_qa_sh": "trade_date ts_code q a pub_time",
    "irm_qa_sz": "trade_date ts_code q a pub_time",
    "fx_daily": "trade_date ts_code bid_close ask_close",
    "index_global": "trade_date ts_code close",
    "vix_index": "trade_date close",
    "fut_mapping": "trade_date ts_code mapping_ts_code",
    "fut_daily": "trade_date ts_code close settle",
    "sge_daily": "trade_date ts_code close",
}
# Allow for overnight sessions and overseas time zones.
LAGGED = {
    "us_tycr",
    "us_trycr",
    "us_tbr",
    "us_tltr",
    "us_trltr",
    "fx_daily",
    "index_global",
    "vix_index",
    "eco_cal",
}
MONTHLY = {
    "fx_reserves": "month ann_date fc_res_usd",
    "gold_reserves": "month ann_date gold_usd gold_oz",
}
SESSIONS = {
    "stock_hsgt": "trade_date ts_code type type_name",
    "etf_auction": "trade_date ts_code vol price amount",
    "stk_alert": "ts_code start_date end_date type",
    "stk_shock": "ts_code reason period",
    "stk_high_shock": "ts_code reason period",
    "tdx_index": "ts_code idx_type idx_count",
    "tdx_daily": "ts_code close open",
    "moneyflow_hsgt": "ggt_ss ggt_sz north_money south_money",
    "ggt_top10": "ts_code rank market_type amount",
    "etf_bs_sh_detail": "ts_code etf_name pre_cash_component",
    "etf_bs_sz_detail": "ts_code etf_name pre_cash_component",
    "margin_mkt_d": "fin_balance sec_balance total_balance",
    "bond_blk": "ts_code price vol amount",
    "bond_blk_detail": "ts_code price vol amount buy_dp sell_dp",
}
SPARSE = {
    "stk_alert",
    "stk_shock",
    "stk_high_shock",
    "ggt_top10",
    "moneyflow_hsgt",
    "bond_blk",
    "bond_blk_detail",
}
SNAPSHOTS = {
    "hk_basic": "ts_code name list_status",
    "ci_index_member": "ts_code l1_code l2_code l3_code is_new",
    "ths_index": "ts_code name count exchange type",
    "fx_obasic": "ts_code name exchange",
    "sge_basic": "ts_code ts_name trade_type",
    "fund_company": "name shortname",
    "factor_list": "factor_name asset_type factor_type",
    "stock_company": "ts_code com_name exchange",
    "fund_basic": "ts_code name market status",
}
CONTRACTS = {**MONTHLY, **ANNOUNCED, **NATURAL, **SESSIONS, **SNAPSHOTS}
# Exact uniqueness only for instruments, indexes and singleton aggregates.
UNIQUE = {
    n: ("ts_code",)
    for n in (
        "hk_daily hk_basic stock_hsgt etf_auction "
        "tdx_index tdx_daily etf_bs_sh_detail etf_bs_sz_detail fx_daily sge_daily "
        "index_global fut_mapping fut_daily ths_index stock_company fund_basic fx_obasic sge_basic"
    ).split()
}
for n in ("us_tycr", "us_trycr", "us_tbr", "us_tltr", "us_trltr", "hibor"):
    UNIQUE[n] = ("date",)
UNIQUE.update(
    shibor_quote=("date", "bank"),
    ggt_top10=("market_type", "rank"),
    margin_mkt_d=("trade_date",),
    moneyflow_hsgt=("trade_date",),
    vix_index=("trade_date",),
)
PAGE = {
    "stock_hsgt": 2000,
    "hk_daily": 5000,
    "hk_basic": 5000,
    "etf_auction": 3000,
    "ths_index": 5000,
    "stock_company": 4500,
    "stk_holdernumber": 3000,
    "stk_holdertrade": 3000,
    "report_rc": 3000,
    "fund_basic": 10000,
}
MINIMUM = {
    "hk_daily": 500,
    "hk_basic": 1000,
    "etf_auction": 300,
    "ci_index_member": 1000,
    "tdx_index": 300,
    "tdx_daily": 300,
    "ths_index": 500,
    "etf_bs_sh_detail": 300,
    "etf_bs_sz_detail": 300,
    "stock_company": 100,
    "fund_basic": 1000,
    "fut_daily": 500,
}

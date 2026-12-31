"""Reviewed single-request sizes for ordered history (2026-12-27).

Each pair is (page size, source document ID). See
https://tushare.pro/document/2?doc_id=<ID>. No inference from points, RPM
or limits of another endpoint, including the non-VIP financial variants.
"""

# Documented coverage. Ordered history still probes earlier quarters in case
# the relay carries more; any earlier publication unlocks the earlier dates.
SOURCE_START = {"bak_basic": "20160101", "stk_premarket": "20240501"}

PAGES = {
    "aichain_data": (3000, 551),
    "anns_d": (2000, 176),
    "bak_basic": (7000, 262),
    "bak_daily": (7000, 255),
    "bc_bestotcqt": (2000, 323),
    "bc_otcqt": (2000, 322),
    "bond_blk": (1000, 271),
    "bond_blk_detail": (1000, 272),
    "broker_recommend": (1000, 267),
    "cb_call": (2000, 269),
    "cb_daily": (2000, 187),
    "cb_factor_pro": (10000, 392),
    "cb_issue": (2000, 186),
    "cb_share": (2000, 247),
    "ci_daily": (4000, 308),
    "ci_index_weight_d": (8000, 518),
    "cn_cpi": (5000, 228),
    "cn_gdp": (10000, 227),
    "cn_m": (5000, 242),
    "cn_pmi": (2000, 325),
    "cn_ppi": (5000, 245),
    "cn_schedule": (3000, 461),
    "csrc_fund_new": (3000, 537),
    "cyq_chips": (6000, 294),
    "cyq_perf": (6000, 293),
    "daily_info": (4000, 215),
    "dc_daily": (2000, 382),
    "dc_hot": (2000, 321),
    "dc_index": (5000, 362),
    "dc_member": (8000, 363),
    "disclosure_date": (6000, 162),
    "dividend": (2000, 103),
    "eco_cal": (100, 233),
    "etf_bs_sh_detail": (5000, 535),
    "etf_bs_sz_detail": (5000, 536),
    "etf_limit": (3000, 491),
    "etf_sh_cons": (3000, 471),
    "etf_share_size": (5000, 408),
    "etf_sz_cons": (3000, 472),
    "factor_value": (6000, 490),
    "fina_indicator": (100, 79),
    "fina_mainbz": (100, 81),
    "forecast": (3500, 45),
    "ft_limit": (4000, 368),
    "fund_adj": (2000, 199),
    "fund_aum_amc_kofia": (9000, 511),
    "fund_aum_type_kofia": (300, 512),
    "fund_daily": (5000, 127),
    "fund_factor_pro": (8000, 359),
    "fund_flow_kofia": (3000, 513),
    "fund_manager": (5000, 208),
    "fund_mmf_kofia": (3000, 514),
    "fund_overseas_kofia": (3000, 516),
    "fund_sales_kofia": (300, 515),
    "fund_share": (2000, 207),
    "fut_adjfactor": (3000, 499),
    "fut_daily": (2000, 138),
    "fut_daily_adj": (3000, 492),
    "fut_holding": (2000, 139),
    "fut_inv_weekly": (3000, 495),
    "fut_mapping": (2000, 189),
    "fut_rcpt_mat": (3000, 496),
    "fut_settle": (1600, 141),
    "fut_trade_param": (3000, 497),
    "fut_trade_param_cfx": (3000, 500),
    "fut_trade_param_dce": (3000, 502),
    "fut_trade_param_gfe": (3000, 501),
    "fut_weekly_detail": (4000, 216),
    "fut_weekly_monthly": (6000, 337),
    "fut_wsr": (1000, 140),
    "fx_daily": (1000, 179),
    "fx_midrate": (3000, 517),
    "fx_reserves": (3000, 520),
    "gold_reserves": (3000, 521),
    "hibor": (4000, 153),
    "hk_adjfactor": (6000, 401),
    "hk_balancesheet": (10000, 390),
    "hk_cashflow": (10000, 391),
    "hk_daily": (5000, 192),
    "hk_daily_adj": (6000, 339),
    "hk_income": (10000, 389),
    "hk_tradecal": (2000, 250),
    "hm_detail": (2000, 312),
    "idx_anns": (1000, 460),
    "idx_factor_pro": (8000, 358),
    "index_basic": (8000, 94),
    "index_dailybasic": (3000, 128),
    "index_global": (4000, 211),
    "index_monthly": (1000, 172),
    "index_weekly": (1000, 171),
    "irm_qa_sh": (3000, 366),
    "irm_qa_sz": (3000, 367),
    "kpl_concept_cons": (3000, 351),
    "kpl_list": (8000, 347),
    "libor": (4000, 152),
    "limit_cpt_list": (2000, 357),
    "limit_list_d": (2500, 298),
    "limit_list_ths": (4000, 355),
    "limit_step": (2000, 356),
    "major_news": (400, 195),
    "margin": (4000, 58),
    "margin_coll": (6000, 541),
    "margin_detail": (6000, 59),
    "margin_mkt_d": (4000, 539),
    "margin_secs": (6000, 326),
    "monetary_policy": (1000, 465),
    "moneyflow": (6000, 170),
    "moneyflow_cnt_ths": (5000, 371),
    "moneyflow_dc": (6000, 349),
    "moneyflow_ind_dc": (5000, 344),
    "moneyflow_ind_ths": (5000, 343),
    "moneyflow_mkt_dc": (3000, 345),
    "moneyflow_ths": (6000, 348),
    "monthly": (4500, 145),
    "new_share": (2000, 123),
    "news": (1500, 143),
    "npr": (500, 406),
    "opt_daily": (15000, 159),
    "opt_factor": (6000, 543),
    "opt_mkt_d": (3000, 544),
    "opt_mkt_m": (100, 545),
    "opt_oi_org": (3000, 547),
    "opt_rank_org": (3000, 548),
    "opt_vol_org": (3000, 546),
    "pledge_detail": (1000, 111),
    "pledge_stat": (1000, 110),
    "repo_daily": (2000, 256),
    "report_rc": (3000, 292),
    "research_report": (1000, 415),
    "sdr_reserves": (3000, 522),
    "sf_month": (2000, 310),
    "sge_daily": (2000, 285),
    "share_float": (10000, 160),
    "shibor": (2000, 149),
    "shibor_quote": (4000, 150),
    "slb_len": (5000, 331),
    "slb_len_mm": (5000, 334),
    "slb_sec": (5000, 332),
    "slb_sec_detail": (5000, 333),
    "st": (1000, 423),
    "stk_ah_comparison": (2000, 399),
    "stk_alert": (1000, 453),
    "stk_funding_kofia": (3000, 510),
    "stk_high_shock": (1000, 452),
    "stk_holdernumber": (3000, 166),
    "stk_holdertrade": (3000, 175),
    "stk_nineturn": (10000, 364),
    "stk_premarket": (8000, 329),
    "stk_seasoned": (3000, 494),
    "stk_shock": (1000, 451),
    "stk_surv": (400, 275),
    "stk_trend_kofia": (3000, 509),
    "stk_week_month_adj": (6000, 365),
    "stk_weekly_monthly": (6000, 336),
    "stock_hsgt": (2000, 398),
    "stock_st": (1000, 397),
    "suspend_d": (5000, 214),
    "sw_daily": (4000, 327),
    "sz_daily_info": (2000, 268),
    "tdx_daily": (3000, 378),
    "tdx_index": (1000, 376),
    "tdx_member": (3000, 377),
    "ths_daily": (3000, 260),
    "ths_hot": (2000, 320),
    "top10_cb_holders": (3000, 459),
    "ts_daily": (3000, 556),
    "ts_index": (3000, 555),
    "ts_member": (6000, 557),
    "us_adjfactor": (15000, 402),
    "us_balancesheet": (10000, 395),
    "us_bp": (300, 531),
    "us_cashflow": (10000, 396),
    "us_daily": (6000, 254),
    "us_daily_adj": (8000, 338),
    "us_etf_daily": (6000, 506),
    "us_hs": (300, 528),
    "us_income": (10000, 394),
    "us_job_offers": (300, 533),
    "us_pce": (300, 530),
    "us_pmi": (300, 524),
    "us_ppi": (300, 532),
    "us_rs": (300, 527),
    "us_tbr": (2000, 221),
    "us_tltr": (2000, 222),
    "us_tradecal": (6000, 253),
    "us_trltr": (2000, 223),
    "us_trycr": (2000, 220),
    "us_tycr": (2000, 219),
    "us_unemployment": (300, 526),
    "vix_index": (300, 498),
    "weekly": (6000, 144),
    "yc_cb": (2000, 201),
}


# Directly tested request sizes on this relay, not official upper bounds.
VIP_ANNOUNCEMENTS = frozenset({
    "income_vip", "balancesheet_vip", "cashflow_vip", "forecast_vip", "express_vip",
})
# A requested target for the relay, not a claim about official page sizes.
# A rejected request reverts to the normal size. Capped replies advance by
# their actual length and are probed again, even if has_more is false.
FINANCIAL_TARGET = 5000
FINANCIAL_VIP = VIP_ANNOUNCEMENTS | {"fina_indicator_vip", "fina_mainbz_vip"}
TESTED_PAGES = {"top10_holders": 5000, "top10_floatholders": 5000,
                "fund_nav": 5000, "fund_portfolio": 5000,
                "hk_hold": 5000, "hsgt_top10": 300,
                "ggt_top10": 1000, "moneyflow_hsgt": 1000,
                "stk_factor": 6000, "stk_factor_pro": 6000, "repurchase": 5000, "stk_managers": 5000,
                "kpl_concept": 5000, "dc_concept": 1000, "dc_concept_cons": 1000, "ths_member": 6000, "limit_list": 3500}


def page_size(client, name, default):
    if getattr(client, "fast_history", False) is True:
        if name in FINANCIAL_VIP:
            return FINANCIAL_TARGET
        if name in PAGES:
            return PAGES[name][0]
        return TESTED_PAGES.get(name, default)
    return default


def probe_short(actual, size, default, hint):
    # Some relays silently clamp even when has_more is false. Confirm common
    # caps and unmarked short responses at the actual offset. Never assume
    # a full page is the end of a partition.
    return size > default and actual < size and (
        hint is None or actual == default or actual in (100, 150, 200, 250, 300, 400, 500)
        or actual % 500 == 0
    )


def confirmed_tail(client, job, fields, rpm, count, columns, last):
    """Confirm an advertised next page was spurious using a shifted short read."""
    cols, rows, more = client.fetch(
        job.name, dict(job.params, limit=2, offset=count-1), fields=fields, rpm=rpm)
    return cols == columns and rows == [last] and more is False


def fetch_page(client, job, fields, rpm, offset, size, default):
    from .transport import RelayError

    def request(limit):
        return client.fetch(job.name, dict(job.params, limit=limit, offset=offset),
                            fields=fields, rpm=rpm)

    try:
        result = request(size)
    except RelayError as exc:
        if exc.kind != "invalid" or offset or size <= default:
            raise
        # Retry a rejected larger page once with the original parameters.
        size = default
        result = request(size)
    return (*result, size)

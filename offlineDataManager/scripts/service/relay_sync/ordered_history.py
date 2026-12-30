"""One active historical API per lane. The catalog is the durable cursor."""
from collections import deque
from datetime import timedelta
from threading import Lock

from . import financial_history, history_batch, replay, supplement
from .auction import START
from .history_lock import OVERSEAS_SHARED
from .plan import calendar
from .transport import LOCAL_BARS, RelayError

# Dependencies first within each category. Auction and minute workers are
# independent, paused queues. Snapshots and live samples are not history.
GROUPS = (
    ("A 股基础与交易日历", "new_share stock_st bak_basic stk_premarket st"),
    ("A 股行情、复权与因子", """
        monthly weekly suspend_d cyq_perf bak_daily stk_week_month_adj stk_weekly_monthly
        suspend stk_factor stk_nineturn stk_factor_pro factor_value cyq_chips"""),
    ("A 股财务、股东与公司事件", """
        income_vip balancesheet_vip cashflow_vip fina_indicator_vip forecast_vip express_vip
        fina_mainbz_vip disclosure_date dividend pledge_detail pledge_stat repurchase share_float
        stk_account stk_holdernumber stk_holdertrade stk_seasoned top10_floatholders top10_holders
        stk_managers stk_rewards fina_audit fina_mainbz forecast balancesheet cashflow express
        fina_indicator income"""),
    ("指数、行业与成分权重", """
        index_basic index_monthly index_weekly index_daily index_dailybasic index_weight
        ci_daily ci_index_weight_d daily_info idx_anns idx_factor_pro index_global sw_daily
        sz_daily_info vix_index"""),
    ("资金流、两融与大宗交易", """
        margin margin_detail moneyflow margin_mkt_m margin_mkt_d margin_secs margin_coll
        slb_len slb_len_mm slb_sec slb_sec_detail moneyflow_cnt_ths moneyflow_dc
        moneyflow_ind_dc moneyflow_ind_ths moneyflow_mkt_dc moneyflow_ths"""),
    ("涨跌停、龙虎榜、题材与开盘啦", """
        kpl_list limit_list_d kpl_concept_cons limit_step limit_list_ths limit_cpt_list
        stk_alert stk_high_shock stk_shock dc_concept dc_concept_cons dc_daily dc_hot dc_index
        dc_member hm_detail kpl_concept tdx_daily tdx_index tdx_member ths_daily ths_hot
        ths_member ts_daily ts_index ts_member limit_list"""),
    ("互联互通与跨境持仓", """
        ggt_daily hsgt_top10 stock_hsgt ggt_top10 moneyflow_hsgt hk_hold stk_ah_comparison
        ccass_hold ccass_hold_detail"""),
    ("港股行情与财报", """
        hk_tradecal hk_daily hk_adjfactor hk_daily_adj hk_adjfactor_backward hk_adjfactor_forward
        hk_daily_adj_backward hk_daily_adj_forward hk_income hk_balancesheet hk_cashflow hk_fina_indicator"""),
    ("美股行情与财报", """
        us_tradecal us_daily us_adjfactor us_daily_adj us_adjfactor_backward us_adjfactor_forward
        us_daily_adj_backward us_daily_adj_forward us_etf_daily us_income us_balancesheet
        us_cashflow us_fina_indicator"""),
    ("ETF 与公募基金", """
        fund_daily fund_adj fund_share fund_nav fund_div fund_portfolio fund_manager
        etf_share_size etf_limit etf_bs_sh_detail etf_bs_sz_detail etf_sh_cons etf_sz_cons
        fund_factor_pro csrc_fund_new"""),
    ("债券、期货、期权与现货", """
        fut_trade_cal fut_mapping fut_daily fut_settle fut_daily_adj fut_adjfactor fut_holding
        fut_index_daily fut_inv_weekly fut_weekly_detail fut_weekly_monthly fut_trade_param
        fut_trade_param_cfx fut_trade_param_dce fut_trade_param_gfe ft_limit fut_rcpt_mat fut_wsr
        cb_daily cb_issue cb_call cb_share cb_factor_pro top10_cb_holders repo_daily yc_cb
        bond_blk bond_blk_detail bc_bestotcqt bc_otcqt opt_daily opt_factor opt_mkt_d opt_mkt_m
        opt_oi_org opt_rank_org opt_vol_org sge_daily"""),
    ("宏观、利率、外汇与行业经济", """
        cn_gdp cn_cpi cn_m cn_pmi cn_ppi sf_month cn_schedule eco_cal fx_daily fx_midrate
        fx_reserves gold_reserves sdr_reserves hibor shibor shibor_quote libor gz_index wz_index
        us_bp us_hs us_job_offers us_pce us_pmi us_ppi us_rs us_tbr us_tltr us_trltr us_trycr
        us_tycr us_unemployment fund_aum_amc_kofia stk_trend_kofia fund_aum_type_kofia
        fund_flow_kofia fund_mmf_kofia fund_overseas_kofia fund_sales_kofia stk_funding_kofia"""),
    ("新闻、公告、研报与调研", """
        news major_news cctv_news anns_d research_report report_rc stk_surv broker_recommend
        irm_qa_sh irm_qa_sz monetary_policy npr aichain_data fintech_award"""),
)


def supplemental(name):
    return name in supplement.SPECS and name not in OVERSEAS_SHARED


class Targets:
    """Give each feed a turn before returning to large incremental issuer queues."""
    # A blank batch still needs one check per issuer. Give other feeds a turn early.
    RECENT_TURN = 32
    # Single-symbol adjustment calls can hold all remaining lanes for a pass.
    # Yield once after durable windows so statement feeds can run in this pass.
    ADJUSTED_TURN = 8

    def __init__(self):
        self._lock = Lock()
        self._later = deque()
        self._rotated = set()
        self._items = ((category, name) for category, names in GROUPS
                       for name in names.split() if name not in LOCAL_BARS)

    def __iter__(self):
        return self

    def __next__(self):
        with self._lock:
            item = next(self._items, None)
            if item is not None:
                return item
            if self._later:
                return self._later.popleft()
            raise StopIteration

    def recent_limit(self, name):
        with self._lock:
            return None if name in self._rotated else self.RECENT_TURN

    def later(self, item):
        # The first owner has finished all its in-flight requests and single
        # retries. The next owner must rebuild from its own SQLite connection.
        with self._lock:
            if item[1] not in self._rotated:
                self._rotated.add(item[1])
                self._later.append(item)


# Empty first pages in these feeds can occupy a lane for an entire pass.
# Keep each verified no_event checkpoint and yield once to unserved feeds.
SPARSE_TURNS = frozenset({"ci_index_weight_d", "dc_hot", "ths_hot", "kpl_concept_cons",
                          "cyq_chips", "index_weight"})


class Queue:
    def __init__(self, *, parallel=False, targets=None):
        self.parallel = parallel
        self.targets = Targets() if targets is None else targets
        self.current = None
        self.width = 366
        self.opened = {}
        self.sessions = {}
        self.connect_cuts = {}
        self.blanks = 0
        self.adjusted_batches = 0

    def completed(self, name, state):
        if (not self.parallel or not isinstance(self.targets, Targets)
                or not self.current or name != self.current[1]):
            return
        if name in financial_history.ADJUSTED_OVERSEAS:
            if state in {"ok", "no_event"} and self.targets.recent_limit(name) is not None:
                self.adjusted_batches += 1
                if self.adjusted_batches >= self.targets.ADJUSTED_TURN:
                    self.targets.later(self.current)
                    self.current = None
            return
        if name not in SPARSE_TURNS:
            return
        self.blanks = self.blanks + 1 if state == "no_event" else 0
        if self.blanks == self.targets.RECENT_TURN and self.targets.recent_limit(name) is not None:
            self.targets.later(self.current)
            self.current = None
        self.bound = None
        self.financial = None

    def next(self, store, clock, denied, report, *, guard=None, meta=None):
        from . import history_bounds as discovery
        from .history import backlog, bounds, catalog
        db, root = store.db, store.root
        while True:
            if not self.current:
                self.blanks = 0
                self.adjusted_batches = 0
                self.current = next(self.targets, None)
                self.bound = None
                self.financial = None
                self.width = 366
                if not self.current:
                    return []
            category, name = self.current
            if self.bound is None and name in history_batch.LONG_SPAN:
                self.width = history_batch.LONG_SPAN[name]
            if name in denied:
                self.current = None
                continue
            report.update(category=category, api=name)
            waiting = report.setdefault("blocked", {})
            if self.parallel and name in financial_history.WIDTH:
                if self.financial is None:
                    cutoff = clock.date() - timedelta(days=int((clock.hour, clock.minute) < (21, 30)))
                    limit = self.targets.recent_limit(name) if isinstance(self.targets, Targets) else None
                    self.financial = financial_history.Plan(db, name, cutoff, recent_limit=limit)
                    if self.financial.cooling:
                        waiting[name] = "security_backoff"
                req = self.financial.next()
                if req:
                    return [req]
                if self.financial.remaining_recent and self.financial.errors < 8:
                    report.setdefault("recent_pending", {})[name] = self.financial.remaining_recent
                    self.targets.later(self.current)
                self.current = None
                continue
            if self.bound and self.bound.get("state") in {"awaiting_publication", "verified"}:
                self.bound = discovery.read_bounds(db, name).get(name, {})
            if name in replay.RULES:
                jobs, stats = replay.candidates(db, root, clock, names={name}, bound=self.bound)
                report["extended"][name] = stats[name]
                if stats[name].get("blocked"):
                    waiting[name] = stats[name]["blocked"]
            elif supplemental(name):
                cutoff = clock.date() - timedelta(days=int((clock.hour, clock.minute) < (21, 30)))
                if cutoff not in self.opened:
                    sessions, gaps = calendar(root.parent / "db_cn_basic.db", START, cutoff)
                    if gaps or not sessions:
                        raise RelayError("calendar_gap")
                    self.opened[cutoff] = sorted(sessions)
                jobs = supplement.candidates(db, clock, self.opened[cutoff], cutoff,
                                             specs={name: supplement.SPECS[name]}, waiting=waiting,
                                             history_only=True, bound=self.bound)
            else:
                jobs, stats = backlog(db, root, clock, names={name}, batch_limit=self.width,
                                      session=self.sessions, parallel=self.parallel, bound=self.bound)
                report["coverage"].update(stats)
                if not jobs and stats[name].get("unattempted"):
                    waiting[name] = "dependency_or_backoff"
            if self.bound is None:
                end = bounds(db)
                if (end - START).days >= 31:
                    data = replay.meta(name) if name in replay.RULES else (meta or catalog())[name]
                    if guard is None:
                        # --plan must not claim a slot, send a probe or change a checkpoint.
                        method, _ = discovery.strategy(name, data)
                        self.bound = discovery.read_bounds(db, name).get(name, {"method": method})
                    else:
                        try:
                            self.bound = discovery.prepare(store, name, data, guard, end, pending=bool(jobs))
                        except RelayError as exc:
                            if exc.kind != "permission":
                                raise
                            waiting[name] = exc.kind
                            denied.add(name)
                            self.current = None
                            continue
                    if jobs and self.bound:
                        continue
            if jobs:
                if self.parallel and self.bound and name in history_batch.PAGED:
                    packed = history_batch.paged(
                        store, jobs[0], bounds(db), self.width, self.bound,
                        connect_cuts=self.connect_cuts.get(jobs[0].job.variant, ()))
                    if packed:
                        return [packed]
                    # A singleton between published dates must not force the
                    # next 255 jobs through the independent single-day pool.
                    return jobs[:1]
                if self.parallel and not supplemental(name) and name not in replay.RULES:
                    return jobs
                return jobs[:1]
            self.current = None

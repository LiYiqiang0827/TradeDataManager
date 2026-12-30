"""Contract tests for adaptive windows, thin tails and daily collateral."""
from contextlib import closing
from datetime import date
from unittest.mock import Mock

import pytest
from offlineDataManager.scripts.service.relay_sync import (
    history as h, history_batch as b, financial_history as fh, plan,
)
from offlineDataManager.scripts.service.relay_sync.store import Job, Store, read_range

CAT = h.catalog()


def make_req(store, name, day, end, width=366):
    first = h.Request(Job(name, day, {"trade_date": day}), "trade_date", (day,), "daily_date")
    return b.paged(store, first, end, width, {})


def test_multi_year_dates_stop_at_cold_boundary_and_existing_day(tmp_path, monkeypatch):
    monkeypatch.setattr(b, "calendar", lambda _, a, z: (set(fh.dates(h.ymd(a), h.ymd(z))), []))
    with closing(Store(tmp_path)) as store:
        end = date(2026,1,7)
        name = "margin_mkt_d"
        store.record(Job(name, "20211130", {}), "no_event")
        req = make_req(store, name, "20251231", end, 4000)
        assert req.job.params == dict(start_date="20211201", end_date="20251231")
        assert len(make_req(store, name, "20251231", end, 550).dates) == 550
        assert make_req(store, name, "20260105", end, 4000).dates[-1] == "20260101"


def test_density_targets_three_pages_and_keeps_existing_dates(tmp_path, monkeypatch):
    with closing(Store(tmp_path)) as store:
        name = "moneyflow_cnt_ths"
        for d in ("20251201", "20251202"):
            store.save(Job(name, d, {}), ["ts_code"], [[str(i)] for i in range(440)], 1)
        assert b.target_days(store.db,name,"20251203",366) == 33
        assert b.target_days(store.db,name,"20251203",10) == 10
        store.save(Job("sw_daily", "20251202", {}), ["ts_code"], [[str(i)] for i in range(439)], 1)
        assert b.target_days(store.db, "sw_daily", "20251203", 60) == 9
        assert b.target_days(store.db,"moneyflow_dc","20251203",366) == 8


def test_index_dailybasic_requires_dates_and_explicit_bounds(tmp_path, monkeypatch):
    days = set(fh.dates("20260105", "20260107"))
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    with closing(Store(tmp_path)) as store:
        req = make_req(store, "index_dailybasic", "20260105", date(2026,1,7))
        assert req.job.params == dict(trade_date="20260105,20260107",
                                      start_date="20260105", end_date="20260107")
        fields = ["ts_code", "trade_date", "total_mv"]
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, [["A", "20260108", 3]], False
        with pytest.raises(h.RelayError, match="scope_date"):
            b.publish_pages(store, guard, req, h.replay.meta(req.job.name))
        guard.fetch.return_value = fields, [["A", d, 3] for d in days], False
        b.publish_pages(store, guard, req, h.replay.meta(req.job.name))
        assert store.db.execute("SELECT count(*) FROM heads").fetchone()[0] == 3


@pytest.mark.parametrize("failure", ["empty_anchor","recent_anchor","nonempty_tail","midpoint",None])
def test_empty_lending_needs_last_data_and_spot_verification(tmp_path, monkeypatch, failure):
    days = set(fh.dates("20260101", "20260228"))
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    with closing(Store(tmp_path)) as store:
        req = make_req(store, "slb_sec", "20260106", date(2026,2,28))
        assert len(req.dates) == len(days)
        empty = [], [], False
        historic = ["trade_date"], [["20240930"]], True
        recent = ["trade_date"], [["20260113"]], False
        guard = Mock(fast_history=True)
        guard.client.track_pages = True
        responses = [empty, historic, empty, empty]
        if failure:
            i = {"empty_anchor":1, "recent_anchor":1, "nonempty_tail":2, "midpoint":3}[failure]
            responses[i] = empty if failure == "empty_anchor" else recent
        guard.fetch.side_effect = responses
        if failure:
            with pytest.raises(h.RelayError, match="incomplete_range"):
                b.publish_pages(store, guard, req, h.replay.meta(req.job.name))
            assert not store.db.execute("SELECT 1 FROM events").fetchone()
        else:
            assert b.publish_pages(store, guard, req, h.replay.meta(req.job.name)) == "no_event"
            assert guard.fetch.call_args_list[2].args[1]["start_date"] == "20241001"
            assert store.db.execute("SELECT count(*) FROM events WHERE state='no_event'").fetchone()[0] == len(days)
            assert not store.db.execute("SELECT 1 FROM heads").fetchone()
        assert guard.client.track_pages is True


@pytest.mark.parametrize("failure", ["gap","tail","duplicate"])
def test_reject_partial_or_duplicate_market_ranges(tmp_path, monkeypatch, failure):
    days = ["20260105","20260106"]
    monkeypatch.setattr(b, "calendar", lambda *_: (set(days), []))
    with closing(Store(tmp_path)) as store:
        req = make_req(store, "moneyflow_dc", days[0], date(2026,1,6))
        fields = ["ts_code","trade_date","net_amount"]
        rows = [[c, d, 1] for d in days for c in ("A","B","C")]
        if failure == "duplicate":
            rows[-1] = ["A", days[1], 2]
        else:
            rows = rows[:3 if failure=="gap" else 4]
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, rows, False
        with pytest.raises(h.RelayError, match="incomplete_range|duplicate_key"):
            b.publish_pages(store, guard, req, CAT["moneyflow_dc"])
        assert not store.db.execute("SELECT 1 FROM events").fetchone()


def test_paired_collateral_preserves_code_date_and_market_calendar(tmp_path, monkeypatch):
    codes = ["000001.SZ", "600519.SH"]
    end = date(2026,1,6)
    monkeypatch.setattr(h.supplement, "scopes", lambda *_: [(c,"20250101","99991231") for c in codes])
    monkeypatch.setattr(plan, "calendar", lambda *_: ({"20251231","20260105","20260106"}, []))
    with closing(Store(tmp_path)) as store:
        name = "margin_coll"
        q = fh.Plan(store.db, name, end)
        req = q.next()
        guard = Mock(fast_history=True)
        fields = ["ts_code","trade_date","qty","guar_ratio"]
        guard.fetch.return_value = fields, [[c,d,1,3] for c in codes for d in ("20251231","20260106")], False
        fh.execute(store,guard,req,CAT[name],q,{})
        assert guard.fetch.call_args.args[1]["limit"] == 6000
        assert guard.fetch.call_args.args[1]["ts_code"] == ",".join(codes)
        assert not fh.Plan(store.db, name, end).next()
        frame = read_range(name, "20251231", "20260106", codes[0], root=store.root)
        assert frame.ts_code.tolist() == [codes[0]]*2
        assert frame.attrs["no_event_days"] == ["20260105"]
        assert store.db.execute("SELECT count(*) FROM financial_windows").fetchone()[0] == 6


def test_collateral_combines_more_short_histories_without_losing_issuers(tmp_path, monkeypatch):
    stocks = [(f"{i:06}.SZ","20150101" if i < 4 else "20260101","99991231") for i in range(44)]
    monkeypatch.setattr(h.supplement,"scopes",lambda *_: stocks)
    with closing(Store(tmp_path)) as store:
        q = fh.Plan(store.db,"margin_coll",date(2026,12,28))
        groups = list(q.todo)
        assert [len(batch) for batch in groups] == [2,2,24,16]
        assert [s[0] for batch in groups for s in batch] == [s[0] for s in stocks]


def test_margin_only_uses_consecutive_legacy_holes(tmp_path, monkeypatch):
    days = set(fh.dates("20260102","20260108"))
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    monkeypatch.setattr(h.replay, "legacy_audit", lambda: {})
    monkeypatch.setattr(h.replay, "gaps_from_audit",
                        lambda _: {"margin": ["20260102","20260107","20260108"]})
    with closing(Store(tmp_path)) as store:
        req = make_req(store, "margin", "20260108", date(2026,1,8))
        assert req.dates == ("20260108", "20260107")
        assert make_req(store,"margin","20260106",date(2026,1,8)) is None


def test_rewards_use_raw_density_and_preserve_individual_rechecks(tmp_path, monkeypatch):
    stocks = [(f"{i:06}.SZ", "20250101", "99991231") for i in range(210)]
    monkeypatch.setattr(h.supplement, "scopes", lambda *a: stocks)
    with closing(Store(tmp_path)) as store:
        queue = fh.Plan(store.db, "stk_rewards", date(2026, 1, 8))
        first = queue.next()
        assert len(first.spans) == 6
        missing = first.spans[-1:]
        queue.accepted(missing, 5, 800)
        second = queue.next()
        assert len(second.spans) == 12
        queue.accepted([], 12, 2400)
        third = queue.next()
        assert len(third.spans) == 19
        queue.accepted([], 19, 9500)
        assert queue.width == 8
        tail = list(iter(queue.next, None))
        assert tail[-1].spans == missing
        assert [s[0] for q in [first, second, third, *tail[:-1]]
                for s in q.spans] == [s[0] for s in stocks]


def test_single_gap_does_not_force_all_following_dates_through_day_pool(tmp_path, monkeypatch):
    from collections import Counter
    from datetime import datetime
    from types import SimpleNamespace
    name = "moneyflow_cnt_ths"
    days = ["20260109", "20260107", "20260106"]
    jobs = [h.Request(Job(name, d, {"trade_date": d}), "", (d,), "main") for d in days]
    monkeypatch.setattr(h, "backlog", lambda *a, **kw: (jobs, {name: {}}))
    monkeypatch.setattr(h, "bounds", lambda db: date(2026, 1, 9))
    monkeypatch.setattr(b, "calendar", lambda *a: (set(days + ["20260108"]), []))
    with closing(Store(tmp_path)) as store:
        store.record(Job(name, "20260108", {}), "no_event")
        queue = h.ordered_history.Queue(parallel=True, targets=iter(()))
        queue.current, queue.bound = ("A", name), {"floor": "20150101"}
        def next_request():
            return queue.next(store, datetime.now(h.CST), set(), {"coverage": {}})
        assert next_request() == jobs[:1]
        jobs.pop(0)
        assert next_request()[0].dates == ("20260107", "20260106")
        queue.width = 1
        monkeypatch.setattr(h.ordered_history, "Queue", lambda **kwargs: queue)
        monkeypatch.setattr(h.HistoryGuard, "check", lambda _: None)
        monkeypatch.setattr(h, "quota", lambda *a: dict(supplement_remaining=100, gates=[]))
        monkeypatch.setattr(h, "is_running", lambda *a: False)
        def observed(*a):
            a[-1]["outcomes"]["empty"] += 1
        monkeypatch.setattr(h.history_pool, "run", observed)
        report = dict(outcomes=Counter())
        h.run(store, SimpleNamespace(fast_history=True), tmp_path, report,
              limit=1, ordered=True, targets=iter(()))
        assert queue.width > 1


@pytest.mark.parametrize("name,fields,extra", [
    ("limit_step", ["nums"], [2]),
    ("limit_cpt_list", ["name", "up_nums"], ["板块", 7]),
    ("stk_shock", ["period", "reason"], ["20260105-20260106", None]),
])
def test_event_sessions_validate_full_range_before_publish(tmp_path, monkeypatch, name, fields, extra):
    days = ["20260105", "20260106", "20260107"]
    monkeypatch.setattr(b, "calendar", lambda *_: (set(days), []))
    with closing(Store(tmp_path)) as store:
        req = make_req(store, name, days[-1], date(2026,1,7))
        assert req.job.params == {"start_date": days[0], "end_date": days[-1]}
        cols = ["ts_code", "trade_date", *fields]
        rows = [["A", day, *extra] for day in days]
        meta = CAT.get(name) or h.replay.meta(name)
        guard = Mock(fast_history=True)
        guard.fetch.return_value = cols, rows[1:], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            b.publish_pages(store, guard, req, meta)
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        guard.fetch.return_value = cols, [*rows, ["A", days[0], *extra[:-1], 99]], False
        if name != "stk_shock":
            with pytest.raises(h.RelayError, match="duplicate_key"):
                b.publish_pages(store, guard, req, meta)
            guard.fetch.return_value = cols, rows, False
        assert b.publish_pages(store, guard, req, meta) == "ok"
        assert store.db.execute("SELECT count(*),sum(n) FROM events").fetchone() == (3, 4 if name == "stk_shock" else 3)


@pytest.mark.parametrize("name,count,width", [
    ("tdx_daily", 616, 4), ("hm_detail", 250, 8),
    ("ts_index", 1356, 4), ("ts_daily", 1356, 4), ("limit_list", 119, 60),
    ("ci_daily", 442, 9), ("ths_daily", 1872, 3), ("ths_daily", 1053, 8),
    ("dc_daily", 1102, 7), ("moneyflow_ths", 5216, 8), ("moneyflow_ths", 4900, 6),
])
def test_dense_market_range_estimates_pages_per_session(tmp_path, name, count, width):
    with closing(Store(tmp_path)) as store:
        store.save(Job(name, "20261201", {}), ["ts_code"], [[str(i)] for i in range(count)], 1)
        assert b.target_days(store.db, name, "20261202", 366) == width
        assert b.target_days(store.db, name, "20261202", 1) == 1


@pytest.mark.parametrize("name,n", [("dc_daily", 99), ("tdx_daily", 299)])
def test_sector_ranges_keep_single_day_minimum(tmp_path, monkeypatch, name, n):
    monkeypatch.setattr(b, "calendar", lambda *_: ({"20260105", "20260106"}, []))
    with closing(Store(tmp_path)) as store:
        req = make_req(store, name, "20260106", date(2026,1,6))
        cols = ["trade_date", "ts_code", "open", "high", "low", "close"]
        guard = Mock(fast_history=True)
        guard.fetch.return_value = cols, [[d, str(i), 1, 2, 1, 2] for d in req.dates for i in range(n)], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            b.publish_pages(store, guard, req, CAT[name])
        assert not store.db.execute("select 1 from events").fetchone()


def test_sector_batches_only_share_dates_within_one_variant(tmp_path, monkeypatch):
    days = set(fh.dates("20260105", "20260110"))
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    name, variant = "dc_index", "地域板块"
    with closing(Store(tmp_path)) as store:
        store.record(Job(name, "20260106", {}, variant), "empty")
        store.record(Job(name, "20260108", {}, "行业板块"), "empty")
        job = Job(name, "20260110", dict(idx_type=variant, trade_date="20260110"), variant)
        req = b.paged(store, h.Request(job, "", (job.day,), "main"), date(2026,1,10), 366, {})
        assert req.job.params == dict(idx_type=variant, start_date="20260107", end_date="20260110")
        guard = Mock(fast_history=True)
        fields = ["trade_date", "ts_code", "name", "idx_type"]
        for idx in ("行业板块", variant):
            guard.fetch.return_value = fields, [[d, "A", "上海", idx] for d in req.dates], False
            if idx != variant:
                with pytest.raises(h.RelayError, match="scope_idx_type"):
                    b.publish_pages(store, guard, req, CAT[name])
                assert not store.db.execute("SELECT 1 FROM heads").fetchone()
            else:
                assert b.publish_pages(store, guard, req, CAT[name]) == "ok"
                assert store.db.execute("SELECT DISTINCT variant FROM heads").fetchall() == [(variant,)]


@pytest.mark.parametrize("name,variant", [("dc_index","地域板块"), ("moneyflow_ths","")])
@pytest.mark.parametrize("failure", ["missing_control", "wrong_control", "midpoint", None])
def test_market_blanks_are_only_review_records(tmp_path, monkeypatch, name, variant, failure):
    days = set(fh.dates("20260105", "20260110"))
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    with closing(Store(tmp_path)) as store:
        store.save(Job(name, "20260112", {}, variant), ["ts_code"], [["A"]], 1)
        params = {"trade_date": "20260110"}
        if variant:
            params["idx_type"] = variant
        job = Job(name, "20260110", params, variant)
        req = b.paged(store, h.Request(job, "", (job.day,), "main"), date(2026,1,10), 366, {})
        empty = [], [], False
        anchor = ["trade_date", "idx_type"], [["20260112", variant]], True
        replies = [empty, anchor, empty, empty, empty]
        if failure == "missing_control":
            replies[1] = empty
        if failure == "wrong_control":
            replies[1] = anchor[0], [["20260112" if variant else "20260113", "概念板块"]], True
        if failure == "midpoint":
            replies[4] = anchor
        guard = Mock(fast_history=True)
        guard.client.track_pages = True
        guard.fetch.side_effect = replies
        if failure:
            with pytest.raises(h.RelayError, match="incomplete_range"):
                b.publish_pages(store, guard, req, CAT[name])
            assert not store.db.execute("SELECT 1 FROM events WHERE state='empty'").fetchone()
        else:
            assert b.publish_pages(store, guard, req, CAT[name]) == "empty"
            assert guard.fetch.call_count == 5
            assert all(call.args[1].get("idx_type", "") == variant for call in guard.fetch.call_args_list)
            assert store.db.execute("SELECT count(*) FROM events WHERE state='empty' AND pages=5").fetchone() == (6,)
            assert b.target_days(store.db, name, "20260104", 366, variant) == (64 if variant else 16)
        assert store.db.execute("SELECT day FROM heads").fetchall() == [("20260112",)]
        assert guard.client.track_pages is True


def test_hm_detail_requires_distinct_institutions_or_traders(tmp_path, monkeypatch):
    monkeypatch.setattr(b, "calendar", lambda *_: ({"20260105", "20260106"}, []))
    with closing(Store(tmp_path)) as store:
        req = make_req(store, "hm_detail", "20260106", date(2026,1,6))
        cols = ["trade_date", "ts_code", "hm_name", "hm_orgs", "buy_amount", "sell_amount"]
        rows = [[d, "A", "甲", org, 1, 2] for d in req.dates for org in ("北京", "上海")]
        guard = Mock(fast_history=True)
        guard.fetch.return_value = cols, rows + [[*rows[0][:-1], 3]], False
        with pytest.raises(h.RelayError, match="duplicate_key"):
            b.publish_pages(store, guard, req, CAT["hm_detail"])
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        guard.fetch.return_value = cols, rows, False
        assert b.publish_pages(store, guard, req, CAT["hm_detail"]) == "ok"
        assert store.db.execute("SELECT sum(n) FROM events").fetchone() == (4,)


@pytest.mark.parametrize("api,limit", [("ci_daily",4000), ("ths_daily",3000)])
def test_board_pages_preserve_full_daily_sections(tmp_path, monkeypatch, api, limit):
    days = ["20260105","20260106","20260107","20260108"]
    monkeypatch.setattr(b, "calendar", lambda *_: (set(days), []))
    with closing(Store(tmp_path)) as store:
        req = make_req(store, api, days[-1], date(2026,1,8))
        fields = ["ts_code","trade_date","open","high","low","close"]
        rows = [[str(i), d, 2, 3, 1, 2] for d in days for i in range(limit//3 + 1)]
        guard = Mock(fast_history=True)
        guard.fetch.side_effect = [(fields, rows[:limit], True), (fields, rows[limit:limit+8], False)]
        with pytest.raises(h.RelayError, match="incomplete_range"):
            b.publish_pages(store, guard, req, CAT[api])
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        guard.fetch.side_effect = [(fields, rows[:limit], True), (fields, rows[limit:], False)]
        assert b.publish_pages(store, guard, req, CAT[api]) == "ok"
        assert guard.fetch.call_args.args[1]["offset"] == limit
        assert store.db.execute("SELECT count(*),sum(n) FROM published").fetchone() == (4,len(rows))


@pytest.mark.parametrize("api,limit,key", [
    ("kpl_concept", 5000, "ts_code"), ("dc_concept", 1000, "theme_code"),
])
def test_theme_requests_respect_relay_ranges_and_identity(tmp_path, monkeypatch, api, limit, key):
    from offlineDataManager.scripts.service.relay_sync import history_bounds
    days = ["20260105", "20260106", "20260107"]
    monkeypatch.setattr(b, "calendar", lambda *_: (set(days), []))
    guard = Mock(fast_history=True)
    fields = ["trade_date", key, "name"]
    with closing(Store(tmp_path)) as store:
        req = make_req(store, api, days[-1], date(2026,1,7))
        if api == "dc_concept":
            assert req is None
            assert history_bounds.strategy(api, CAT[api])[0] == "calendar"
            req = h.supplement.build_request(api, h.supplement.SPECS[api], (days[-1],))
        else:
            assert history_bounds.strategy(api, CAT[api]) == ("range", "trade_date")
            assert req.job.params == dict(start_date=days[0], end_date=days[-1])
        good = [[d, "A", "甲"] for d in req.dates]
        guard.fetch.return_value = fields, good + [[days[-1], "A", "乙"]], False
        with pytest.raises(h.RelayError, match="duplicate_key"):
            h.collect(guard, req, CAT[api])
        assert guard.fetch.call_args.args[1]["limit"] == limit
        guard.fetch.return_value = fields, good, False
        if api == "kpl_concept":
            assert b.publish_pages(store, guard, req, CAT[api]) == "ok"
            assert store.db.execute("SELECT count(*) FROM heads").fetchone() == (3,)
        else:
            assert list(h.collect(guard, req, CAT[api])[1]) == [days[-1]]


@pytest.mark.parametrize("variant", [v for v, _ in h.replay.variants("limit_list_ths")])
def test_limit_list_ranges_validate_each_ranking(tmp_path, monkeypatch, variant):
    days = set(fh.dates("20260105", "20260110"))
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    name = "limit_list_ths"
    meta = h.replay.meta(name)
    job = Job(name,"20260110",dict(limit_type=variant,trade_date="20260110"),variant)
    guard = Mock(fast_history=True)
    fields = ["trade_date", "ts_code", "limit_type"]
    with closing(Store(tmp_path)) as store:
        req = b.paged(store, h.Request(job,"trade_date",(job.day,),"daily_date"),date(2026,1,10),366,{})
        assert req.job.params == dict(start_date="20260105", end_date="20260110", limit_type=variant)
        rows = [[d, "A", variant] for d in req.dates]
        guard.fetch.return_value = fields, rows[1:], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            b.publish_pages(store,guard,req,meta)
        guard.fetch.return_value = fields, rows[1:] + [[job.day,"A","异类"]], False
        with pytest.raises(h.RelayError, match="scope_limit_type"):
            b.publish_pages(store,guard,req,meta)
        assert not store.db.execute("SELECT 1 FROM heads").fetchone()
        guard.fetch.return_value = fields, rows, False
        assert b.publish_pages(store,guard,req,meta) == "ok"
        assert store.db.execute("SELECT variant,count(*) FROM heads GROUP BY variant").fetchall() == [(variant,6)]


def test_replay_blank_and_missing_ticker_do_not_block_unrelated_groups(tmp_path,monkeypatch):
    from datetime import datetime
    name = "limit_list_ths"
    days = set(fh.dates("20260105","20260110"))
    for module in (h.replay,b):
        monkeypatch.setattr(module,"calendar",lambda *_:(days,[]))
    with closing(Store(tmp_path)) as store:
        job = Job(name,"20260110",dict(limit_type="涨停池",trade_date="20260110"),"涨停池")
        req = b.paged(store,h.Request(job,"trade_date",(job.day,),"daily_date"),date(2026,1,10),366,{})
        store.save(Job(name, "20260112", {}, job.variant), ["ts_code"], [["A"]], 1)
        guard = Mock(fast_history=True)
        empty = [],[],False
        guard.fetch.side_effect = [empty, (["trade_date","limit_type"],[["20260112",job.variant]],True),
                                   empty, empty, empty]
        assert b.publish_pages(store,guard,req,h.replay.meta(name)) == "empty"
        assert all(call.args[1]["limit_type"] == job.variant for call in guard.fetch.call_args_list)
        failed = h.replay.variants("dc_hot")[0][0]
        store.record(Job("dc_hot","20260101",{},failed),"missing_code")
        clock = datetime.now(h.CST)
        for bound in (None, {"method":"calendar"}):
            jobs,status = h.replay.candidates(store.db,tmp_path,clock,names={name,"dc_hot"},bound=bound)
            result = {r.job.name:r.job.variant for r in jobs}
            assert result[name] != job.variant and status[name]["errors"] == 6
            assert result["dc_hot"] != failed and status["dc_hot"]["held_variants"] == [failed]
        store.record(Job("dc_hot","20260101",{},"another"),"permission")
        jobs,status = h.replay.candidates(store.db,tmp_path,clock,names={"dc_hot"})
        assert not jobs and status["dc_hot"]["blocked"] == "permission"


@pytest.mark.parametrize("fault", ["duplicate", "missing", None])
def test_ths_members_large_pages_check_board_and_constituent_together(fault):
    api, day = "ths_member", "20261224"
    req = h.supplement.build_request(api, h.supplement.SPECS[api], (day,))
    fields = ["trade_date", "ts_code", "con_code", "name"]
    first = [[day, "B1", str(i), "名"] for i in range(6000)]
    tail = [[day, "B1" if fault == "duplicate" else "B2", None if fault == "missing" else "0", "新名"]]
    guard = Mock(fast_history=True)
    guard.fetch.side_effect = [(fields, first, True), (fields, tail, False)]
    if fault:
        with pytest.raises(h.RelayError, match="duplicate_key"):
            h.collect(guard, req, CAT[api])
    else:
        _, parts, pages = h.collect(guard, req, CAT[api])
        assert len(parts[day]) == 6001 and pages == 2
    assert [(c.args[1]["limit"], c.args[1]["offset"]) for c in guard.fetch.call_args_list] == [
        (6000, 0), (6000, 6000)]
    assert b.page_limits.page_size(Mock(fast_history=False), api, 1000) == 1000


@pytest.mark.parametrize("name", ["ts_daily", "ts_index"])
def test_ts_board_ranges_require_the_daily_contract(tmp_path, monkeypatch, name):
    days = ["20260105", "20260106", "20260107", "20260108"]
    monkeypatch.setattr(b, "calendar", lambda *_: (set(days), []))
    with closing(Store(tmp_path)) as store:
        req = make_req(store, name, days[-1], date(2026,1,8))
        assert req.job.params == dict(start_date=days[0], end_date=days[-1])
        cols = ["ts_code", "trade_date", "name", "count", "open", "high", "low", "close"]
        rows = [[str(i), d, "板块", 2, 1, 3, 1, 2] for d in days for i in range(1356)]
        guard = Mock(fast_history=True)
        guard.fetch.return_value = cols, rows[:1356], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            b.publish_pages(store, guard, req, CAT[name])
        if name == "ts_index":
            guard.fetch.return_value = cols, [r for r in rows if int(r[0]) < 99], False
            with pytest.raises(h.RelayError, match="incomplete_range"):
                b.publish_pages(store, guard, req, CAT[name])
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        guard.fetch.side_effect = [(cols,rows[:3000],True), (cols,rows[3000:],False)]
        assert b.publish_pages(store,guard,req,CAT[name]) == "ok"
        assert guard.fetch.call_args.args[1]["offset"] == 3000
        assert store.db.execute("SELECT count(*),sum(n) FROM published").fetchone() == (4,5424)


def test_legacy_limits_are_paged_and_blanks_stay_unpublished(tmp_path, monkeypatch):
    from offlineDataManager.scripts.service.relay_sync import history_bounds
    from datetime import datetime
    name = "limit_list"
    days = sorted(fh.dates("20260105","20260110"))
    for module in (b, h.replay):
        monkeypatch.setattr(module, "calendar", lambda *_: (set(days), []))
    meta = h.replay.meta(name)
    assert history_bounds.strategy(name, meta) == ("range", "trade_date")
    with closing(Store(tmp_path)) as store:
        store.save(Job(name,"20260112",{}),["ts_code"],[["A"]],1)
        req = make_req(store,name,days[-1],date(2026,1,10),width=5)
        guard = Mock(fast_history=True)
        empty = [], [], False
        guard.fetch.side_effect = [empty, (["trade_date"], [["20260112"]], True), empty, empty, empty]
        assert b.publish_pages(store,guard,req,meta) == "empty"
        assert guard.fetch.call_args_list[0].args[1]["limit"] == 3500
        assert store.db.execute("SELECT count(*) FROM heads").fetchone() == (1,)
        jobs, stats = h.replay.candidates(store.db,tmp_path,datetime.now(h.CST),names={name})
        assert jobs[0].job.day == days[0] and stats[name]["errors"] == 5


@pytest.mark.parametrize("failure", ["missing", "wrong_factor", "imbalanced", "large", "duplicate", None])
def test_factor_pair_requires_complete_same_factor_sessions(tmp_path, monkeypatch, failure):
    name = "factor_value"
    days = ["20150105", "20150106", "20150107"]
    monkeypatch.setattr(b, "calendar", lambda *_: (set(days), []))
    monkeypatch.setattr(b, "scopes", lambda *_: [("de", days[1], "99991231")])

    def pair(day):
        req = h.supplement.build_request(name, h.supplement.SPECS[name], (day,), "de", {"factor_name": "de"})
        return b.paged(store, req, date(2026, 1, 12), 366, {})

    with closing(Store(tmp_path)) as store:
        store.record(Job(name, days[2], {}, "dea"), "no_event")
        assert pair("20160105") is None
        assert pair(days[0]) is None
        req = pair(days[1])
        assert req.job.params == dict(factor_name="de", start_date=days[1], end_date=days[2])
        fields = ["ts_code", "trade_date", "factor_name", "factor_value"]
        size = 2951 if failure == "large" else 4
        rows = [[str(i), day, "de", i] for day in days[1:] for i in range(size)]
        if failure == "missing":
            rows = rows[:size]
        elif failure == "wrong_factor":
            rows[-1][2] = "dea"
        elif failure == "imbalanced":
            rows.pop()
        elif failure == "duplicate":
            rows[-1][0] = "0"
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, rows, False
        if failure:
            with pytest.raises(h.RelayError, match="incomplete_range|scope_factor_name|duplicate_key"):
                b.publish_pages(store, guard, req, CAT[name])
            assert not store.db.execute("SELECT 1 FROM events WHERE variant='de'").fetchone()
        else:
            assert b.publish_pages(store, guard, req, CAT[name]) == "ok"
            assert list(store.db.execute("SELECT day,variant FROM heads ORDER BY day")) == [
                (day, "de") for day in days[1:]]
            assert pair(days[1]) is None


def test_sparse_lending_expansion_does_not_infer_empty_days(tmp_path, monkeypatch):
    name = "slb_sec"
    days = set(fh.dates("20150106", "20150501"))
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    with closing(Store(tmp_path)) as store:
        assert b.target_days(store.db, name, "20150106", 366) == 12
        store.save(Job(name, "20150105", {}), ["ts_code"], [[str(i)] for i in range(65)], 1)
        req = make_req(store, name, "20150106", date(2026, 1, 12))
        assert len(req.dates) == 76
        guard = Mock(fast_history=True)
        fields = list(h.replay.meta(name)["columns"])
        guard.fetch.return_value = fields, [
            [dict(ts_code="A", trade_date=d).get(k, 1) for k in fields] for d in req.dates[1:]], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            b.publish_pages(store, guard, req, h.replay.meta(name))
        assert store.db.execute("SELECT count(*) FROM events").fetchone()[0] == 1


@pytest.mark.parametrize("failure", [None, "closed_duplicate", "outside", "missing", "calendar", "changed"])
def test_theme_history_counts_closed_snapshots_only_for_pagination(tmp_path, monkeypatch, failure):
    api = "kpl_concept"
    days = {"20260618", "20260622"}
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    with closing(Store(tmp_path)) as store:
        req = make_req(store, api, "20260622", date(2026, 6, 22))
        assert req.dates == ("20260622", "20260618")
        fields = ["trade_date", "ts_code", "name"]
        first = [["20260622", "A", "甲"], ["20260620", "A", "甲"]]
        last = [["20260619", "A", "甲"], ["20260618", "A", "甲"]]
        if failure == "closed_duplicate":
            last.append(["20260620", "A", "乙"])
        elif failure == "outside":
            last.append(["20260617", "A", "甲"])
        elif failure == "missing":
            last.pop()
        elif failure == "calendar":
            monkeypatch.setattr(b, "calendar", lambda *_: (days, ["20260619"]))
        elif failure == "changed":
            monkeypatch.setattr(b, "calendar", lambda *_: (days | {"20260619"}, []))
        guard = Mock(fast_history=True)
        guard.fetch.side_effect = [(fields, first, True), (fields, last, False)]
        if failure:
            expected = {"closed_duplicate": "duplicate_key", "outside": "scope_date",
                        "calendar": "calendar_gap"}.get(failure, "incomplete_range")
            with pytest.raises(h.RelayError, match=expected):
                b.publish_pages(store, guard, req, CAT[api])
            assert not store.db.execute("SELECT 1 FROM events").fetchone()
        else:
            assert b.publish_pages(store, guard, req, CAT[api]) == "ok"
            assert guard.fetch.call_args.args[1]["offset"] == 2
            assert set(store.db.execute("SELECT day,n FROM events")) == {(d, 1) for d in days}


@pytest.mark.parametrize("target", ["20260618", "20260623"])
def test_theme_budget_includes_nontrading_dates(tmp_path, monkeypatch, target):
    days = {"20260617", "20260618", "20260622", "20260623"}
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    with closing(Store(tmp_path)) as store:
        req = make_req(store, "kpl_concept", target, date(2026, 6, 23), width=4)
        assert target in req.dates
        assert len(req.dates) == 2


@pytest.mark.parametrize("name", ["ggt_top10", "moneyflow_hsgt"])
def test_connect_ranges_resume_at_unconfirmed_sessions(tmp_path, monkeypatch, name):
    days = ["20260105", "20260106", "20260107"]
    monkeypatch.setattr(b, "calendar", lambda *_: (set(days), []))
    fields = list(CAT[name]["columns"])

    def rows(day):
        markets = ["2", "4"] if name == "ggt_top10" else [""]
        count = 10 if name == "ggt_top10" else 1
        return [[dict(trade_date=day, ts_code=str(i), rank=i, market_type=m).get(f, 1) for f in fields]
                for m in markets for i in range(1, count + 1)]

    with closing(Store(tmp_path)) as store:
        req = make_req(store, name, days[-1], date(2026, 1, 7))
        assert req.job.params == dict(start_date=days[0], end_date=days[-1])
        guard = Mock(fast_history=True)
        data = rows(days[0]) + rows(days[2])
        guard.fetch.return_value = fields, [], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            b.publish_pages(store, guard, req, CAT[name])
        guard.fetch.return_value = fields, data + [rows("20260108")[0]], False
        with pytest.raises(h.RelayError, match="scope_date"):
            b.publish_pages(store, guard, req, CAT[name])
        if name == "ggt_top10":
            guard.fetch.return_value = fields, data[:-1], False
            with pytest.raises(h.RelayError, match="incomplete_range"):
                b.publish_pages(store, guard, req, CAT[name])
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        guard.fetch.side_effect = [(fields, data[:1], True), (fields, data[1:], False)]
        assert b.publish_pages(store, guard, req, CAT[name]) == "ok"
        assert guard.fetch.call_args.args[1]["limit"] == 1000
        assert guard.fetch.call_args.args[1]["offset"] == 1
        assert set(store.db.execute("SELECT day,n FROM events")) == {
            (d, len(rows(d))) for d in (days[0], days[-1])}
        assert make_req(store, name, days[1], date(2026, 1, 7)) is None


@pytest.mark.parametrize("variant", ["HK_SZ", "HK_SH", "SZ_HK", "SH_HK"])
def test_stock_connect_lists_require_same_channel_and_verified_blanks(tmp_path, monkeypatch, variant):
    days = {"20260105", "20260106", "20260107", "20260108", "20260109"}
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    name = "stock_hsgt"
    fields = ["ts_code", "trade_date", "type", "type_name"]
    with closing(Store(tmp_path)) as store:
        anchor = ["A", "20260112", variant, "channel"]
        store.save(Job(name, anchor[1], {}, variant), fields, [anchor], 1)
        first = Job(name, "20260105", {"trade_date": "20260105", "type": variant}, variant)
        req = b.paged(store, h.Request(first, "", (first.day,), "main"), date(2026, 1, 12), 366, {})
        assert req.job.params == dict(type=variant, start_date="20260105", end_date="20260109")
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, [["A", d, "OTHER", "channel"] for d in days], False
        with pytest.raises(h.RelayError, match="scope_type"):
            b.publish_pages(store, guard, req, CAT[name])
        empty = [], [], False
        guard.fetch.side_effect = [empty, (fields, [anchor], True), empty, empty, empty]
        assert b.publish_pages(store, guard, req, CAT[name]) == "empty"
        assert all(call.args[1]["type"] == variant for call in guard.fetch.call_args_list)
        assert store.db.execute("SELECT count(*) FROM heads").fetchone() == (1,)
        assert store.db.execute("SELECT count(*) FROM events WHERE state='empty'").fetchone() == (5,)


def test_stock_connect_mixed_reply_only_guides_retries(tmp_path, monkeypatch):
    from collections import Counter
    from types import SimpleNamespace

    days = ["20260105", "20260106", "20260107", "20260108", "20260109",
            "20260112", "20260113", "20260114", "20260115"]
    name, variant = "stock_hsgt", "HK_SH"
    fields = ["ts_code", "trade_date", "type", "type_name"]
    def job(d, channel=variant):
        return h.Request(Job(name, d, {"trade_date": d, "type": channel}, channel), "", (d,), "main")
    pending = [job(days[-1])]
    monkeypatch.setattr(h, "backlog", lambda *a, **kw: (pending, {name: {}}))
    monkeypatch.setattr(h, "bounds", lambda _: date(2026, 1, 16))
    monkeypatch.setattr(b, "calendar", lambda *_: (set(days), []))
    monkeypatch.setattr(h.HistoryGuard, "check", lambda _: None)
    monkeypatch.setattr(h, "quota", lambda *a: dict(supplement_remaining=100, gates=[]))
    monkeypatch.setattr(h, "is_running", lambda *a: False)
    queue = h.ordered_history.Queue(parallel=True, targets=iter(()))
    queue.current, queue.bound = ("A", name), {"floor": "20150101"}
    monkeypatch.setattr(h.ordered_history, "Queue", lambda **kw: queue)
    with closing(Store(tmp_path)) as store:
        def fetch(*args, **kwargs):
            # A partial response must not leave even a negative checkpoint.
            assert not store.db.execute("SELECT 1 FROM events").fetchone()
            key = "rechecked" if queue.connect_cuts else "initial"
            return fields, [[key, d, variant, "channel"] for d in days[5:]], False
        calls = Mock(side_effect=fetch)
        monkeypatch.setattr(h.HistoryGuard, "fetch", calls)
        report = dict(outcomes=Counter())
        assert h.run(store, SimpleNamespace(fast_history=True), tmp_path, report,
                     limit=1, ordered=True, targets=iter(())) == "limited"
        assert [c.args[1]["start_date"] for c in calls.call_args_list] == [days[0], days[5]]
        assert list(store.db.execute("SELECT day,state FROM events ORDER BY day")) == [
            (d, "ok") for d in days[5:]]
        pending[:] = [job(days[0])]
        blank = queue.next(store, None, set(), report)[0]
        assert blank.dates == tuple(reversed(days[:5]))
        pending[:] = [job(days[0], "SZ_HK")]
        assert queue.next(store, None, set(), report)[0].dates == tuple(reversed(days))
        guard = Mock(fast_history=True)
        guard.fetch.return_value = [], [], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            b.publish_pages(store, guard, blank, CAT[name])
        assert store.db.execute("SELECT count(*) FROM events").fetchone() == (4,)


def test_northbound_rankings_only_span_audited_review_dates(tmp_path, monkeypatch):
    name = "hsgt_top10"
    days = ["20150105", "20150106", "20150107", "20150108"]
    monkeypatch.setattr(b, "calendar", lambda *_: (set(days), []))
    monkeypatch.setattr(b.replay, "legacy_audit", lambda: {name: {"review_dates": [*days[:2], days[-1]]}})
    with closing(Store(tmp_path)) as store:
        req = make_req(store, name, days[0], date(2026, 1, 7))
        assert req.dates == (days[1], days[0])
        assert make_req(store, name, days[2], date(2026, 1, 7)) is None
        fields = ["ts_code", "market_type", "rank", "trade_date"]
        rows = [[str(i), "1", i, d] for d in req.dates for i in range(1, 11)]
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, rows[:-1], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            b.publish_pages(store, guard, req, h.replay.meta(name))
        guard.fetch.side_effect = [(fields, rows[:11], True), (fields, rows[11:], False)]
        assert b.publish_pages(store, guard, req, h.replay.meta(name)) == "ok"
        assert guard.fetch.call_args.args[1]["limit"] == 300
        assert guard.fetch.call_args.args[1]["offset"] == 11
        assert store.db.execute("SELECT sum(n) FROM events").fetchone() == (20,)


@pytest.mark.parametrize("name,limit", [("hk_hold", 5000), ("stk_ah_comparison", 2000)])
def test_connect_holdings_and_prices_require_unique_keys(tmp_path, monkeypatch, name, limit):
    opened = {"20260109", "20260112"}
    monkeypatch.setattr(b, "calendar", lambda *_: (opened, []))
    with closing(Store(tmp_path)) as store:
        req = make_req(store, name, "20260112", date(2026, 1, 12))
        assert len(req.dates) == (4 if name == "hk_hold" else 2)
        fields = ["trade_date", "ts_code", "hk_code", "exchange", "code", "name"]
        rows = [[d, "A", "B", "SH", "C", "name"] for d in opened]
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, rows + [rows[-1][:-1]+["other"]], False
        with pytest.raises(h.RelayError, match="duplicate_key"):
            b.publish_pages(store, guard, req, CAT[name])
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        guard.fetch.return_value = fields, rows, False
        assert b.publish_pages(store, guard, req, CAT[name]) == "ok"
        assert guard.fetch.call_args.args[1]["limit"] == limit
        assert {r[0] for r in store.db.execute("SELECT day FROM events")} == opened


def test_ggt_missing_rank_stays_isolated_after_pagination(tmp_path, monkeypatch):
    days = ["20260105", "20260106", "20260107"]
    monkeypatch.setattr(b, "calendar", lambda *_: (set(days), []))
    name = "ggt_top10"
    fields = list(CAT[name]["columns"])
    data = [[dict(trade_date=day, ts_code=str(i), market_type=m,
                  rank=None if day == days[0] and m == "4" and i > 6 else float(i)).get(f, 1)
             for f in fields] for day in days[:2] for m in ("2", "4") for i in range(1, 11)]
    guard = Mock(fast_history=True)
    with closing(Store(tmp_path)) as store:
        req = make_req(store, name, days[-1], date(2026, 1, 7))
        # A malformed next day must still abort the batch before any writes.
        data[-1][fields.index("rank")] = 9.5
        guard.fetch.return_value = fields, data, False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            b.publish_pages(store, guard, req, CAT[name])
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        data[-1][fields.index("rank")] = 10.0
        guard.fetch.side_effect = [(fields, data[:18], True), (fields, data[18:], False)]
        assert b.publish_pages(store, guard, req, CAT[name]) == "quarantine_rank"
        assert guard.fetch.call_args.args[1]["offset"] == 18
        assert list(store.db.execute("SELECT day FROM heads")) == [(days[1],)]
        assert list(store.db.execute(
            "SELECT day,state,n,pages,digest IS NOT NULL FROM events ORDER BY day")) == [
                (days[0], "quarantine_rank", 20, 2, 1), (days[1], "ok", 20, 2, 1)]
        assert make_req(store, name, days[-1], date(2026, 1, 7)) is None


def test_ggt_rank_gaps_do_not_retire_fast_lane(tmp_path, monkeypatch):
    from collections import Counter
    from types import SimpleNamespace

    monkeypatch.setattr(h.HistoryGuard, "check", lambda _: None)
    monkeypatch.setattr(h, "is_running", lambda *a: False)
    monkeypatch.setattr(h, "quota", lambda *a: dict(supplement_remaining=100, gates=[]))
    name = "ggt_top10"
    days = iter(("20260108", "20260107", "20260105"))
    def planned(self, store, clock, denied, report, **kwargs):
        assert name not in denied
        day = next(days)
        job = Job(name, day, {"trade_date": day})
        return [h.Request(job, "trade_date", (day,), "event_pages" if day == "20260107" else "main")]
    monkeypatch.setattr(h.ordered_history.Queue, "next", planned)
    monkeypatch.setattr(b, "publish_pages", Mock(return_value="quarantine_rank"))
    monkeypatch.setattr(h, "execute", Mock(side_effect=[h.RelayError("key_rank"), "ok"]))
    with closing(Store(tmp_path)) as store:
        store.db.execute("INSERT INTO settings VALUES ('first_day','20260109')")
        report = dict(outcomes=Counter())
        assert h.run(store, SimpleNamespace(fast_history=True), tmp_path, report, limit=3,
                     ordered=True, targets=iter(())) == "limited"
        assert report["outcomes"] == {"key_rank": 1, "quarantine_rank": 1, "ok": 1}
        assert store.db.execute("SELECT day,state FROM events").fetchone() == ("20260108", "key_rank")


@pytest.mark.parametrize("name,variant,state", [
    ("stock_hsgt", "HK_SH", "empty"),
    ("limit_list_ths", "涨停池", "no_event"),
])
def test_blank_review_spans_month_starts_without_replacing_probes(tmp_path, monkeypatch, name, variant, state):
    days = {"20160128", "20160129", "20160201", "20160202", "20160203", "20160204"}
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    field = b.GROUP_FIELD[name]
    def job(day):
        return Job(name, day, {"trade_date": day, field: variant}, variant)

    with closing(Store(tmp_path)) as store:
        for day in ("20160125", "20160126", "20160127"):
            store.record(job(day), "empty", pages=5)
        store.record(job("20160201"), state, pages=1)
        anchor = job("20260105")
        cols = ["ts_code", "trade_date", field]
        rows = [["A", anchor.day, variant]]
        store.save(anchor, cols, rows, 1)
        target = job("20160128")
        req = b.paged(store, h.Request(target, "trade_date", (target.day,), "daily_date"),
                      date(2016, 2, 4), 64, {})
        assert set(req.dates) == days - {"20160201"}
        assert req.job.params == {field: variant, "start_date": target.day, "end_date": "20160204"}
        assert h.still_needed(store.db, req)
        guard = Mock(fast_history=True)
        meta = h.replay.meta(name) if name in h.replay.RULES else CAT[name]
        guard.fetch.return_value = cols, [["A", "20160201", variant]], False
        with pytest.raises(h.RelayError, match="scope_date"):
            b.publish_pages(store, guard, req, meta)
        assert h.still_needed(store.db, req)
        empty = [], [], False
        guard.fetch.side_effect = [empty, (cols, rows, True), empty, empty, empty]
        assert b.publish_pages(store, guard, req, meta) == "empty"
        assert list(store.db.execute("SELECT state,pages FROM events WHERE day='20160201'")) == [(state, 1)]
        assert list(store.db.execute("SELECT day FROM heads")) == [(anchor.day,)]
        assert store.db.execute("SELECT count(*) FROM events WHERE day IN ('20160128', '20160129', "
                                "'20160202', '20160203', '20160204') AND state='empty'").fetchone() == (5,)


@pytest.mark.parametrize("boundary", ["retry", "prior_range", "published", "wrong_params", "failed",
                                      "no_anchor", "within_history", "split_retry"])
def test_blank_review_stops_at_uncertain_boundaries(tmp_path, monkeypatch, boundary):
    name, variant = "limit_list_ths", "涨停池"
    days = {"20160128", "20160129", "20160201", "20160202", "20160203", "20160204"}
    monkeypatch.setattr(b, "calendar", lambda *_: (days, []))
    def job(day):
        return Job(name, day, {"trade_date": day, "limit_type": variant}, variant)

    with closing(Store(tmp_path)) as store:
        if boundary != "no_anchor":
            store.save(job("20150106" if boundary == "within_history" else "20260105"), ["ts_code"], [["A"]], 1)
        probe = job("20160201")
        if boundary == "wrong_params":
            probe.params["limit_type"] = "OTHER"
        if boundary == "published":
            store.save(probe, ["ts_code"], [["A"]], 1)
        else:
            store.record(probe, "invalid" if boundary == "failed" else "no_event",
                         pages=5 if boundary == "prior_range" else 1)
        if boundary == "retry":
            store.record(probe, "empty", pages=1)
        target = job("20160128")
        req = b.paged(store, h.Request(target, "trade_date", (target.day,), "daily_date"),
                      date(2016, 2, 4), 31 if boundary == "split_retry" else 64, {})
        assert req.dates == ("20160129", "20160128")


@pytest.mark.parametrize("failure", [None, "prior", "target", "duplicate", "tail", "gap"])
def test_factor_overlap_recovery_requires_two_matching_reads(tmp_path, monkeypatch, failure):
    name = "factor_value"
    previous, day = "20150324", "20150325"
    monkeypatch.setattr(b, "calendar", lambda *_: ({previous, day}, [day] if failure == "gap" else []))
    fields = ["ts_code", "trade_date", "factor_name", "factor_value"]
    first = [[str(i), previous, "de", i] for i in range(2500)]
    second = [[str(i), day, "de", i] for i in range(2500)]
    pair = [row.copy() for row in first + second]
    if failure == "prior":
        pair[0][-1] = -1
    elif failure == "target":
        pair[-1][-1] = -1
    elif failure == "duplicate":
        pair[-1] = pair[-2]
    guard = Mock()
    guard.fetch.side_effect = [(fields, second, False), (fields, pair, failure == "tail")]
    job = Job(name, day, {"trade_date": day, "factor_name": "de"}, "de")
    req = h.Request(job, "trade_date", (day,), "daily_date")
    with closing(Store(tmp_path)) as store:
        store.save(Job(name, previous, {}, "de"), fields, first, 1)
        if failure:
            with pytest.raises(h.RelayError, match="page_overlap"):
                b.recover_factor_overlap(store, guard, req, CAT[name])
            assert not store.published(job)
        else:
            assert b.recover_factor_overlap(store, guard, req, CAT[name]) == 2500
            assert store.published(job)[0] == 2500
        assert store.db.execute("SELECT count(*) FROM events WHERE day=?", (previous,)).fetchone()[0] == 1

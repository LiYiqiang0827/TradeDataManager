from collections import Counter
from contextlib import closing
from datetime import date
from unittest.mock import Mock

import pytest

from coreClient.relay_inventory import get_relay_partitions
from offlineDataManager.scripts.service.relay_sync import financial_history as fh, history as h
from offlineDataManager.scripts.service.relay_sync.store import Job, Store, read_range

CAT = h.catalog()
END = date(2026, 1, 8)
A, B = "000001.SZ", "600519.SH"
STOCKS = [(A, "20251229", "99991231"), (B, "20260101", "99991231")]
FIELDS = ["ts_code", "ann_date", "end_date", "audit_result"]


def plan(store, monkeypatch, api="fina_audit", stocks=STOCKS):
    monkeypatch.setattr(h.supplement, "scopes", lambda *args: stocks)
    return fh.Plan(store.db, api, END)


def test_empty_us_daily_extension_makes_progress_before_next_batch(tmp_path, monkeypatch):
    api = "us_income"
    stocks = [(f"S{i:03d}", "20260108", "99991231") for i in range(128)]
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, stocks)
        guard = Mock(fast_history=True)
        guard.fetch.return_value = [], [], False
        group = queue.next()
        assert len(group.spans) == 64
        fh.execute(store, guard, group, CAT[api], queue, {})
        assert len(fh.pending(store.db, api, END)) == 128
        single = queue.next()
        assert single.spans == group.spans[:1]
        assert fh.execute(store, guard, single, CAT[api], queue, {}) == "no_event"
        assert len(fh.pending(store.db, api, END)) == 127
        assert len(queue.next().spans) == 64
        assert len(plan(store, monkeypatch, api, stocks).next().spans) == 64


@pytest.mark.parametrize("mixed", [False, True])
def test_blank_us_multiyear_groups_allow_annual_checkpoints(tmp_path, monkeypatch, mixed):
    api = "us_cashflow"
    stocks = [(f"S{i:03d}", "20250101", "99991231") for i in range(160)]
    with closing(Store(tmp_path)) as store:
        if mixed:
            extended = [(f"T{i:03d}", "20250101", "99991231") for i in range(33)]
            stocks.extend(extended)
            windows = [(code, lo, "20260107") for code, lo, _ in extended]
            fh.history_write.commit(store, Mock(), Job(api, "20260107", {}), [], 1, windows=windows)
        monkeypatch.setattr(h.supplement, "scopes", lambda *args: stocks)
        queue = fh.Plan(store.db, api, END, recent_limit=32)
        assert bool(queue.short) == mixed
        guard = Mock(fast_history=True)
        guard.fetch.return_value = [], [], False
        for _ in range(4):
            req = queue.next()
            assert len(req.spans) == 32
            fh.execute(store, guard, req, CAT[api], queue, {})
        single = queue.next()
        assert single.spans == (("S000", "20250101", "20260108"),)
        with pytest.raises(h.RelayError, match="incomplete_range"):
            fh.execute(store, guard, single, CAT[api], queue, {})
        assert queue.split(single)
        for _ in range(2):
            assert fh.execute(store, guard, queue.next(), CAT[api], queue, {}) == "no_event"
        assert len(fh.pending(store.db, api, END)) == len(stocks) - 1
        assert len(queue.next().spans) == 32


def test_us_income_sparse_scan_keeps_missing_symbols_pending(tmp_path, monkeypatch):
    stocks = [(f"S{i:03d}", "20150101", "99991231") for i in range(128)]
    api = "us_income"
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, stocks)
        req = queue.next()
        assert len(req.spans) == 64
        fields = ["ts_code", "end_date", "ind_name", "ind_value"]
        guard = Mock(fast_history=True)
        guard.fetch.side_effect = [
            (fields, [["S000", "20151231", "a", 1]], True),
            (fields, [["S063", "20251231", "b", 2]], False),
            ([], [], False),
        ]
        report = {}
        fh.execute(store, guard, req, CAT[api], queue, report)
        other = queue.next()
        assert len(other.spans) == 64
        fh.execute(store, guard, other, CAT[api], queue, report)
        assert [(m.args[1]["limit"], m.args[1]["offset"]) for m in guard.fetch.call_args_list] == [
            (10000, 0), (10000, 1), (10000, 0)]
        assert report == {"accepted_rows": 2, "financial_windows": 2}
        pending = fh.pending(store.db, api, END)
        assert pending == list(req.spans[1:-1] + other.spans)
        assert [queue.next().spans for _ in pending] == [(s,) for s in pending]
        assert queue.next() is None


def test_us_income_dense_pages_and_rejection_reduce_batch(tmp_path, monkeypatch):
    stocks = [(f"S{i:03d}", "20150101", "99991231") for i in range(128)]
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, "us_income", stocks)
        first = queue.next()
        queue.accepted(first.spans[24:], 24, 36000)
        second = queue.next()
        assert len(second.spans) == 16
        assert queue.split(second)
        assert queue.width == 8
        assert queue.next().spans + queue.next().spans == second.spans


def test_batched_cross_year_read_and_sparse_resume(tmp_path, monkeypatch):
    cold = tmp_path / "cold.db"
    cold.touch()
    monkeypatch.setattr(h.archive, "location", lambda _: cold)
    with closing(Store(tmp_path/"tushare_relay", require_archive=True)) as store:
        queue = plan(store, monkeypatch)
        req = queue.next()
        assert req.job.params == dict(ts_code=A+","+B, start_date="20251229", end_date="20260108")
        guard = Mock(fast_history=True)
        guard.fetch.side_effect = [(FIELDS, [[A,"20251230","20250930","old"]], True),
                                   (FIELDS, [[B,"20260102","20251231","new"]], False)]
        result = {}
        assert fh.execute(store, guard, req, CAT["fina_audit"], queue, result) == "ok"
        assert [c.args[1]["offset"] for c in guard.fetch.call_args_list] == [0,1]
        assert result == {"accepted_rows": 2, "financial_windows": 2}
        assert store.db.execute("select count(*) from events").fetchone()[0] == 2
        assert store.db.execute("select count(*) from objects").fetchone()[0] == 1
        assert plan(store, monkeypatch).next() is None
        assert fh.Plan(store.db,"fina_audit",date(2026,1,9)).next().dates == ("20260109",)
        frame = read_range("fina_audit","20251229","20260108",A,root=store.root)
        assert frame.audit_result.tolist() == ["old"]
        assert len(frame.attrs["no_event_days"]) == 10
        before = read_range("fina_audit","20251229","20260108",A,root=store.root,
                            as_of="2014-01-01T00:00:00+08:00")
        assert before.empty and before.attrs["observed_days"] == []
        data = get_relay_partitions("fina_audit", "20251229","20260108", root=tmp_path)
        assert len(data) == 2 and len(data.attrs["financial_windows"]) == 2


def test_missing_stock_is_rechecked_before_any_negative_coverage(tmp_path, monkeypatch):
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch)
        guard = Mock(fast_history=True)
        guard.fetch.return_value = FIELDS, [[A,"20251230","20250930","good"]], False
        fh.execute(store, guard, queue.next(), CAT["fina_audit"], queue, {})
        assert store.db.execute("SELECT variant FROM financial_windows").fetchall() == [(A,)]
        retry = queue.next()
        assert retry.job.params["ts_code"] == B
        guard.fetch.return_value = [], [], False
        assert fh.execute(store, guard, retry, CAT["fina_audit"], queue, {}) == "no_event"
        assert store.db.execute("select count(*) from events").fetchone()[0] == 1
        assert len(read_range("fina_audit","20260101","20260108",B,
                              root=store.root).attrs["no_event_days"]) == 8


@pytest.mark.parametrize("failure", ["scope_ts_code","page_overlap","scope_date","truncated","archive_offline"])
def test_invalid_or_uncommitted_groups_never_advance(tmp_path, monkeypatch, failure):
    with closing(Store(tmp_path, require_archive=True)) as store:
        queue = plan(store, monkeypatch)
        req = queue.next()
        guard = Mock(fast_history=True)
        row = [A,"20251230","20250930","test"]
        second = {"scope_ts_code":[["OTHER","20260102","20251231","a"]],
                  "scope_date":[[A,"20260109","20251231","a"]],
                  "page_overlap":[row], "truncated":[],
                  "archive_offline":[[B,"20260101","20251231","b"]]}[failure]
        guard.fetch.side_effect = [(FIELDS,[row],True),(FIELDS,second,False)]
        with pytest.raises(h.RelayError,match=failure):
            fh.execute(store,guard,req,CAT["fina_audit"],queue,{})
        assert not store.db.execute("select 1 from heads").fetchone()
        assert not fh.has_windows(store.db)
        assert queue.split(req)
        assert [queue.next().job.params["ts_code"] for _ in range(2)] == [A,B]


def test_income_keeps_versions_and_uses_tested_page(tmp_path, monkeypatch):
    with closing(Store(tmp_path)) as store:
        queue = plan(store,monkeypatch,"income")
        guard = Mock(fast_history=True)
        cols = CAT["income"]["key"] + ["eps"]
        base = [A,"20251231","20260103","20260103","1","1"]
        guard.fetch.return_value = cols,[base+[0,1],base+[1,2]],False
        fh.execute(store,guard,queue.next(),CAT["income"],queue,{})
        assert guard.fetch.call_args.args[1]["limit"] == 5000
        frame = read_range("income","20260103","20260103",A,root=store.root)
        assert set(frame.update_flag) == {0,1}


def test_indicator_range_preserves_prior_period_and_existing_day(tmp_path, monkeypatch):
    with closing(Store(tmp_path)) as store:
        queue = plan(store,monkeypatch,"fina_indicator")
        req = queue.next()
        assert req.job.params == {"ts_code": A+","+B}
        cols = CAT["fina_indicator"]["key"]+["eps"]
        guard = Mock(fast_history=True)
        guard.fetch.return_value = cols, [[A,"20250930","20260106",1,0.5],
                                            [A,"20140930","20150101",1,0.3]],False
        fh.execute(store,guard,req,CAT["fina_indicator"],queue,{})
        assert store.db.execute("select day from heads").fetchall() == [("20260106",)]


def test_ordered_lane_requests_joint_history_and_retains_checkpoint(tmp_path,monkeypatch):
    monkeypatch.setattr(h.HistoryGuard,"check",lambda _: None)
    monkeypatch.setattr(h,"quota",lambda *a:dict(supplement_remaining=100,gates=[]))
    monkeypatch.setattr(h,"is_running",lambda *a:False)
    with closing(Store(tmp_path)) as store:
        store.db.execute("INSERT INTO settings VALUES ('first_day','20150106')")
        store.record(Job("fina_audit","20251229",{},A),"no_event")
        plan(store,monkeypatch)
        client = Mock(fast_history=True)
        client.fetch.return_value = FIELDS, [[A,"20260101","20251231","a"],
                                               [B,"20260102","20251231","b"]], False
        report = dict(outcomes=Counter())
        assert h.run(store,client,tmp_path,report,ordered=True,targets=iter([("A","fina_audit")])) == "review"
        assert client.fetch.call_count == 1
        assert client.fetch.call_args.args[1]["start_date"] == "20251230"
        assert report["accepted_rows"] == 2 and report["financial_windows"] == 2


def test_isolated_failure_cools_only_one_security(tmp_path, monkeypatch):
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch)
        assert queue.split(queue.next())
        fh.note_failure(store, queue.next(), "duplicate", {})
        resumed = plan(store, monkeypatch)
        assert resumed.cooling == 1
        assert resumed.next().job.params["ts_code"] == B
        assert resumed.next() is None
        assert not fh.has_windows(store.db)
        store.db.execute("UPDATE financial_attempts SET checked_at='2020-01-01T00:00:00+08:00'")
        assert len(plan(store, monkeypatch).next().spans) == 2


@pytest.mark.parametrize("name,days", [("daily_info", 120), ("idx_anns", 180),
                                      ("index_global", 120), ("stk_account", 365)])
def test_small_feeds_stop_at_published_days(tmp_path, monkeypatch, name, days):
    with closing(Store(tmp_path)) as store:
        calendar = set(fh.dates("20250101", "20251231"))
        monkeypatch.setattr(h.history_batch, "calendar", lambda *_: (calendar, []))
        req = h.supplement.Request(Job(name, "20251231", {}), "", ("20251231",), "daily")
        batch = h.history_batch.paged(store, req, END, 366, {})
        assert len(batch.dates) == days
        store.record(Job(name, "20251229", {}), "no_event")
        assert h.history_batch.paged(store, req, END, 366, {}).dates == ("20251231", "20251230")


@pytest.mark.parametrize("name,rows,reason", [
    ("daily_info", [["A", "20260101", 2]], "incomplete_range"),
    ("index_global", [["A", "20260101", 2], ["A", "20260101", 3]], "duplicate_key"),
])
def test_market_subsets_reject_gaps_or_duplicates(tmp_path, monkeypatch, name, rows, reason):
    with closing(Store(tmp_path)) as store:
        req = h.supplement.Request(Job(name, "20260102", {}), "trade_date",
                                   ("20260102", "20260101"), "event_pages")
        monkeypatch.setattr(h.history_batch, "collect",
                            lambda *_: (["ts_code", "trade_date", "close" if name == "index_global"
                                        else "com_count"], {"20260101": rows}, 1))
        with pytest.raises(h.RelayError, match=reason):
            h.history_batch.publish_pages(store, Mock(), req, CAT[name])
        assert not store.db.execute("SELECT 1 FROM events").fetchone()


@pytest.mark.parametrize("page", [100, 150, 1000, 3000, 5000])
def test_pagination_follows_returned_count_even_with_false_hint(page):
    req = fh.request("forecast", [(A, "20200101", "20260101"), (B, "20200101", "20260101")])
    guard = Mock(fast_history=True)
    many = [[A, "20250404", "20241231", str(i)] for i in range(page)]
    guard.fetch.side_effect = [(FIELDS, many, False), (FIELDS, [[B, "20250301", "20241231", "b"]], False)]
    _, buckets, pages = h.supplement.collect(guard, req, CAT["forecast"])
    assert pages == 2 and sum(map(len, buckets.values())) == page + 1
    assert [(call.args[1]["limit"], call.args[1]["offset"]) for call in
            guard.fetch.call_args_list] == [(5000, 0), (5000, page)]


def test_large_financial_page_rejected_retries_default():
    req = fh.request("fina_audit", [(A, "20200101", "20260101")])
    guard = Mock(fast_history=True)
    guard.fetch.side_effect = [h.RelayError("invalid"),
                               (FIELDS, [[A, "20250301", "20241231", "a"]], False)]
    _, buckets, pages = h.supplement.collect(guard, req, CAT["fina_audit"])
    assert pages == 1 and list(buckets) == ["20250301"]
    assert [call.args[1]["limit"] for call in guard.fetch.call_args_list] == [5000, 1000]


def test_full_rewards_uses_report_date_and_only_quarterly_empty_marks(tmp_path, monkeypatch):
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, "stk_rewards",
                     [(A, "20250601", "99991231"), (B, "20250601", "99991231")])
        req = queue.next()
        assert req.job.params == {"ts_code": A+","+B}
        guard = Mock(fast_history=True)
        fields = list(CAT["stk_rewards"]["columns"])
        def row(code, period):
            data = dict(ts_code=code, ann_date="20260302", end_date=period, name="李", title="董事")
            return [data.get(key, 1) for key in fields]
        guard.fetch.return_value = fields, [row(A,"20251231"), row(A,"20141231"), row(B,"20250630")], False
        fh.execute(store, guard, req, CAT["stk_rewards"], queue, {})
        frame = read_range("stk_rewards", "20250601", "20260108", A, root=store.root)
        assert frame.end_date.tolist() == ["20251231"]
        assert frame.attrs["no_event_days"] == ["20250630","20250930"]
        assert guard.fetch.call_args.args[1]["limit"] == 5000


def test_sparse_and_legacy_checkpoints_leave_disjoint_gaps(tmp_path, monkeypatch):
    with closing(Store(tmp_path)) as store:
        for day in ("20260101", "20260103", "20260104", "20260108"):
            store.record(Job("fina_audit", day, {}, B), "no_event")
        queue = plan(store, monkeypatch, stocks=STOCKS[1:])
        assert set(span for group in queue.todo for span in group) == {
            (B, "20260102", "20260102"), (B, "20260105", "20260107")}
        for _ in range(2):
            req = queue.next()
            guard = Mock(fast_history=True)
            guard.fetch.return_value = FIELDS, [[B,req.dates[0],"20251231","a"]], False
            fh.execute(store, guard, req, CAT["fina_audit"], queue, {})
        assert plan(store, monkeypatch, stocks=STOCKS[1:]).next() is None


def test_vip_large_page_recovers_old_ceiling_only_once(tmp_path, monkeypatch):
    name = "fina_mainbz_vip"
    spec = h.supplement.SPECS[name]
    clock = h.datetime.now(h.CST)
    day = "20191231"
    monkeypatch.setattr(h.supplement, "period_dates", lambda *_: (day,))
    monkeypatch.setitem(h.supplement.VARIANTS, name, ("type", ["D"]))
    with closing(Store(tmp_path)) as store:
        def queued(history):
            return h.supplement.candidates(store.db, clock, [], clock.date(), specs={name: spec},
                                           history_only=history)
        job = Job(name, day, {"period":day, "type":"D"}, "D")
        store.record(job, "page_limit", pages=400)
        assert not queued(False)
        assert queued(True)[0].job.params == job.params
        store.record(job, "page_limit", pages=400)
        assert not queued(True)


def test_wide_express_batch_detects_silent_code_cutoff(tmp_path, monkeypatch):
    stocks = [(f"{i:06}.SZ", "20251201", "99991231") for i in range(1100)]
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, "express", stocks)
        req = queue.next()
        assert len(req.spans) == 1100
        guard = Mock(fast_history=True)
        guard.fetch.return_value = FIELDS, [
            [s[0],"20251230","20250930","a"] for s in stocks[:500]], False
        guard.fetch.side_effect = [guard.fetch.return_value, ([], [], False)]
        with pytest.raises(h.RelayError, match="incomplete_range"):
            fh.execute(store, guard, req, CAT["express"], queue, {})
        assert not fh.has_windows(store.db)
        assert queue.split(req) and len(queue.next().spans) == 550


@pytest.mark.parametrize("api", ["cashflow", "express"])
def test_late_announcement_rechecks_full_history_before_clipping(tmp_path, monkeypatch, api):
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api)
        req = queue.next()
        fields = list(CAT[api]["columns"])

        def row(code, day):
            return [dict(ts_code=code, ann_date=day, f_ann_date=day, end_date="20250930",
                         update_flag="1").get(f, 1) for f in fields]

        guard = Mock(fast_history=True)
        late = row(A, "20260109")
        early = row(B, "20251230")
        valid = [row(A, "20251230"), row(B, "20260104")]
        guard.fetch.side_effect = [(fields, [late], False), (fields, [early, late] + valid, False)]
        report = {}
        assert fh.execute(store, guard, req, CAT[api], queue, report) == "ok"
        first, second = [call.args[1] for call in guard.fetch.call_args_list]
        assert first["end_date"] == "20260108"
        assert second == dict(ts_code=A+","+B, offset=0, limit=5000)
        assert report["announcement_rechecks"] == 1
        assert set(store.db.execute("SELECT variant, day FROM heads")) == {(A, "20251230"), (B, "20260104")}
        assert queue.next() is None


@pytest.mark.parametrize("retry,reason", [
    ([], "incomplete_range"),
    ([[A, "20261301", "20251231"]], "scope_date"),
    ([["OTHER", "20260103", "20251231"]], "scope_ts_code"),
])
def test_announcement_recheck_is_atomic(tmp_path, monkeypatch, retry, reason):
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, "express")
        fields = ["ts_code", "ann_date", "end_date"]
        guard = Mock(fast_history=True)
        guard.fetch.side_effect = [(fields, [[A, "20260110", "20251231"]], False), (fields, retry, False)]
        with pytest.raises(h.RelayError, match=reason):
            fh.execute(store, guard, queue.next(), CAT["express"], queue, {})
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        assert not fh.has_windows(store.db)


def test_only_outside_announcements_do_not_publish(tmp_path, monkeypatch):
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, "express", STOCKS[:1])
        guard = Mock(fast_history=True)
        guard.fetch.return_value = ["ts_code", "ann_date", "end_date"], [[A, "20260110", "20251231"]], False
        assert fh.execute(store, guard, queue.next(), CAT["express"], queue, {}) == "no_event"
        assert guard.fetch.call_count == 2
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        assert store.db.execute("SELECT variant,lo,hi FROM financial_windows").fetchall() == [
            (A, "20251229", "20260108")]


@pytest.mark.parametrize("api", sorted(fh.ADJUSTMENT_EVENTS))
def test_overseas_ex_dates_use_single_code_windows_and_resume(tmp_path, monkeypatch, api):
    code = "00002.HK" if api.startswith("hk_") else "ABEV"
    stocks = [(code, "20140101", "99991231"), ("OTHER", "20251201", "99991231")]
    with closing(Store(tmp_path)) as store:
        store.record(Job(api, "20150101", {}, code), "no_event")
        queue = plan(store, monkeypatch, api, stocks)
        req = queue.next()
        assert req.job.params == dict(ts_code=code, start_date="20150102", end_date="20260108")
        guard = Mock(fast_history=True)
        fields = ["ts_code", "trade_date", "adj_factorA", "adj_factorB"]
        guard.fetch.side_effect = [(fields, [[code, "20251201", 1, 2]], True),
                                   (fields, [[code, "20260106", 3, 4]], False)]
        assert fh.execute(store, guard, req, CAT[api], queue, {}) == "ok"
        assert [a.args[1]["offset"] for a in guard.fetch.call_args_list] == [0, 1]
        assert guard.fetch.call_args.args[1]["limit"] == 5000
        assert store.db.execute("SELECT count(*) FROM events").fetchone()[0] == 3
        assert store.db.execute("SELECT count(*) FROM financial_windows").fetchone()[0] == 1
        frame = read_range(api, "20251201", "20260108", code, root=store.root)
        assert frame.trade_date.tolist() == ["20251201", "20260106"]
        assert len(frame.attrs["no_event_days"]) == 37
        assert fh.pending(store.db, api, END) == [("OTHER", "20251201", "20260108")]


@pytest.mark.parametrize("api", ["hk_adjfactor_backward", "hk_adjfactor_forward"])
def test_hk_adjustment_years_share_turns_with_fresh_issuers(tmp_path, monkeypatch, api):
    stocks = [(f"{i:05}.HK", "20151112", "20260105") for i in range(1, 10)]
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, stocks)
        assert queue.split(queue.next())
        first = queue.next()
        assert first.spans == (("00001.HK", "20151112", "20151231"),)
        guard = Mock(fast_history=True)
        guard.fetch.return_value = [], [], False
        assert fh.execute(store, guard, first, CAT[api], queue, {}) == "no_event"
        assert queue.next().spans == (stocks[1],)
        assert queue.split(queue.next())
        assert queue.next().spans == (("00001.HK", "20160101", "20161231"),)
        assert queue.next().spans == (("00003.HK", "20151112", "20151231"),)
        rest = [req.spans[0] for req in iter(queue.next, None)]
        assert rest[:2] == stocks[3:5]
        assert rest[2] == ("00001.HK", "20170101", "20171231")
        assert [s for s in rest if s[0] not in {"00001.HK", "00003.HK"}] == stocks[3:]
        for code, lo in (("00001.HK", "20170101"), ("00003.HK", "20160101")):
            assert Counter(day for c, a, b in rest if c == code for day in fh.dates(a, b)) == Counter(
                fh.dates(lo, "20260105"))
        # Only the single validated year has a durable checkpoint on restart.
        assert sorted(fh.pending(store.db, api, END)) == [("00001.HK", "20160101", "20260105"), *stocks[1:]]
        assert not store.db.execute("SELECT 1 FROM heads").fetchone()


def test_blank_adjustment_span_requires_annual_checks(tmp_path, monkeypatch):
    api = "hk_adjfactor_backward"
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, [("00002.HK", "20241112", "20260105")])
        req = queue.next()
        guard = Mock(fast_history=True)
        guard.fetch.return_value = [], [], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            fh.execute(store, guard, req, CAT[api], queue, {})
        assert not fh.has_windows(store.db)
        assert queue.split(req)
        first = queue.next()
        assert first.spans == (("00002.HK", "20241112", "20241231"),)
        assert fh.execute(store, guard, first, CAT[api], queue, {}) == "no_event"
        assert queue.next().spans == (("00002.HK", "20250101", "20251231"),)
        assert queue.next().spans == (("00002.HK", "20260101", "20260105"),)
        assert fh.pending(store.db, api, END) == [("00002.HK", "20250101", "20260105")]
        assert not store.db.execute("SELECT 1 FROM heads").fetchone()


@pytest.mark.parametrize("failure", ["duplicate_key", "scope_ts_code", "fields", "scope_date"])
def test_adjustment_windows_reject_bad_rows(tmp_path, monkeypatch, failure):
    api = "us_adjfactor_forward"
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, [("ABEV", "20250101", "99991231")])
        fields = ["ts_code", "trade_date", "adj_factorA", "adj_factorB"]
        rows = [["ABEV", "20251202", 1, 2]]
        if failure == "duplicate_key":
            rows.append(["ABEV", "20251202", 2, 1])
        elif failure == "scope_ts_code":
            rows[0][0] = "OTHER"
        elif failure == "scope_date":
            rows[0][1] = "20240101"
        else:
            fields.pop()
            rows[0].pop()
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, rows, False
        with pytest.raises(h.RelayError, match=failure):
            fh.execute(store, guard, queue.next(), CAT[api], queue, {})
        assert not fh.has_windows(store.db)
        assert not store.db.execute("SELECT 1 FROM heads").fetchone()


@pytest.mark.parametrize("api", ["us_adjfactor_forward", "hk_income", "us_fina_indicator", "hk_daily_adj_backward"])
def test_incremental_overseas_requests_do_not_cross_history_window(tmp_path, monkeypatch, api):
    with closing(Store(tmp_path)) as store:
        code = "00005.HK" if api.startswith("hk_") else "ABEV"
        queue = plan(store, monkeypatch, api, [(code, "20260101", "99991231")])
        guard = Mock(fast_history=True)
        guard.fetch.return_value = [], [], False
        assert fh.execute(store, guard, queue.next(), CAT[api], queue, {}) == "no_event"
        clock = h.datetime(2026, 1, 10, 22, tzinfo=h.CST)
        jobs = h.supplement.candidates(store.db, clock, [], clock.date(), {api: h.supplement.SPECS[api]})
        assert jobs[0].dates == ("20260110", "20260109")


@pytest.mark.parametrize("api", sorted(fh.OVERSEAS))
def test_overseas_reports_batch_by_period_keep_line_items_and_retry_absent_code(tmp_path, monkeypatch, api):
    codes = ["00005.HK", "00018.HK", "00002.HK"] if api.startswith("hk_") else ["ABEV", "AAPL", "MSFT"]
    stocks = [(code, "20250101", "99991231") for code in codes]
    fields = ["ts_code", "end_date", "ind_name", "ind_value"]
    a, b, absent = codes
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, stocks)
        req = queue.next()
        assert req.key == "end_date"
        assert req.job.params == dict(ts_code=",".join(sorted(codes)), start_date="20250101", end_date="20260108")
        guard = Mock(fast_history=True)
        guard.fetch.side_effect = [(fields, [[a, "20250630", "x", 1], [a, "20250630", "y", 2]], True),
                                   (fields, [[b, "20251231", "x", 3]], False)]
        assert fh.execute(store, guard, req, CAT[api], queue, {}) == "ok"
        limit = 5000 if api.endswith("_fina_indicator") else 10000
        assert [(m.args[1]["limit"], m.args[1]["offset"]) for m in guard.fetch.call_args_list] == [
            (limit, 0), (limit, 2)]
        assert store.db.execute("SELECT COUNT(*) FROM events").fetchone() == (2,)
        assert fh.pending(store.db, api, END) == [(absent, "20250101", "20260108")]
        assert sorted(read_range(api, "20250630", "20260108", a, root=store.root).ind_value) == [1, 2]
        retry = queue.next()
        assert retry.job.params["ts_code"] == absent
        guard.fetch.side_effect = None
        guard.fetch.return_value = [], [], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            fh.execute(store, guard, retry, CAT[api], queue, {})
        assert queue.split(retry)
        assert queue.next().spans == ((absent, "20250101", "20251231"),)
        assert queue.next().spans == ((absent, "20260101", "20260108"),)
        assert fh.pending(store.db, api, END) == [(absent, "20250101", "20260108")]


def test_overseas_report_rejections_split_companies_first(tmp_path, monkeypatch):
    api = "hk_income"
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, [("00005.HK", "20150101", "99991231"),
                                                ("00018.HK", "20150101", "99991231")])
        req = queue.next()
        guard = Mock(fast_history=True)
        guard.fetch.return_value = ["ts_code", "end_date"], [["00005.HK", "20250630"]], False
        with pytest.raises(h.RelayError, match="fields"):
            fh.execute(store, guard, req, CAT[api], queue, {})
        assert not fh.has_windows(store.db)
        assert queue.split(req)
        assert queue.next().spans == req.spans[:1]
        assert queue.next().spans == req.spans[1:]


@pytest.mark.parametrize("api", sorted(fh.ADJUSTED_PRICES))
def test_adjusted_daily_annual_resume_and_unique_dates(tmp_path, monkeypatch, api):
    code = "00005.HK" if api.startswith("hk_") else "AACAY"
    with closing(Store(tmp_path)) as store:
        store.record(Job(api, "20250101", {}, code), "no_event")
        queue = plan(store, monkeypatch, api, [(code, "20250101", "99991231")])
        req = queue.next()
        assert req.spans == ((code, "20250102", "20251231"),)
        assert req.key == "trade_date"
        fields = ["ts_code", "trade_date", "open", "high", "low", "close"]
        first = [code, "20250102", 3, 5, 2, 4]
        last = [code, "20251231", 4, 6, 1, 5]
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, [first, first[:-1] + [3]], False
        with pytest.raises(h.RelayError, match="duplicate_key"):
            fh.execute(store, guard, req, CAT[api], queue, {})
        assert not fh.has_windows(store.db)
        guard.fetch.side_effect = [(fields, [first], True), (fields, [last], False)]
        assert fh.execute(store, guard, req, CAT[api], queue, {}) == "ok"
        assert guard.fetch.call_args.args[1]["offset"] == 1
        assert guard.fetch.call_args.args[1]["limit"] == 5000
        assert fh.pending(store.db, api, END) == [(code, "20260101", "20260108")]
        assert queue.next().spans == ((code, "20260101", "20260108"),)
        assert queue.next() is None
        frame = read_range(api, "20250102", "20251231", code, root=store.root)
        assert frame.trade_date.tolist() == ["20250102", "20251231"]
        assert len(frame.attrs["no_event_days"]) == 362


def test_adjusted_daily_blank_year_keeps_legacy_review_windows(tmp_path, monkeypatch):
    api = "hk_daily_adj_forward"
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, [("00005.HK", "20240101", "20241231")])
        req = queue.next()
        guard = Mock(fast_history=True)
        guard.fetch.return_value = [], [], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            fh.execute(store, guard, req, CAT[api], queue, {})
        assert not fh.has_windows(store.db)
        assert queue.split(req)
        retries = list(iter(queue.next, None))
        assert all(len(r.dates) <= 31 for r in retries)
        days = [day for r in retries for day in r.dates]
        assert len(set(days)) == len(days) == 366
        assert sorted(days, reverse=True) == list(req.dates)


def test_catalog_limits_only_recycled_log_space(tmp_path):
    with closing(Store(tmp_path)) as store:
        assert store.db.execute("PRAGMA journal_size_limit").fetchone() == (64 * 1024**2,)
        assert store.db.execute("PRAGMA synchronous").fetchone() == (2,)
        assert store.db.execute("PRAGMA journal_mode").fetchone() == ("wal",)


def test_recent_turn_preserves_single_checks_and_revisits_after_other_sources(tmp_path, monkeypatch):
    ordered = h.ordered_history
    monkeypatch.setattr(ordered, "GROUPS", (("test", "fina_mainbz us_income"),))
    monkeypatch.setattr(ordered.Targets, "RECENT_TURN", 3)
    stocks = [(f"{i:06}.SZ", "20260108", "99991231") for i in range(5)]
    monkeypatch.setattr(h.supplement, "scopes", lambda name, *_:
                        stocks if name == "fina_mainbz" else [("AAA", "20150101", "99991231")])
    targets = ordered.Targets()
    clock = h.datetime(2026, 1, 8, 22, tzinfo=h.CST)
    with closing(Store(tmp_path)) as store:
        queue = ordered.Queue(parallel=True, targets=targets)
        guard = Mock(fast_history=True)
        guard.fetch.return_value = [], [], False
        report = {}
        for size in (3, 1, 1, 1):
            req, = queue.next(store, clock, set(), report)
            assert len(req.spans) == size
            fh.execute(store, guard, req, CAT["fina_mainbz"], queue.financial, report)
            if size == 3:
                assert len(fh.pending(store.db, "fina_mainbz", END)) == 5
        assert queue.next(store, clock, set(), report)[0].job.name == "us_income"
        assert report["recent_pending"] == {"fina_mainbz": 2}
        assert len(fh.pending(store.db, "fina_mainbz", END)) == 2
        other = ordered.Queue(parallel=True, targets=targets)
        req, = other.next(store, clock, set(), {})
        assert [c for c, _, _ in req.spans] == [r[0] for r in stocks[3:]]
        assert next(targets, None) is None


def test_recent_issuer_turn_never_hides_old_gaps_or_overseas(tmp_path, monkeypatch):
    recent = [(f"S{i:03d}", "20260108", "99991231") for i in range(60)]
    stocks = recent + [("OLD", "20150101", "20251231")]
    monkeypatch.setattr(h.supplement, "scopes", lambda *args: stocks)
    with closing(Store(tmp_path)) as store:
        partial = fh.Plan(store.db, "income", END, recent_limit=5)
        assert partial.remaining_recent == 55
        assert "OLD" in [r[0] for r in partial.next().spans]
        assert not fh.Plan(store.db, "us_income", END, recent_limit=5).remaining_recent
        assert not fh.Plan(store.db, "income", END).remaining_recent
        assert len(plan(store, monkeypatch, "fina_mainbz", recent).next().spans) == 30


def test_mainbz_adapts_to_source_density_without_limiting_pages(tmp_path, monkeypatch):
    name = "fina_mainbz"
    stocks = [(f"{i:06}.SZ", "20260101", "99991231") for i in range(15)]
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, name, stocks)
        req = queue.next()
        assert len(req.spans) == 4
        fields = CAT[name]["key"] + ["bz_sales"]
        rows = [[stocks[i % 4][0], "20260105", str(i), "1", "CNY", i] for i in range(2701)]
        guard = Mock(fast_history=True)
        guard.fetch.side_effect = [(fields, rows[i:i+150], i+150 < len(rows))
                                   for i in range(0, len(rows), 150)]
        report = {}
        assert fh.execute(store, guard, req, CAT[name], queue, report) == "ok"
        assert report == {"accepted_rows": 2701, "financial_windows": 4}
        assert [c.args[1]["offset"] for c in guard.fetch.call_args_list] == list(range(0, 2701, 150))
        assert all(c.args[1]["limit"] == 5000 for c in guard.fetch.call_args_list)
        assert len(queue.next().spans) == 3
        queue.accepted([], 3, 48)
        assert queue.width == 6
        resumed = plan(store, monkeypatch, name, stocks)
        assert resumed.next().spans[0][0] == stocks[4][0]


def test_mainbz_interruption_preserves_prior_batch_only(tmp_path, monkeypatch):
    name = "fina_mainbz"
    stocks = [(f"{i:06}.SZ", "20260101", "99991231") for i in range(10)]
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, name, stocks)
        req = queue.next()
        guard = Mock(fast_history=True)
        fields = CAT[name]["key"] + ["bz_sales"]
        rows = [[code, "20260105", "a", "1", "CNY", 1] for code, _, _ in req.spans]
        guard.fetch.return_value = fields, rows, False
        fh.execute(store, guard, req, CAT[name], queue, {})
        second = queue.next()
        row = [second.spans[0][0], "20260105", "a", "1", "CNY", 1]
        guard.fetch.side_effect = [(fields, [row], True), h.RelayError("deferred")]
        with pytest.raises(h.RelayError, match="deferred"):
            fh.execute(store, guard, second, CAT[name], queue, {})
        assert store.db.execute("SELECT count(*) FROM financial_windows").fetchone() == (4,)
        assert plan(store, monkeypatch, name, stocks).next().spans[0] == second.spans[0]


@pytest.mark.parametrize("api", sorted(fh.ADJUSTED_PRICES))
def test_adjusted_price_cross_year_paging_keeps_storage_boundary(tmp_path, monkeypatch, api):
    code = "00700.HK" if api.startswith("hk_") else "MSFT"
    other = "09988.HK" if api.startswith("hk_") else "NVDA"
    stocks = [(ticker, "20150101", "99991231") for ticker in (code, other)]
    fields = ["ts_code", "trade_date", "open", "high", "low", "close"]
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, stocks)
        req = queue.next()
        assert req.spans == ((code, "20150101", "20251231"),)
        days = [d for d in reversed(req.dates) if fh.parse(d).weekday() < 5]
        values = [[code, d, 3, 5, 2, 4] for d in days]
        guard = Mock(fast_history=True)
        guard.fetch.side_effect = [(fields, values[:800], True), (fields, values[800:], False)]
        assert fh.execute(store, guard, req, CAT[api], queue, {}) == "ok"
        assert [(c.args[1]["offset"], c.args[1]["limit"]) for c in guard.fetch.call_args_list] == [
            (0, 5000), (800, 5000)]
        assert store.db.execute("SELECT count(*) FROM heads").fetchone() == (len(days),)
        assert queue.next().spans == ((code, "20260101", "20260108"),)
        assert queue.next().spans == ((other, "20150101", "20251231"),)
        assert (code, "20260101", "20260108") in fh.pending(store.db, api, END)


@pytest.mark.parametrize("missing", ["prefix", "suffix", "middle", "year", "all"])
def test_multiyear_price_gap_does_not_advance_windows(tmp_path, monkeypatch, missing):
    api, code = "hk_daily_adj_forward", "00700.HK"
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, [(code, "20231115", "20250301")])
        req = queue.next()
        omit = {"prefix": lambda d: d < "20231201", "suffix": lambda d: d > "20250201",
                "middle": lambda d: d.startswith("202408"), "year": lambda d: d.startswith("2024"),
                "all": lambda _: True}[missing]
        fields = ["ts_code", "trade_date", "open", "high", "low", "close"]
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, [[code, d, 3, 5, 2, 4] for d in req.dates if not omit(d)], False
        with pytest.raises(h.RelayError, match="incomplete_range"):
            fh.execute(store, guard, req, CAT[api], queue, {})
        assert not fh.has_windows(store.db)
        assert not store.db.execute("SELECT 1 FROM heads").fetchone()
        assert queue.split(req)
        assert [r.spans[0] for r in iter(queue.next, None)] == [
            (code, "20231115", "20231231"), (code, "20240101", "20241231"),
            (code, "20250101", "20250301")]


def test_multiyear_price_resume_after_chunk_interruption(tmp_path, monkeypatch):
    api, code = "us_daily_adj_backward", "MSFT"
    stocks = [(code, "20230101", "99991231")]
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, stocks)
        req = queue.next()
        guard = Mock(fast_history=True)
        fields = ["ts_code", "trade_date", "open", "high", "low", "close"]
        guard.fetch.return_value = fields, [[code, d, 3, 5, 2, 4] for d in req.dates], False
        guard.check.side_effect = [None, None, h.RelayError("deferred")]
        with pytest.raises(h.RelayError, match="deferred"):
            fh.execute(store, guard, req, CAT[api], queue, {})
        assert store.db.execute("SELECT count(*) FROM heads").fetchone() == (183,)
        resume = plan(store, monkeypatch, api, stocks).next()
        assert resume.spans == ((code, "20230703", "20251231"),)


@pytest.mark.parametrize("api", ["us_daily_adj_forward", "us_adjfactor_backward"])
def test_us_quote_priority_keeps_unconfirmed_and_excludes_out_of_scope(tmp_path, monkeypatch, api):
    dense = [f"B{i}" for i in range(8)]
    stocks = [(code, "20150101", "20251231") for code in ["AAA", "AAB", *dense]]
    with closing(Store(tmp_path)) as store:
        for day in ("20150102", "20251231"):
            rows = [[code, day, 10] for code in dense + ["EXTRA"]]
            rows.append(["AAA", day, None])
            if day == "20251231":
                rows.append(["AAB", day, 10])
            store.save(Job("us_daily", day, {}), ["ts_code", "trade_date", "close"], rows, 1)
        queue = plan(store, monkeypatch, api, stocks)
        spans = [req.spans[0] for req in iter(queue.next, None)]
        assert [span[0] for span in spans] == [*dense[:7], "AAA", dense[7], "AAB"]
        assert sorted(spans) == stocks
        assert fh.pending(store.db, api, END) == stocks


def test_blank_us_price_rotation_keeps_every_unchecked_day(tmp_path, monkeypatch):
    api = "us_daily_adj_backward"
    stocks = [(code, "20230101", "20251231") for code in ("AAA", "BBB")]
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, stocks)
        guard = Mock(fast_history=True)
        guard.fetch.return_value = [], [], False
        req = queue.next()
        for window in (stocks[0], ("AAA", "20230101", "20231231")):
            assert req.spans == (window,)
            with pytest.raises(h.RelayError, match="incomplete_range"):
                fh.execute(store, guard, req, CAT[api], queue, {})
            assert queue.split(req)
            req = queue.next()
        assert req.spans == (("AAA", "20230101", "20230124"),)
        assert fh.execute(store, guard, req, CAT[api], queue, {}) == "no_event"
        assert queue.next().spans == (stocks[1],)
        rest = list(iter(queue.next, None))
        assert all(r.spans[0][0] == "AAA" for r in rest)
        assert Counter(d for r in [req, *rest] for d in r.dates) == Counter(fh.dates(*stocks[0][1:]))
        assert fh.pending(store.db, api, END) == [stocks[1], ("AAA", "20230125", "20251231")]
        assert not store.db.execute("SELECT 1 FROM heads").fetchone()


def test_us_etf_full_interval_paging_cutover_and_daily_resume(tmp_path, monkeypatch):
    api, code = "us_etf_daily", "SPY"
    stocks = [(code, "20150101", "99991231")]
    fields = ["ts_code", "trade_date", "open", "high", "low", "close"]
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, stocks)
        req = queue.next()
        assert req.spans == ((code, "20150101", "20251231"),)
        assert req.job.variant == code and req.job.params["ts_code"] == code
        values = [[code, d, 3, 5, 2, 4] for d in req.dates]
        guard = Mock(fast_history=True)
        guard.fetch.side_effect = [(fields, values[:1000], False), (fields, values[1000:], False)]
        report = {}
        assert fh.execute(store, guard, req, CAT[api], queue, report) == "ok"
        assert [(c.args[1]["offset"], c.args[1]["limit"]) for c in guard.fetch.call_args_list] == [
            (0, 6000), (1000, 6000)]
        assert report["accepted_rows"] == len(values)
        hot = queue.next()
        assert hot.spans == ((code, "20260101", "20260108"),)
        assert plan(store, monkeypatch, api, stocks).next().spans == hot.spans
        daily, = h.supplement.candidates(store.db, h.datetime(2026, 1, 8, 22, tzinfo=h.CST),
                                         [], END, {api: h.supplement.SPECS[api]})
        assert daily.job.params == hot.job.params
        guard.fetch.side_effect = [(fields, [[code, "20260102", 3, 5, 2, 4]], False)]
        assert fh.execute(store, guard, hot, CAT[api], queue, {}) == "ok"
        frame = read_range(api, "20251231", "20260102", code, root=store.root)
        assert sorted(frame.trade_date) == ["20251231", "20260102"]
        assert frame.attrs["no_event_days"] == ["20260101"]
        assert plan(store, monkeypatch, api, stocks).next() is None


@pytest.mark.parametrize("flag", [None, 0, 1])
def test_etf_long_range_requires_known_closures_and_never_overwrites(tmp_path, monkeypatch, flag):
    api, code = "us_etf_daily", "AAA"
    stocks = [(code, "20250601", "20250731")]
    fields = ["ts_code", "trade_date", "open", "high", "low", "close"]
    with closing(Store(tmp_path)) as store:
        store.save(Job(api, "20250601", {}, code), fields, [[code, "20250601", 3, 5, 2, 4]], 1)
        queue = plan(store, monkeypatch, api, stocks)
        req = queue.next()
        assert req.spans == ((code, "20250602", "20250731"),)
        skip = "20250704"
        if flag is not None:
            store.save(Job("us_tradecal", skip, {}), ["cal_date", "is_open"], [[skip, flag]], 1)
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, [[code, d, 3, 5, 2, 4] for d in req.dates if d != skip], False
        if flag == 0:
            assert fh.execute(store, guard, req, CAT[api], queue, {}) == "ok"
            assert not fh.pending(store.db, api, END)
        else:
            with pytest.raises(h.RelayError, match="incomplete_range"):
                fh.execute(store, guard, req, CAT[api], queue, {})
            assert not fh.has_windows(store.db)
            assert queue.split(req)
            assert all(len(r.dates) <= 31 for r in iter(queue.next, None))
        assert store.db.execute("SELECT count(*) FROM events WHERE api=? AND day='20250601'",
                                (api,)).fetchone() == (1,)


def test_etf_late_calendar_keeps_unconfirmed_tail_for_resume(tmp_path, monkeypatch):
    api, code = "us_etf_daily", "SPY"
    stocks = [(code, "20251101", "20260108")]
    fields = ["ts_code", "trade_date", "open", "high", "low", "close"]
    with closing(Store(tmp_path)) as store:
        days = fh.dates("20251101", "20251228")
        for day in days:
            store.save(Job("us_tradecal", day, {}), ["cal_date", "is_open"],
                       [[day, int(fh.parse(day).weekday() < 5)]], 1)
        queue = plan(store, monkeypatch, api, stocks)
        bulk = queue.next()
        assert bulk.dates == days
        assert queue.next().spans == ((code, "20251229", "20251231"),)
        assert queue.next().spans == ((code, "20260101", "20260108"),)
        assert queue.next() is None
        assert not fh.has_windows(store.db)
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, [[code, d, 3, 5, 2, 4] for d in days
                                            if fh.parse(d).weekday() < 5], False
        assert fh.execute(store, guard, bulk, CAT[api], queue, {}) == "ok"
        assert fh.pending(store.db, api, END) == [(code, "20251229", "20260108")]
        assert plan(store, monkeypatch, api, stocks).next().spans == ((code, "20251229", "20251231"),)


@pytest.mark.parametrize("api", ["us_income", "us_cashflow", "us_balancesheet", "us_fina_indicator"])
def test_us_statement_priority_keeps_every_pending_issuer(tmp_path, monkeypatch, api):
    peer = "us_cashflow" if api == "us_income" else "us_income"
    symbols = [f"B{i:03d}" for i in range(80)]
    stocks = [(code, "20150101", "20251231") for code in ["AAA", "AAB", *symbols]]
    with closing(Store(tmp_path)) as store:
        for code in [*symbols, "EXTRA"]:
            store.save(Job(peer, "20251231", {}, code), ["ts_code"], [[code]], 1)
        queue = plan(store, monkeypatch, api, stocks)
        spans = [span for req in iter(queue.next, None) for span in req.spans]
        assert [span[0] for span in spans[:8]] == [*symbols[:7], "AAA"]
        assert sorted(spans) == stocks
        assert fh.pending(store.db, api, END) == stocks


def test_us_statement_quotes_only_change_order(tmp_path, monkeypatch):
    api = "us_income"
    stocks = [(code, "20150101", "20251231") for code in ["A", "B", "C", "D"]]
    with closing(Store(tmp_path)) as store:
        store.save(Job("us_cashflow", "20251231", {}, "C"), ["ts_code"], [["C"]], 1)
        store.save(Job("us_daily", "20251231", {}), ["ts_code", "close"], [["B", 1], ["A", None]], 1)
        store.save(Job("us_daily", "20260109", {}), ["ts_code", "close"], [["D", 2]], 1)
        queue = plan(store, monkeypatch, api, stocks)
        assert [span[0] for span in queue.next().spans] == ["B", "C", "A", "D"]
        assert fh.pending(store.db, api, END) == stocks


def test_rewards_dedup_preserves_distinct_contracts_and_offsets(tmp_path, monkeypatch):
    api = "stk_rewards"
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, [(A, "20250601", "99991231")])
        req = queue.next()
        fields = ["ts_code", "ann_date", "end_date", "name", "title", "reward", "hold_vol"]
        original = [A, "20260302", "20251231", "李", "董事", 10, 1]
        changed = original[:-2] + [12, 1]
        guard = Mock(fast_history=True)
        guard.fetch.side_effect = [(fields, [original, original, changed], True),
                                   (fields, [[A, "20260302", "20250930", "李", "董事", 8, 1]], False)]
        fh.execute(store, guard, req, CAT[api], queue, {})
        frame = read_range(api, "20250601", "20260108", A, root=store.root)
        assert sorted(frame.reward) == [8, 10, 12]
        assert guard.fetch.call_args_list[1].args[1]["offset"] == 3
        guard.fetch.side_effect = [(fields, [original, original], True), (fields, [original], False)]
        with pytest.raises(h.RelayError, match="page_overlap"):
            fh.supplement.collect(guard, req, CAT[api])


def test_us_indicator_wide_batch_preserves_each_listing_window(tmp_path, monkeypatch):
    api = "us_fina_indicator"
    codes = [f"S{i:03d}" for i in range(48)]
    stocks = [(code, "20250101" if i < 24 else "20250601", "99991231")
              for i, code in enumerate(codes)]
    with closing(Store(tmp_path)) as store:
        queue = plan(store, monkeypatch, api, stocks)
        req = queue.next()
        assert len(req.spans) == 48
        fields = ["ts_code", "end_date", "value"]
        rows = [[code, "20251231", i] for i, code in enumerate(codes)]
        rows.append([codes[-1], "20250331", 8])
        guard = Mock(fast_history=True)
        guard.fetch.return_value = fields, rows, False
        report = {}
        fh.execute(store, guard, req, CAT[api], queue, report)
        assert report["accepted_rows"] == 48
        assert not store.published(Job(api, "20250331", {}, codes[-1]))
        assert not fh.pending(store.db, api, END)

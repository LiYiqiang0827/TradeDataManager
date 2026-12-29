from contextlib import closing
from datetime import date, datetime, timedelta
from unittest.mock import Mock

import pytest

from offlineDataManager.scripts.service.relay_sync import supplement as s, transport as tr
from offlineDataManager.scripts.service.relay_sync.store import read_range
from offlineDataManager.scripts.service.relay_sync.monitor import quota
from scripts.install_relay_job import plist


CLOCK = datetime(2026, 1, 6, 22, tzinfo=s.CST)


def test_plans(tmp_path):
    with closing(s.Store(tmp_path)) as store:
        jobs = s.candidates(store.db, CLOCK, ["20251231", "20260105"], CLOCK.date())
    meta = s.catalog()
    assert not set(j.job.name for j in jobs).intersection(s.default_names(meta))
    assert len({j.job.id for j in jobs}) == len(jobs)
    assert not any(j.job.name.startswith("rt_") for j in jobs)
    for req in jobs:
        job = req.job
        assert all(day[:4] == job.day[:4] for day in req.dates)
        assert set(job.params) <= set(meta[job.name]["params"])
        assert not req.key or req.key in meta[job.name]["columns"]
        assert "{" not in str(list(job.params.values()))
    assert {j.job.variant for j in jobs if j.job.name == "fut_basic"} == set(s.VARIANTS["fut_basic"][1])
    assert plist(tmp_path, tmp_path, supplement=True)["Label"].endswith(".supplement")


def test_split_month_no_fabricated_history_and_resume(tmp_path):
    with closing(s.Store(tmp_path)) as store:
        name = "monetary_policy"
        specs = {name: s.SPECS[name]}
        first = s.candidates(store.db, CLOCK, [], CLOCK.date(), specs)[0]
        assert first.job.params == {"start_date": "20260101", "end_date": "20260106"}
        client = Mock()
        client.fetch.return_value = ["pub_date", "title"], [["2026-01-02", "report"]], False
        result = s.collect(client, first, s.catalog()[name])
        assert s.publish(store, first, *result) == "ok"
        frame = read_range(name, "20260101", "20260106", root=tmp_path)
        assert frame.title.tolist() == ["report"] and len(frame.attrs["no_event_days"]) == 5
        assert s.candidates(store.db, CLOCK, [], CLOCK.date(), specs)[0].job.day == "20251231"
        tomorrow = CLOCK + timedelta(days=1)
        assert s.candidates(store.db, tomorrow, [], tomorrow.date(), specs)[0].job.day == "20260107"


def test_reject_mixed_dates_and_repeated_pages(tmp_path):
    name = "us_tradecal"
    req = s.build_request(name, s.SPECS[name], ("20260106",))
    client = Mock()
    for day, error in [("20260105", "scope_date"), ("20260106", "page_overlap")]:
        client.fetch.return_value = ["cal_date", "is_open"], [[day, "1"]], True
        with pytest.raises(s.RelayError, match=error):
            s.collect(client, req, s.catalog()[name])


def test_supplement_has_own_budget_and_obeys_shared_rejections(tmp_path, monkeypatch):
    tick = [CLOCK.timestamp()]
    monkeypatch.setattr(tr, "time", lambda: tick[0])
    with closing(tr.Client("https://example.invalid", "test", tmp_path, supplement=True)) as client:
        client._reserve("us_tradecal", 10)
        q = quota(tmp_path, CLOCK)
        assert q["supplement_calls"] == 1 and q["regular_calls"] == 0
        client._record("us_tradecal", "rate", "120")
        with pytest.raises(s.RelayError, match="rate"):
            client._reserve("hk_tradecal", 10)
        with pytest.raises(s.RelayError, match="invalid"):
            client.fetch("stk_mins", {})


@pytest.mark.parametrize("name", ["balancesheet", "forecast"])
def test_dynamic_financial_scope_and_retry_after_bad_unscoped_request(tmp_path, monkeypatch, name):
    monkeypatch.setattr(s, "scopes", lambda *args: [("000001.SZ", "19940101", "99991231")])
    with closing(s.Store(tmp_path)) as store:
        store.record(s.Job(name, "20260106", {"ann_date": "20260106"}), "invalid")
        req = s.candidates(store.db, CLOCK, [], CLOCK.date(), {name: s.SPECS[name]})[0]
        assert req.job.variant == "000001.SZ"
        assert req.job.params == {"ts_code": "000001.SZ", "start_date": "20260101", "end_date": "20260106"}
        client = Mock()
        client.fetch.return_value = ["ann_date", "ts_code"], [["20260106", "000002.SZ"]], False
        with pytest.raises(tr.RelayError, match="scope_ts_code"):
            s.collect(client, req, s.catalog()[name])


def test_live_only_in_open_session_and_fresh(tmp_path, monkeypatch):
    code = "510300.SH"
    monkeypatch.setattr(s, "scopes", lambda *args: [(code, "20150101", "99991231")])
    with closing(s.Store(tmp_path)) as store:
        name = "rt_etf_k"
        specs = {name: s.SPECS[name]}
        session = CLOCK.replace(hour=10)
        assert not s.candidates(store.db, CLOCK, ["20260106"], CLOCK.date(), specs)
        assert not s.candidates(store.db, session, [], CLOCK.date(), specs)
        req = s.candidates(store.db, session, ["20260106"], CLOCK.date(), specs)[0]
        assert req.job.params == {"ts_code": code}
        client = Mock()
        client.fetch.return_value = ["trade_time", "ts_code"], [["2026-01-05 10:01:00", code]], False
        with pytest.raises(tr.RelayError, match="stale_live"):
            s.collect(client, req, s.catalog()[name])


def test_scoped_minute_range_without_duplicate_timestamps():
    name = "ft_mins"
    req = s.build_request(name, s.SPECS[name], ("20260106", "20260105"), "A2605.DCE",
                          {"ts_code": "A2605.DCE"})
    assert req.job.params["start_date"] == "2026-01-05 00:00:00"
    assert req.job.params["end_date"] == "2026-01-06 23:59:59"
    client = Mock()
    client.fetch.return_value = ["trade_time", "ts_code", "close"], [
        ["2026-01-05 10:01:00", "A2605.DCE", close] for close in (11, 12)], False
    with pytest.raises(tr.RelayError, match="duplicate_time"):
        s.collect(client, req, s.catalog()[name])


def test_exchange_snapshot_and_duplicate_symbol_guard():
    name = "fut_basic"
    req = s.build_request(name, s.SPECS[name], ("20260106",), "CZCE", {"exchange": "CZCE"})
    client = Mock()
    client.fetch.return_value = ["exchange", "ts_code", "name"], [
        ["CZCE", f"C{i}.ZCE", str(i)] for i in range(3018)], False
    result = s.collect(client, req, s.catalog()[name])
    assert result[2] == 1 and len(result[1]["20260106"]) == 3018
    assert client.fetch.call_args.args[1]["limit"] == 10000
    client.fetch.return_value[1].append(["CZCE", "C0.ZCE", "other"])
    with pytest.raises(tr.RelayError, match="duplicate_contract"):
        s.collect(client, req, s.catalog()[name])


def test_live_calendar_is_independent_of_yesterday_cutoff(tmp_path):
    import sqlite3
    with closing(sqlite3.connect(tmp_path / "db_cn_basic.db")) as calendar, calendar:
        calendar.execute("CREATE TABLE tbl_cn_tradecal(exchange,cal_date,is_open)")
        calendar.execute("INSERT INTO tbl_cn_tradecal VALUES('SSE','20260106',1)")
        calendar.execute("INSERT INTO tbl_cn_tradecal VALUES('SSE','20260107',0)")
    with closing(s.Store(tmp_path / "tushare_relay")) as store:
        today = CLOCK.replace(hour=10)
        assert s.live_slot("rt_etf_min", today, ["20260105"], store.db)
        assert not s.live_slot("rt_etf_min", today + timedelta(days=1), ["20260105"], store.db)


def test_deferred_does_not_monopolize_next_batch():
    previous = ("deferred", CLOCK.isoformat())
    assert not s.eligible(previous, "20260105", "daily_date", CLOCK + timedelta(minutes=5))
    assert s.eligible(previous, "20260105", "daily_date", CLOCK + timedelta(minutes=31))


def test_rate_interrupted_pages_yield_to_unattempted_sources(tmp_path):
    name = "dc_concept_cons"
    with closing(s.Store(tmp_path)) as store:
        job = s.Job(name, "20260106", {"trade_date": "20260106"})
        store.record(job, "rate", pages=101)
        checked = datetime.fromisoformat(s.latest(store.db)[job.id][1])
        specs = {api: s.SPECS[api] for api in (name, "kpl_concept")}
        queue = s.candidates(store.db, checked, ["20260106"], CLOCK.date(), specs)
        assert [r.job.name for r in queue] == ["kpl_concept"]
        assert not store.published(job)
        assert s.eligible(("rate", checked.isoformat()), job.day, "daily_date",
                          checked + timedelta(minutes=31))


def test_report_rotation_under_100_pages_retries_same_partition_only(tmp_path, monkeypatch):
    name = "fina_mainbz_vip"
    with closing(s.Store(tmp_path)) as store:
        def report(day, kind):
            return s.build_request(name, s.SPECS[name], [day], kind, {"type": kind}).job

        bound = s.ProgressGuard(Mock(), tmp_path, tmp_path, 1500)
        bound.progress = {}
        job = report("20260630", "I")
        store.record(job, "deferred", pages=98)
        monkeypatch.setattr(s.time, "monotonic", lambda: 1000)
        assert s.request_guard(bound, store.db, job, 1500) is bound
        assert s.request_guard(bound, store.db, report("20260630", "P"), None) is bound
        assert s.request_guard(bound, store.db, report("20260331", "I"), None) is bound
        guard = s.request_guard(bound, store.db, job, None)
        assert guard.until == 6400 and bound.until == 1500
        assert guard.progress is bound.progress and not store.published(job)
        (tmp_path / "supplement.pause").touch()
        with pytest.raises(s.RelayError, match="deferred"):
            guard.page_checkpoint(1, 100)
        store.record(job, "rate", pages=98)
        assert s.request_guard(bound, store.db, job, None) is bound


def test_long_report_retry_is_scoped_to_report_type(tmp_path, monkeypatch):
    name = "fina_mainbz_vip"
    with closing(s.Store(tmp_path)) as store:
        bound = s.ProgressGuard(Mock(), tmp_path, tmp_path, 1500)
        bound.progress = {}
        def report(kind):
            return s.build_request(name, s.SPECS[name], ["20260630"], kind, {"type": kind}).job

        job = report("D")
        store.record(job, "rate", pages=13)
        assert s.request_guard(bound, store.db, job, None) is bound
        store.record(job, "deferred", pages=132)
        assert s.request_guard(bound, store.db, job, 1500) is bound
        assert s.request_guard(bound, store.db, report("I"), None) is bound
        monkeypatch.setattr(s.time, "monotonic", lambda: 1000)
        guard = s.request_guard(bound, store.db, job, None)
        assert guard.until == 6400 and bound.until == 1500
        assert guard.client is bound.client and not store.published(job)


@pytest.mark.parametrize("name,threshold", [
    ("dc_concept_cons", 100), ("ths_member", 100), ("ccass_hold_detail", 50),
    ("tdx_member", 70), ("etf_sz_cons", 70),
])
def test_large_retry_gets_a_local_deadline_only_in_auto_mode(tmp_path, monkeypatch, name, threshold):
    with closing(s.Store(tmp_path)) as store:
        bound = s.ProgressGuard(Mock(), tmp_path, tmp_path, 1500)
        bound.progress = {}
        job = s.Job(name, "20260106", {"trade_date": "20260106"})
        assert s.request_guard(bound, store.db, job, None) is bound
        store.record(job, "deferred", pages=threshold - 1)
        assert s.request_guard(bound, store.db, job, None) is bound
        store.record(job, "deferred", pages=threshold)
        assert s.request_guard(bound, store.db, job, 1500) is bound
        other = s.Job("dc_concept", job.day, job.params)
        assert s.request_guard(bound, store.db, other, None) is bound
        monkeypatch.setattr(s.time, "monotonic", lambda: 1000)
        guard = s.request_guard(bound, store.db, job, None)
        expected = 2200 if name in ("tdx_member", "etf_sz_cons") else 6400
        assert guard.until == expected and bound.until == 1500
        if expected == 2200:
            fresh = s.ProgressGuard(bound.client, tmp_path, tmp_path, 2500)
            fresh.progress = {}
            assert s.request_guard(fresh, store.db, job, None).until == 2500
        assert guard.client is bound.client and guard.progress is bound.progress
        from offlineDataManager.scripts.service.relay_sync import auction
        with monkeypatch.context() as patch:
            patch.setattr(auction, "MIN_DISK", 0)
            patch.setattr(auction, "outside_daily", lambda clock: False)
            with pytest.raises(s.RelayError, match="deferred"):
                guard.fetch(name, job.params)
            bound.client.fetch.assert_not_called()
        (tmp_path / "supplement.pause").touch()
        with pytest.raises(s.RelayError, match="deferred"):
            guard.page_checkpoint(101, 10100)
        monkeypatch.setattr(s.time, "monotonic", lambda: expected + 1)
        with pytest.raises(s.RelayError, match="deferred"):
            guard.check()
        assert not store.published(job)



@pytest.mark.parametrize("name", ["fund_aum_amc_kofia", "stk_trend_kofia"])
def test_kofia_one_day_still_rejects_overlap(tmp_path, name):
    with closing(s.Store(tmp_path)) as store:
        req = s.candidates(store.db, CLOCK, [], CLOCK.date(), {name: s.SPECS[name]})[0]
        assert req.job.params == {"start_date": "20260106", "end_date": "20260106"}
        assert req.dates == ("20260106",)
        client = Mock()
        fields = ["trade_date", "company_name"]
        client.fetch.return_value = fields, [["20260106", "A"]], True
        with pytest.raises(s.RelayError, match="page_overlap"):
            s.collect(client, req, s.catalog()[name])
        if name == "fund_aum_amc_kofia":
            assert client.fetch.call_args.args[1]["limit"] == 9000
        assert not store.published(req.job)
        client.fetch.return_value = fields, [["20260105", "A"]], False
        with pytest.raises(s.RelayError, match="scope_date"):
            s.collect(client, req, s.catalog()[name])
        client.fetch.return_value = fields, [["20260106", "A"]], False
        result = s.collect(client, req, s.catalog()[name])
        assert s.publish(store, req, *result) == "ok"
        assert store.published(req.job)[0] == 1


@pytest.mark.parametrize("market,code", [("hk", "00001.HK"), ("us", "AAPL")])
@pytest.mark.parametrize("series", ["adjfactor", "daily_adj"])
@pytest.mark.parametrize("direction", ["forward", "backward"])
def test_overseas_adjustments_require_one_published_symbol(
    tmp_path, monkeypatch, market, code, series, direction
):
    name = f"{market}_{series}_{direction}"
    specs = {name: s.SPECS[name]}
    with closing(s.Store(tmp_path)) as store:
        store.record(s.Job(name, "20260106", {"trade_date": "20260106"}), "invalid")
        waiting = {}
        assert not s.candidates(store.db, CLOCK, [], CLOCK.date(), specs, waiting)
        assert waiting[name] == f"needs_{market}_basic"
        monkeypatch.setattr(s, "scopes", lambda *args: [(code, "20260102", "99991231")])
        req, = s.candidates(store.db, CLOCK, [], CLOCK.date(), specs)
        assert req.job.variant == code
        assert req.job.params == {"ts_code": code, "start_date": "20260102", "end_date": "20260106"}
        client = Mock()
        fields = ["trade_date", "ts_code"]
        client.fetch.return_value = fields, [["20260105", "OTHER"]], False
        with pytest.raises(s.RelayError, match="scope_ts_code"):
            s.collect(client, req, s.catalog()[name])
        client.fetch.return_value = fields, [["20260105", code]], False
        result = s.collect(client, req, s.catalog()[name])
        assert s.publish(store, req, *result) == "ok"
        assert s.latest(store.db)[name, "20260105", code][0] == "ok"
        assert s.latest(store.db)[name, "20260106", code][0] == "no_event"
        assert s.latest(store.db)[name, "20260106", ""][0] == "invalid"


def test_option_snapshot_uses_exchange_and_preserves_contract_codes(tmp_path, monkeypatch):
    from offlineDataManager.scripts.service.relay_sync import scope_sources

    name = "opt_basic"
    monkeypatch.setattr(scope_sources, "universe", lambda *args: [
        {"ts_code": "OPP.DCE", "exchange": "DCE"}, {"ts_code": "OPM.DCE", "exchange": "DCE"},
        {"ts_code": "OP510050.SH"}, {"exchange": ""}
    ])
    with closing(s.Store(tmp_path)) as store:
        store.record(s.Job(name, "20260106", {}), "invalid")
        req, = s.candidates(store.db, CLOCK, [], CLOCK.date(), {name: s.SPECS[name]})
        assert req.job.params == {"exchange": "DCE"}
        assert req.job.variant == "DCE"
        fields = ["ts_code", "exchange", "opt_code"]
        client = Mock()
        client.fetch.return_value = fields, [["10000001.SH", "SSE", "OP510050.SH"]], False
        with pytest.raises(s.RelayError, match="scope_exchange"):
            s.collect(client, req, s.catalog()[name])
        rows = [["P2207-C-8000.DCE", req.job.variant, value] for value in ("OPP2207.DCE", "OPP2208.DCE")]
        client.fetch.return_value = fields, rows, False
        with pytest.raises(s.RelayError, match="duplicate_contract"):
            s.collect(client, req, s.catalog()[name])
        rows[1][0] = "P2208-P-8000.DCE"
        assert s.publish(store, req, *s.collect(client, req, s.catalog()[name])) == "ok"
        assert store.published(req.job)[0] == 2
        assert not store.published(s.Job(name, "20260106", {}))


def test_shanghai_basket_scoped_by_fund_and_open_days(tmp_path, monkeypatch):
    from offlineDataManager.scripts.service.relay_sync import scope_sources

    name = "etf_sh_cons"
    monkeypatch.setattr(scope_sources, "universe", lambda *args: [
        {"ts_code": "159901.SZ"}, {"ts_code": "510050.SH", "list_date": "20260105"}
    ])
    with closing(s.Store(tmp_path)) as store:
        store.record(s.Job(name, "20260106", {"trade_date": "20260106"}), "invalid")
        req, = s.candidates(store.db, CLOCK, ["20260102", "20260105", "20260106"],
                            CLOCK.date(), {name: s.SPECS[name]})
        assert req.job.params == {"ts_code": "510050.SH", "start_date": "20260105", "end_date": "20260106"}
        assert req.dates == ("20260106", "20260105")
        client = Mock()
        fields = ["ts_code", "trade_date", "con_code"]
        client.fetch.return_value = fields, [["510300.SH", "20260106", "600519.SH"]], False
        with pytest.raises(s.RelayError, match="scope_ts_code"):
            s.collect(client, req, s.catalog()[name])
        client.fetch.return_value = fields, [["510050.SH", "20260106", "600519.SH"]], False
        assert s.publish(store, req, *s.collect(client, req, s.catalog()[name])) == "ok"
        assert s.latest(store.db)[name, "20260105", "510050.SH"][0] == "no_event"
        assert s.latest(store.db)[name, "20260106", "510050.SH"][0] == "ok"


def test_sh_basket_respects_confirmed_delisting_only(tmp_path):
    with closing(s.Store(tmp_path)) as store:
        cache = {"etf_basic": [{"ts_code": "510000.SH", "setup_date": "20240101", "list_status": "D"},
                               {"ts_code": "510001.SH", "list_status": "L"}],
                 "fund_basic_E": {"510000.SH": "20250201", "510001.SH": "20250201"}}
        assert s.scopes("etf_sh_cons", store.db, cache, "20260106") == [
            ("510001.SH", "20150101", "99991231"), ("510000.SH", "20240101", "20250201")
        ]


def test_rewards_scoped_by_company_and_report_period(tmp_path, monkeypatch):
    name = "stk_rewards"
    monkeypatch.setattr(s, "scopes", lambda *args: [("000001.SZ", "19940101", "99991231")])
    with closing(s.Store(tmp_path)) as store:
        store.record(s.Job(name, "20251231", {"end_date": "20251231"}), "invalid")
        req, = s.candidates(store.db, CLOCK, [], CLOCK.date(), {name: s.SPECS[name]})
        assert req.job.params == {"ts_code": "000001.SZ", "end_date": "20251231"}
        client = Mock()
        cols = ["ts_code", "end_date", "ann_date", "name"]
        client.fetch.return_value = cols, [["000001.SZ", "20250930", "20251231", "A"]], False
        with pytest.raises(s.RelayError, match="scope_date"):
            s.collect(client, req, s.catalog()[name])
        client.fetch.return_value = cols, [["000001.SZ", "20251231", "20260105", "A"]], False
        assert s.publish(store, req, *s.collect(client, req, s.catalog()[name])) == "ok"
        assert store.published(req.job)[0] == 1


def test_bond_holders_use_bond_code_and_only_semiannual_periods(tmp_path, monkeypatch):
    name, code = "top10_cb_holders", "110059.SH"
    monkeypatch.setattr(s, "scopes", lambda *args: [(code, "20230101", "99991231")])
    specs = {name: s.SPECS[name]}
    with closing(s.Store(tmp_path)) as store:
        store.record(s.Job(name, "20250930", {"period": "20250930"}), "invalid")
        req, = s.candidates(store.db, CLOCK, [], date(2025, 12, 26), specs)
        assert req.job.params == {"ts_code": code, "period": "20250630"}
        assert req.job.variant == code
        client = Mock()
        columns = ["ts_code", "end_date", "holder_rank"]
        client.fetch.return_value = columns, [[code, "20250930", 1]], False
        with pytest.raises(s.RelayError, match="scope_date"):
            s.collect(client, req, s.catalog()[name])
        client.fetch.return_value = columns, [[code, "20250630", 1]], False
        assert s.publish(store, req, *s.collect(client, req, s.catalog()[name])) == "ok"
        earlier, = s.candidates(store.db, CLOCK, [], date(2025, 12, 26), specs)
        assert earlier.job.params["period"] == "20241231"
        assert s.latest(store.db)[name, "20250930", ""][0] == "invalid"


def test_us_basic_split_preserves_issuer_details_and_rejects_duplicate_rows(tmp_path):
    name = "us_basic"
    with closing(s.Store(tmp_path)) as store:
        old = s.Job(name, "20260106", {})
        store.record(old, "duplicate")
        jobs = s.candidates(store.db, CLOCK, [], CLOCK.date(), {name: s.SPECS[name]})
        assert {r.job.variant for r in jobs} == {"ADR", "EQ", "PF", "GDR"}
        req = next(r for r in jobs if r.job.variant == "EQ")
        assert req.job.params == {"classify": "EQ"}
        cols = req.job.fields.split(",")
        assert {"ts_code", "classify", "list_date", "delist_date", "exchange"} <= set(cols)
        client = Mock()
        row = ["AAA", "A", "A", "EQ", "L", "20190101", None, "NYSE"]
        client.fetch.return_value = cols, [row, row], False
        with pytest.raises(s.RelayError, match="duplicate"):
            s.collect(client, req, s.catalog()[name])
        client.fetch.return_value = cols, [row[:3] + ["ADR"] + row[4:]], False
        with pytest.raises(s.RelayError, match="scope_classify"):
            s.collect(client, req, s.catalog()[name])
        client.fetch.return_value = cols, [row], False
        assert s.publish(store, req, *s.collect(client, req, s.catalog()[name])) == "ok"
        assert store.published(req.job)[0] == 1 and not store.published(old)


def test_dc_constituents_use_matching_day_and_resume_by_theme(tmp_path):
    name, day = "dc_concept_cons", "20260106"
    specs = {name: s.SPECS[name]}
    with closing(s.Store(tmp_path)) as store:
        def plan(days):
            return s.candidates(store.db, CLOCK, days, CLOCK.date(), specs)

        store.record(s.Job(name, day, {"trade_date": day}), "page_limit")
        assert plan([day]) == []
        store.save(s.Job("dc_concept", day, {}), ["theme_code", "trade_date"],
                   [["000008.DC", day], ["000012.DC", day]], 1)
        assert plan(["20260105"]) == []
        req, = plan(["20260105", day])
        assert req.job.params == {"theme_code": "000008.DC", "trade_date": day}
        client = Mock()
        fields = ["theme_code", "trade_date", "ts_code"]
        client.fetch.return_value = fields, [["000012.DC", day, "000001.SZ"]], False
        with pytest.raises(s.RelayError, match="scope_theme_code"):
            s.collect(client, req, s.catalog()[name])
        client.fetch.return_value = fields + ["reason"], [
            ["000008.DC", day, "000001.SZ", reason] for reason in ("A", "B")], False
        with pytest.raises(s.RelayError, match="duplicate"):
            s.collect(client, req, s.catalog()[name])
        client.fetch.return_value = fields, [["000008.DC", day, "000001.SZ"]], False
        s.publish(store, req, *s.collect(client, req, s.catalog()[name]))
        assert read_range(name, day, day, "000008.DC", root=tmp_path).ts_code.tolist() == ["000001.SZ"]
        assert not store.published(s.Job(name, day, {}))
        next_req, = plan([day])
        assert next_req.job.variant == "000012.DC"
        store.record(next_req.job, "no_event")
        assert plan([day]) == []


def test_best_bond_quote_requests_catalog_and_rejects_missing_fields():
    name, day = "bc_bestotcqt", "20260106"
    req = s.build_request(name, s.SPECS[name], (day,))
    meta = s.catalog()[name]
    cols = list(meta["columns"])
    row = [{"trade_date": day, "ts_code": "000001.IB"}.get(k, None) for k in cols]
    client = Mock()
    client.fetch.return_value = cols, [row], False
    fields, buckets, pages = s.collect(client, req, meta)
    assert fields == cols and buckets[day] == [row] and pages == 1
    assert client.fetch.call_args.kwargs["fields"] == ",".join(cols)
    for missing in ("ts_code", "trade_date", "best_buy_price"):
        i = cols.index(missing)
        client.fetch.return_value = cols[:i] + cols[i+1:], [row[:i] + row[i+1:]], False
        with pytest.raises(s.RelayError, match="fields"):
            s.collect(client, req, meta)


def test_weekly_inventory_keeps_warehouse_and_factory_totals_separate():
    name, day = "fut_inv_weekly", "20260106"
    req = s.build_request(name, s.SPECS[name], (day,))
    meta = s.catalog()[name]
    cols = ["trade_date", "ts_code", "exchange", "area", "warehouse", "grade",
            "fut_name", "cur_futures"]
    common = [day, "SP", "SHFE", None, "总计", None]
    rows = [common + ["纸浆(仓库)", 12], common + ["纸浆(厂库)", 3]]
    client = Mock()
    client.fetch.return_value = cols, rows, False
    assert s.collect(client, req, meta)[1][day] == rows
    for label, error in [("纸浆(仓库)", "duplicate"), (None, "fields")]:
        client.fetch.return_value = cols, rows + [common + [label, 9]], False
        with pytest.raises(s.RelayError, match=error):
            s.collect(client, req, meta)


@pytest.mark.parametrize("name", ["balancesheet", "income", "cashflow"])
def test_statement_versions_keep_both_but_reject_conflicts(name):
    code, day = "000014.SZ", "20261030"
    req = s.build_request(name, s.SPECS[name], [day], code, {"ts_code": code})
    meta = s.catalog()[name]
    key = ["ts_code", "end_date", "ann_date", "f_ann_date", "report_type", "comp_type", "update_flag"]
    assert meta["key"] == key
    fields = key + ["amount"]
    base = [code, "20260930", day, day, "1", "1"]
    client = Mock()
    rows = [base + [0, 123], base + [1, 124]]
    client.fetch.return_value = fields, rows, False
    assert s.collect(client, req, meta)[1][day] == rows
    client.fetch.return_value = fields, rows + [base + [1, 125]], False
    with pytest.raises(tr.RelayError, match="duplicate"):
        s.collect(client, req, meta)
    client.fetch.return_value = fields, [base + [None, 125]], False
    with pytest.raises(tr.RelayError, match="fields"):
        s.collect(client, req, meta)


def test_indicator_projection_and_legacy_retry(tmp_path, monkeypatch):
    name, code, day = "fina_indicator", "000017.SZ", "20251029"
    monkeypatch.setattr(s.archive, "historical", lambda d: False)
    spec = s.SPECS[name]
    meta = s.catalog()[name]
    job = s.build_request(name, spec, [day], code, {"ts_code": code}).job
    fields = ["ts_code", "end_date", "ann_date", "eps"]
    row = [code, "20250930", day, 1]
    with closing(s.Store(tmp_path)) as store:
        store.save(job, fields, [row], 1)
        store.db.execute("UPDATE events SET checked_at=?", (CLOCK.isoformat(),))
        store.db.commit()
        req = s.legacy_indicator(store.db, spec, CLOCK.date())
        assert req.job.id == job.id and req.dates == (day,)
        client = Mock()
        client.fetch.return_value = fields, [row], False
        with pytest.raises(s.RelayError, match="fields_missing_update_flag"):
            s.collect(client, req, meta)
        requested = client.fetch.call_args.kwargs["fields"].split(",")
        assert requested[:4] == meta["key"]
        assert len(requested) == len(meta["columns"]) and set(requested) == set(meta["columns"])
        client.fetch.return_value = fields + ["update_flag"], [row + [None]], False
        with pytest.raises(s.RelayError, match="fields_empty_update_flag"):
            s.collect(client, req, meta)
        with pytest.raises(s.RelayError, match="fields_lost_columns"):
            s.publish(store, req, meta["key"], {day: [row[:3] + ["1"]]}, 1)
        assert meta["key"] == ["ts_code", "end_date", "ann_date", "update_flag"]
        client.fetch.return_value = fields + ["update_flag"], [row + ["0"], row + ["1"]], False
        assert len(s.collect(client, req, meta)[1][day]) == 2
        store.record(job, "fields")
        assert s.legacy_indicator(store.db, spec, CLOCK.date()) is None
        assert store.published(job)[0] == 1


def test_policy_duplicate_retries_only_affected_dates_after_cooldown(tmp_path, monkeypatch):
    from offlineDataManager.scripts.service.relay_sync import store as store_module
    specs = {"npr": s.SPECS["npr"]}
    with closing(s.Store(tmp_path)) as store:
        monkeypatch.setattr(store_module, "now", lambda: CLOCK.isoformat())
        def next_request(hours):
            return s.candidates(store.db, CLOCK + timedelta(hours=hours), [], CLOCK.date(), specs)[0]
        original = next_request(0)
        assert original.dates == tuple(f"2026010{i}" for i in range(6, 0, -1))
        store.record(original.job, "duplicate")
        assert next_request(25).job.day == "20251231"
        retry = next_request(73)
        assert retry.dates == ("20260106",)
        assert retry.job.params["start_date"] == "2026-01-06 00:00:00"
        client = Mock()
        cols = list(s.catalog()["npr"]["columns"])
        row = [dict(pubtime="2026-01-06", title="report", url="u1").get(k) for k in cols]
        client.fetch.return_value = cols, [row, row], False
        with pytest.raises(tr.RelayError, match="duplicate"):
            s.collect(client, retry, s.catalog()["npr"])
        assert "url" in client.fetch.call_args.kwargs["fields"].split(",")
        other = row.copy()
        other[cols.index("url")] = "u2"
        client.fetch.return_value = cols, [row, other], False
        assert s.collect(client, retry, s.catalog()["npr"])[1][retry.job.day] == [row, other]
        assert not store.published(retry.job)


def test_us_etf_mixed_legacy_history_isolated_and_replaced_by_symbol(tmp_path):
    from coreClient.relay_inventory import get_relay_inventory, get_relay_partitions

    name, day = "us_etf_daily", "20260106"
    root = tmp_path / "tushare_relay"
    with closing(s.Store(root)) as store:
        raw = s.Job(name, day, {"trade_date": day})
        columns = ["ts_code", "trade_date", "close"]
        store.save(raw, columns, [["AAPL", day, 100], ["SPY", day, 500]], 1)
        with pytest.raises(ValueError, match="ts_code"):
            s.read(name, day, root=root)
        with pytest.raises(ValueError, match="ts_code"):
            read_range(name, day, day, root=root)
        assert get_relay_inventory(name, root=tmp_path).iloc[0].status == "unpublished"
        part = get_relay_partitions(name, day, day, root=tmp_path).iloc[0]
        assert part.latest_state == "quarantine_scope" and part.published_rows == 0
        store.save(s.Job("us_etf_basic", day, {}, "L"),
                   ["ts_code", "list_status", "list_date", "delist_date"],
                   [["SPY", "L", "20260105", None], ["AAA", "L", None, None],
                    ["BBB", "D", "20250101", None]], 1)
        req, = s.candidates(store.db, CLOCK, [], CLOCK.date(), {name: s.SPECS[name]})
        assert req.job.params == {"ts_code": "SPY", "start_date": "20260105", "end_date": day}
        client = Mock()
        client.fetch.return_value = columns, [["AAPL", day, 100]], False
        with pytest.raises(s.RelayError, match="scope_ts_code"):
            s.collect(client, req, s.catalog()[name])
        client.fetch.return_value = columns, [["SPY", day, 500], ["SPY", day, 501]], False
        with pytest.raises(s.RelayError, match="duplicate"):
            s.collect(client, req, s.catalog()[name])
        client.fetch.return_value = columns, [["SPY", day, 500]], False
        assert s.publish(store, req, *s.collect(client, req, s.catalog()[name])) == "ok"
        assert read_range(name, day, day, "SPY", root=root).ts_code.tolist() == ["SPY"]
        assert get_relay_inventory(name, root=tmp_path).iloc[0].published_rows == 1
        assert store.published(raw)[0] == 2


@pytest.mark.parametrize("name", ["fund_factor_pro", "stk_factor_pro"])
def test_factor_pages_request_full_projection_and_diagnose_bad_page(name, tmp_path, monkeypatch):
    from types import SimpleNamespace
    from offlineDataManager.scripts.service.relay_sync import auction

    # The temporary volume and clock are independent of the running scheduler.
    volume = SimpleNamespace(free=auction.MIN_DISK - 1)
    monkeypatch.setattr(auction, "shutil", SimpleNamespace(disk_usage=lambda _: volume))
    monkeypatch.setattr(auction, "outside_daily", lambda _: True)
    day = "20261222"
    meta = s.catalog()[name]
    fields = list(meta["columns"])
    req = s.build_request(name, s.SPECS[name], (day,))
    first = [{"ts_code": "000001.SZ", "trade_date": day}.get(k, 1) for k in fields]
    second = [{"ts_code": "000002.SZ", "trade_date": day}.get(k, 2) for k in fields]
    client = Mock()
    client.fetch.side_effect = [(fields, [first], True), (fields, [second], False)]
    assert s.collect(client, req, meta)[1][day] == [first, second]
    assert all(call.kwargs["fields"] == ",".join(fields) for call in client.fetch.call_args_list)
    guard = s.ProgressGuard(client, tmp_path, tmp_path, s.time.monotonic()+60)
    guard.progress = {}
    with pytest.raises(s.RelayError, match="deferred"):
        guard.check()
    volume.free = auction.MIN_DISK
    for cols, row, kind in (
        (fields[::-1], second[::-1], "schema_order"),
        (fields[:-1], second[:-1], "fields"),
        (fields, second[:-1], "schema_width"),
        (fields + ["extra"], second + [1], "schema_change"),
        (fields + [fields[0]], second + [1], "schema_columns"),
    ):
        client.fetch.side_effect = [(fields, [first], True), (cols, [row], False)]
        with pytest.raises(s.RelayError, match=kind):
            s.collect(guard, req, meta)
        assert guard.progress["pages_seen"] == 2
    second[fields.index("ts_code")] = first[fields.index("ts_code")]
    client.fetch.side_effect = [(fields, [first], True), (fields, [second], False)]
    with pytest.raises(s.RelayError, match="duplicate_key"):
        s.collect(client, req, meta)


@pytest.mark.parametrize("api,reason", [("hk_hold", "page_overlap"), ("ccass_hold", "duplicate")])
def test_holding_failure_keeps_partition_cooldown_without_stopping_history(tmp_path, api, reason):
    with closing(s.Store(tmp_path)) as store:
        store.record(s.Job(api, "20260106", {}), reason)
        specs = {api: s.SPECS[api]}
        args = store.db, CLOCK, [], CLOCK.date(), specs
        assert not s.candidates(*args)
        assert s.candidates(*args, history_only=True)[0].job.day == "20260105"
        store.record(s.Job(api, "20260105", {}), "permission")
        assert not s.candidates(*args, history_only=True)


def test_history_selection_skips_unrelated_heads_and_keeps_retry_order(tmp_path):
    api = "ths_member"
    with closing(s.Store(tmp_path)) as store:
        db = store.db
        with db:
            db.executemany(
                "INSERT INTO events (api, day, variant, state) VALUES ('other', '20260105', ?, 'ok')",
                [(str(i),) for i in range(5000)])
            db.execute("INSERT INTO heads SELECT api,day,variant,id FROM events WHERE api='other'")
        old = s.Job(api, "20260105", {})
        store.save(old, ["ts_code"], [["A"]], 1)
        store.save(s.Job(api, "20260106", {}), ["ts_code"], [["B"]], 1)
        store.record(old, "transient")
        assert s.latest(db, api)[old.id][0] == "transient"
        args = db, CLOCK, ["20251231", "20260105", "20260106"], CLOCK.date(), {api: s.SPECS[api]}
        # This budget fits an indexed lookup but not a scan of unrelated heads.
        db.set_progress_handler(lambda: 1, 5000)
        try:
            assert s.candidates(*args, history_only=True)[0].job.day == "20251231"
        finally:
            db.set_progress_handler(None, 0)
        # A newer failed attempt on an older day still controls API backoff.
        store.record(old, "permission")
        assert not s.candidates(*args, history_only=True)


def test_ths_member_late_truncation_preserves_day_backoff(tmp_path):
    api = "ths_member"
    with closing(s.Store(tmp_path)) as store:
        store.save(s.Job(api, "20260106", {}), ["ts_code"], [["A"]], 1)
        store.record(s.Job(api, "20260105", {}), "truncated", pages=53)
        args = store.db, CLOCK, ["20251231", "20260105", "20260106"], CLOCK.date(), {api: s.SPECS[api]}
        assert not s.candidates(*args)
        assert s.candidates(*args, history_only=True)[0].job.day == "20251231"
        assert not store.published(s.Job(api, "20260105", {}))
        store.record(s.Job(api, "20251231", {}), "truncated", pages=54)
        args[2].insert(0, "20251230")
        assert not s.candidates(*args, history_only=True)

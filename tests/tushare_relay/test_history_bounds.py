from collections import Counter
from contextlib import closing
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from offlineDataManager.scripts.service.relay_sync import (
    history as h, history_bounds as b, replay, supplement,
)
from offlineDataManager.scripts.service.relay_sync.store import Job, Store
from offlineDataManager.scripts.service.relay_sync.transport import LOCAL_BARS, RelayError

CAT = h.catalog()
END = date(2026, 12, 24)


def test_plan_covers_all_sources_with_no_auction_minutes_or_derived_downloads():
    apis = [n for _, n in h.ordered_history.Targets()]
    assert len(apis) == len(set(apis)) == 240
    for api in apis:
        meta = CAT.get(api) or replay.meta(api)
        method, key = b.strategy(api, meta)
        assert method in {"range", "calendar", "security", "local_gaps", "window", "symbols",
                          "snapshot", "period", "dependency"}
        if method == "range":
            assert {"start_date", "end_date"} <= meta["params"].keys()
            assert key in meta["columns"]
            assert api not in b.DIFFERENT_DATE | b.DEPENDENT
        assert api not in LOCAL_BARS and "auction" not in api and not api.endswith("_mins")
    assert all(b.strategy(n, {})[0] == "derived" for n in LOCAL_BARS)
    assert b.strategy("stk_surv", CAT["stk_surv"]) == ("range", "surv_date")
    assert b.strategy("new_share", CAT["new_share"]) == ("range", "ipo_date")
    assert b.strategy("stock_hsgt", CAT["stock_hsgt"])[0] == "calendar"
    assert b.strategy("fund_portfolio", CAT["fund_portfolio"])[0] == "calendar"
    assert b.strategy("us_income", CAT["us_income"])[0] == "security"


def guard(root, fetch):
    return SimpleNamespace(control=root, report={}, until=123, fetch=fetch)


def market(dates):
    # The server always returns at most one row and sorts in reverse.
    def fetch(name, params, **kwargs):
        assert params["offset"] == 0
        result = [d for d in dates if params["start_date"] <= d <= params["end_date"]]
        return ["trade_date"], [[d] for d in sorted(result, reverse=True)[:1]], len(result)>1
    return Mock(side_effect=fetch)


@pytest.mark.parametrize("day", ["20150101","20150102","20151231","20160229","20240506"])
def test_reverse_sparse_truncated_first_page_needs_confirmation(tmp_path, day):
    fetch = market([day, "20261101","20241201","20160102"] if day < "20160101" else [day,"20261101"])
    name = "stk_premarket"
    with closing(Store(tmp_path)) as store:
        result = b.prepare(store, name, CAT[name], guard(tmp_path, fetch), END)
        assert result["candidate"] == day and not result["floor"]
        assert not store.db.execute("SELECT 1 FROM events").fetchall()
        assert b.prioritize(["20261201",day,"20150101"], result)[0] == day
        store.save(Job(name, day, {}), ["trade_date"], [[day]], 1)
        assert b.read_bounds(store.db)[name]["floor"] == day
        count = fetch.call_count
        again = b.prepare(store, name, CAT[name], guard(tmp_path, fetch), END)
        assert again["floor"] == day and fetch.call_count == count
        if day > "20150101":
            store.record(Job(name,"20150101",{}),"transient")
            assert not b.read_bounds(store.db)[name]["floor"]
            store.save(Job(name,"20150101",{}), ["trade_date"], [["20150101"]], 1)
            assert not b.read_bounds(store.db)[name]["floor"]


@pytest.mark.parametrize("response", [
    (["trade_date"], [["20261225"]], True),
    ([], [], True), (["wrong"], [["20150102"]], False),
    (["trade_date"], [["20150229"]], False), (["trade_date"], [], False)
])
def test_ignored_parameters_bad_dates_and_all_empty_never_prune(tmp_path, response):
    with closing(Store(tmp_path)) as store:
        result = b.prepare(store, "stk_premarket", CAT["stk_premarket"],
                           guard(tmp_path, Mock(return_value=response)), END)
        assert result["state"] == "fallback"
        dates = ["20150105","20160108","20150106","20261224"]
        assert sorted(b.prioritize(dates, result)) == sorted(dates)
        assert not result["floor"]
        assert not store.db.execute("SELECT 1 FROM events").fetchone()


def test_resume_probe_after_rate_limit_and_reject_false_empty(tmp_path):
    name = "stk_premarket"
    with closing(Store(tmp_path)) as store:
        fetch = Mock(side_effect=[([], [], False), RelayError("rate")])
        with pytest.raises(RelayError, match="rate"):
            b.prepare(store, name, CAT[name], guard(tmp_path, fetch), END)
        pending = b.read_bounds(store.db)[name]
        assert pending["state"] == "probing" and len(pending["checks"]) == 1
        # The first empty year was incorrect. The second independent tiling
        # must detect it despite resuming from the next year.
        complete = market(["20150106","20160809"])
        result = b.prepare(store, name, CAT[name], guard(tmp_path, complete), END)
        assert complete.call_args_list[0].args[1]["start_date"] == "20160101"
        assert result["state"] == "fallback" and result["reason"] == "earlier_data"
        assert not result["floor"]


def test_us_adjusted_timeout_resumes_on_calendar_without_losing_dates(tmp_path, monkeypatch):
    name = "us_daily_adj"
    fetch = Mock(side_effect=RelayError("transient"))
    with closing(Store(tmp_path)) as store:
        with pytest.raises(RelayError, match="transient"):
            b.prepare(store, name, CAT[name], guard(tmp_path, fetch), END)
        assert b.read_bounds(store.db, name)[name]["state"] == "probing"
        bound = b.prepare(store, name, CAT[name], guard(tmp_path, fetch), END)
        assert bound["state"] == "fallback" and bound["method"] == "calendar"
        assert bound["reason"] == "transient" and not bound["floor"]
        assert fetch.call_count == 1
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        days = ["20150105", "20150102", "20150103", "20150101"]
        assert b.prioritize(days, bound) == sorted(days)
        store.db.execute("INSERT INTO settings VALUES ('first_day','20150106')")
        monkeypatch.setattr(h, "calendar", lambda *a: (set(days), []))
        for d in days:
            store.save(Job("us_tradecal", d, {}), ["cal_date", "is_open"],
                       [[d, int(d in ("20150102", "20150105"))]], 1)
        def next_open():
            jobs, _ = h.backlog(store.db, store.root, datetime.now(h.CST),
                                names={name}, parallel=True, bound=bound)
            return jobs[0].job
        first = next_open()
        assert first.params == {"trade_date": "20150102"}
        store.save(first, ["ts_code", "trade_date"], [["A", first.day]], 1)
        assert next_open().params == {"trade_date": "20150105"}


def test_boundary_checks_yield_at_rotation_and_resume_without_extending(tmp_path, monkeypatch):
    name = "limit_step"
    client = Mock(track_pages=True)
    client.fetch = market(["20231113"])
    with closing(Store(tmp_path)) as store:
        g = h.HistoryGuard(client, store.root, tmp_path, 1010, {})
        monkeypatch.setattr(h.time, "monotonic", lambda: 1000)
        def check():
            assert g.until == 1010
            if g.report["pages"] == 26:
                raise RelayError("deferred")
        monkeypatch.setattr(g, "check", check)
        with pytest.raises(RelayError, match="deferred"):
            b.prepare(store, name, replay.meta(name), g, END)
        saved = b.read_bounds(store.db, name)[name]
        assert saved["state"] == "probing" and len(saved["checks"]) == 25
        assert client.track_pages and "boundary_probe" not in g.report
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        first = client.fetch.call_args_list[0].args[1]
        client.fetch.reset_mock()
        monkeypatch.setattr(g, "check", lambda: None)
        result = b.prepare(store, name, replay.meta(name), g, END)
        assert result["candidate"] == "20231113" and not result["floor"]
        assert first not in [call.args[1] for call in client.fetch.call_args_list]
        assert client.track_pages and "boundary_probe" not in g.report
        g.report["pages"] = 1
        g.fetch(name, first)
        assert g.until == 2500


def test_late_listed_samples_dont_cut_off_market(tmp_path):
    def two_codes(api, p, **_):
        day = "20160809" if p["ts_code"] == "000001.SZ" else "20170915"
        return ["ts_code","trade_date"], [[p["ts_code"],day]], False
    with closing(Store(tmp_path)) as store:
        n = "bak_basic"
        res = b.prepare(store, n, CAT[n], guard(tmp_path,two_codes), END)
        assert res["candidate"] == "20160809" and not res["floor"]
        ds = ["20150105","20160809","20261105","20150619"]
        assert b.prioritize(ds, res)[0] == "20160809"
        assert set(b.prioritize(ds,res)) == set(ds)


def test_existing_covered_prefix_reused_without_http(tmp_path):
    with closing(Store(tmp_path)) as store:
        name = "new_share"
        store.record(Job(name,"20150101",{}),"no_event")
        store.save(Job(name,"20150102",{}), ["ipo_date"], [["20150102"]], 1)
        fetch = Mock()
        result = b.prepare(store, name, CAT[name], guard(tmp_path, fetch), END, pending=False)
        assert result["floor"] == "20150102"
        fetch.assert_not_called()


def test_security_and_period_requests_start_at_oldest_and_do_not_mix_scopes(tmp_path,monkeypatch):
    clock = datetime(2026, 12, 25, 23, tzinfo=h.CST)
    with closing(Store(tmp_path)) as store:
        dates = ["20150105","20150106","20150107","20160105","20261223"]
        monkeypatch.setattr(supplement, "scopes",lambda *a: [("B","20150106","20150107")])
        n = "cyq_chips"
        req = supplement.candidates(store.db, clock, dates, END, specs={n:h.SPECS[n]},
                                    history_only=True,bound={"method":"security"})[0]
        assert req.dates == ("20150107","20150106")
        assert req.job.params == {"ts_code":"B","start_date":"20150106","end_date":"20150107"}
        n = "broker_recommend"
        early = supplement.candidates(store.db, clock, dates, END, specs={n:h.SPECS[n]},
                                    history_only=True,bound={"method":"period"})[0]
        assert early.job.params["month"] == "201501"
        n = "us_pce"
        req = supplement.candidates(store.db, clock, dates, END, specs={n:h.SPECS[n]},
                                    history_only=True,bound={"method":"window"})[0]
        assert req.dates[-1] == "20150101" and req.dates[0] == "20150131"
        # A gap in the first window cannot produce a range into the next one.
        store.record(Job(n, "20150131", {}), "no_event")
        req = supplement.candidates(store.db, clock, dates, END, specs={n:h.SPECS[n]},
                                    history_only=True,bound={"method":"window"})[0]
        assert req.dates[-1] == "20150101" and req.dates[0] == "20150130"
        assert len(req.dates) == 30


def test_unverified_skip_cannot_change_plan_and_proven_floor_filters_only_history(tmp_path,monkeypatch):
    import sqlite3
    with closing(sqlite3.connect(tmp_path/"db_cn_basic.db")) as db, db:
        db.execute("CREATE TABLE tbl_cn_tradecal(exchange,cal_date,is_open)")
        db.executemany("INSERT INTO tbl_cn_tradecal VALUES ('SSE',?,1)",
                       [(h.ymd(h.START+h.DAY*i),) for i in range(61)])
    with closing(Store(tmp_path/"relay")) as store:
        store.db.execute("INSERT INTO settings VALUES ('first_day','20150303')")
        name = "stk_premarket"
        clock = datetime(2026, 12, 25, 23, tzinfo=h.CST)
        report = dict(extended={},coverage={},outcomes=Counter())
        q = h.ordered_history.Queue(parallel=True,targets=iter([("test", name)]))
        guard1 = guard(tmp_path, market(["20150228","20150301"]))
        batch = q.next(store, clock, set(), report, guard=guard1, meta=CAT)
        assert batch[0].job.day == "20150228"
        store.save(batch[0].job, ["trade_date"], [["20150228"]], 1)
        batch = q.next(store, clock, set(), report, guard=guard1, meta=CAT)
        assert [d for r in batch for d in r.dates] == ["20150302","20150301"]
        assert len(batch) == 1 and batch[0].kind == "market_pages"
        assert h.bounds(store.db) == date(2015,3,2)
        assert len(store.db.execute("SELECT * FROM events").fetchall()) == 1
        assert guard1.until == 123

def test_original_archive_confirms_prefix_and_prevents_excluding_an_earlier_day(tmp_path, monkeypatch):
    name = "cyq_perf"
    actual = {"first": "20160202", "review_dates": ["20150105","20150302"]}
    monkeypatch.setattr(replay, "legacy_audit", lambda: {name:actual})
    with closing(Store(tmp_path)) as store:
        result = b.prepare(store,name,replay.meta(name),guard(tmp_path,market(["20160202"])),END)
        assert result["floor"] == "20160202"
        actual["first"] = "20150105"
        assert b.read_bounds(store.db)[name]["floor"] == ""
        assert not store.db.execute("SELECT 1 FROM heads").fetchall()


def test_scoped_probe_fallback_keeps_unproven_earlier_days(tmp_path):
    def fetch(n, params, **_):
        if "ts_code" not in params:
            return (["trade_date"], [["20261225"]], False)
        return (["trade_date","ts_code"], [["20170104",params["ts_code"]]], False)
    with closing(Store(tmp_path)) as store:
        result = b.prepare(store,"bak_daily",replay.meta("bak_daily"),guard(tmp_path,fetch),END)
        assert result["method"] == "symbols"
        assert result["candidate"] == "20170104" and not result["floor"]
        assert "20150105" in b.prioritize(["20170104","20150105"],result)


def test_monthly_and_calendar_scope_survive_empty_local_ledger(tmp_path,monkeypatch):
    monkeypatch.setattr(replay,"instruments",lambda *a: {"INDEX.ZZ":("20150102","20251231")})
    monkeypatch.setattr(h.local_coverage,"index_coverage",lambda *a: {"INDEX.ZZ":{"20150102"}})
    with closing(Store(tmp_path)) as store:
        days = ["20230105","20160104","20150106","20150105","20150102"]
        req = replay.scoped_request(store.db, store.root, "index_daily", days, {}, {"oldest":True})
        assert req.dates == ("20150106","20150105")
        assert req.job.params == {"ts_code":"INDEX.ZZ","start_date":"20150105","end_date":"20150106"}


def test_validated_early_trade_date_can_get_one_empty_review(tmp_path):
    with closing(Store(tmp_path)) as store:
        name = "stk_premarket"
        store.save(Job(name,"20150105",{}), ["trade_date"], [["20150105"]], 1)
        b._save(store.db,name,dict(method="range",candidate="20150105",state="verified"))
        job = Job(name,"20160104",{"trade_date":"20160104"})
        req = h.Request(job,"",(job.day,),"empty_review")
        store.record(job,"empty")
        assert h.still_needed(store.db,req)
        store.record(job,"empty")
        assert not h.still_needed(store.db,req)


def test_archive_before_relay_requires_both_published_days_and_all_checks(tmp_path, monkeypatch):
    name = "limit_list_d"
    first, hit = "20191128", "20200102"
    counts = {first: 40, hit: 107}
    original = dict(first=first, day_counts=counts, review_dates=["20150105", "20191127"])
    monkeypatch.setattr(replay, "legacy_audit", lambda: {name: original})
    with closing(Store(tmp_path)) as store:
        result = b.prepare(store, name, replay.meta(name), guard(tmp_path, market([hit])), END)
        assert result["floor"] == first and result["candidate"] == hit
        assert result["state"] == "verified"
        assert not store.db.execute("select 1 from events").fetchone()
        counts.pop(hit)
        assert not b.read_bounds(store.db, name)[name]["floor"]
        counts[hit] = 107
        saved = b.read_bounds(store.db, name)[name]
        saved["state"] = "awaiting_publication"
        saved["checks"].pop("20150101-20150401-8")
        b._save(store.db, name, saved)
        assert not b.read_bounds(store.db, name)[name]["floor"]
        saved["checks"]["20150101-20150401-8"] = ""
        b._save(store.db, name, saved)
        store.record(Job(name, "20150105", {}), "transient")
        assert not b.read_bounds(store.db, name)[name]["floor"]

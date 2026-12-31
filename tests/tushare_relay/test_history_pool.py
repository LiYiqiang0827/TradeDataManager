from collections import Counter
from contextlib import closing
from datetime import date, datetime
import sqlite3
from threading import Event, get_ident
from unittest.mock import Mock

import pytest

from offlineDataManager.scripts.service.relay_sync import history as h, history_pool as pool, transport as tr
from offlineDataManager.scripts.service.relay_sync.store import Job, Store


def fast(root):
    return tr.Client("http://example.invalid/", "test", root, supplement=True,
                     fast_history=True, rpm=tr.HISTORY_RPM, daily_cap=tr.HISTORY_CAP)


def test_pacing_and_global_backoff(tmp_path, monkeypatch):
    tick = [datetime(2026, 1, 2, 12, tzinfo=h.CST).timestamp()]
    monkeypatch.setattr(tr, "time", lambda: tick[0])
    monkeypatch.setattr(tr, "sleep", lambda t: tick.__setitem__(0, tick[0] + t))
    with closing(fast(tmp_path)) as client, closing(client.history_worker()) as other:
        name = "bak_basic"
        def pace():
            return h.quota(tmp_path, datetime.fromtimestamp(tick[0], h.CST))["history_pace"][name]["rpm"]
        for i in range(160):
            cl = (client, other)[i % 2]
            cl._reserve(name, tr.HISTORY_RPM)
            cl._record(name, None, "")
            if not i:
                assert pace() == 60
        assert pace() == tr.HISTORY_RPM
        client._record(name, "rate", "135")
        other._record(name, "rate", "60")
        assert pace() == tr.HISTORY_RPM // 2
        with pytest.raises(h.RelayError, match="rate"):
            other._reserve("st", 100)
        tick[0] += 134
        with pytest.raises(h.RelayError, match="rate"):
            other._reserve(name, 100)
        tick[0] += 2
        other._reserve(name, 100)
        assert pace() == tr.HISTORY_RPM // 2
        other._record(name, "budget", "")
        with pytest.raises(h.RelayError, match="budget"):
            client._reserve(name, 100)


def test_endpoint_and_pool_isolation(tmp_path, monkeypatch):
    with closing(fast(tmp_path)) as cl:
        monkeypatch.setattr(cl, "_reserve", Mock(side_effect=h.RelayError("budget")))
        for name, requested, expected in [("bak_basic",10,tr.HISTORY_RPM), ("ccass_hold_detail",5,5)]:
            with pytest.raises(h.RelayError, match="budget"):
                cl.fetch(name, {}, rpm=requested)
            cl._reserve.assert_called_with(name, expected)
        for name in ("stk_mins", "etf_mins", "stk_auction"):
            with pytest.raises(h.RelayError, match="invalid"):
                cl.fetch(name, {})
    with closing(tr.Client("http://example.invalid", "test", tmp_path, supplement=True, rpm=100,
                           daily_cap=100000)) as slow:
        assert slow._rpm == 12 and slow._cap == 12000
    assert pool.INDEPENDENT <= h.historical_apis()
    assert not pool.INDEPENDENT & (h.MEMBERS.keys() | h.PERIODS | h.OVERSEAS_SHARED)


def init(root, store):
    with closing(sqlite3.connect(root / "db_cn_basic.db")) as db, db:
        db.execute("CREATE TABLE tbl_cn_tradecal(exchange,cal_date,is_open)")
        db.executemany("INSERT INTO tbl_cn_tradecal VALUES ('SSE',?,1)", [(f"2015010{i}",) for i in range(1,6)])
    with store.db:
        store.db.execute("INSERT INTO settings VALUES ('first_day','20150106')")


def test_out_of_order_and_resume(tmp_path, monkeypatch):
    monkeypatch.setattr(h.HistoryGuard, "check", lambda self: None)
    monkeypatch.setattr(h, "quota", lambda *a: {"supplement_remaining":5, "gates":[]})
    monkeypatch.setattr(h.ordered_history, "GROUPS", (("A","bak_basic st"),))
    with closing(Store(tmp_path / "tushare_relay")) as store, closing(fast(tmp_path)) as client:
        init(tmp_path, store)
        store.save(Job("bak_basic","20150103",{}), ["ts_code"], [["KEEP"]], 1)
        saved = Event()
        coordinator = get_ident()
        write = store.save
        def save(job, *args):
            assert get_ident() == coordinator
            result = write(job, *args)
            if job.day == "20150104":
                saved.set()
            return result
        monkeypatch.setattr(store, "save", save)
        calls = []
        def fetch(self, name, params, **kwargs):
            self.before_reserve()
            assert get_ident() != coordinator
            assert name == "bak_basic"
            day = params["trade_date"]
            assert params["limit"] == 7000
            if params["offset"]:
                assert params["offset"] == 1000
                return [], [], False
            calls.append(day)
            if day == "20150105":
                assert saved.wait(5)
            return (["ts_code", "trade_date", "name", "industry"],
                    [[str(i),day,"A","B"] for i in range(1000)], False)
        monkeypatch.setattr(tr.Client, "fetch", fetch)
        for _ in range(2):
            report = dict(outcomes=Counter())
            assert h.run(store, client, tmp_path, report, limit=2, ordered=True) == "limited"
            assert report["outcomes"] == {"ok":2}
        assert saved.is_set()
        assert sorted(calls) == ["20150101","20150102","20150104","20150105"]
        assert store.db.execute("SELECT count(*),sum(n) FROM published").fetchone() == (5,4001)


@pytest.mark.parametrize("kind", ["deferred","budget","rate","archive_offline"])
def test_stop_never_commits_partial_page(tmp_path, monkeypatch, kind):
    with closing(Store(tmp_path / "tushare_relay")) as store, closing(fast(tmp_path)) as client:
        init(tmp_path,store)
        guard = Mock(control=tmp_path)
        req = h.Request(Job("bak_basic","20150102",{"trade_date":"20150102"}),"",("20150102",),"main")
        monkeypatch.setattr(tr.Client, "fetch", Mock(side_effect=[
            (["ts_code","name","industry","trade_date"], [["TEST","A","B","20150102"]], True), h.RelayError(kind)]))
        assert pool.run(store, client, guard, [req], h.catalog()["bak_basic"], h.still_needed,
                        dict(outcomes=Counter(), blocked={})) == kind
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        assert h.still_needed(store.db, req)


def test_max_pages_and_silent_clamp():
    from offlineDataManager.scripts.service.relay_sync import page_limits as pl
    client = Mock(fast_history=True)
    assert pl.page_size(client, "opt_daily", 1000) == 15000
    assert pl.page_size(client, "stk_premarket", 6000) == 8000
    assert pl.page_size(client, "fina_indicator_vip", 100) == 5000
    assert pl.page_size(client, "stk_factor_pro", 100) == 6000
    assert pl.page_size(client, "fund_nav", 1000) == 5000
    assert pl.page_size(Mock(fast_history=False), "fund_nav", 1000) == 1000
    assert pl.page_size(Mock(fast_history=False), "fina_indicator_vip", 100) == 100
    assert pl.page_size(Mock(fast_history=False), "opt_daily", 1000) == 1000
    job = Job("opt_daily","20251201",{"trade_date":"20251201"})
    client.fetch.side_effect = [tr.RelayError("invalid"), ([], [], False)]
    assert pl.fetch_page(client,job,"",10,0,15000,1000)[-1] == 1000
    assert [c.args[1]["limit"] for c in client.fetch.call_args_list] == [15000,1000]
    client.fetch.side_effect = tr.RelayError("rate")
    with pytest.raises(tr.RelayError, match="rate"):
        pl.fetch_page(client,job,"",10,0,15000,1000)
    assert client.fetch.call_count == 3
    assert pl.probe_short(1000,15000,1000,False)
    assert not pl.probe_short(5379,7000,6000,False)


def test_review_empty_once_and_early_probes(tmp_path):
    with closing(Store(tmp_path / "tushare_relay")) as store:
        init(tmp_path,store)
        q, stats = h.backlog(store.db,store.root,datetime.now(h.CST),names={"bak_basic"},parallel=True)
        assert len(q)==1 and stats["bak_basic"]["before_source"]==4
        store.save(q[0].job, ["ts_code"], [["A"]], 1)
        q, _ = h.backlog(store.db,store.root,datetime.now(h.CST),names={"bak_basic"},parallel=True)
        assert len(q)==4
        job = Job("bak_basic","20210316",{"trade_date":"20210316"})
        req = h.Request(job,"",(job.day,),"empty_review")
        store.record(job,"empty")
        assert h.still_needed(store.db, req)
        store.record(job,"empty")
        assert not h.still_needed(store.db, req)


def test_full_speed_never_exceeds_rolling_ceiling(tmp_path, monkeypatch):
    tick = [datetime(2026,1,2,12,tzinfo=h.CST).timestamp()]
    monkeypatch.setattr(tr, "time", lambda: tick[0])
    monkeypatch.setattr(tr, "sleep", lambda delta: tick.__setitem__(0, tick[0]+max(delta,0.0001)))
    with closing(fast(tmp_path)) as cl:
        with cl._transaction() as db:
            db.execute("INSERT INTO auction_pace VALUES ('bak_basic',?,0,0,NULL,NULL)",(tr.HISTORY_RPM,))
        stamps = []
        for _ in range(150):
            cl._reserve("bak_basic", tr.HISTORY_RPM)
            stamps.append(tick[0])
        assert min(t2-t1 for t1,t2 in zip(stamps,stamps[tr.HISTORY_RPM:])) >= 60

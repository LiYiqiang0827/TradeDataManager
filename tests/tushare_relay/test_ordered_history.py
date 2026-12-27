from unittest.mock import Mock
from contextlib import closing

import pytest

from offlineDataManager.scripts.service.relay_sync import history as h, history_batch as hb
from offlineDataManager.scripts.service.relay_sync.store import Job, Store, read


def make_req(name="new_share", days=("20250103", "20250102", "20250101", "20241231"), prior=()):
    job = Job(name, days[0], {})
    return hb.batch(h.Request(job, "", (job.day,), "main"), days, set(), prior)


def test_batch_boundaries():
    r = make_req()
    assert r.job.params == {"start_date": "20250101", "end_date": "20250103"}
    assert make_req(prior={("new_share", "20250102", "")}).kind == "main"
    assert make_req("st").kind == "main"
    assert make_req("cn_gdp", ("2025Q1", "2024Q4")).job.params == {"start_q":"2024Q4", "end_q":"2025Q1"}


def test_event_batch(tmp_path):
    client = Mock()
    cols = ["ts_code", "ipo_date", "sub_code"]
    client.fetch.side_effect = [(cols, [["A", "20250102", "1"]], False), ([], [], False)]
    with closing(Store(tmp_path)) as store:
        r = make_req()
        assert h.execute(store, client, r, h.catalog()["new_share"]) == "ok"
        assert client.fetch.call_args.args[1]["offset"] == 1
        assert not h.still_needed(store.db, r)
        assert read("new_share", "20250102", root=store.root).ts_code.tolist() == ["A"]
        assert store.db.execute("select count(*) from latest where state='no_event'").fetchone()[0] == 2


@pytest.mark.parametrize("rows", [[], [["A","20250102","1"]], [["A","20250104","1"]],
                                  [["A","20250102","1"],["A","20250102","2"]]])
def test_invalid_or_missing_session_not_published(tmp_path, rows):
    client = Mock()
    cols = ["ts_code","trade_date","type","name"]
    client.fetch.side_effect = [(cols, [x+["Foo"] for x in rows], False), ([], [], False)]
    with closing(Store(tmp_path)) as store, pytest.raises(h.RelayError):
        try:
            h.execute(store, client, make_req("stock_st"), h.catalog()["stock_st"])
        finally:
            assert not store.db.execute("select * from events").fetchall()


def test_queue_membership_and_order():
    groups = h.ordered_history.GROUPS
    apis = [n for _, names in groups for n in names.split()]
    assert len(groups) == 13
    assert len(set(apis)) == len(apis) == 247
    assert not any(n.endswith("_mins") or "auction" in n for n in apis)
    assert set(apis) >= h.historical_apis() | set(h.replay.LEGACY)
    for n in apis:
        assert n in h.replay.RULES or n in h.SPECS or n in h.historical_apis()
    assert apis.index("us_tradecal") < apis.index("us_daily")
    assert apis.index("hk_tradecal") < apis.index("hk_daily")


def test_ordered_resume_and_range_fallback(tmp_path, monkeypatch):
    import sqlite3
    from collections import Counter
    monkeypatch.setattr(h.ordered_history, "GROUPS", (("first", "new_share st"), ("second", "bak_basic")))
    monkeypatch.setattr(h.HistoryGuard, "check", lambda self: None)
    monkeypatch.setattr(h, "quota", lambda *a: dict(supplement_remaining=100, gates=[]))
    with closing(sqlite3.connect(tmp_path / "db_cn_basic.db")) as db, db:
        db.execute("CREATE TABLE tbl_cn_tradecal(exchange,cal_date,is_open)")
        db.executemany("INSERT INTO tbl_cn_tradecal VALUES ('SSE',?,?)",
                       [(f"2015010{i}", int(i == 5)) for i in range(1, 6)])
    with closing(Store(tmp_path / "tushare_relay")) as store:
        store.db.execute("INSERT INTO settings VALUES ('first_day','20150106')")
        client = Mock()
        client.fetch.return_value = [], [], False
        report = dict(outcomes=Counter())
        assert h.run(store, client, tmp_path, report, limit=2, ordered=True) == "limited"
        assert report["range_retry"] == "incomplete_range"
        assert report["last"] == ["new_share", "20150104", "", "no_event"]
        assert store.db.execute("select count(*) from events").fetchone()[0] == 2
        report = dict(outcomes=Counter())
        assert h.run(store, client, tmp_path, report, limit=4, ordered=True) == "limited"
        assert report["last"] == ["st", "20150105", "", "no_event"]
        assert store.db.execute("select api, day from events order by id").fetchall() == [
            ("new_share", "2015010" + str(i)) for i in range(5, 0, -1)] + [("st", "20150105")]


def test_probe_short_premarket_page_before_publish(tmp_path):
    client = Mock()
    cols = ["ts_code", "trade_date", "total_share", "float_share"]
    client.fetch.side_effect = [(cols, [[code, "20250103", 12, 11]], False) for code in ("A", "B")]
    client.fetch.side_effect = [*client.fetch.side_effect, ([], [], False)]
    with closing(Store(tmp_path)) as store:
        req = make_req("stk_premarket")
        assert req.dates == ("20250103",)
        assert h.execute(store, client, req, h.catalog()["stk_premarket"]) == "ok"
        assert [(c.args[1]["limit"], c.args[1]["offset"]) for c in client.fetch.call_args_list] == [
            (6000, 0), (6000, 1), (6000, 2)]
        assert store.published(req.job)[0] == 2


def test_month_range_requires_each_period(tmp_path):
    cols = ["month", "nt_yoy"]
    with closing(Store(tmp_path)) as store:
        req = make_req("cn_cpi", ("202601", "202512"))
        assert req.job.params == {"start_m": "202512", "end_m": "202601"}
        client = Mock()
        client.fetch.side_effect = [(cols, [["202601", 1]], False), ([], [], False)]
        with pytest.raises(h.RelayError, match="incomplete_range"):
            h.execute(store, client, req, h.catalog()["cn_cpi"])
        assert not store.published(req.job)
        client.fetch.side_effect = [(cols, [["202601", 1], ["202512", 2]], False), ([], [], False)]
        assert h.execute(store, client, req, h.catalog()["cn_cpi"]) == "ok"
        assert store.db.execute("select count(*) from heads").fetchone()[0] == 2

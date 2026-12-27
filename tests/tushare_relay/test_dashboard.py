from contextlib import closing
from datetime import datetime, timedelta
import json
import sqlite3

from offlineDataManager.scripts.service.relay_sync import dashboard as d
from offlineDataManager.scripts.service.relay_sync.store import Job, Store


def test_groups_and_distinct_results(tmp_path):
    assert len(d.NAMES) == len(set(d.NAMES)) == 247
    assert len(d.GROUPS) == 13 and len(d.PAGES) == 192
    assert set(d.PAGES) <= set(d.NAMES)
    assert all((d.ASSETS / f).is_file() for f in ("index.html", "app.js", "style.css"))
    job = Job("bak_basic","20260106",{})
    with closing(Store(tmp_path)) as store:
        store.save(job, ["ts_code"], [["A"]], 1)
        store.save(job, ["ts_code"], [["A"],["B"]], 1)
        store.record(job, "transient")
        store.record(Job("bak_basic","20151231",{}), "empty")
        store.record(Job("bak_basic","20260107",{}), "empty")
        store.record(Job("new_share","20260106",{}), "no_event")
        store.record(Job("stock_st","20260106",{},"manual-1"), "no_event")
        goals = {api: ({"20260106","20260107"},{""},"天") for api in ("bak_basic","new_share")}
        data = d.rows_for(store.db,goals,{})
        a = data["bak_basic"]
        assert (a["rows"],a["count"],a["goal"],a["hits"],a["checked"]) == (2,1,2,1,1)
        assert a["errors"] == 2 and set(a["dates"]) == {"20260106","20260107"}
        assert data["new_share"]["checked"] == 1 and data["new_share"]["hits"] == 0
        assert data["stock_st"]["empty"] == 0
        assert json.dumps(data)


def test_speed_windows_isolate_queues_and_duplicate_versions(tmp_path):
    with closing(Store(tmp_path)) as store, closing(sqlite3.connect(":memory:")) as ledger:
        job = Job("bak_basic","20260106",{})
        store.save(job, ["x"], [[1]], 1)
        store.save(job, ["x"], [[1],[2]], 1)
        store.save(Job("stk_mins","20260106",{}), ["x"], [[1]], 1)
        current = datetime.now(d.CST)
        ledger.execute("CREATE TABLE calls (api,at,pool)")
        ledger.executemany("INSERT INTO calls VALUES ('bak_basic',?,?)",
                           [(current.timestamp()-s, pool) for s,pool in
                            [(59,"supplement"),(62,"supplement"),(30,"regular")]])
        rows = d.rows_for(store.db,{}, {})
        speeds = d.speeds(store.db,ledger,current,rows)
        assert len(speeds) == 60 and speeds[-1] == [2,1,1] and speeds[-2] == [0,0,1]
        assert rows["bak_basic"]["calls"] == 1


def test_bak_basic_finished_dates_come_only_from_published_data(tmp_path, monkeypatch):
    days = {"20260105", "20260106", "20260107", "20260108"}
    monkeypatch.setattr(d, "targets", lambda *_: {"bak_basic": (days, {""}, "交易日")})
    monkeypatch.setattr(d, "quota", lambda *_: {"gates": []})
    monkeypatch.setattr(d, "is_running", lambda *a: False)
    with closing(sqlite3.connect(tmp_path/"relay_quota.sqlite3")) as ledger, ledger:
        ledger.execute("CREATE TABLE calls(api,at,pool)")

    def row():
        status = d.snapshot(tmp_path, tmp_path)
        return next(r for g in status["groups"] for r in g["items"] if r["api"] == "bak_basic")

    with closing(Store(tmp_path/"tushare_relay")) as store:
        for day in ("20260106", "20260108"):
            store.save(Job("bak_basic", day, {}), ["ts_code"], [["A"]], 1)
        for day in ("20260105", "20260107"):
            store.record(Job("bak_basic", day, {}), "empty")
        assert row()["status"] == "待复核"
        for day in ("20260105", "20260107"):
            store.record(Job("bak_basic", day, {}), "empty")
        data = row()
        assert (data["status"], data["start"], data["end"]) == ("下载结束", "20260106", "20260108")
        assert data["hits"] == data["count"] == 2 and data["checked"] == 4
        assert not data["errors"]
        days.add("20260109")
        assert row()["status"] != "下载结束"
        store.save(Job("bak_basic", "20260109", {}), ["ts_code"], [["A"]], 1)
        assert row()["end"] == "20260109" and row()["status"] == "下载结束"
        store.record(Job("bak_basic", "20260107", {}), "transient")
        assert row()["status"] == "待复核"


def test_verified_start_is_snapshot_local_and_never_masks_failures(tmp_path, monkeypatch):
    goals = {"stock_st": (frozenset({"20260105", "20260106", "20260107"}),
                          frozenset({"A", "B"}), "交易日 × 分组")}
    bounds = {"stock_st": {"floor": "20260106", "candidate": "20260107"}}
    calls = []

    def read(db):
        calls.append(db)
        return bounds

    monkeypatch.setattr(d, "read_bounds", read)
    with closing(Store(tmp_path)) as store:
        store.record(Job("stock_st", "20260105", {}, "A"), "empty")
        store.record(Job("stock_st", "20260105", {}, "B"), "permission")
        store.save(Job("stock_st", "20260106", {}, "A"), ["x"], [[1]], 1)
        store.record(Job("stock_st", "20260106", {}, "B"), "no_event")
        store.record(Job("stock_st", "20260107", {}, "B"), "empty")
        row = d.rows_for(store.db, goals, {})["stock_st"]
        assert calls == [store.db]
        assert (row["goal"], row["hits"], row["checked"]) == (4, 1, 2)
        assert row["errors"] == 2 and set(row["dates"]) == {"20260105", "20260107"}
        assert row["start"] == row["end"] == "20260106"
        assert len(goals["stock_st"][0]) == 3
        bounds["stock_st"]["floor"] = ""
        row = d.rows_for(store.db, goals, {})["stock_st"]
        assert (row["goal"], row["errors"], row["since"]) == (6, 3, "")
        assert "candidate" not in row


def test_period_floors_preserve_first_month_and_match_units(tmp_path, monkeypatch):
    cutoff = datetime(2015, 5, 15).date()
    monkeypatch.setattr(d.h, "calendar", lambda *_: ({"20150105"}, []))
    monkeypatch.setattr(d.h, "plan", lambda *_: ([
        Job("cn_cpi", "201501", {}), Job("cn_cpi", "201502", {}),
        Job("cn_gdp", "2015Q1", {}), Job("cn_gdp", "2015Q2", {})], []))
    monkeypatch.setattr(d, "NAMES", ["cn_cpi", "cn_gdp"])
    goals = d.targets.__wrapped__(tmp_path, cutoff)
    assert "201501" in goals["cn_cpi"][0]
    bounds = {"cn_cpi": {"floor": "201502"}, "cn_gdp": {"floor": "2015Q2"}}
    monkeypatch.setattr(d, "read_bounds", lambda db: bounds)
    with closing(Store(tmp_path)) as store:
        for api, before, first in [("cn_cpi", "201501", "201502"), ("cn_gdp", "2015Q1", "2015Q2")]:
            store.record(Job(api, before, {}), "empty")
            store.save(Job(api, first, {}), ["v"], [[1]], 1)
        rows = d.rows_for(store.db, goals, {})
        for name, row in rows.items():
            assert row["goal"] == row["checked"] == 1 and not row["errors"]
            assert row["start"] == row["end"] == bounds[name]["floor"]
        bounds["cn_cpi"]["floor"] = "2016Q2"
        bounds["cn_gdp"]["floor"] = "20160101"
        for row in d.rows_for(store.db, goals, {}).values():
            assert row["goal"] == 2 and row["errors"] == 1


def test_revoked_limit_legacy_and_snapshot_dates(tmp_path, monkeypatch):
    monkeypatch.setattr(d, "read_bounds", lambda db: {"bak_basic": {"floor": ""}})
    goals = {"bak_basic": ({"20151231", "20160104"}, {""}, "交易日")}
    legacy = {"margin": {"first": "20180103", "last": "20260102", "rows": 100},
              "moneyflow": {"rows": 200}, "index_basic": {"rows": 5}}
    with closing(Store(tmp_path)) as store:
        store.record(Job("bak_basic", "20151231", {}), "empty")
        store.save(Job("margin", "20150105", {}), ["v"], [[1]], 1)
        store.save(Job("index_basic", "20260102", {}), ["v"], [[1]], 1)
        store.save(Job("new_share", "20260102", {}), ["v"], [], 1)
        rows = d.rows_for(store.db, goals, legacy)
        assert rows["bak_basic"]["goal"] == 2 and rows["bak_basic"]["errors"] == 1
        assert rows["margin"]["start"] == "20150105" and rows["margin"]["end"] == "20260102"
        assert rows["margin"]["rows"] == 1 and rows["margin"]["legacy"] == 100
        for name in ("index_basic", "moneyflow", "new_share"):
            assert not rows[name]["start"] and not rows[name]["end"]
        assert rows["index_basic"]["snapshot"] and rows["index_basic"]["rows"] == 1


def test_verified_completion_uses_only_real_dates_and_keeps_live_state(tmp_path, monkeypatch):
    goals = {"new_share": ({"20260105", "20260106", "20260107", "20260108"}, {""}, "自然日")}
    monkeypatch.setattr(d, "targets", lambda *_: goals)
    monkeypatch.setattr(d, "quota", lambda *_: {"gates": []})
    monkeypatch.setattr(d, "read_bounds", lambda db: {"new_share": {"floor": "20260106"}})
    monkeypatch.setattr(d, "is_running", lambda *a: False)
    archive = tmp_path / "archive.sqlite3"
    archive.touch()
    monkeypatch.setattr(d.h.archive, "location", lambda *_: archive)
    with closing(sqlite3.connect(tmp_path/"relay_quota.sqlite3")) as ledger, ledger:
        ledger.execute("CREATE TABLE calls(api,at,pool)")

    def row():
        status = d.snapshot(tmp_path, tmp_path)
        return next(r for g in status["groups"] for r in g["items"] if r["api"] == "new_share")

    with closing(Store(tmp_path/"tushare_relay")) as store:
        store.record(Job("new_share", "20260105", {}), "empty")
        store.record(Job("new_share", "20260106", {}), "no_event")
        job = Job("new_share", "20260107", {})
        store.save(job, ["v"], [[1]], 1)
        assert row()["status"] == "排队中"
        store.record(Job("new_share", "20260108", {}), "no_event")
        data = row()
        assert (data["status"], data["start"], data["end"]) == ("已查完", "20260107", "20260107")
        assert data["checked"] == data["goal"] == 3
        store.record(job, "transient")
        assert row()["status"] == "待复核"
        (tmp_path/"history.json").write_text(json.dumps({"state": "running", "api": "new_share"}))
        monkeypatch.setattr(d, "is_running", lambda *a: True)
        live = row()
        assert live["status"] == "下载中" and live["errors"] == 1

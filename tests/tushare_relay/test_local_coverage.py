from contextlib import closing
from datetime import datetime
import json
import sqlite3

import pytest

from coreClient import data_provider as dp
from offlineDataManager.scripts.service.relay_sync import history as h, local_coverage as lc
from offlineDataManager.scripts.service.relay_sync.store import Job, Store


@pytest.mark.parametrize("changes", [0, 1, 2])
def test_audit_retry_only_publishes_stable_legacy_scan(tmp_path, monkeypatch, changes):
    from tools.data_checks import audit_tushare_legacy
    root = tmp_path / "relay"
    clock = datetime(2026, 12, 29, 13, tzinfo=h.CST)
    news = tmp_path / "db_cn_news.db-wal"
    prior = tmp_path / "legacy_coverage.json"
    prior.write_text("{}")
    scans, checks = [], []
    def audit(folder, end):
        scans.append(end)
        if len(scans) <= changes:
            news.write_bytes(b"x" * len(scans))
        return dict(start="20150101", end=end, generated_at=str(len(scans)), apis={})
    monkeypatch.setattr(audit_tushare_legacy, "audit", audit)
    monkeypatch.setattr(lc, "relay_presence", lambda *a: checks.append(1) or {})
    if changes == 2:
        with pytest.raises(h.RelayError, match="local_data_changed"):
            lc.preflight(root, tmp_path, clock)
        assert prior.read_text() == "{}"
        assert not (tmp_path / "history_presence.json").exists()
    else:
        lc.preflight(root, tmp_path, clock)
        saved = json.loads(prior.read_text())
        assert saved["generated_at"] == str(changes + 1)
        assert saved["files"] == [list(r) for r in lc.stamp(tmp_path, ["db_cn_news.db"])]
    assert scans == ["20261228"] * min(2, changes + 1)
    assert checks == [1]


def test_cross_disk_index_window_excludes_only_proven_sessions(tmp_path):
    volume = tmp_path / "volume"
    cold = volume / "TradingDatabase"
    cold.mkdir(parents=True)
    (cold / ".tdm-volume").write_text("fixture")
    filename, table = "db_cn_index.db", "tbl_cn_index_daily"
    for folder, day in ((cold, "20251231"), (tmp_path, "20260106")):
        with closing(sqlite3.connect(folder / filename)) as db, db:
            db.execute(f"CREATE TABLE {table}(ts_code, trade_date, open, high, low, close, vol, amount)")
            db.execute(f"INSERT INTO {table} VALUES('IDX',?,1,2,1,2,10,100)", (day,))
            if folder == tmp_path:
                db.execute(f"INSERT INTO {table} VALUES('IDX','20260105',1,2,1,NULL,10,100)")
                db.execute("CREATE TABLE tdm_history_partition(table_name TEXT,date_column TEXT,cutoff TEXT)")
                db.execute("INSERT INTO tdm_history_partition VALUES(?, 'trade_date', '20260101')",(table,))
    (tmp_path / "history_before_2026.json").write_text(json.dumps({
        "mount":str(volume), "marker":"fixture", "cold_root":str(cold), "cutoff":"20260101",
        "sqlite":{filename:{table:["trade_date","20260101"]}},
    }))
    root = tmp_path / "tushare_relay"
    assert lc.index_coverage(root, "index_daily") == {"IDX":{"20251231","20260106"}}
    with closing(Store(root)) as store:
        def pick(days):
            return h.replay.pick(store.db, root, "index_daily", days, {}, {
                "index":{"IDX":("20150101","99991231")}})
        assert pick(["20260107","20260106","20260105"]).dates == ("20260107",)
        assert pick(["20260106","20260105","20251231"]).dates == ("20260105",)
        assert pick(["20260106","20251231"]) is None
        req = pick(["20260105"])
        assert h.still_needed(store.db, req)
        with closing(sqlite3.connect(tmp_path / filename)) as db, db:
            db.execute(f"UPDATE {table} SET close=2 WHERE close IS NULL")
        assert not h.still_needed(store.db, req)


def test_weights_only_skip_official_complete_snapshots(tmp_path):
    with closing(sqlite3.connect(tmp_path/"db_cn_index_weights.db")) as db, db:
        db.executescript("""
            CREATE TABLE index_weight_snapshots(index_code, snapshot_date, source, member_count, weight_sum_pct);
            CREATE TABLE index_weight_members(index_code, snapshot_date, stock_code, weight_pct);
            INSERT INTO index_weight_snapshots VALUES
                ('A','20260130','tushare.index_weight',1,100),
                ('B','20260130','estimate.adjusted_close_drift',1,100),
                ('C','20260130','tushare.index_weight',2,100);
            INSERT INTO index_weight_members VALUES
                ('A','20260130','X',100),('B','20260130','X',100),('C','20260130','X',100);
        """)
    assert lc.index_coverage(tmp_path/"relay", "index_weight") == {"A":{"20260130"}}


def test_missing_archive_object_stops_history(tmp_path, monkeypatch):
    cold = tmp_path/"archive.db"
    monkeypatch.setattr(lc.archive, "location", lambda _: cold)
    with closing(sqlite3.connect(cold)) as db, db:
        db.execute("CREATE TABLE objects(api,digest)")
    with closing(Store(tmp_path)) as store:
        store.save(Job("st","20261203",{}),["ts_code"],[["A"]],1)
        assert lc.relay_presence(tmp_path, {"st"})["st"]["internal"] == 1
        with store.db:
            store.db.execute("DELETE FROM objects")
        with pytest.raises(h.RelayError, match="missing_object"):
            lc.relay_presence(tmp_path, {"st"})
        with closing(sqlite3.connect(cold)) as db, db:
            db.executemany("INSERT INTO objects VALUES(?,?)",
                           store.db.execute("SELECT api,digest FROM published"))
        assert lc.relay_presence(tmp_path, {"st"})["st"]["external"] == 1


def test_history_protects_accepted_head_while_daily_can_revise(tmp_path):
    s = h.supplement
    clock = datetime(2026, 12, 4, 22, tzinfo=h.CST)
    with closing(Store(tmp_path)) as store:
        name = "monetary_policy"
        job = Job(name, "20261204", {})
        store.save(job, ["title"], [["A"]], 1)
        store.record(job, "transient")
        with store.db:
            store.db.execute("UPDATE events SET checked_at='2026-12-02T12:00:00+08:00'")
        args = (store.db, clock, [], clock.date(), {name:s.SPECS[name]})
        assert s.candidates(*args)[0].job.day == job.day
        assert job.day not in s.candidates(*args, history_only=True)[0].dates


def test_futures_from_daily_only_and_no_partial_gaps(monkeypatch):
    import pandas as pd
    dates = ["20251229","20251230","20251231","20260102"]
    def daily(api, lo, hi, as_of):
        assert api == "fut_daily" and hi == "20260102" and as_of == "cutoff"
        frame = pd.DataFrame([
            dict(ts_code="A", trade_date=d, open=i, high=10+i, low=1, close=2+i, pre_close=2,
                 settle=3+i, pre_settle=1, vol=2, amount=5, oi=i, oi_chg=1)
            for i,d in enumerate(dates) if lo <= d <= hi])
        frame.attrs.update(available_days=list(frame.trade_date), no_event_days=["20260101"])
        return frame
    monkeypatch.setattr(dp, "get_relay_range", daily)
    def period(freq):
        return dp.get_fut_period("20260102", "20260102", freq, ts_code="A", as_of="cutoff")
    row = period("week").iloc[0]
    assert (row.open, row.close, row.high, row.vol, row.oi, row.settle) == (0,5,13,8,3,6)
    assert period("month").iloc[0].vol == 2
    dates.remove("20251230")
    assert period("week").empty and period("week").attrs["gaps"] == ["20251230"]
    with pytest.raises(ValueError):
        period("day")


def test_margin_without_auxiliary_history_does_not_repeat_full_venues():
    data = {"margin": {"missing_dates": ["20150106"], "groups": {
        "BSE": {"policy": "market_review", "first": "20230213",
                "review_dates": ["20150105", "20230214"]},
        "SSE": {"missing_dates": ["20150107"]},
    }}}
    assert h.replay.gaps_from_audit(data)["margin"] == ["20150107", "20150106", "20230214"]


def test_dashboard_has_separate_active_lanes_and_presence(tmp_path, monkeypatch):
    from offlineDataManager.scripts.service.relay_sync import dashboard as d
    root = tmp_path / "tushare_relay"
    with closing(Store(root)):
        pass
    with closing(sqlite3.connect(tmp_path/"relay_quota.sqlite3")) as db, db:
        db.execute("CREATE TABLE calls(api,at,pool)")
    monkeypatch.setattr(d, "targets", lambda *_: {})
    monkeypatch.setattr(d, "quota", lambda *_: {"gates": []})
    monkeypatch.setattr(d, "is_running", lambda *a: True)
    monkeypatch.setattr(d.h.archive, "location", lambda _: root / "catalog.sqlite3")
    (tmp_path/"history.json").write_text(json.dumps({
        "parallel": 3, "state":"running", "fast":True, "workers":11, "lanes":[
            dict(api="st", slot=1, state="running"), dict(api="bak_basic", slot=2, state="running"),
            dict(api="suspend_d", slot=3, state="deferred")]}))
    (tmp_path/"history_presence.json").write_text(json.dumps({
        "at":"2026-12-26T00:00:00+08:00", "original_tables":22,
        "apis":{"st":{"external":1,"internal":2}}}))
    snap = d.snapshot(tmp_path, tmp_path)
    rows = {r["api"]:r for g in snap["groups"] for r in g["items"]}
    assert {a for a,r in rows.items() if r["status"]=="下载中"} == {"st","bak_basic"}
    assert len(snap["lanes"]) == 2 and snap["preflight"]["external"] == 1
    assert rows["st"]["internal"] == 2 and rows["weekly"]["status"] == "日线合成"


def test_empty_sqlite_wal_does_not_invalidate_audit(tmp_path):
    name = "db_cn_basic.db"
    base = tmp_path / name
    wal = tmp_path / (name + "-wal")
    base.write_bytes(b"database")
    initial = lc.stamp(tmp_path, [name])
    wal.touch()
    assert lc.stamp(tmp_path, [name]) == initial
    wal.write_bytes(b"commit")
    assert lc.stamp(tmp_path, [name]) != initial
    wal.unlink()
    assert lc.stamp(tmp_path, [name]) == initial
    base.write_bytes(b"database with checkpoint")
    assert lc.stamp(tmp_path, [name]) != initial


def test_presence_counts_shared_heads_once_per_partition_and_prefers_hot(tmp_path, monkeypatch):
    cold = tmp_path / "archive.db"
    monkeypatch.setattr(lc.archive, "location", lambda _: cold)
    with closing(sqlite3.connect(cold)) as db, db:
        db.executescript("CREATE TABLE objects(api,digest); INSERT INTO objects VALUES('st','a'),('st','b'),('other','c');")
    with closing(Store(tmp_path)) as store:
        store.db.executescript("""
            INSERT INTO objects VALUES('st','a',X'00');
            INSERT INTO events(id,api,day,variant,digest,n) VALUES
            (1,'st','20251229','','b',2), (2,'st','20251230','','b',2),
            (3,'st','20260105','','a',1), (4,'unused','20251228','','d',4);
            INSERT INTO heads SELECT api,day,variant,id FROM events;
        """)
        assert lc.relay_presence(tmp_path, {"st"}) == {"st": {"internal": 1, "external": 2, "rows": 5}}
        with store.db:
            store.db.execute("UPDATE events SET digest='c' WHERE id=3")
        with pytest.raises(h.RelayError, match="missing_object"):
            lc.relay_presence(tmp_path, {"st"})


def test_presence_rejects_missing_current_object_but_ignores_superseded_payload(tmp_path, monkeypatch):
    cold = tmp_path / "archive.db"
    monkeypatch.setattr(lc.archive, "location", lambda _: cold)
    with closing(sqlite3.connect(cold)) as db, db:
        db.execute("CREATE TABLE objects(api,digest)")
    with closing(Store(tmp_path)) as store:
        job = Job("st", "20260105", {})
        store.save(job, ["x"], [[1]], 1)
        store.save(job, ["x"], [[1], [2]], 1)
        store.record(job, "empty")
        store.db.execute("DELETE FROM objects WHERE digest NOT IN (SELECT digest FROM published)")
        assert lc.relay_presence(tmp_path, {"st"}) == {"st": {"internal": 1, "rows": 2}}
        with store.db:
            store.db.execute("DELETE FROM objects")
        with pytest.raises(h.RelayError, match="missing_object"):
            lc.relay_presence(tmp_path, {"st"})

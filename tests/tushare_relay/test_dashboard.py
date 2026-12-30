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


def test_paging_counts_response_capacity_and_separates_empty_tails():
    now = datetime.now(d.CST)
    stamp = now.timestamp()
    rows = {name: {} for name in ("stock_st", "new_share", "bak_basic", "weekly")}
    with closing(sqlite3.connect(":memory:")) as ledger:
        assert d.paging_15m(ledger, now, rows) is None
        assert all(row["paging15m"] is None for row in rows.values())
        ledger.execute("CREATE TABLE history_pages(at REAL,api TEXT,lim INTEGER,off INTEGER,n INTEGER,more INTEGER)")
        ledger.executemany("INSERT INTO history_pages VALUES(?,?,?,?,?,?)", [
            (stamp, "stock_st", 100, 0, 100, 0),      # full even without a next page
            (stamp-1, "stock_st", 100, 100, 0, 0),    # terminating empty page
            (stamp-2, "stock_st", 50, 0, 0, 0),       # empty initial request
            (stamp-899, "stock_st", 50, 0, 20, 1),    # not full despite more=1
            (stamp-3, "new_share", 700, 0, 0, 0),     # real zero, not absent
            (stamp-900, "bak_basic", 100, 0, 99, 0),  # outside the time window
            (stamp+1, "bak_basic", 100, 0, 99, 0),
            (stamp, "bak_basic", 0, 0, 100, 0),
            (stamp, "bak_basic", 100, -1, 100, 0),
            (stamp, "bak_basic", 100, 0, -1, 0),
            (stamp, "weekly", 100, 0, 100, 0),        # derived, not a download target
            (stamp, "unknown", 100, 0, 100, 0),
        ])
        ledger.execute("PRAGMA query_only=ON")
        total = d.paging_15m(ledger, now, rows)
        assert rows["stock_st"]["paging15m"] == dict(
            rows=120, limit=300, pages=4, full=1, empty=1, emptyTail=1, avgRows=30, utilization=0.4)
        assert rows["stock_st"]["lastPage"] == dict(limit=100, offset=0, rows=100)
        assert rows["new_share"]["lastPage"] == dict(limit=700, offset=0, rows=0)
        assert rows["bak_basic"]["lastPage"] is None
        assert rows["new_share"]["paging15m"]["utilization"] == 0
        assert rows["bak_basic"]["paging15m"] is rows["weekly"]["paging15m"] is None
        assert total == dict(rows=120, limit=1000, pages=5, full=1, empty=2,
                             emptyTail=1, avgRows=24, utilization=0.12)
        assert d.paging_15m(ledger, now + timedelta(minutes=16), rows) is None
        assert all(row["paging15m"] is None for row in rows.values())


def test_snapshot_includes_paging_without_changing_published_counts(tmp_path, monkeypatch):
    monkeypatch.setattr(d, "targets", lambda *_: {})
    monkeypatch.setattr(d, "quota", lambda *_: {"gates": []})
    monkeypatch.setattr(d, "is_running", lambda *a: False)
    with closing(sqlite3.connect(tmp_path / "relay_quota.sqlite3")) as ledger, ledger:
        ledger.execute("CREATE TABLE calls(api,at,pool)")
        ledger.execute("CREATE TABLE history_pages(at REAL,api TEXT,lim INTEGER,off INTEGER,n INTEGER,more INTEGER)")
        ledger.execute("INSERT INTO history_pages VALUES(?, 'bak_basic', 4000, 0, 1000, 0)",
                       (datetime.now(d.CST).timestamp() - 2,))
    with closing(Store(tmp_path / "tushare_relay")) as store:
        store.save(Job("bak_basic", "20260106", {}), ["x"], [[1]], 1)
        snapshot = d.snapshot(tmp_path, tmp_path)
    rows = {r["api"]: r for g in snapshot["groups"] for r in g["items"]}
    row = rows["bak_basic"]
    assert row["paging15m"] == snapshot["paging15m"]
    assert row["paging15m"]["utilization"] == 0.25
    assert (row["rows"], row["count"], row["calls"]) == (1, 1, 0)
    assert rows["stock_st"]["paging15m"] is None
    assert json.dumps(snapshot, allow_nan=False)


def test_incremental_retries_no_event_and_heads(tmp_path):
    cache = d.EventIndex()
    days = {"20260105", "20260106"}
    goals = {"stock_st": (days, {"a", "b"}, "交易日 × 分组")}
    with closing(Store(tmp_path)) as st:
        def result():
            cache.refresh(st.db, "catalog")
            row = d.rows_for(st.db, goals, {}, cache)["stock_st"]
            assert row == d.rows_for(st.db, goals, {})["stock_st"]
            return tuple(row[k] for k in ("rows", "count", "empty", "hits", "checked", "errors"))

        a = Job("stock_st", "20260105", {}, "a")
        b = Job("stock_st", "20260105", {}, "b")
        st.record(a, "no_event")
        st.record(a, "no_event")
        st.record(b, "no_event")
        st.record(Job("stock_st", "20260106", {}, "extra-b"), "no_event")
        assert result() == (0, 0, 2, 0, 2, 0)
        st.save(a, ["x"], [[1]], 1)
        st.record(b, "transient")
        assert result() == (1, 1, 0, 1, 1, 1)
        st.record(a, "no_event")
        st.record(b, "no_event")
        assert result() == (1, 1, 1, 1, 2, 0)
        goals["stock_st"] = ({"20260106"}, {"a", "b"}, "交易日 × 分组")
        assert result() == (1, 1, 1, 0, 0, 0)
        st.save(a, ["x"], [[1], [2]], 1)
        st.record(a, "permission")
        assert result() == (2, 1, 1, 0, 0, 1)
        trace = []
        st.db.set_trace_callback(trace.append)
        cache.refresh(st.db, "catalog")
        assert any("WHERE id>10" in query for query in trace)
        assert not any("FROM latest" in query for query in trace)
    with closing(Store(tmp_path / "new")) as other:
        cache.refresh(other.db, "replacement")
        assert not cache.tail and not cache.no_event and not cache.errors


def test_status_cache_only_publishes_complete_result(monkeypatch):
    from threading import Event
    release = Event()
    calls = []

    def slow(*, events):
        calls.append(events)
        assert release.wait(5)
        return {"complete": True}

    monkeypatch.setattr(d, "snapshot", slow)
    with d.ThreadPoolExecutor(1) as executor:
        cache = d.StatusCache(executor)
        try:
            assert cache.get(timeout=0) is None
            assert cache.get(timeout=0) is None
        finally:
            release.set()
        assert json.loads(cache.get()) == {"complete": True}
        assert json.loads(cache.get()) == {"complete": True}
        assert calls == [cache.events]


def test_idle_warmup_does_not_serve_expired_data(monkeypatch):
    calls = []

    def ready(*, events):
        calls.append(events)
        return {"generation": len(calls)}

    monkeypatch.setattr(d, "snapshot", ready)
    with d.ThreadPoolExecutor(1) as executor:
        cache = d.StatusCache(executor)
        cache.get(timeout=0)
        executor.submit(lambda: None).result()  # let the single worker finish warming
        assert cache.expiry and cache.future is None
        cache.expiry = 0
        assert json.loads(cache.get()) == {"generation": 2}


def test_stock_progress_counts_full_listing_windows_only(tmp_path, monkeypatch):
    monkeypatch.setattr(d.supplement, "scopes", lambda *_: [
        ("A", "20260104", "99991231"), ("B", "20130101", "20150102"),
        ("C", "20260103", "99991231"), ("D", "20100404", "20111001")])
    with closing(Store(tmp_path)) as store:
        db = store.db
        bit = d.EventIndex()
        store.save(Job("income", "20260104", {}, "A"), ["ts_code"], [["A"]], 1)
        store.record(Job("income", "20150101", {}, "B"), "no_event")
        db.execute("CREATE TABLE financial_windows(api,variant,lo,hi,checked_at,pages)")
        for code, lo, hi in [("B", "20150102", "20150102"), ("C", "20260104", "20260105")]:
            db.execute("INSERT INTO financial_windows VALUES ('income',?,?,?,'2026-01-06',1)", (code, lo, hi))
        bit.refresh(db)
        rows = {"income": {"last": ""}}
        bit.apply_statements(db, rows, datetime(2026, 1, 5).date())
        assert rows["income"]["goal"] == 3 and rows["income"]["checked"] == 1
        assert rows["income"]["hits"] == 0
        store.record(Job("income", "20260105", {}, "A"), "no_event")
        bit.refresh(db)
        bit.apply_statements(db, rows, datetime(2026, 1, 5).date())
        assert rows["income"]["checked"] == 2 and rows["income"]["hits"] == 1


def test_dashboard_head_index_uses_committed_versions_and_expires_speed(tmp_path):
    cache = d.EventIndex()
    goal = {"stock_st": ({"20260105", "20260106"}, {"a"}, "交易日")}
    with closing(Store(tmp_path)) as store, closing(sqlite3.connect(":memory:")) as ledger:
        ledger.execute("CREATE TABLE calls (api, at, pool)")
        job = Job("stock_st", "20260105", {}, "a")
        store.save(job, ["x"], [[1]], 1)
        store.save(Job("stock_st", "20260106", {}, "a"), ["x"], [[1]], 1)
        stamp = datetime.now(d.CST)
        store.db.execute("UPDATE events SET checked_at=?", (stamp.isoformat(),))
        def compare(clock):
            cache.refresh(store.db, "db", now=clock)
            rows = d.rows_for(store.db, goal, {}, cache)
            series = d.speeds(store.db, ledger, clock, rows, published=cache.published)
            assert series == d.speeds(store.db, ledger, clock, d.rows_for(store.db, goal, {}))
            return rows["stock_st"], series[-1]
        row, speed = compare(stamp)
        assert row["checked"] == 2 and speed == [2, 2, 0]
        store.save(job, ["x"], [[1], [2]], 1)
        store.record(job, "empty")
        store.save(Job("stock_st", "20260106", {}, "manual-a"), ["x"], [[3]], 1)
        clock = datetime.now(d.CST)
        row, speed = compare(clock)
        assert (row["rows"], row["count"], row["errors"]) == (3, 2, 1)
        assert speed == [4, 3, 0]
        trace = []
        store.db.set_trace_callback(trace.append)
        cache.refresh(store.db, "db", now=clock + timedelta(minutes=61))
        assert not cache.published.recent
        assert any("WHERE h.rowid>4" in q for q in trace)
        assert compare(clock)[1] == [4, 3, 0]
        store.db.execute("DELETE FROM heads WHERE day='20260105'")
        row, speed = compare(clock)
        assert row["rows"] == row["checked"] == 1 and speed == [2, 2, 0]


def test_adjustment_coverage_uses_corresponding_market_master(tmp_path, monkeypatch):
    masters = {"local_stock": ["A", "B"], "hk_basic": ["00002.HK"], "us_basic": ["X", "Y", "Z"]}
    monkeypatch.setattr(d.supplement, "scopes", lambda api, *_: [
        (c, "20260101", "99991231") for c in masters[d.supplement.SOURCES[api][0]]])
    with closing(Store(tmp_path)) as store:
        store.db.execute("CREATE TABLE financial_windows(api,variant,lo,hi,checked_at,pages)")
        store.db.execute("INSERT INTO financial_windows VALUES ('hk_adjfactor_forward','00002.HK',"
                         "'20260101','20260105','2026-01-06',1)")
        rows = {name: {"last": ""} for name in ("income", "hk_adjfactor_forward", "us_adjfactor_backward")}
        d.EventIndex().apply_statements(store.db, rows, datetime(2026, 1, 5).date())
        assert [row["goal"] for row in rows.values()] == [2, 1, 3]
        assert rows["hk_adjfactor_forward"]["checked"] == 1
        assert rows["hk_adjfactor_forward"]["hits"] == 0


def test_us_progress_warns_about_missing_equity_class_until_published(tmp_path):
    clock = datetime(2026, 1, 5).date()
    with closing(Store(tmp_path)) as store:
        fields = ["ts_code", "classify", "list_date"]
        for k in ("ADR", "GDR", "PF"):
            store.save(Job("us_basic", "20260105", {}, k), fields, [[k + "1", k, "20200101"]], 1)
        eq = Job("us_basic", "20260105", {}, "EQ")
        store.record(eq, "duplicate")
        def progress():
            rows = {n: {"last": ""} for n in ("us_income", "us_daily_adj_forward", "hk_income")}
            d.EventIndex().apply_statements(store.db, rows, clock)
            return rows
        rows = progress()
        assert rows["us_income"]["goal"] == 3
        assert rows["us_income"]["missingClasses"] == ["EQ"]
        assert rows["us_daily_adj_forward"]["missingClasses"] == ["EQ"]
        assert "missingClasses" not in rows["hk_income"]
        store.save(eq, fields, [["ABC", "EQ", "20200101"]], 1)
        recovered = progress()["us_income"]
        assert recovered["goal"] == 4 and "missingClasses" not in recovered


def test_superseded_probe_needs_real_scoped_publication(tmp_path):
    api = "hk_daily_adj_forward"
    with closing(Store(tmp_path)) as s:
        def row():
            return d.rows_for(s.db, {}, {})[api]
        job = Job(api, "20261226", {})
        s.record(job, "invalid")
        s.record(Job(api, job.day, {}, "A"), "no_event")
        s.save(Job(api, job.day, {}, "manual-X"), ["v"], [[1]], 1)
        assert row()["errors"] == 1
        s.save(Job(api, "20261225", {}, "A"), ["v"], [[1]], 1)
        assert row()["errors"] == 0 and row()["superseded"] == 1
        assert row()["count"] == 1
        s.record(Job(api, job.day, {}, "B"), "invalid")
        assert row()["errors"] == 1
        s.record(job, "invalid")
        assert row()["errors"] == 2


def test_reviews_match_one_response_without_adding_coverage(tmp_path):
    name, day = "sz_daily_info", "20260106"
    job = Job(name, day, {})
    goals = {name: ({day}, {""}, "交易日")}
    with closing(Store(tmp_path)) as store:
        store.record(job, "empty")
        stamp = store.db.execute("SELECT checked_at FROM events").fetchone()[0]
        evidence = {"note": "单日和区间重查均空", "status": "已复核有缺口",
                    "events": [[name, day, "", "empty", stamp]]}
        reviews = d.review_index({"items": [evidence]})

        def row():
            return d.rows_for(store.db, goals, {}, reviews=reviews)[name]

        before = row()
        assert before["errors"] == before["reviewedErrors"] == 1
        assert before["hits"] == before["count"] == before["checked"] == 0
        store.record(job, "empty")
        assert not row().get("reviewedErrors")
        store.record(job, "schema")
        assert not row().get("reviewedErrors")
        store.save(job, ["trade_date"], [[day]], 1)
        assert row()["hits"] == 1 and not row()["errors"]
    assert d.review_index({"items": [{"status": "已覆盖", "events": [1]}]}) == {}


def test_cold_dashboard_streams_current_publications_only(tmp_path):
    with closing(Store(tmp_path)) as store:
        job = Job("stock_st", "20260105", {}, "a")
        store.save(job, ["x"], [[1]], 1)
        store.save(job, ["x"], [[1], [2]], 1)
        store.record(job, "empty")
        store.save(Job("stock_st", "20260106", {}, "b"), ["x"], [[3]], 1)
        trace = []
        store.db.set_trace_callback(trace.append)
        index = d.EventIndex()
        index.refresh(store.db)
        assert index.published.totals["stock_st"] == [3, 2, "20260105", "20260106"]
        assert index.published.count == 2
        assert not any("JOIN events" in q or "count(*) FROM heads" in q for q in trace)
        assert index.errors[job.id][0] == "empty"
        index.refresh(store.db)
        assert index.published.totals["stock_st"][:2] == [3, 2]


def test_preparing_reports_only_active_lanes_and_raw_activity(tmp_path, monkeypatch):
    monkeypatch.setattr(d, "is_running", lambda *_: True)
    (tmp_path / "history.json").write_text(json.dumps({"lanes": [
        {"api": "us_income", "state": "running", "active": ["us_income", "20260105", "A"]},
        {"api": "us_cashflow", "state": "done"}]}))
    with closing(sqlite3.connect(tmp_path / "relay_quota.sqlite3")) as db, db:
        db.execute("CREATE TABLE calls(at, api, pool)")
        db.execute("CREATE TABLE history_pages(at, api, n)")
        now = datetime.now(d.CST).timestamp()
        db.executemany("INSERT INTO calls VALUES(?,?,?)", [
            (now, "us_income", "supplement"), (now, "us_income", "regular"),
            (now - 65, "us_income", "supplement")])
        db.execute("INSERT INTO history_pages VALUES(?,?,?)", (now, "us_income", 15))
    live = d.preparing(tmp_path)
    assert live["preparing"] and (live["calls"], live["received"]) == (1, 15)
    assert [lane["api"] for lane in live["lanes"]] == ["us_income"]
    assert live["lanes"][0]["day"] == "20260105"
    assert "groups" not in live and "published" not in live

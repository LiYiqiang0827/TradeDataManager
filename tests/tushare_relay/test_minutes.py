from datetime import date, timedelta
from contextlib import closing
import pytest
from offlineDataManager.scripts.service.relay_sync import minutes as m
from offlineDataManager.scripts.service.relay_sync import transport as tr
from offlineDataManager.scripts.service.relay_sync.monitor import quota
from scripts.install_relay_job import plist
from datetime import datetime


def test_incremental_windows(tmp_path):
    dates = [(date(2025, 11, 1) + timedelta(days=i)).strftime("%Y%m%d") for i in range(85)]
    with closing(m.catalog(tmp_path)) as db:
        codes = {m.STOCK: {"000001.SZ": ("19990101", "99991231")}}
        m.plan(db, dates, codes)
        m.plan(db, dates, codes)
        m.plan(db, dates + ["20260126"], codes)
        blocks = db.execute("select lo,hi from jobs order by lo").fetchall()
        assert len(blocks) == 4 and blocks[-1] == ("20260126", "20260126")
        assert all(not a < m.CUT <= b for a, b in blocks)
        assert all(sum(a <= d <= b for d in dates) <= 32 for a, b in blocks)
        assert all(sum(a <= d <= b for a, b in blocks) == 1 for d in dates)
    assert plist(tmp_path, tmp_path, minutes=True)["ProgramArguments"][-1].endswith(".minutes")


def test_minute_roundtrip(tmp_path, monkeypatch):
    monkeypatch.setattr(m, "GIB", 1)
    with closing(m.catalog(tmp_path)) as db:
        code = "000001.SZ"
        day = "20261225"
        m.plan(db, [day], {m.STOCK: {code: ("19900101", "99991231")}})
        job = (1, m.STOCK, code, day, day)
        rows = [[code, "2026-12-25 " + t, 1.2, 1.3, 1.31, 1.2, 400, 514.1] for t in sorted(m.CLOCKS)]
        n, d, s, _ = m.publish(db, tmp_path, tmp_path, job, (m.COLUMNS, rows, False), {day})
        assert (n, d, s) == (241, 1, 0)
        df = m.read_minutes(code, day, day, root=tmp_path, control=tmp_path)
        assert df.values.tolist() == rows
        for values, more, kind in [
            (rows, True, "truncated"),
            (rows * 2, False, "duplicate"),
            ([], False, "empty"),
        ]:
            with pytest.raises(tr.RelayError, match=kind):
                m.encode_page(m.COLUMNS, values, more, code, day, day, {day})


def test_rolling_minute_budget(tmp_path, monkeypatch):
    clock = [datetime(2026, 12, 25, 23, 59, 59, tzinfo=m.CST).timestamp()]
    monkeypatch.setattr(tr, "time", lambda: clock[0])
    with closing(
        tr.Client("https://example.invalid", "test", tmp_path, minutes=True, daily_cap=1)
    ) as c:
        c._reserve(m.STOCK, 60)
        clock[0] += 3
        with pytest.raises(tr.RelayError, match="budget"):
            c._reserve(m.STOCK, 60)
        with pytest.raises(tr.RelayError, match="invalid"):
            c.fetch("daily", {})
        q = quota(tmp_path, datetime.fromtimestamp(clock[0], m.CST))
        assert q["minute_calls_24h"] == 1 and q["regular_calls"] == 0
        clock[0] += 86400
        c._reserve(m.STOCK, 60)


def test_mix_and_offline_skip(tmp_path):
    with closing(m.catalog(tmp_path)) as db:
        for api in (m.STOCK, m.ETF):
            for day in ("20150105", "20260105"):
                for i in range(5):
                    db.execute(
                        "INSERT INTO jobs(api,code,lo,hi,priority) VALUES(?,?,?,?,?)",
                        (api, str(i), day, day, 0),
                    )
        assert all(j[3] >= m.CUT for j in m.upcoming(db, False, 0))
        assert [j[1] for j in m.upcoming(db, True, 0)[:5]] == [m.STOCK] * 4 + [m.ETF]


def test_prelisting_placeholders_only_excluded_after_raw_verification(tmp_path, monkeypatch):
    import sqlite3
    from coreClient.tushare_relay import get_relay_range

    monkeypatch.setattr(m, "GIB", 1)
    root = tmp_path / "tushare_minutes"
    code = "301677.SZ"
    days = ["20260721", "20260724", "20260730"]
    with closing(sqlite3.connect(tmp_path / "db_cn_basic.db")) as ref, ref:
        ref.execute("CREATE TABLE tbl_cn_basic(ts_code,list_date)")
        ref.execute("INSERT INTO tbl_cn_basic VALUES (?,?)", (code, days[-1]))
        ref.execute("CREATE TABLE tbl_cn_day(ts_code,trade_date,vol)")
        ref.execute("INSERT INTO tbl_cn_day VALUES (?,?,1)", (code, days[-1]))
    rows = [[code, m.stamp(day)+" 09:30:00", None, None, None, None, 0, 0] for day in days]
    rows.append([code, "2026-07-30 09:31:00", 1, 1, 1, 1, 100, 100])
    with closing(m.catalog(root)) as db:
        m.plan(db, days, {m.STOCK: {code: (days[-1], "99991231")}})
        job = (1, m.STOCK, code, days[0], days[-1])
        m.publish(db, root, tmp_path, job, (m.COLUMNS, rows, False), set(days))
        result = get_relay_range(m.STOCK, days[0], days[-1], code, root=root)
        assert len(result) == 2 and result.iloc[0].trade_time == "2026-07-30 09:30:00"
        assert result.attrs["prelisting_placeholders"] == {"20260721": 1, "20260724": 1}
        assert ("20260721", "short") in result.attrs["gaps"]
        assert db.execute("SELECT n FROM published").fetchone()[0] == 4
        with pytest.raises(KeyError):
            m.read_minutes(code, days[0], days[1], root=root)
        with closing(sqlite3.connect(tmp_path / "db_cn_basic.db")) as ref, ref:
            ref.execute("INSERT INTO tbl_cn_day VALUES (?,?,1)", (code, days[0]))
        assert len(m.read_minutes(code, days[0], days[-1], root=root)) == 3
        assert m.exclude_prelisting_placeholders(
            root, code, rows, "2026-07-25T12:00:00+08:00"
        ) == (rows, {})
        with closing(sqlite3.connect(root / "stk_mins-2026.sqlite3")) as dst, dst:
            dst.execute("UPDATE bars SET vol=1 WHERE trade_time LIKE '2026-07-21%'")
        with pytest.raises(ValueError, match="corrupt minute"):
            m.read_minutes(code, days[0], days[-1], root=root)


def test_short_and_missing_trade_days(tmp_path, monkeypatch):
    import sqlite3

    monkeypatch.setattr(m, "GIB", 1)
    root = tmp_path / "tushare_minutes"
    code = "000001.SZ"
    with closing(sqlite3.connect(tmp_path / "db_cn_basic.db")) as prices, prices:
        prices.execute("CREATE TABLE tbl_cn_day(ts_code,trade_date,vol)")
        prices.executemany(
            "INSERT INTO tbl_cn_day VALUES(?,?,1)", [(code, "20260105"), (code, "20260106")]
        )
    with closing(m.catalog(root)) as db:
        m.plan(db, ["20260105", "20260106"], {m.STOCK: {code: ("19900101", "99991231")}})
        job = (1, m.STOCK, code, "20260105", "20260106")
        rows = [[code, "2026-01-05 09:31:00", 1.0, 1.0, 1.0, 1.0, 400, 400.0]]
        m.publish(db, root, tmp_path, job, (m.COLUMNS, rows, False), {"20260105", "20260106"})
        assert db.execute("select day,kind from gaps order by day").fetchall() == [
            ("20260105", "short"),
            ("20260106", "missing"),
        ]
        assert db.execute("select lo,hi from jobs where state='pending'").fetchall() == [
            ("20260106", "20260106")
        ]


def test_range_crosses_new_year_storage_tiers_and_fails_closed(tmp_path, monkeypatch):
    from coreClient.tushare_relay import get_relay_range

    monkeypatch.setattr(m, "GIB", 1)
    cold = tmp_path / "cold"
    cold.mkdir()
    monkeypatch.setattr(m, "cold_root", lambda control: cold)
    code = "000001.SZ"
    days = ["20251231", "20260102"]
    with closing(m.catalog(tmp_path)) as db:
        m.plan(db, days, {m.STOCK: {code: ("19900101", "99991231")}})
        jobs = db.execute("SELECT id,api,code,lo,hi FROM jobs ORDER BY lo").fetchall()
        for job in jobs:
            day = job[3]
            row = [code, m.stamp(day) + " 09:31:00", 1.0, 1.0, 1.0, 1.0, 100, 100.0]
            m.publish(db, tmp_path, tmp_path, job, (m.COLUMNS, [row], False), {day})
        frame = get_relay_range("stk_mins", "2025-12-31", "2026-01-02", code,
                                root=tmp_path, control=tmp_path)
        assert frame.trade_time.tolist() == ["2025-12-31 09:31:00", "2026-01-02 09:31:00"]
        assert frame.attrs["published_blocks"] == [("20251231", "20251231"), ("20260102", "20260102")]
        assert len(list(cold.glob("stk_mins-*.sqlite3"))) == 1
        assert len(list(tmp_path.glob("stk_mins-*.sqlite3"))) == 1

    def missing_archive(_control):
        raise tr.RelayError("archive_offline")
    monkeypatch.setattr(m, "cold_root", missing_archive)
    with pytest.raises(tr.RelayError, match="archive_offline"):
        get_relay_range("stk_mins", "2025-12-31", "2026-01-02", code,
                        root=tmp_path, control=tmp_path)


@pytest.mark.parametrize("named_etfs", [None, set()])
def test_rolling_pool_publishes_while_first_request_waits(tmp_path, monkeypatch, named_etfs):
    import threading

    monkeypatch.setenv("TDM_MINUTE_WORKERS", "2")
    monkeypatch.setattr(m, "outside_daily", lambda now: True)
    monkeypatch.setattr(m, "is_running", lambda path: False)
    monkeypatch.setattr(m, "path_for", lambda *args: tmp_path)
    monkeypatch.setattr(m, "GIB", 1)
    # Exercise a page boundary while the first job is still in flight.
    upcoming = m.upcoming
    monkeypatch.setattr(m, "upcoming", lambda *args: upcoming(*args)[:2])
    third = threading.Event()
    seen = []
    main = threading.get_ident()

    class FakeClient:
        def fetch(self, api, params, rpm):
            code = params["ts_code"]
            if code == "0":
                assert third.wait(3)
            if code == "2":
                third.set()
            return code

        def close(self):
            pass

    def publish(db, root, control, job, page, valid):
        assert threading.get_ident() == main
        assert page == job[2]
        seen.append(page)
        db.execute("UPDATE jobs SET state='ok' WHERE id=?", (job[0],))
        return 1, 1, 0, 1

    monkeypatch.setattr(m, "make_client", lambda path: FakeClient())
    monkeypatch.setattr(m, "publish", publish)
    report = {"outcomes": {}}
    with closing(m.catalog(tmp_path)) as db:
        for i in range(6):
            db.execute("INSERT INTO jobs(api,code,lo,hi,priority) VALUES(?,?,'20260105','20260105',?)",
                       (m.STOCK, str(i), i))
        assert m.worker(tmp_path, tmp_path, db, [], report, lambda: None, named_etfs=named_etfs) == "idle"
    assert sorted(seen) == list("012345") and seen[0] == "1"
    assert report["workers"] == 2 and report["outcomes"] == {"ok": 6}


def test_bj_extended_window_split_and_verified_readback(tmp_path, monkeypatch):
    monkeypatch.setattr(m, "GIB", 1)
    dates = [(date(2026, 10, 1) + timedelta(days=i)).strftime("%Y%m%d") for i in range(32)]
    code = "920306.BJ"
    calls = []

    class Client:
        def fetch(self, api, params, rpm):
            assert params["end_date"].endswith("15:30:00")
            rows = [
                [code, m.stamp(day) + " " + t, 1.0, 1.0, 1.0, 1.0, 100, 100.0]
                for day in dates if params["start_date"][:10] <= m.stamp(day) <= params["end_date"][:10]
                for t in sorted(m.BJ_CLOCKS)
            ]
            calls.append(len(rows))
            return m.COLUMNS, rows, False

    with closing(m.catalog(tmp_path)) as db:
        m.plan(db, dates, {m.STOCK: {code: ("19900101", "99991231")}})
        job = m.upcoming(db, False, 0)[0]
        pages = m.fetch_window(Client(), job, dates)
        assert calls == [29 * 271, 3 * 271]
        assert m.publish(db, tmp_path, tmp_path, job, pages, set(dates))[:3] == (8672, 32, 0)
        data = m.read_minutes(code, dates[0], dates[-1], root=tmp_path, control=tmp_path)
        assert data.attrs["after_1500_rows"] == 32 * 30
        assert len(data) == 8672
        with pytest.raises(tr.RelayError, match="session"):
            m.encode_page(m.COLUMNS, [["000001.SZ", "2026-10-01 15:30:00", 1, 1, 1, 1, 1, 1]],
                          False, "000001.SZ", dates[0], dates[-1], set(dates))


def test_minute_pool_uses_etf_capacity_during_stock_cooldown(tmp_path):
    assert m.stock_weight(tmp_path) == 4
    with closing(m.sqlite3.connect(tmp_path / "relay_quota.sqlite3")) as db, db:
        db.execute("CREATE TABLE auction_pace(api, rpm)")
        db.executemany("INSERT INTO auction_pace VALUES(?,?)", [(m.STOCK, 45), (m.ETF, 30)])
    assert m.stock_weight(tmp_path) == 2


def test_etf_plans_keep_history_and_require_two_retirement_sources(tmp_path):
    import pandas as pd

    codes = [f"15900{i}.SZ" for i in range(1, 8)]
    etfs = {code: ("20230101", "99991231") for code in codes}
    funds = pd.DataFrame({
        "ts_code": codes + [codes[6]],
        "status": ["D", "D", "L", "D", "D", "D", "D", "D"],
        "delist_date": ["20240719", "20240719", "20240719", None, "20240231",
                        "20220101", "20240719", "20240720"],
    })
    with closing(m.catalog(tmp_path)) as db:
        m.plan(db, ["20240718"], {m.ETF: etfs})
        m.bound_delisted_etfs(etfs, set(codes), {codes[1]}, funds)
        assert etfs[codes[0]] == ("20230101", "20240719")
        assert all(etfs[code][1] == "99991231" for code in codes[1:])
        m.plan(db, ["20240718", "20240719", "20240722"], {m.ETF: etfs})
        assert db.execute("select lo from jobs where code=? order by lo", (codes[0],)).fetchall() == [
            ("20240718",), ("20240719",)
        ]
        assert db.execute("select count(*) from jobs where lo='20240722'").fetchone()[0] == 6


def test_existing_post_delist_windows_are_reversible_and_do_not_hide_live_jobs(tmp_path):
    code = "159503.SZ"
    with closing(m.catalog(tmp_path)) as db:
        records = [(m.ETF, code, "20240722", "20240723", "pending", 0),
                   (m.ETF, code, "20240724", "20240725", "empty", 1),
                   (m.ETF, code, "20240718", "20240722", "pending", 0),
                   (m.ETF, code, "20240719", "20240719", "pending", 0),
                   (m.ETF, code, "20240726", "20240726", "schema", 1),
                   (m.ETF, code, "20240729", "20240729", "ok", 1),
                   (m.STOCK, code, "20240730", "20240730", "pending", 0)]
        with db:
            db.executemany("INSERT INTO jobs(api,code,lo,hi,state,attempts) VALUES(?,?,?,?,?,?)", records)
        before = db.execute("SELECT * FROM jobs ORDER BY id").fetchall()
        assert m.register_etf_bounds(db, {code: "20240719"}) == {"pending": 1, "empty": 1}
        assert {j[0] for j in m.upcoming(db, True, 0, check_etf_bounds=True)} == {3, 4, 5, 7}
        assert m.register_etf_bounds(db, {}) == {}
        assert {j[0] for j in m.upcoming(db, True, 0, check_etf_bounds=True)} == {1, 2, 3, 4, 5, 7}
        assert db.execute("SELECT * FROM jobs ORDER BY id").fetchall() == before


def test_checkpoint_excludes_prior_totals_for_requeued_windows(tmp_path, monkeypatch):
    monkeypatch.setattr(m, "outside_daily", lambda now: False)
    report = {"outcomes": {}}
    with closing(m.catalog(tmp_path)) as db:
        db.executemany(
            """INSERT INTO jobs(api,code,lo,hi,priority,state,n,days,short,size)
               VALUES(?,?,'20251208','20251231',0,?,?,?,?,?)""",
            [(m.STOCK, "A", "ok", 241, 1, 0, 100),
             (m.STOCK, "B", "pending", 4338, 18, 1, 900)],
        )
        assert m.worker(tmp_path, tmp_path, db, [], report, lambda: None) == "deferred"
    assert report[m.STOCK] == dict(planned=2, published=1, rows=241, symbol_days=1,
                                   short_days=0, bytes=100, unresolved=0)


def test_minute_sqlite_diagnostic_retains_code_without_sensitive_text():
    with closing(m.sqlite3.connect(":memory:")) as db:
        with pytest.raises(m.sqlite3.DatabaseError) as caught:
            db.execute("SELECT * FROM private_query_example")
    info = m.database_diagnostic(caught.value)
    assert info["kind"] == "SQLITE_ERROR" and info["code"] == 1
    assert any("test_minutes.py:" in item for item in info["frames"])
    assert "private_query_example" not in str(info)


def test_priority_keeps_daily_repairs_and_legacy_history(tmp_path):
    with closing(m.catalog(tmp_path)) as db:
        for api in (m.STOCK, m.ETF):
            for code, day, priority in [
                ("old", "20150105", 1), ("daily", "20261225", -20261225),
                ("repair", "20150106", -1), ("a", "20260105", 10),
                ("b", "20260106", 11), ("c", "20260107", 12),
                ("d", "20260108", 13), ("e", "20260109", 14),
            ]:
                db.execute("INSERT INTO jobs(api,code,lo,hi,priority) VALUES(?,?,?,?,?)",
                           (api, code, day, day, priority))
        before = db.execute("SELECT * FROM jobs ORDER BY id").fetchall()
        m.prepare_priority(db, {"a", "b", "c", "d"})
        jobs = m.upcoming(db, True, 0, prefer_recent=True)
        assert [j[2] for j in jobs if j[1] == m.STOCK][:6] == ["daily", "repair", "e", "d", "c", "old"]
        assert [j[2] for j in jobs if j[1] == m.ETF][:6] == ["daily", "repair", "d", "c", "b", "old"]
        assert len(jobs) == len(set(jobs)) == 16
        assert db.execute("SELECT * FROM jobs ORDER BY id").fetchall() == before
        # Recheck eligibility at dispatch, even after preparing the index.
        db.execute("UPDATE jobs SET state='ok' WHERE code='a'")
        db.execute("UPDATE jobs SET retry=123 WHERE code='b'")
        db.execute("UPDATE jobs SET attempts=3 WHERE code='c'")
        m.register_etf_bounds(db, {"d": "20251231"})
        batch = m.upcoming(db, False, 0, {m.STOCK}, check_etf_bounds=True, prefer_recent=True)
        assert [(j[1], j[2]) for j in batch] == [(m.ETF, "daily"), (m.ETF, "e")]
        assert db.execute("SELECT count(*) FROM sqlite_master WHERE name='preferred_minutes'").fetchone()[0] == 0


def test_cross_year_cold_writes_request_fullfsync_before_insert(tmp_path, monkeypatch):
    cold = tmp_path / "cold"
    cold.mkdir()
    monkeypatch.setattr(m, "cold_root", lambda control: cold)
    monkeypatch.setattr(m, "GIB", 1)
    original = m.sqlite3.connect
    statements = {}

    def traced(path, *args, **kwargs):
        connection = original(path, *args, **kwargs)
        if isinstance(path, m.Path) and path.parent == cold:
            connection.set_trace_callback(statements.setdefault(path.name, []).append)
        return connection

    code = "000059.SZ"
    dates = ["20181228", "20190102"]
    rows = [[code, m.stamp(day) + " " + t, 1.2, 1.3, 1.31, 1.2, 400, 514.1]
            for day in dates for t in sorted(m.CLOCKS)]
    with closing(m.catalog(tmp_path)) as db:
        m.plan(db, dates, {m.STOCK: {code: ("19900101", "99991231")}})
        monkeypatch.setattr(m.sqlite3, "connect", traced)
        job = (1, m.STOCK, code, *dates)
        m.publish(db, tmp_path, tmp_path, job, (m.COLUMNS, rows, False), set(dates))
        assert set(statements) == {"stk_mins-2018.sqlite3", "stk_mins-2019.sqlite3"}
        for sql in statements.values():
            first_insert = next(i for i, stmt in enumerate(sql) if stmt.startswith("INSERT"))
            assert "PRAGMA fullfsync=ON" in sql[:first_insert]
            assert "PRAGMA synchronous=FULL" in sql[:first_insert]
        assert m.read_minutes(code, *dates, root=tmp_path, control=tmp_path).values.tolist() == rows


def test_recent_market_groups_new_days_and_excludes_old_windows(tmp_path):
    with closing(m.catalog(tmp_path)) as db:
        codes = {api: {"000001.SZ": ("19990101", "99991231")} for api in (m.STOCK, m.ETF)}
        days = ["20251231", "20260105", "20261228", "20261229", "20261230"]
        m.plan(db, days[:2], codes)
        m.plan(db, days, codes, recent=True)
        m.plan(db, days, codes, recent=True)
        jobs = m.upcoming(db, True, 0, recent_only=True)
        for api in codes:
            assert [job[3:] for job in jobs if job[1] == api] == [
                ("20261228", "20261230"), ("20260105", "20260105")]


def test_recent_etfs_prioritize_listed_funds_without_skipping_other_codes(tmp_path):
    with closing(m.catalog(tmp_path)) as db:
        db.executemany("INSERT INTO jobs(api,code,lo,hi,priority) VALUES(?,?,?,?,?)", [
            (m.ETF, "other", "20261228", "20261230", 0),
            (m.ETF, "listed", "20261228", "20261230", 1),
            (m.ETF, "listed", "20261225", "20261225", 0),
        ])
        db.execute("INSERT INTO jobs(api,code,lo,hi,priority,state,attempts) VALUES(?,?,?,?,?,'empty',1)",
                   (m.ETF, "retry", "20261228", "20261230", 0))
        db.create_function("named_etf", 1, {"listed"}.__contains__)
        jobs = m.upcoming(db, True, 0, prefer_recent=True, recent_only=True)
        assert [(j[2], j[4]) for j in jobs] == [
            ("listed", "20261230"), ("other", "20261230"), ("listed", "20261225"),
            ("retry", "20261230")]

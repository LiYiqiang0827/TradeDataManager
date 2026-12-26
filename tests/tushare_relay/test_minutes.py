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

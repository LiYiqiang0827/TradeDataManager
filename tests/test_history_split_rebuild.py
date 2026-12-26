import sqlite3

import pandas as pd

from coreClient.index_period import COLUMNS, IndexPeriodStore, SCHEMA_SQL_INDEX_PERIOD, _record
from coreClient.history_sqlite import connect as history_connect
from limitup_ladder.build import Builder
from limitup_ladder.calculator import LadderCalculator
from offlineDataManager.scripts.core.periodic_kline_rebuild import rebuild_period_tables


def _partition_marker(conn, table):
    conn.execute("CREATE TABLE tdm_history_partition(name TEXT,date_column TEXT,cutoff TEXT)")
    conn.execute("INSERT INTO tdm_history_partition VALUES(?,?,?)", (table, "trade_date", "20260101"))
    conn.commit()


def _partition_markers(conn, tables):
    conn.execute("CREATE TABLE tdm_history_partition(name TEXT,date_column TEXT,cutoff TEXT)")
    conn.executemany("INSERT INTO tdm_history_partition VALUES(?,?,?)",
                     [(table, column, "20260101") for table, column in tables])
    conn.commit()


def _aggregate(frame, *, freq):
    frame = frame.sort_values(["ts_code", "trade_date"])
    if freq == "weekly":
        hot = frame[frame.trade_date >= "20260101"]
        if hot.empty:
            return frame.iloc[0:0]
        # Represents the existing aggregator's full-period OHLC calculation.
        return pd.DataFrame([{
            "ts_code": frame.iloc[0].ts_code,
            "trade_date": hot.iloc[-1].trade_date,
            "open": frame.iloc[0].open,
            "high": frame.high.max(),
            "low": frame.low.min(),
            "close": hot.iloc[-1].close,
            "vol": frame.vol.sum(),
            "amount": frame.amount.sum(),
        }])
    return frame.iloc[0:0]


def test_weekly_rebuild_reads_cross_year_context_and_only_replaces_hot_rows():
    conn = sqlite3.connect(":memory:")
    _partition_marker(conn, "tbl_cn_day")
    conn.execute("CREATE TABLE tbl_cn_day(ts_code,trade_date,open,high,low,close,vol,amount)")
    conn.execute("CREATE TABLE tbl_cn_adj_factor(ts_code,trade_date,adj_factor)")
    for table in ("tbl_cn_week", "tbl_cn_week_origin"):
        conn.execute(f"CREATE TABLE {table}(ts_code,trade_date,open,high,low,close,vol,amount)")
        conn.execute(f"INSERT INTO {table} VALUES('600000.SH','20251231',8,9,7,8,10,100)")
        conn.execute(f"CREATE TRIGGER protect_cold_{table} BEFORE DELETE ON {table} WHEN OLD.trade_date<'20260101' BEGIN SELECT RAISE(ABORT,'cold write'); END")
    conn.executemany("INSERT INTO tbl_cn_day VALUES(?,?,?,?,?,?,?,?)", [
        ("600000.SH", "20251231", 10, 12, 9, 11, 10, 100),
        ("600000.SH", "20260102", 12, 14, 11, 13, 20, 200),
    ])
    conn.executemany("INSERT INTO tbl_cn_adj_factor VALUES(?,?,?)", [
        ("600000.SH", "20251231", 1), ("600000.SH", "20260102", 1),
    ])
    conn.commit()
    result = rebuild_period_tables(conn, freq="weekly", aggregate=_aggregate)
    assert result["tbl_cn_week_origin"] == 1
    cold = conn.execute("SELECT close FROM tbl_cn_week_origin WHERE trade_date='20251231'").fetchone()
    hot = conn.execute("SELECT open,high,low,close,vol FROM tbl_cn_week_origin WHERE trade_date='20260102'").fetchone()
    assert cold == (8.0,)
    assert hot == (10.0, 14.0, 9.0, 13.0, 30.0)


def test_index_period_refresh_preserves_cold_and_aggregates_cross_year_week():
    # Use a temporary file because IndexPeriodStore opens its own connection.
    import tempfile
    from pathlib import Path
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "db_cn_index.db"
        db = sqlite3.connect(path)
        db.executescript(SCHEMA_SQL_INDEX_PERIOD)
        _partition_marker(db, "tbl_cn_index_daily")
        db.execute("CREATE TABLE tbl_cn_index_daily(ts_code,trade_date,open,high,low,close,pre_close,vol,amount)")
        db.executemany("INSERT INTO tbl_cn_index_daily VALUES(?,?,?,?,?,?,?,?,?)", [
            ("000001.SH", "20251231", 10, 12, 9, 11, 9, 10, 100),
            ("000001.SH", "20260102", 12, 14, 11, 13, 11, 20, 200),
        ])
        cold_record = _record("000001.SH", "monthly", [{
            "trade_date": "20251231", "open": 8.0, "high": 9.0, "low": 7.0,
            "close": 8.0, "vol": 5.0, "amount": 50.0, "pre_close": 7.0,
        }], 7.0, "old")
        db.execute("INSERT INTO tbl_cn_index_monthly (" + ",".join(COLUMNS) + ") VALUES (" + ",".join("?" for _ in COLUMNS) + ")",
                   [cold_record.get(key) for key in COLUMNS])
        db.execute("CREATE TRIGGER protect_cold_week BEFORE DELETE ON tbl_cn_index_weekly WHEN OLD.trade_date<'20260101' BEGIN SELECT RAISE(ABORT,'cold write'); END")
        db.execute("CREATE TRIGGER protect_cold_month BEFORE DELETE ON tbl_cn_index_monthly WHEN OLD.trade_date<'20260101' BEGIN SELECT RAISE(ABORT,'cold write'); END")
        db.commit()
        db.close()
        report = IndexPeriodStore(path).refresh()
        assert report["weekly"] == 1
        with sqlite3.connect(path) as check:
            weekly = check.execute("SELECT open,high,low,close,vol,trade_date FROM tbl_cn_index_weekly").fetchone()
            assert weekly == (10.0, 14.0, 9.0, 13.0, 30.0, "20260102")
            assert check.execute("SELECT COUNT(*) FROM tbl_cn_index_monthly WHERE trade_date='20251231'").fetchone()[0] == 1


def test_ladder_calculator_reads_cold_dates_and_builder_uses_metadata_cutoff(tmp_path):
    import json
    mount = tmp_path / "archive"
    marker = mount / "TradingDatabase" / ".tdm-volume"
    cold_root = mount / "TradingDatabase" / "offline" / "history_before_2026"
    offline = tmp_path / "offline"
    marker.parent.mkdir(parents=True)
    cold_root.mkdir(parents=True)
    offline.mkdir()
    marker.write_text("test-volume")
    kpl_path = offline / "db_cn_kpl.db"
    basic_path = offline / "db_cn_basic.db"
    cold_kpl = cold_root / kpl_path.name
    cold_basic = cold_root / basic_path.name

    for path in (kpl_path, cold_kpl):
        db = sqlite3.connect(path)
        db.execute("CREATE TABLE tbl_cn_kpl_list(trade_date TEXT,ts_code TEXT,name TEXT,tag TEXT)")
        if path == kpl_path:
            _partition_markers(db, [("tbl_cn_kpl_list", "trade_date")])
        db.close()
    with sqlite3.connect(cold_kpl) as db:
        db.execute("INSERT INTO tbl_cn_kpl_list VALUES('20251231','600000.SH','sample','涨停')")
    for path in (basic_path, cold_basic):
        db = sqlite3.connect(path)
        db.execute("CREATE TABLE tbl_cn_stk_limit(trade_date TEXT,ts_code TEXT)")
        db.execute("CREATE TABLE tbl_cn_tradecal(cal_date TEXT,exchange TEXT,is_open INTEGER)")
        if path == basic_path:
            _partition_markers(db, [("tbl_cn_stk_limit", "trade_date"), ("tbl_cn_tradecal", "cal_date")])
        db.close()
    with sqlite3.connect(cold_basic) as db:
        db.execute("INSERT INTO tbl_cn_stk_limit VALUES('20251231','600000.SH')")
        db.execute("INSERT INTO tbl_cn_tradecal VALUES('20251231','SSE',1)")
    manifest = {
        "cutoff": "20260101", "mount": str(mount), "cold_root": str(cold_root), "marker": "test-volume",
        "sqlite": {
            "db_cn_kpl.db": {"tbl_cn_kpl_list": ["trade_date", "20260101"]},
            "db_cn_basic.db": {
                "tbl_cn_stk_limit": ["trade_date", "20260101"],
                "tbl_cn_tradecal": ["cal_date", "20260101"],
            },
        },
    }
    (offline / "history_before_2026.json").write_text(json.dumps(manifest))
    calculator = LadderCalculator(basic_path, kpl_path)
    assert calculator.market_data_dates() == ["20251231"]

    out = tmp_path / "ladder.db"
    db = sqlite3.connect(out)
    _partition_marker(db, "trade_dates")
    db.close()
    with history_connect(out) as routed:
        assert Builder._hot_cutoff(routed) == "20260101"

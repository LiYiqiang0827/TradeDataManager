from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pandas as pd
import pytest

DBROOT = Path(__file__).resolve().parents[1] / ".test-data"

from coreClient import data_provider as provider
from coreClient.history_reader import audit_table, read_index_research, read_index_weights, read_sql, read_table

CUTOFF = "20260101"


def _connect(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    return sqlite3.connect(path)


def setup_split(name, table_specs):
    """table_specs table -> (DDL, date_column, cold_rows, hot_rows)"""
    offline = DBROOT / "offline"
    offline.mkdir(parents=True, exist_ok=True)
    volume = DBROOT.parent / "test-cold-volume"
    cold_root = volume / "cold"
    (volume / "TradingDatabase").mkdir(parents=True, exist_ok=True)
    marker = "fixture-volume-uuid"
    (volume / "TradingDatabase" / ".tdm-volume").write_text(marker)
    hot_path = offline / name
    cold_path = cold_root / Path(name).name
    with _connect(hot_path) as hot, _connect(cold_path) as cold:
        hot.execute("CREATE TABLE IF NOT EXISTS tdm_history_partition(table_name TEXT,date_column TEXT,cutoff TEXT)")
        for table, (ddl, date_column, cold_rows, hot_rows) in table_specs.items():
            hot.execute(ddl)
            cold.execute(ddl)
            hot.executemany(f"INSERT INTO {table} VALUES ({','.join('?' for _ in hot_rows[0])})", hot_rows) if hot_rows else None
            cold.executemany(f"INSERT INTO {table} VALUES ({','.join('?' for _ in cold_rows[0])})", cold_rows) if cold_rows else None
            hot.execute("INSERT INTO tdm_history_partition VALUES (?,?,?)", (table, date_column, CUTOFF))
    manifest_path = offline / "history_before_2026.json"
    config = {}
    if manifest_path.exists():
        config = json.loads(manifest_path.read_text())
    config.update({"cutoff": CUTOFF, "mount": str(volume), "cold_root": str(cold_root), "marker": marker})
    config.setdefault("sqlite", {})[name] = {
        table: [date_column, CUTOFF] for table, (_, date_column, _, _) in table_specs.items()
    }
    manifest_path.write_text(json.dumps(config))
    return hot_path, cold_path


def reset_root(tmp_path, monkeypatch):
    global DBROOT
    DBROOT = tmp_path / "TradingDatabase"
    monkeypatch.setenv("TRADING_DATABASE_ROOT", str(DBROOT))
    # Import settings after the scoped test root is set, then point its paths at this fixture.
    from offlineDataManager.scripts.core import offline_db_client
    import sys
    monkeypatch.setitem(sys.modules, "core.offline_db_client", offline_db_client)
    if "core" in sys.modules:
        monkeypatch.setattr(sys.modules["core"], "offline_db_client", offline_db_client, raising=False)
    monkeypatch.setitem(offline_db_client.DB_PATHS, "basic", DBROOT / "offline" / "db_cn_basic.db")
    monkeypatch.setitem(offline_db_client.DB_PATHS, "news", DBROOT / "offline" / "db_cn_news.db")
    return DBROOT


def test_read_table_audit_and_readonly_guard(tmp_path, monkeypatch):
    reset_root(tmp_path, monkeypatch)
    path, _ = setup_split("db_cn_basic.db", {
        "fact": ("CREATE TABLE fact(day TEXT, value INTEGER)", "day",
                 [("20251230", 1)], [("20260102", 2)])
    })
    assert read_table(path, "fact", date_column="day", start_date="20251201", end_date="20260131")["value"].tolist() == [1, 2]
    assert audit_table(path, "fact", date_column="day") == {
        "table": "fact", "rows": 2, "date_column": "day", "min_date": "20251230", "max_date": "20260102"
    }
    assert read_sql(path, "SELECT count(*) AS n FROM fact").iloc[0, 0] == 2
    with pytest.raises(ValueError):
        read_sql(path, "DELETE FROM fact")
    with pytest.raises(ValueError):
        read_table(path, "fact; DROP TABLE fact")


def test_get_day_uses_latest_factor_from_hot_year_for_cold_prices(tmp_path, monkeypatch):
    reset_root(tmp_path, monkeypatch)
    day_ddl = "CREATE TABLE tbl_cn_day(ts_code TEXT,trade_date TEXT,open REAL,high REAL,low REAL,close REAL,pre_close REAL,change REAL,pct_chg REAL,vol REAL,amount REAL)"
    factor_ddl = "CREATE TABLE tbl_cn_adj_factor(ts_code TEXT,trade_date TEXT,adj_factor REAL)"
    setup_split("db_cn_basic.db", {
        "tbl_cn_day": (day_ddl, "trade_date",
            [("A.SH", "20251231", 10, 10, 10, 10, 9, 1, 10, 100, 1000)],
            [("A.SH", "20260102", 20, 20, 20, 20, 18, 2, 11, 100, 2000)]),
        "tbl_cn_adj_factor": (factor_ddl, "trade_date",
            [("A.SH", "20251231", 2.0)], [("A.SH", "20260102", 4.0)]),
    })
    result = provider.get_day(ts_code="A.SH", start_date="20251231", end_date="20260102", qfq=True, source="database_only")
    assert result.trade_date.tolist() == ["20251231", "20260102"]
    assert result.close.tolist() == [5.0, 20.0]


def test_index_research_weights_and_constituents_merge_years(tmp_path, monkeypatch):
    reset_root(tmp_path, monkeypatch)
    setup_split("db_cn_index_research.db", {
        "etf_share": ("CREATE TABLE etf_share(ts_code TEXT,trade_date TEXT,shares REAL)", "trade_date",
                      [("510300.SH", "20251230", 100.0)], [("510300.SH", "20260102", 110.0)]),
        "etf_nav": ("CREATE TABLE etf_nav(ts_code TEXT,nav_date TEXT,ann_date TEXT,unit_nav REAL)", "nav_date", [], []),
        "shibor_daily": ("CREATE TABLE shibor_daily(trade_date TEXT,overnight_pct REAL,one_week_pct REAL)", "trade_date", [], []),
        "cn_govt_yield_daily": ("CREATE TABLE cn_govt_yield_daily(trade_date TEXT,ten_year_pct REAL)", "trade_date", [], []),
    })
    setup_split("db_cn_index_weights.db", {
        "index_weight_snapshots": ("CREATE TABLE index_weight_snapshots(index_code TEXT,snapshot_date TEXT,source TEXT,member_count INTEGER,weight_sum_pct REAL)", "snapshot_date",
            [("000300.SH", "20251230", "official", 2, 100.0)], [("000300.SH", "20260102", "official", 2, 100.0)]),
        "index_weight_members": ("CREATE TABLE index_weight_members(index_code TEXT,snapshot_date TEXT,stock_code TEXT,weight_pct REAL)", "snapshot_date",
            [("000300.SH", "20251230", "A.SH", 50.0), ("000300.SH", "20251230", "B.SH", 50.0)],
            [("000300.SH", "20260102", "A.SH", 60.0), ("000300.SH", "20260102", "B.SH", 40.0)]),
        "index_constituents_daily": ("CREATE TABLE index_constituents_daily(index_code TEXT,snapshot_date TEXT,stock_code TEXT,stock_name TEXT,fetched_at TEXT)", "snapshot_date",
            [("000300.SH", "20251230", "A.SH", "Alpha", "t")], [("000300.SH", "20260102", "A.SH", "Alpha", "t")]),
    })
    assert provider.get_index_research("etf_share", ts_code="510300.SH", start_date="20251201", end_date="20260131").shares.tolist() == [100, 110]
    assert provider.get_index_weights(index_code="000300.SH", start_date="20251201", end_date="20260131").snapshot_date.nunique() == 2
    asof = provider.get_index_weights(index_code="000300.SH", trade_date="20251231")
    assert asof.snapshot_date.unique().tolist() == ["20251230"]
    assert provider.get_index_constituents(index_code="000300.SH", start_date="20251201", end_date="20260131").shape[0] == 2


def test_legacy_minute_and_tick_readers_route_cold_and_hot(tmp_path, monkeypatch):
    reset_root(tmp_path, monkeypatch)
    minute_ddl = "CREATE TABLE tbl_minute(ts_code TEXT,trade_date TEXT,datetime TEXT,time_idx INTEGER,price REAL,vol INTEGER,created_at TEXT)"
    tick_ddl = "CREATE TABLE tbl_tick(ts_code TEXT,trade_date TEXT,seqId INTEGER,datetime TEXT,time TEXT,price REAL,vol INTEGER,buyorsell INTEGER,created_at TEXT)"
    setup_split("legacy/policy_minute_v1.db", {
        "tbl_minute": (minute_ddl, "trade_date",
            [("A.SH", "2025-12-31", "2025-12-31 09:30:00", 570, 10, 1, "t")],
            [("A.SH", "2026-01-02", "2026-01-02 09:30:00", 570, 11, 1, "t")]),
    })
    setup_split("legacy/policy_ticks_v1.db", {
        "tbl_tick": (tick_ddl, "trade_date",
            [("A.SH", "2025-12-31", 1, "2025-12-31 09:30:00", "09:30", 10, 1, 0, "t")],
            [("A.SH", "2026-01-02", 1, "2026-01-02 09:30:00", "09:30", 11, 1, 0, "t")]),
    })
    assert provider.get_minute_legacy(ts_code="A.SH", start_date="20251231", end_date="20260102").price.tolist() == [10, 11]
    assert provider.get_ticks_legacy(ts_code="A.SH", start_date="20251231", end_date="20260102").price.tolist() == [10, 11]


def test_get_news_pagination_sorts_combined_history(tmp_path, monkeypatch):
    reset_root(tmp_path, monkeypatch)
    ddl = "CREATE TABLE tbl_news(datetime TEXT,src TEXT,title TEXT,content TEXT,channels TEXT,score REAL,md5 TEXT,snap_ts TEXT)"
    setup_split("db_cn_news.db", {"tbl_news": (ddl, "datetime",
        [("2025-12-30 10:00:00", "s", "old-a", "", "", 0, "a", "t"),
         ("2025-12-31 10:00:00", "s", "old-b", "", "", 0, "b", "t")],
        [("2026-01-01 10:00:00", "s", "new-a", "", "", 0, "c", "t"),
         ("2026-01-02 10:00:00", "s", "new-b", "", "", 0, "d", "t")])})
    page = provider.get_news(start_date="20251201", end_date="20260131", source="database_only", limit=2, offset=1)
    assert page.title.tolist() == ["new-a", "old-b"]
    assert page.datetime.tolist() == ["2026-01-01 10:00:00", "2025-12-31 10:00:00"]


def test_cyq_and_margin_accept_single_and_multiple_codes(tmp_path, monkeypatch):
    reset_root(tmp_path, monkeypatch)
    cyq_ddl = "CREATE TABLE tbl_cn_cyq_perf(trade_date TEXT,ts_code TEXT,his_low REAL,his_high REAL,cost_5pct REAL,cost_15pct REAL,cost_50pct REAL,cost_85pct REAL,cost_95pct REAL,weight_avg REAL,winner_rate REAL,snap_ts TEXT)"
    margin_ddl = "CREATE TABLE tbl_cn_margin_detail(trade_date TEXT,ts_code TEXT,rzye REAL,rqye REAL,rzmre REAL,rqyl REAL,rzche REAL,rqchl REAL,rqmcl REAL,rzrqye REAL,snap_ts TEXT)"
    setup_split("db_cn_basic.db", {
        "tbl_cn_cyq_perf": (cyq_ddl, "trade_date", [], [
            ("20260102", "A.SH", 1, 2, 3, 4, 5, 6, 7, 8, 50, "t"),
            ("20260102", "B.SH", 1, 2, 3, 4, 5, 6, 7, 8, 60, "t")]),
        "tbl_cn_margin_detail": (margin_ddl, "trade_date", [], [
            ("20260102", "A.SH", 1, 2, 3, 4, 5, 6, 7, 8, "t"),
            ("20260102", "B.SH", 1, 2, 3, 4, 5, 6, 7, 8, "t")]),
    })
    assert len(provider.get_cyq_perf(ts_code="A.SH", trade_date="20260102", source="database_only")) == 1
    assert len(provider.get_cyq_perf(ts_codes=["A.SH", "B.SH"], trade_date="20260102", source="database_only")) == 2
    assert len(provider.get_margin_detail(ts_code="A.SH", trade_date="20260102", source="database_only")) == 1
    assert len(provider.get_margin_detail(ts_codes=["A.SH", "B.SH"], trade_date="20260102", source="database_only")) == 2

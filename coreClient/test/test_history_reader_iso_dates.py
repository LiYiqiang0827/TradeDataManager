from __future__ import annotations

import sqlite3


def _create_database(path, statements):
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as connection:
        for sql in statements:
            connection.execute(sql)


def test_index_readers_accept_iso_and_compact_dates(tmp_path, monkeypatch):
    database_root = tmp_path / "TradingDatabase"
    offline = database_root / "offline"
    monkeypatch.setenv("TRADING_DATABASE_ROOT", str(database_root))

    _create_database(offline / "db_cn_index_research.db", [
        "CREATE TABLE etf_share(ts_code TEXT,trade_date TEXT,shares REAL)",
        "INSERT INTO etf_share VALUES ('510300.SH','20251230',100.0),('510300.SH','20260102',110.0)",
    ])
    _create_database(offline / "db_cn_index_weights.db", [
        "CREATE TABLE index_weight_snapshots(index_code TEXT,snapshot_date TEXT,source TEXT,member_count INTEGER,weight_sum_pct REAL)",
        "CREATE TABLE index_weight_members(index_code TEXT,snapshot_date TEXT,stock_code TEXT,weight_pct REAL)",
        "CREATE TABLE index_constituents_daily(index_code TEXT,snapshot_date TEXT,stock_code TEXT,stock_name TEXT,fetched_at TEXT)",
        "INSERT INTO index_weight_snapshots VALUES ('000300.SH','20251230','official',1,100.0),('000300.SH','20260102','official',1,100.0)",
        "INSERT INTO index_weight_members VALUES ('000300.SH','20251230','A.SH',100.0),('000300.SH','20260102','A.SH',100.0)",
        "INSERT INTO index_constituents_daily VALUES ('000300.SH','20251230','A.SH','Alpha','t'),('000300.SH','20260102','A.SH','Alpha','t')",
    ])

    from coreClient.data_provider import get_index_constituents, get_index_research, get_index_weights

    assert get_index_research("etf_share", ts_code="510300.SH", start_date="2025-12-01", end_date="2026-01-31").trade_date.tolist() == ["20251230", "20260102"]
    assert get_index_research("etf_share", ts_code="510300.SH", trade_date="2025-12-30").shares.tolist() == [100.0]
    assert get_index_weights(index_code="000300.SH", start_date="2025-12-01", end_date="2026-01-31").snapshot_date.tolist() == ["20251230", "20260102"]
    assert get_index_weights(index_code="000300.SH", trade_date="2025-12-31").snapshot_date.unique().tolist() == ["20251230"]
    assert get_index_constituents(index_code="000300.SH", start_date="2025-12-01", end_date="2026-01-31").snapshot_date.tolist() == ["20251230", "20260102"]

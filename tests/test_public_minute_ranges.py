import json
import sqlite3

import duckdb
import pytest

from core import one_min_store, one_min_years
from core import tdx_fifteen_min_store


def test_one_min_public_store_reads_across_year_databases_and_fails_if_cold_missing(tmp_path, monkeypatch):
    base = tmp_path / "oneMinute" / "parquet" / "schema_v2"
    base.mkdir(parents=True)
    (base.parent.parent / "years").mkdir()
    (base.parent.parent / "years" / "ACTIVE").write_text("enabled")
    paths = {2025: tmp_path / "cold-2025.duckdb", 2026: tmp_path / "hot-2026.duckdb"}
    for year, day in ((2025, 20251231), (2026, 20260102)):
        with duckdb.connect(str(paths[year])) as db:
            db.execute("""CREATE TABLE one_min(
                ts_code VARCHAR,name VARCHAR,trade_date INTEGER,datetime TIMESTAMP_NS,
                time_idx SMALLINT,open DOUBLE,high DOUBLE,low DOUBLE,close DOUBLE,
                vol BIGINT,amount DOUBLE,adj_factor DOUBLE)""")
            db.execute("CREATE TABLE one_min_days(trade_date INTEGER,manifest VARCHAR)")
            db.execute("INSERT INTO one_min VALUES('600000.SH','test',?,?::TIMESTAMP_NS,0,10,11,9,10.5,100,1000,1)",
                       [day, f"{str(day)[:4]}-{str(day)[4:6]}-{str(day)[6:]} 09:31:00"])
            db.execute("INSERT INTO one_min_days VALUES(?, '{}')", [day])
    def routed_year(_base, year):
        path = paths[year]
        if not path.is_file():
            raise FileNotFoundError(path)
        return path
    monkeypatch.setattr(one_min_years, "year_path", routed_year)
    frame = one_min_store.get_one_min(
        ts_code="600000.SH", start_date="2025-12-31", end_date="2026-01-02", root=base
    )
    assert frame.trade_date.tolist() == [20251231, 20260102]
    assert frame.ts_code.tolist() == ["600000.SH", "600000.SH"]

    paths[2025].unlink()
    with pytest.raises(FileNotFoundError):
        one_min_store.get_one_min(
            ts_code="600000.SH", start_date="2025-12-31", end_date="2026-01-02", root=base
        )


def test_fifteen_min_public_store_reads_cross_year_and_fails_closed(tmp_path):
    hot_dir = tmp_path / "hot"
    hot_dir.mkdir()
    mount = tmp_path / "archive"
    marker = mount / "TradingDatabase" / ".tdm-volume"
    cold_dir = mount / "TradingDatabase" / "offline"
    cold_dir.mkdir(parents=True)
    marker.write_text("public-range-test")
    hot = hot_dir / "db_fifteenMinute.db"
    cold = cold_dir / hot.name
    (hot_dir / "history_before_2026.json").write_text(json.dumps({
        "cutoff": "20260101", "mount": str(mount), "cold_root": str(cold_dir),
        "marker": "public-range-test", "duckdb": [hot.name],
    }))
    schema = """CREATE TABLE fifteen_min_bars(
        ts_code VARCHAR,name VARCHAR,trade_date INTEGER,datetime TIMESTAMP,
        time_idx SMALLINT,open DOUBLE,high DOUBLE,low DOUBLE,close DOUBLE,
        vol DOUBLE,amount DOUBLE,adj_factor DOUBLE,source VARCHAR,updated_at TIMESTAMP)"""
    for path, day in ((cold, 20251231), (hot, 20260102)):
        with duckdb.connect(str(path)) as db:
            db.execute(schema)
            db.execute("INSERT INTO fifteen_min_bars VALUES('600000.SH','test',?,?::TIMESTAMP,0,10,11,9,10.5,100,1000,1,'tdx',now())",
                       [day, f"{str(day)[:4]}-{str(day)[4:6]}-{str(day)[6:]} 09:45:00"])
    frame = tdx_fifteen_min_store.get_fifteen_min(
        ts_code="600000.SH", start_date="2025-12-31", end_date="2026-01-02", root=hot
    )
    assert frame.trade_date.tolist() == [20251231, 20260102]
    cold.unlink()
    with pytest.raises(FileNotFoundError, match="历史.*数据库缺失"):
        tdx_fifteen_min_store.get_fifteen_min(
            ts_code="600000.SH", start_date="2025-12-31", end_date="2026-01-02", root=hot
        )

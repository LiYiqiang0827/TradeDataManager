from pathlib import Path
import json
import sys

import duckdb
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from core import fifteen_min_store as legacy
from core import tdx_fifteen_min_store as tdx
from core.test_tdx_fifteen_min_store import _rows
from core.test_fifteen_min_store import _write_csv


def activate(tmp_path, name):
    volume = tmp_path / "disk"
    cold = volume / "TradingDatabase/offline/history_before_2026"
    cold.mkdir(parents=True)
    marker = volume / "TradingDatabase/.tdm-volume"
    marker.write_text("fixture\n")
    (tmp_path / "history_before_2026.json").write_text(json.dumps({
        "cutoff": "20260101", "cold_root": str(cold), "duckdb": [name],
        "mount": str(volume), "marker": "fixture",
    }))
    return cold / name, marker


def test_fifteen_archive_read_write_and_offline(tmp_path):
    path = tmp_path / "db_fifteenMinute.db"
    code = "000001.SZ"
    def write(target, day):
        return tdx.write_fifteen_min_rows(_rows(code, day), requested_start=day,
                                          requested_end=day, root=target)
    write(path, "20260105")
    with duckdb.connect(str(path)) as c:
        c.execute("CREATE TABLE fifteen_min_archived_rows AS SELECT '000001.SZ' ts_code, 16 row_count")
    cold, marker = activate(tmp_path, path.name)
    write(cold, "20251231")
    from coreClient.data_provider import get_fifteenMin
    assert len(get_fifteenMin(code, data_root=path, trade_date="20251231")) == 16
    frame = get_fifteenMin(code, data_root=path,
                           date_ranges=[("20260105", "20260105"), ("20251231", "20260105")])
    assert frame["trade_date"].tolist() == [20251231] * 16 + [20260105] * 16
    assert tdx.get_fifteen_min_stats(path)["rows"] == 32
    assert len(tdx.get_fifteen_min(code, root=path)) == 32
    with pytest.raises(ValueError, match="只读"):
        write(path, "20251231")
    marker.write_text("different")
    with pytest.raises(FileNotFoundError, match="标识"):
        tdx.get_fifteen_min(code, root=path)
    write(path, "20260106")
    assert tdx.get_fifteen_min_sync(path).iloc[0]["row_count"] == 48
    assert len(tdx.get_fifteen_min(code, root=path, start_date="20260101")) == 32
    assert tdx.get_fifteen_min_stats(path, hot_only=True)["rows"] == 32


def test_legacy_csv_only_hot_is_modified(tmp_path):
    path = tmp_path / "fifteenMinute/fifteen_min.duckdb"
    sources = tmp_path / "csv"
    sources.mkdir()
    for day in ("20251231", "20260105"):
        _write_csv(sources / f"{day}.csv", day)
    cold, marker = activate(tmp_path, path.name)
    legacy.import_fifteen_min_directory(sources, root=cold, end_date="20251231")
    assert len(legacy.import_fifteen_min_directory(sources, root=path)) == 1
    assert legacy.list_fifteen_min_dates(path) == ["20251231", "20260105"]
    assert len(legacy.get_fifteen_min_catalog(path)) == len(legacy.get_fifteen_min_source_files(path)) == 2
    assert len(legacy.get_fifteen_min("000001.SZ", root=path)) == 32
    assert legacy.import_fifteen_min_directory(sources, root=path) == []
    with pytest.raises(ValueError, match="只读"):
        legacy.import_fifteen_min_csv(sources/"20251231.csv", root=path)
    marker.rename(marker.with_suffix(".detached"))
    assert len(legacy.get_fifteen_min(trade_date="20260105", root=path)) == 32
    with pytest.raises(FileNotFoundError):
        legacy.list_fifteen_min_dates(path)

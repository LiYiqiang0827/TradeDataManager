"""年度库迁移、切换前后兼容，以及外盘掉线与增量写入。"""
from pathlib import Path
import sys

import duckdb
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from core import one_min_years as years
from core.migrate_one_min_years import build, verify
from core.one_min_store import (
    get_one_min, import_one_min_csv, import_one_min_directory, list_one_min_dates,
    scan_one_min_sources,
)
from core.test_one_min_store import _write_csv


@pytest.fixture
def migrated(tmp_path, monkeypatch):
    store = tmp_path / "oneMinute/parquet/schema_v2"
    archive = tmp_path / "cold"
    hot = years.hot_dir(store)
    monkeypatch.setenv("TRADING_AGENT_ONE_MIN_COLD_YEARS", str(archive))
    csv = tmp_path / "csv"
    csv.mkdir()
    for day in ["20251231", "20260105"]:
        _write_csv(csv / f"{day}.csv", day)
    import_one_min_directory(csv, root=store, catalog_path=tmp_path / "catalog.duckdb")
    for year, output in [(2025, archive), (2026, hot)]:
        path = build(store, output, year)
        assert verify(path)["rows"] == 6
        with pytest.raises(FileExistsError):
            build(store, output, year)
    return store, archive, hot, csv


def test_switch_and_cross_year_query(migrated):
    from coreClient.data_provider import get_oneMin
    store, archive, hot, csv = migrated
    kwargs = dict(data_root=store, ts_code="000001.sz",
                  date_ranges=[("20251231", "20260105"), ("20260105", "20260105")])
    before = get_oneMin(**kwargs)
    (hot / "ACTIVE").touch()
    pd.testing.assert_frame_equal(before, get_oneMin(**kwargs))
    assert list_one_min_dates(store, start_date="20251201") == ["20251231", "20260105"]
    for year in [2025, 2026]:
        folder = store / f"year={year}"
        folder.rename(store / f"original-{year}")
    pd.testing.assert_frame_equal(before, get_oneMin(**kwargs))
    assert len(get_oneMin(data_root=store, trade_date="20251231")) == 6
    assert len(get_oneMin(data_root=store, ts_code="000001.SZ", start_date="20260101")) == 3
    assert scan_one_min_sources(csv, store, csv.parent/"catalog.duckdb")["pending"] == 0
    assert import_one_min_csv(csv / "20260105.csv", root=store)["action"] == "skipped_existing"


def test_cold_offline_hot_increment_and_replacement(migrated):
    store, archive, hot, csv = migrated
    (hot / "ACTIVE").touch()
    archive.rename(archive.with_name("detached"))
    for read in (lambda: list_one_min_dates(store),
                 lambda: get_one_min("000001.SZ", root=store),
                 lambda: get_one_min("000001.SZ", start_date="20251231", end_date="20260105", root=store)):
        with pytest.raises(FileNotFoundError, match="外置硬盘"):
            read()
    new = csv / "20260106.csv"
    _write_csv(new, "20260106")
    result = import_one_min_directory(csv, root=store, start_date="20260106",
                                     catalog_path=csv.parent / "catalog.duckdb")
    assert result[0]["action"] == "imported"
    assert Path(result[0]["target_file"]) == hot / "2026.duckdb"
    assert not list(store.glob("year=*/month=*/trade_date=20260106/*.parquet"))
    assert list_one_min_dates(store, start_date="20260101") == ["20260105", "20260106"]
    assert import_one_min_csv(new, root=store, overwrite=True)["action"] == "imported"
    assert len(get_one_min(trade_date="20260106", root=store)) == 6
    assert verify(hot / "2026.duckdb")["rows"] == 12
    assert len(get_one_min("000001.SZ", start_date="20260101", root=store)) == 6


def test_missing_increment_and_quality(migrated):
    from coreClient.data_provider import get_oneMin_quality
    store, archive, hot, csv = migrated
    new = csv / "20260106.csv"
    _write_csv(new, "20260106")
    import_one_min_csv(new, root=store)
    (hot / "ACTIVE").touch()
    assert verify(hot / "2026.duckdb")["rows"] == 6
    assert get_oneMin_quality(trade_date="20260105",data_root=store) is not None
    assert len(get_one_min("000001.SZ", start_date="20260101", root=store)) == 6


def test_tdx_retain_previous_yearly_stock(migrated, monkeypatch):
    from core import offline_db_client
    from core.test_tdx_one_min_store import _rows
    from core.tdx_one_min_store import finalize_tdx_one_min_day, stage_tdx_one_min_batch
    store, archive, hot, csv = migrated
    (hot / "ACTIVE").touch()
    (store / "year=2026").rename(store / "old-2026")
    stage = csv.parent / "stage"
    stage_tdx_one_min_batch([{"rows": _rows("000001.SZ", "20260105")}], stage)
    ref = pd.DataFrame({"ts_code": ["000001.SZ", "600000.SH"], "name": ["A", "B"],
                        "trade_date": ["20260105"] * 2, "adj_factor": [2., 2.]})
    for name in ("get_day", "get_basic", "get_adj_factor"):
        monkeypatch.setattr(offline_db_client, name, lambda **kw: ref)
    result = finalize_tdx_one_min_day("20260105", stage, root=store, catalog_path=csv.parent/"catalog.duckdb")
    assert result["rows"] == 5
    assert len(get_one_min("600000.SH", trade_date="20260105", root=store)) == 3
    assert verify(hot / "2026.duckdb")["rows"] == 5


def test_wrong_volume_marker(tmp_path, monkeypatch):
    from core import migrate_one_min_years as migration
    control = tmp_path / ".runtime/relay_control/minute_storage.json"
    control.parent.mkdir(parents=True)
    cold = tmp_path / "disk/TradingDatabase/offline/oneMinute"
    cold.mkdir(parents=True)
    (cold.parents[1] / ".tdm-volume").write_text("wrong")
    import json
    control.write_text(json.dumps({"mount": str(cold.parents[2]), "marker": "expected"}))
    monkeypatch.setenv("TRADING_DATA_MANAGER_ROOT", str(tmp_path))
    monkeypatch.setattr(migration, "COLD", cold)
    with pytest.raises(FileNotFoundError, match="标识"):
        migration.check_volume(cold / "years")

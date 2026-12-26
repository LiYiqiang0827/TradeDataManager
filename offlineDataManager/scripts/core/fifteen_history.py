"""15 分钟库只读历史路由。未配置的测试库、临时库仍独立读写。"""
from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path

import duckdb


CUTOFF = "20260101"
SOURCES = {
    "db_fifteenMinute.db": "db_fifteenMinute.db",
    "fifteen_min.duckdb": "fifteenMinute/fifteen_min.duckdb",
    "db_theme_graph_2025.duckdb":
        "research_snapshots/fifteen_min_core_reactivation_2026/db_theme_graph_2025.duckdb",
}


def config(path: Path):
    rel = SOURCES.get(path.name)
    if not rel:
        return None
    root = path.absolute().parents[len(Path(rel).parts)-1]
    if root / rel != path.absolute():
        return None
    marker = root / "history_before_2026.json"
    if not marker.is_file():
        return None
    data = json.loads(marker.read_text(encoding="utf-8"))
    if path.name not in data.get("duckdb", []):
        return None
    if str(data["cutoff"]) != CUTOFF:
        raise ValueError(f"未知历史库分界日期: {marker}")
    return data


def archive(path: Path):
    data = config(path)
    if not data:
        return None
    root = Path(data["cold_root"])
    mount = Path(data["mount"])
    marker = mount / "TradingDatabase/.tdm-volume"
    if (not root.is_absolute() or not root.is_relative_to(mount) or
            (mount.parts[:2] == ("/", "Volumes") and not mount.is_mount()) or
            not data["marker"] or not marker.is_file() or
            marker.read_text(encoding="utf-8").strip() != data["marker"]):
        raise FileNotFoundError(f"历史外盘未挂载或标识不匹配: {mount}")
    target = root / path.name
    if not target.is_file():
        raise FileNotFoundError(f"15 分钟历史数据库缺失或外置硬盘未挂载: {target}")
    return target


def check_write(path, day):
    if int(day) < int(CUTOFF) and config(path):
        raise ValueError(f"2026 年以前的 15 分钟历史库只读，拒绝写入内盘: {day}")


@contextmanager
def reader(path, earliest=None, *, catalog=False, stats=False):
    cold = archive(path) if earliest is None or str(earliest) < CUTOFF else None
    if cold is None:
        with duckdb.connect(str(path), read_only=True) as conn:
            yield conn
        return
    with duckdb.connect(":memory:") as conn:
        for alias, file in (("hot", path), ("cold", cold)):
            escaped = str(file).replace("'", "''")
            conn.execute(f"ATTACH '{escaped}' AS {alias} (READ_ONLY)")
        names = ("fifteen_min_ingest_catalog", "fifteen_min_source_files") if catalog else ("fifteen_min_bars",)
        for name in names:
            conn.execute(f"CREATE TEMP VIEW {name} AS "
                         f"SELECT * FROM cold.{name} WHERE trade_date < '{CUTOFF}' UNION ALL "
                         f"SELECT * FROM hot.{name} WHERE trade_date >= '{CUTOFF}'")
        if stats:
            conn.execute("CREATE TEMP VIEW fifteen_min_sync AS SELECT * FROM hot.fifteen_min_sync")
        yield conn

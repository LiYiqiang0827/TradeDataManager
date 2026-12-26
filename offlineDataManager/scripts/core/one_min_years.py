"""年度 one_min 数据库路由。内盘 years/ACTIVE 存在才开始使用。"""
from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb

from core.migrate_one_min_years import CHECK, COLD, META, PROJECTION, SCHEMA, check_volume
from core.minute_control import connect_minute_writer


def hot_dir(base: Path) -> Path:
    if base.parts[-2:] == ("parquet", "schema_v2"):
        return base.parent.parent / "years"
    return base if base.name == "years" else base / "years"


def active(base: Path) -> bool:
    return (hot_dir(base) / "ACTIVE").is_file()


def year_path(base: Path, year: int) -> Path:
    """Never silently return a partial result when a published year goes offline."""
    if year < 2026:
        root = Path(os.getenv("TRADING_AGENT_ONE_MIN_COLD_YEARS", str(COLD / "years")))
        check_volume(root)
    else:
        root = hot_dir(base)
    path = root / f"{year}.duckdb"
    if 2019 <= year <= 2026 and not path.is_file():
        raise FileNotFoundError(f"oneMin 年度数据库缺失或外置硬盘未挂载: {path}")
    return path


def databases(base, ranges):
    if not active(base):
        return
    years = set(range(2019, 2027))
    years.update(int(p.stem) for p in hot_dir(base).glob("[0-9][0-9][0-9][0-9].duckdb")
                 if int(p.stem) > 2026)
    for year in sorted(years):
        windows = [(max(lo, f"{year}0101"), min(hi, f"{year}1231")) for lo, hi in ranges
                   if int(lo[:4]) <= year <= int(hi[:4])]
        if windows:
            yield year_path(base, year), windows


def days(base, ranges):
    dates = set()
    for path, windows in databases(base, ranges):
        with duckdb.connect(str(path), read_only=True) as conn:
            for (value,) in conn.execute("SELECT trade_date FROM one_min_days").fetchall():
                day = str(value)
                if any(lo <= day <= hi for lo, hi in windows):
                    dates.add(day)
    return dates


def manifest(base, day):
    if not active(base) or int(day[:4]) < 2019:
        return None
    path = year_path(base, int(day[:4]))
    if not path.is_file():
        return None
    with duckdb.connect(str(path), read_only=True) as conn:
        row = conn.execute("SELECT manifest FROM one_min_days WHERE trade_date=?", [int(day)]).fetchone()
    return json.loads(row[0]) if row else None


def publish(base: Path, source: Path, meta: dict, *, replace: bool = True) -> Path:
    """Commit validated staging rows and the day manifest as a single transaction."""
    day = int(meta["trade_date"])
    year = day // 10000
    if year < 2019:
        raise ValueError("oneMin 年度库起始年份为 2019")
    path = year_path(base, year)
    stat = source.stat()
    if stat.st_size != meta["target_size"] or meta.get("status") != "ok":
        raise ValueError(f"oneMin staging 与清单不符: {source}")
    with connect_minute_writer(path) as conn:
        conn.execute("BEGIN")
        if not conn.execute("SELECT count(*) FROM information_schema.tables WHERE table_schema='main'").fetchone()[0]:
            conn.execute(SCHEMA)
            conn.execute(META)
        conn.execute(f"CREATE TEMP TABLE incoming AS SELECT {PROJECTION} "
                     "FROM read_parquet(?, hive_partitioning=false) ORDER BY ts_code, time_idx",
                     [str(source)])
        info = conn.execute(CHECK + " FROM incoming GROUP BY trade_date").fetchall()
        if (len(info) != 1 or info[0][:3] != (day, meta["rows"], meta["stock_count"]) or
                conn.execute("SELECT count(*)-count(DISTINCT (ts_code,time_idx)) FROM incoming").fetchone()[0]):
            raise ValueError(f"oneMin 日期、行数、股票数或分钟主键不符: {source}")
        if conn.execute("SELECT 1 FROM one_min_days WHERE trade_date=?", [day]).fetchone():
            if not replace:
                raise FileExistsError(f"{path}: {day}")
            conn.execute("DELETE FROM one_min WHERE trade_date=?", [day])
        conn.execute("INSERT INTO one_min SELECT * FROM incoming")
        stored = dict(meta, target_file=str(path))
        conn.execute("INSERT OR REPLACE INTO one_min_days VALUES (?,?,?,?,?,?,?,?)",
                     [*info[0], stat.st_size, stat.st_mtime_ns, json.dumps(stored, ensure_ascii=False, default=str)])
        conn.execute("COMMIT")
    return path

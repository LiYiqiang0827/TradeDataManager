"""Build self-contained one_min DuckDB years. Never remove or replace existing data."""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import time
import uuid

import duckdb

LOCAL = Path.home() / "TradingDatabase/offline/oneMinute"
COLD = Path("/Volumes/My Passport/TradingDatabase/offline/oneMinute")
COLUMNS = ("ts_code", "name", "trade_date", "datetime", "time_idx", "open",
           "high", "low", "close", "vol", "amount", "adj_factor")
PROJECTION = ", ".join("datetime::TIMESTAMP_NS AS datetime" if c == "datetime" else c
                       for c in COLUMNS)
CHECK = f"""SELECT trade_date, count(*), count(DISTINCT ts_code),
    bit_xor(hash({','.join(COLUMNS)})), sum(hash({','.join(COLUMNS)}))"""
SCHEMA = """CREATE TABLE one_min (
    ts_code VARCHAR NOT NULL, name VARCHAR, trade_date INTEGER NOT NULL,
    datetime TIMESTAMP_NS NOT NULL, time_idx SMALLINT NOT NULL,
    open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE,
    vol BIGINT, amount DOUBLE, adj_factor DOUBLE)"""
META = """CREATE TABLE one_min_days (
    trade_date INTEGER PRIMARY KEY, row_count BIGINT, stock_count INTEGER,
    hash_xor UBIGINT, hash_sum HUGEINT, source_size BIGINT, source_mtime_ns BIGINT,
    manifest VARCHAR)"""


def check_volume(output: Path):
    if output.parts[:2] == ("/", "Volumes") and not Path(*output.parts[:3]).is_mount():
        raise FileNotFoundError(f"外置硬盘未挂载: {output}")
    if output != COLD / "years":
        return
    manager = Path(os.environ.get("TRADING_DATA_MANAGER_ROOT", Path.home() / "TradingDataManager"))
    control = manager / ".runtime/relay_control/minute_storage.json"
    expected = json.loads(control.read_text(encoding="utf-8"))
    marker = COLD.parents[1] / ".tdm-volume"
    if (expected.get("mount") != str(COLD.parents[2]) or not expected.get("marker") or
            not marker.is_file() or marker.read_text(encoding="utf-8").strip() != expected["marker"]):
        raise FileNotFoundError(f"oneMin 外盘标识不匹配，拒绝访问: {output}")


def snapshot(base: Path, year: int):
    paths = sorted((base / f"year={year}").glob("month=*/trade_date=*/part-*.parquet"))
    manifests = sorted((base / "_manifest").glob(f"trade_date={year}????.json"))
    if not paths or [p.parent.name for p in paths] != [p.stem for p in manifests]:
        raise ValueError(f"{year} missing input or manifest/partition mismatch in {base}")
    records = []
    for path, meta in zip(paths, manifests):
        day = meta.stem.removeprefix("trade_date=")
        datetime.strptime(day, "%Y%m%d")
        raw = meta.read_text(encoding="utf-8")
        m = json.loads(raw)
        stat = path.stat()
        if (m["status"] != "ok" or str(m["trade_date"]) != day or
                stat.st_size != m["target_size"] or int(m["rows"]) <= 0 or
                path.parent.parent.name != "month=" + day[4:6]):
            raise ValueError(f"bad source manifest: {meta}")
        records.append((path, int(day), int(m["rows"]), int(m["stock_count"]),
                        stat.st_size, stat.st_mtime_ns, raw))
    return records


def verify(path: Path, threads: int = 4):
    """Read back from the closed file, including every value in each row."""
    with duckdb.connect(str(path), read_only=True, config={"threads": threads}) as conn:
        conn.execute("SET preserve_insertion_order=true")
        expected = conn.execute("SELECT trade_date,row_count,stock_count,hash_xor,hash_sum "
                                "FROM one_min_days ORDER BY trade_date").fetchall()
        actual = conn.execute(CHECK + " FROM one_min GROUP BY trade_date ORDER BY trade_date").fetchall()
        if not expected or actual != expected:
            raise ValueError(f"read-back digest mismatch: {path}")
        bad = conn.execute("""SELECT count(*) FROM (
            SELECT trade_date d, ts_code c, time_idx i,
                   lag(trade_date) OVER () pd, lag(ts_code) OVER () pc, lag(time_idx) OVER () pi
            FROM one_min
        ) WHERE d < pd OR (d = pd AND (c < pc OR (c = pc AND i <= pi)))""").fetchone()[0]
        if bad:
            raise ValueError(f"{bad} duplicate or unordered keys: {path}")
    return {"days": len(expected), "rows": sum(row[1] for row in expected),
            "first": expected[0][0], "last": expected[-1][0], "bytes": path.stat().st_size}


def build(base: Path, output: Path, year: int, threads: int = 4) -> Path:
    start = time.monotonic()
    check_volume(output)
    output.mkdir(parents=True, exist_ok=True)
    target = output / f"{year}.duckdb"
    if target.exists():
        raise FileExistsError(target)
    staging = output / f".{year}.{uuid.uuid4().hex}.inprogress"
    records = snapshot(base, year)
    print(f"{year} building {len(records)} days in {staging}", flush=True)
    with duckdb.connect(str(staging), config={"threads": threads, "memory_limit": "3GB"}) as conn:
        conn.execute("SET preserve_insertion_order=true")
        conn.execute("SET checkpoint_threshold='1GB'")
        conn.execute(SCHEMA)
        conn.execute(META)
        # These daily partitions are already ordered by ts_code,time_idx. Preserve
        # file order, then reject any duplicate or out-of-order key on read-back.
        for i, (path, day, rows, stocks, size, mtime, raw) in enumerate(records):
            if i % 12 == 0:
                conn.execute("BEGIN")
            data = f"(SELECT {PROJECTION} FROM read_parquet(?, hive_partitioning=false))"
            info = conn.execute(CHECK + f" FROM {data} GROUP BY trade_date", [str(path)]).fetchall()
            if len(info) != 1 or info[0][:3] != (day, rows, stocks):
                raise ValueError(f"source count mismatch: {path}: {info}")
            conn.execute(f"INSERT INTO one_min SELECT * FROM {data}", [str(path)])
            conn.execute("INSERT INTO one_min_days VALUES (?,?,?,?,?,?,?,?)",
                         [*info[0], size, mtime, raw])
            if (i+1) % 12 == 0 or i+1 == len(records):
                conn.execute("COMMIT")
                print(f"{year} {i+1}/{len(records)} {day} {time.monotonic()-start:.1f}s", flush=True)
        conn.execute("CHECKPOINT")
    summary = verify(staging, threads)
    if records != snapshot(base, year):
        raise RuntimeError(f"source changed during import: {year}")
    if target.exists():
        raise FileExistsError(target)
    staging.rename(target)
    print(json.dumps({"file": str(target), "seconds": round(time.monotonic()-start, 2),
                      **summary}), flush=True)
    return target


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", type=Path, default=LOCAL / "parquet/schema_v2")
    p.add_argument("--cold", type=Path, default=COLD / "years")
    p.add_argument("--hot", type=Path, default=LOCAL / "years")
    p.add_argument("--threads", type=int, default=4)
    p.add_argument("--verify-only", action="store_true")
    p.add_argument("years", type=int, nargs="+")
    a = p.parse_args()
    for year in a.years:
        output = a.hot if year >= 2026 else a.cold
        if a.verify_only:
            check_volume(output)
            print(year, verify(output / f"{year}.duckdb", a.threads), flush=True)
        else:
            build(a.source, output, year, a.threads)


if __name__ == "__main__":
    main()

"""Bounded-memory rebuild of the paired weekly/monthly derived tables.

Each batch contains complete stock histories, so period boundaries and the
latest full-history adjustment-factor baseline match the original rebuild.
Only staging data are written until both results are ready.  The final copy
replaces the adjusted/original pair in one SQLite transaction.
"""

import sqlite3
import tempfile
import time
from pathlib import Path
from uuid import uuid4

import pandas as pd
from loguru import logger


def _partition_cutoff(conn, source_table):
    """Return the start of the writable hot range for a history-split DB.

    The compatibility connection exposes its cutoff, while the metadata table
    is the durable signal that a split database is in use.  The main-table
    fallback keeps this helper usable with equivalent connection adapters.
    """
    if not conn.execute(
        "SELECT 1 FROM main.sqlite_master WHERE type='table' AND name='tdm_history_partition'"
    ).fetchone():
        return None
    row = conn.execute(
        "SELECT cutoff FROM main.tdm_history_partition WHERE name=?", (source_table,)
    ).fetchone()
    if row is None:
        raise RuntimeError(f"Missing partition boundary for {source_table}")
    return str(row[0]).replace("-", "")


def _read_period_start(date_value, freq):
    """Include source bars before the hot cutoff that share its first period."""
    value = pd.to_datetime(str(date_value), format="%Y%m%d")
    if freq == "monthly":
        value = value.replace(day=1)
    else:
        value = value - pd.Timedelta(days=value.weekday())
    return value.strftime("%Y%m%d")


def _stage_frame(stage, table, frame, columns):
    selected = [column for column in frame.columns if column in columns]
    if not selected:
        raise ValueError(f"周/月 K staging 没有可写列: {table}")
    names = ",".join(f'"{column}"' for column in selected)
    placeholders = ",".join("?" for _ in selected)
    # A generator avoids materializing a second Python list of every output row.
    rows = (
        tuple(None if pd.isna(value) else value for value in row)
        for row in frame[selected].itertuples(index=False, name=None)
    )
    stage.executemany(
        f'INSERT INTO "{table}" ({names}) VALUES ({placeholders})', rows
    )


def rebuild_period_tables(
    conn,
    *,
    freq,
    aggregate,
    start_date=None,
    end_date=None,
    batch_size=64,
):
    """Rebuild a full adjusted/original pair without loading all daily rows.

    Date semantics deliberately remain compatible with ``update_week/month``:
    filter daily rows only when *both* bounds are provided.  A history-split
    connection rebuilds only periods ending in the writable main range and
    preserves cold rows.  For that first hot period, source bars may be read
    from the preceding cold partition so cross-year weekly/monthly aggregates
    remain complete.  Adjustment factors still use the full history baseline.

    ``aggregate`` is the existing pandas period aggregator.  Using complete
    stocks per batch preserves its OHLC, sum, rounding and pre_close behavior.
    A private on-disk SQLite staging file bounds memory independently of the
    caller's ``temp_store`` setting.  No production table is touched until the
    entire source snapshot has been processed successfully.
    """
    if freq not in {"weekly", "monthly"}:
        raise ValueError(f"Unsupported period frequency: {freq}")
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    if conn.in_transaction:
        raise ValueError("周/月 K 重建要求连接没有未提交事务")

    period = "week" if freq == "weekly" else "month"
    label = "周K" if freq == "weekly" else "月K"
    tables = (f"tbl_cn_{period}", f"tbl_cn_{period}_origin")
    columns_by_table = {}
    for table in tables:
        columns = [row[1] for row in conn.execute(f'PRAGMA table_info("{table}")')]
        if not columns:
            raise ValueError(f"周/月 K 目标表不存在: {table}")
        columns_by_table[table] = columns

    date_where = "WHERE trade_date >= ? AND trade_date <= ?" if start_date and end_date else ""
    date_params = (start_date, end_date) if date_where else ()
    counts = dict.fromkeys(tables, 0)
    hot_start = _partition_cutoff(conn, "tbl_cn_day")
    hot_end = None
    write_start = write_end = None
    read_start = None
    if hot_start:
        bounds = conn.execute(
            'SELECT MAX(trade_date) FROM main."tbl_cn_day"'
        ).fetchone()
        hot_end = str(bounds[0]) if bounds and bounds[0] else None
        if not hot_end:
            logger.warning(f"[{label}] main 热分区没有日线,冷分区保持不变")
            return counts
        else:
            write_start = max(hot_start, str(start_date)) if date_where else hot_start
            write_end = min(hot_end, str(end_date)) if date_where else hot_end
            if write_start > write_end:
                logger.warning(
                    f"[{label}] 请求范围不含可写热分区 {hot_start}..{hot_end},冷分区保持不变"
                )
                return counts
            read_start = (
                str(start_date) if date_where
                else _read_period_start(hot_start, freq)
            )

    source_rows = valid_rows = factor_rows = 0
    t0 = time.monotonic()
    alias = "kline_stage_" + uuid4().hex
    attached = False

    with tempfile.TemporaryDirectory(prefix="tradingagent-period-") as directory:
        stage_path = Path(directory) / "period_staging.sqlite"
        stage = sqlite3.connect(stage_path)
        try:
            # The private staging file needs no crash recovery: main tables are
            # still untouched, and a failed build is always discarded.
            stage.execute("PRAGMA journal_mode=OFF")
            for table, columns in columns_by_table.items():
                definitions = ",".join(f'"{column}"' for column in columns)
                stage.execute(f'CREATE TABLE "{table}" ({definitions})')

            # One source snapshot for every batch and its adjustment baseline.
            # Other WAL readers continue seeing the old pair until COMMIT.
            conn.execute("BEGIN")
            if hot_start and not date_where:
                codes = [
                    row[0] for row in conn.execute(
                        'SELECT DISTINCT ts_code FROM main."tbl_cn_day" '
                        'ORDER BY ts_code'
                    )
                ]
            else:
                codes = [
                    row[0] for row in conn.execute(
                        f"SELECT DISTINCT ts_code FROM tbl_cn_day {date_where} ORDER BY ts_code",
                        date_params,
                    )
                ]
            if not codes:
                conn.rollback()
                logger.warning(f"[{label}] tbl_cn_day 指定范围为空,跳过")
                return counts

            logger.info(f"[{label}] 按股票分批全量重建: {len(codes):,} 只,每批 {batch_size} 只")
            for offset in range(0, len(codes), batch_size):
                batch_codes = codes[offset:offset + batch_size]
                placeholders = ",".join("?" for _ in batch_codes)
                if date_where:
                    bounds = " AND trade_date >= ? AND trade_date <= ?"
                    source_params = (*batch_codes, *date_params)
                elif hot_start:
                    bounds = " AND trade_date >= ? AND trade_date <= ?"
                    source_params = (*batch_codes, read_start, write_end)
                else:
                    bounds = ""
                    source_params = tuple(batch_codes)
                day = pd.read_sql_query(
                    "SELECT ts_code, trade_date, open, high, low, close, vol, amount "
                    f"FROM tbl_cn_day WHERE ts_code IN ({placeholders}){bounds} "
                    "ORDER BY ts_code, trade_date",
                    conn,
                    params=source_params,
                )
                # One preceding close is needed even after a long suspension.
                # It belongs to a different period and never enters the hot output.
                if hot_start and not date_where:
                    prev = [
                        conn.execute(
                            "SELECT ts_code,trade_date,open,high,low,close,vol,amount "
                            "FROM tbl_cn_day WHERE ts_code=? AND trade_date<? "
                            "AND open>0 AND close>0 ORDER BY trade_date DESC LIMIT 1",
                            (code, read_start),
                        ).fetchone()
                        for code in batch_codes
                    ]
                    prior = [tuple(row) for row in prev if row is not None]
                    if prior:
                        day = pd.concat([pd.DataFrame(prior, columns=day.columns), day], ignore_index=True)
                source_rows += len(day)
                day = day[(day["open"] > 0) & (day["close"] > 0)].copy()
                valid_rows += len(day)
                if not day.empty:
                    origin = aggregate(day, freq=freq)
                    if hot_start:
                        origin = origin[
                            origin["trade_date"].astype(str).between(write_start, write_end)
                        ]
                    _stage_frame(stage, tables[1], origin, columns_by_table[tables[1]])
                    counts[tables[1]] += len(origin)
                    del origin

                    factors = pd.read_sql_query(
                        "SELECT ts_code, trade_date, adj_factor FROM tbl_cn_adj_factor "
                        f"WHERE trade_date >= ? AND ts_code IN ({placeholders}) ORDER BY ts_code, trade_date",
                        conn,
                        params=[str(day["trade_date"].min()), *batch_codes],
                    )
                    factor_rows += len(factors)
                    latest = factors.groupby("ts_code")["adj_factor"].last().reset_index()
                    latest.columns = ["ts_code", "adj_factor_latest"]
                    day = day.merge(factors, on=["ts_code", "trade_date"], how="left")
                    day = day.merge(latest, on="ts_code", how="left")
                    day["adj_factor"] = pd.to_numeric(day["adj_factor"]).fillna(1.0)
                    day["adj_factor_latest"] = pd.to_numeric(day["adj_factor_latest"]).fillna(1.0)
                    qfq_factor = day["adj_factor"] / day["adj_factor_latest"]
                    for column in ["open", "high", "low", "close"]:
                        day[column] = day[column] * qfq_factor
                    day["vol"] = day["vol"] / qfq_factor
                    day = day.drop(columns=["adj_factor", "adj_factor_latest"])
                    adjusted = aggregate(day, freq=freq)
                    if hot_start:
                        adjusted = adjusted[
                            adjusted["trade_date"].astype(str).between(write_start, write_end)
                        ]
                    _stage_frame(stage, tables[0], adjusted, columns_by_table[tables[0]])
                    counts[tables[0]] += len(adjusted)
                    del adjusted, factors, latest, qfq_factor
                del day
                stage.commit()
                completed = min(offset + batch_size, len(codes))
                logger.info(
                    f"[{label}] staging {completed:,}/{len(codes):,} 只; "
                    f"日线 {source_rows:,},复权因子 {factor_rows:,}; "
                    f"qfq/origin {counts[tables[0]]:,}/{counts[tables[1]]:,} 行; "
                    f"耗时 {time.monotonic() - t0:.1f}s"
                )

            if not all(counts.values()):
                raise ValueError(f"[{label}] 没有有效聚合数据,保留原表")
            stage.close()
            stage = None
            conn.execute(f'ATTACH DATABASE ? AS "{alias}"', (str(stage_path),))
            attached = True
            logger.info(f"[{label}] staging 完成,开始成对原子覆盖; 过滤无效价格 {source_rows - valid_rows:,} 行")
            for table, columns in columns_by_table.items():
                names = ",".join(f'"{column}"' for column in columns)
                if hot_start:
                    conn.execute(
                        f'DELETE FROM main."{table}" WHERE trade_date BETWEEN ? AND ?',
                        (write_start, write_end),
                    )
                else:
                    conn.execute(f'DELETE FROM main."{table}"')
                cursor = conn.execute(
                    f'INSERT INTO main."{table}" ({names}) '
                    f'SELECT {names} FROM "{alias}"."{table}"'
                )
                if cursor.rowcount != counts[table]:
                    raise RuntimeError(f"[{label}] 写入行数不一致: {table}")
            conn.commit()
            logger.info(
                f"[完成] {tables[0]} +{counts[tables[0]]:,} 行; "
                f"{tables[1]} +{counts[tables[1]]:,} 行; 耗时 {time.monotonic() - t0:.1f}s"
            )
            return counts
        except BaseException:
            conn.rollback()
            raise
        finally:
            if stage is not None:
                stage.close()
            if attached:
                conn.execute(f'DETACH DATABASE "{alias}"')

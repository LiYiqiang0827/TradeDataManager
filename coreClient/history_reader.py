"""Read-only public readers for SQLite data split across hot and cold disks.

The module centralizes date filters and joins for consumers that do not belong
inside offline_db_client. Every connection is opened read-only through
history_sqlite, which transparently routes registered tables to both tiers.
Unregistered databases retain normal SQLite behavior.
"""
from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
import re
import sqlite3
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from typing import Mapping, Optional, Sequence

import pandas as pd

from coreClient._paths import database_root
from coreClient.history_sqlite import connect as history_connect

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _identifier(value: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"invalid SQLite identifier: {value!r}")
    return '"' + value.replace('"', '""') + '"'


def _compact_date(value: str | date | datetime) -> str:
    if isinstance(value, datetime):
        text = value.strftime("%Y%m%d")
    elif isinstance(value, date):
        text = value.strftime("%Y%m%d")
    else:
        text = str(value).strip().replace("-", "").replace("/", "")
    if not re.fullmatch(r"\d{8}", text):
        raise ValueError(f"date must be YYYYMMDD or YYYY-MM-DD: {value!r}")
    datetime.strptime(text, "%Y%m%d")
    return text


def readonly_uri(database: str | Path) -> str:
    """Build a read-only SQLite URI while preserving existing URI options."""
    raw = str(database)
    if raw.startswith("file:"):
        parts = urlsplit(raw)
        options = parse_qsl(parts.query, keep_blank_values=True)
        modes = [value for key, value in options if key.lower() == "mode"]
        if modes and modes[-1].lower() != "ro":
            raise ValueError("history_reader only permits read-only SQLite modes")
        if not modes:
            options.append(("mode", "ro"))
        return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(options), parts.fragment))
    # Keep the logical legacy path so the split-table manifest remains visible.
    path = Path(database).expanduser()
    path = path.absolute() if path.parent.name == "legacy" else path.resolve()
    return path.as_uri() + "?mode=ro"


def connect_readonly(database: str | Path, *, timeout: float = 30.0) -> sqlite3.Connection:
    """Return a read-only SQLite connection routed across configured tiers."""
    return history_connect(readonly_uri(database), uri=True, timeout=timeout)


def read_sql(
    database: str | Path,
    sql: str,
    params: Optional[Sequence | Mapping] = None,
    *,
    timeout: float = 30.0,
) -> pd.DataFrame:
    """Run one read-only SQL query and return a DataFrame.

    SQLite's read-only URI prevents DML. The history connection routes SELECTs
    over registered, unqualified partition tables across cold and hot storage.
    """
    if not isinstance(sql, str) or not re.match(r"(?is)^\s*(select|with)\b", sql):
        raise ValueError("read_sql requires a SELECT or WITH query")
    with connect_readonly(database, timeout=timeout) as connection:
        return pd.read_sql_query(sql, connection, params=params)


def read_table(
    database: str | Path,
    table: str,
    columns: Optional[Sequence[str]] = None,
    *,
    filters: Optional[Mapping[str, object]] = None,
    date_column: Optional[str] = None,
    trade_date: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    order_by: Optional[Sequence[str] | str] = None,
    timeout: float = 30.0,
) -> pd.DataFrame:
    """Read a table with safe equality/IN and inclusive date filters.

    Date strings are passed through unchanged so callers can retain the table's
    native YYYYMMDD or YYYY-MM-DD representation. With no date arguments, the
    entire table is returned. An empty sequence filter returns an empty frame.
    """
    table_sql = _identifier(table)
    selected = ["*"] if columns is None else [_identifier(c) for c in columns]
    if not selected:
        raise ValueError("columns must be omitted or contain at least one column")
    if trade_date is not None and (start_date is not None or end_date is not None):
        raise ValueError("trade_date cannot be combined with start_date/end_date")
    if (start_date is not None or end_date is not None) and not date_column:
        raise ValueError("date_column is required for a date range")

    clauses = []
    params: list[object] = []
    for column, value in (filters or {}).items():
        col = _identifier(column)
        if value is None:
            clauses.append(f"{col} IS NULL")
        elif isinstance(value, (list, tuple, set, frozenset)):
            values = list(value)
            if not values:
                return pd.DataFrame(columns=[c.strip('"') for c in selected] if selected != ["*"] else None)
            clauses.append(f"{col} IN ({','.join('?' for _ in values)})")
            params.extend(values)
        else:
            clauses.append(f"{col}=?")
            params.append(value)

    if trade_date is not None:
        if not date_column:
            raise ValueError("date_column is required with trade_date")
        clauses.append(f"{_identifier(date_column)}=?")
        params.append(trade_date)
    else:
        if start_date is not None:
            clauses.append(f"{_identifier(date_column)}>=?")
            params.append(start_date)
        if end_date is not None:
            clauses.append(f"{_identifier(date_column)}<=?")
            params.append(end_date)

    sql = f"SELECT {','.join(selected)} FROM {table_sql}"
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    if order_by is None and date_column:
        order_by = (date_column,)
    if order_by:
        order_items = [order_by] if isinstance(order_by, str) else list(order_by)
        normalized = []
        for item in order_items:
            match = re.fullmatch(r"\s*([A-Za-z_][A-Za-z0-9_]*)(?:\s+(ASC|DESC))?\s*", item, re.I)
            if not match:
                raise ValueError(f"invalid order_by value: {item!r}")
            normalized.append(_identifier(match.group(1)) + (" " + match.group(2).upper() if match.group(2) else ""))
        sql += " ORDER BY " + ",".join(normalized)
    return read_sql(database, sql, params, timeout=timeout)


def audit_table(
    database: str | Path,
    table: str,
    *,
    date_column: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> dict:
    """Return row count and optional date bounds without exposing row payloads."""
    table_sql = _identifier(table)
    clauses = []
    params: list[str] = []
    if (start_date is not None or end_date is not None) and not date_column:
        raise ValueError("date_column is required for a date range")
    if start_date is not None:
        clauses.append(f"{_identifier(date_column)}>=?")
        params.append(start_date)
    if end_date is not None:
        clauses.append(f"{_identifier(date_column)}<=?")
        params.append(end_date)
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    bounds = (f",MIN({_identifier(date_column)}),MAX({_identifier(date_column)})" if date_column else "")
    row = read_sql(database, f"SELECT COUNT(*){bounds} FROM {table_sql}{where}", params).iloc[0]
    result = {"table": table, "rows": int(row.iloc[0]), "date_column": date_column}
    if date_column:
        result.update({"min_date": row.iloc[1], "max_date": row.iloc[2]})
    return result


_INDEX_RESEARCH_DATES = {
    "etf_share": "trade_date",
    "etf_nav": "nav_date",
    "shibor_daily": "trade_date",
    "cn_govt_yield_daily": "trade_date",
}


def read_index_research(
    table: str,
    *,
    ts_code: Optional[str] = None,
    trade_date: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> pd.DataFrame:
    """Read the tracked index-research SQLite tables with explicit date scope."""
    if table not in _INDEX_RESEARCH_DATES:
        raise ValueError(f"unsupported index_research table: {table!r}")
    filters = {"ts_code": ts_code} if ts_code is not None and table in ("etf_share", "etf_nav") else None
    if ts_code is not None and filters is None:
        raise ValueError(f"{table} has no ts_code key")
    return read_table(
        database_root() / "offline" / "db_cn_index_research.db", table,
        filters=filters, date_column=_INDEX_RESEARCH_DATES[table],
        trade_date=_compact_date(trade_date) if trade_date is not None else None,
        start_date=_compact_date(start_date) if start_date is not None else None,
        end_date=_compact_date(end_date) if end_date is not None else None,
        order_by=(_INDEX_RESEARCH_DATES[table],),
    )


def read_index_weights(
    *,
    index_code: Optional[str] = None,
    trade_date: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> pd.DataFrame:
    """Read official/estimated member weights across configured disk tiers.

    ``trade_date`` is an as-of date and returns the latest snapshot on or before
    that date for each selected index. A range returns all member rows in the
    inclusive snapshot-date range. With neither form, all stored snapshots are
    returned. No current-date default is inferred.
    """
    if trade_date is not None and (start_date is not None or end_date is not None):
        raise ValueError("trade_date cannot be combined with start_date/end_date")
    trade_date = _compact_date(trade_date) if trade_date is not None else None
    start_date = _compact_date(start_date) if start_date is not None else None
    end_date = _compact_date(end_date) if end_date is not None else None
    filters = " WHERE s.index_code=?" if index_code is not None else ""
    params: list[object] = [index_code] if index_code is not None else []
    if trade_date is not None:
        sql = f"""SELECT s.index_code,s.snapshot_date,s.source,s.member_count,s.weight_sum_pct,
                         m.stock_code,m.weight_pct
                  FROM index_weight_snapshots s
                  JOIN index_weight_members m
                    ON m.index_code=s.index_code AND m.snapshot_date=s.snapshot_date
                  JOIN (SELECT index_code,MAX(snapshot_date) AS snapshot_date
                        FROM index_weight_snapshots WHERE snapshot_date<=?
                        GROUP BY index_code) latest
                    ON latest.index_code=s.index_code AND latest.snapshot_date=s.snapshot_date
                  {filters}
                  ORDER BY s.index_code,m.stock_code"""
        params = [trade_date, *params]
    else:
        clauses = []
        if index_code is not None:
            clauses.append("s.index_code=?")
        if start_date is not None:
            clauses.append("s.snapshot_date>=?")
            params.append(start_date)
        if end_date is not None:
            clauses.append("s.snapshot_date<=?")
            params.append(end_date)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        sql = f"""SELECT s.index_code,s.snapshot_date,s.source,s.member_count,s.weight_sum_pct,
                         m.stock_code,m.weight_pct
                  FROM index_weight_snapshots s
                  JOIN index_weight_members m
                    ON m.index_code=s.index_code AND m.snapshot_date=s.snapshot_date
                  {where} ORDER BY s.index_code,s.snapshot_date,m.stock_code"""
    return read_sql(database_root() / "offline" / "db_cn_index_weights.db", sql, params)


def read_index_constituents(
    *,
    index_code: Optional[str] = None,
    trade_date: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> pd.DataFrame:
    """Read official dated index-member names using the same date semantics."""
    filters = {"index_code": index_code} if index_code is not None else None
    return read_table(
        database_root() / "offline" / "db_cn_index_weights.db", "index_constituents_daily",
        filters=filters, date_column="snapshot_date",
        trade_date=_compact_date(trade_date) if trade_date is not None else None,
        start_date=_compact_date(start_date) if start_date is not None else None,
        end_date=_compact_date(end_date) if end_date is not None else None,
        order_by=("index_code", "snapshot_date", "stock_code"),
    )

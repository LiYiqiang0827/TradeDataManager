"""Seal a staged SQLite hot partition after its row checks pass."""
import re
import sqlite3
from contextlib import closing
from pathlib import Path


def seal_hot(path: Path, tables: dict, mode: str):
    """Enforce the cutoff even for plain sqlite3 clients outside the manager."""
    if mode not in ("wal", "delete") or not tables or not path.is_file():
        raise ValueError(path)
    with closing(sqlite3.connect(path)) as c:
        with c:
            c.execute("BEGIN IMMEDIATE")
            c.execute("CREATE TABLE tdm_history_partition("
                      "name TEXT PRIMARY KEY, date_column TEXT NOT NULL, cutoff TEXT NOT NULL)")
            for table, (column, cutoff) in tables.items():
                if cutoff not in ("20260101", "2026-01-01") or not all(
                        re.fullmatch(r"[a-zA-Z_]\w*", x) for x in [table, column]):
                    raise ValueError(table)
                if c.execute(f'SELECT 1 FROM "{table}" WHERE "{column}" < ? LIMIT 1',
                             (cutoff,)).fetchone():
                    raise ValueError(f"历史记录仍在内盘 {table}")
                c.execute("INSERT INTO tdm_history_partition VALUES (?,?,?)", (table, column, cutoff))
                for op in ("INSERT", "UPDATE"):
                    c.execute(f"""CREATE TRIGGER "tdm_cut_{table}_{op}"
                        BEFORE {op} ON "{table}" WHEN NEW."{column}" < '{cutoff}'
                        BEGIN SELECT RAISE(ABORT, 'sealed history: use archive maintenance'); END""")
        c.execute(f"PRAGMA journal_mode={mode}")

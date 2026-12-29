"""Durable local spool for pre-2026 relay payloads. No network client or quota use."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import shutil
import sqlite3

from . import archive
from .transport import RelayError

DB = "history_stage.sqlite3"
FLAG = "stage.enabled"
GIB = 1024**3
BATCH = 8 * GIB
RESERVE = 20 * GIB
DRAIN_FREE = 25 * GIB
COLD_RESERVE = 18 * GIB


def enabled(root):
    return (Path(root) / FLAG).is_file()


def _path(root):
    path = Path(root) / DB
    if path.is_symlink() or not path.is_file() or path.stat().st_dev != Path(root).stat().st_dev:
        raise RelayError("stage_unavailable")
    return path


def _db(root, write=False):
    mode = "rw" if write else "ro"
    conn = sqlite3.connect(_path(root).resolve().as_uri() + "?mode=" + mode, uri=True, timeout=20)
    try:
        if write:
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("PRAGMA journal_size_limit=16777216")
        return closing(conn)
    except BaseException:
        conn.close()
        raise


def enable(root):
    if not (root / "catalog.sqlite3").is_file():
        raise FileNotFoundError("missing local relay catalog")
    if enabled(root):
        return status(root)
    path = root / DB
    if path.is_symlink():
        raise ValueError("stage must be local")
    with closing(sqlite3.connect(path)) as db:
        _path(root)
        db.executescript("""
            PRAGMA auto_vacuum=FULL;
            -- Short local writes use rollback journaling so read-only
            -- clients never need permission to create a WAL index.
            PRAGMA journal_mode=DELETE;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS objects(
                id INTEGER PRIMARY KEY AUTOINCREMENT, api TEXT NOT NULL,
                digest TEXT NOT NULL, payload BLOB NOT NULL, UNIQUE(api,digest));
            CREATE TABLE IF NOT EXISTS progress(
                id INTEGER PRIMARY KEY CHECK(id=1), transferred INTEGER NOT NULL,
                bytes INTEGER NOT NULL, last_verified TEXT,
                pending INTEGER NOT NULL, staged_bytes INTEGER NOT NULL);
            INSERT OR IGNORE INTO progress VALUES(1,0,0,NULL,0,0);
            CREATE TRIGGER IF NOT EXISTS stage_added AFTER INSERT ON objects BEGIN
                UPDATE progress SET pending=pending+1,staged_bytes=staged_bytes+length(new.payload);
            END;
            CREATE TRIGGER IF NOT EXISTS stage_removed AFTER DELETE ON objects BEGIN
                UPDATE progress SET pending=pending-1,staged_bytes=staged_bytes-length(old.payload);
            END;
        """)
        if db.execute("PRAGMA auto_vacuum").fetchone()[0] != 1:
            raise RuntimeError("stage must reclaim space after draining")
        db.execute("SELECT id,api,digest,payload FROM objects LIMIT 0")
    (root / FLAG).touch(exist_ok=False)
    return status(root)


def check(root):
    _path(root)
    if shutil.disk_usage(root).free < RESERVE:
        raise RelayError("low_disk")


def put(root, items):
    """Commit before publishing catalog heads. An interrupted retry reuses the same digest."""
    check(root)
    with _db(root, True) as db, db:
        for api, digest, data in items:
            archive._checked(data, digest)
            changed = db.execute("INSERT OR IGNORE INTO objects(api,digest,payload) VALUES(?,?,?)",
                                 (api, digest, data)).rowcount
            if not changed:
                archive._get(db, (api, digest))


def get(root, api, digest):
    with _db(root) as db:
        row = db.execute("SELECT payload FROM objects WHERE api=? AND digest=?", (api, digest)).fetchone()
        if row:
            archive._checked(row[0], digest)
            return row[0]
    return None


def status(root):
    if not enabled(root):
        return {"enabled": False}
    with _db(root) as db:
        count, size, moved, total, at = db.execute(
            "SELECT pending,staged_bytes,transferred,bytes,last_verified FROM progress").fetchone()
    free = shutil.disk_usage(root).free
    return dict(enabled=True, pending=count, bytes=size, transferred=moved, transferred_bytes=total,
                last_verified=at, batch_bytes=BATCH, free=free,
                due=bool(count and (size >= BATCH or free < DRAIN_FREE)))


def _destination(root, expected=None):
    path = archive.location(root)
    if not path or not path.is_file() or (expected is not None and path != expected):
        raise RelayError("archive_offline")
    if shutil.disk_usage(path).free < COLD_RESERVE:
        raise RelayError("low_disk")
    return path


def flush(root, *, force=False):
    """Drain one fixed snapshot. New arrivals stay pending. No local write lock during USB I/O."""
    if not enabled(root):
        raise RelayError("stage_unavailable")
    with (root / "stage.flush.lock").open("a") as lock, _db(root, True) as source:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        info = status(root)
        if not info["pending"] or not (force or info["due"]):
            return info
        through = source.execute("SELECT max(id) FROM objects").fetchone()[0]
        target = _destination(root)
        # Small durable checkpoints bound rollback space and allow readers
        # between commits. No new archive file is created on a missing mount.
        with closing(sqlite3.connect(target.resolve().as_uri() + "?mode=rw", uri=True, timeout=20)) as dest:
            if dest.execute("PRAGMA journal_mode=PERSIST").fetchone()[0].lower() != "persist":
                raise RuntimeError("archive rollback journal unavailable")
            dest.execute("PRAGMA synchronous=FULL")
            dest.execute("PRAGMA fullfsync=ON")
            while True:
                block, size = [], 0
                with closing(source.execute(
                        "SELECT id,api,digest,payload FROM objects WHERE id<=? ORDER BY id LIMIT 2048",
                        (through,))) as rows:
                    for row in rows:
                        archive._checked(row[3], row[2])
                        block.append(row)
                        size += len(row[3])
                        if size >= 8 * 1024**2:
                            break
                if not block:
                    break
                _destination(root, target)
                with dest:
                    dest.executemany("INSERT OR IGNORE INTO objects(api,digest,payload) VALUES(?,?,?)",
                                     sorted(r[1:] for r in block))
                with archive._reader(target) as reader:
                    reader.execute("BEGIN")
                    for _, api, digest, _ in block:
                        archive._get(reader, (api, digest))
                _destination(root, target)
                with source:
                    count = source.executemany(
                        "DELETE FROM objects WHERE id=? AND api=? AND digest=?", (r[:3] for r in block)).rowcount
                    if count != len(block):
                        raise RuntimeError("stage changed while transferring")
                    source.execute("""UPDATE progress SET transferred=transferred+?,bytes=bytes+?,
                                    last_verified=? WHERE id=1""",
                                   (count, size, datetime.now(timezone.utc).isoformat()))
    return status(root)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("enable", "status", "drain", "flush"))
    parser.add_argument("--root", type=Path, default=Path(os.getenv("TRADING_DATABASE_ROOT",
                        Path.home() / "TradingDatabase")) / "offline/tushare_relay")
    args = parser.parse_args()
    if args.action == "enable":
        result = enable(args.root)
    elif args.action == "status":
        result = status(args.root)
    else:
        result = flush(args.root, force=args.action == "flush")
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()

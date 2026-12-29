"""Publish verified history gaps in short, durable chunks. Never replace an existing head."""
from __future__ import annotations

import hashlib
import zlib

from . import archive, staging
from .store import encode, now
from .transport import RelayError


def pack(day, code, fields, rows):
    if not rows:
        return day, code, 0, None, None
    raw = encode([fields, sorted(rows, key=encode)]).encode()
    return day, code, len(rows), hashlib.sha256(raw).hexdigest(), zlib.compress(raw, 4)


def _archive(store, name, objects):
    cold = sorted((name, digest, data) for day, _, _, digest, data in objects
                  if digest and archive.historical(day))
    if not cold:
        return False
    if staging.enabled(store.root):
        staging.put(store.root, cold)
        return True
    path = archive.location(store.root)
    if path is None and not store.require_archive:
        return False
    if path is None or not path.is_file():
        raise RelayError("archive_offline")
    with archive._writer(path) as out, out:
        out.executemany("INSERT OR IGNORE INTO objects VALUES (?,?,?)", cold)
    with archive._reader(path) as reader:
        for api, digest, _ in cold:
            archive._get(reader, (api, digest))
    if archive.location(store.root) != path:
        raise RelayError("archive_offline")
    return True


def _windows(db, job, windows, stamp, pages):
    if job.name == "margin_coll":
        db.execute("""CREATE INDEX IF NOT EXISTS collateral_dates
                      ON events(variant,day) WHERE api='margin_coll'""")
    db.execute("""CREATE TABLE IF NOT EXISTS financial_windows(
        api TEXT, variant TEXT, lo TEXT, hi TEXT, checked_at TEXT, pages INTEGER,
        PRIMARY KEY(api,variant,lo,hi)) WITHOUT ROWID""")
    db.execute("""CREATE TABLE IF NOT EXISTS financial_requests(
        api TEXT, checked_at TEXT, params TEXT, PRIMARY KEY(api,checked_at)) WITHOUT ROWID""")
    db.execute("INSERT INTO financial_requests VALUES (?,?,?)", (job.name, stamp, encode(job.params)))
    db.executemany("INSERT OR IGNORE INTO financial_windows VALUES (?,?,?,?,?,?)",
                   [(job.name, *span, stamp, pages) for span in windows])


def commit(store, guard, job, objects, pages, *, windows=(), review_empty=False):
    """Persist verified payloads before committing the catalog. Pause only between chunks."""
    from .history_lanes import _WRITE

    db, name = store.db, job.name
    blank = "empty" if review_empty else "no_event"
    params = {c: encode(dict(ts_code=c, start_date=lo, end_date=hi)) for c, lo, hi in windows}
    if not windows:
        params[job.variant] = encode(job.params)
    with _WRITE:
        guard.check()
        cold = _archive(store, name, objects)
        stamp = now()
        with db:
            db.execute("BEGIN IMMEDIATE")
            if windows:
                _windows(db, job, windows, stamp, pages)
            for day, code, n, digest, data in objects:
                key = (name, day, code)
                if db.execute("SELECT 1 FROM heads WHERE api=? AND day=? AND variant=?",
                              key).fetchone():
                    continue
                if digest and not (cold and archive.historical(day)):
                    db.execute("INSERT OR IGNORE INTO objects VALUES (?,?,?)", (name, digest, data))
                cursor = db.execute("""INSERT INTO events(api,day,variant,checked_at,state,n,pages,params,digest)
                    VALUES (?,?,?,?,?,?,?,?,?)""",
                    (*key, stamp, "ok" if digest else blank, n, pages, params[code], digest))
                if digest:
                    db.execute("INSERT INTO heads VALUES (?,?,?,?)", (*key, cursor.lastrowid))

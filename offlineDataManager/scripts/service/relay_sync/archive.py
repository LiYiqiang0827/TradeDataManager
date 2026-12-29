"""Move historical relay payloads only. Metadata, versions and progress stay local.

copy is idempotent and can run alongside old workers. Enable relay only after
deploying the readers. prune requires the activated local configuration, the
worker locks, and a successful read-back of every historical object.
"""
from __future__ import annotations

import argparse
from contextlib import closing, ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import zlib

CONTROL = Path(__file__).resolve().parents[4] / ".runtime/relay_control"
LOCKS = ("worker.lock", "auction_bars.lock", "auction_ticks.lock", "supplement.lock", "history.lock", "history-ccass_hold_detail.lock")
COLD_NAME = "tushare_relay.sqlite3"


def historical(day):
    # Day, month and quarter are all valid relay business periods.
    return bool(isinstance(day, str) and re.fullmatch(r"[12][0-9]{3}(?:[0-9]{4}|[0-9]{2}|Q[1-4])", day)
                and day[:4] < "2026")


def location(root: Path, config=None):
    path = config or root.parent / "history_before_2026.json"
    if config is None and not path.is_file():
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    if config is None and data.get("relay") is not True:
        return None
    if str(data.get("cutoff", data.get("cutover", ""))) != "20260101":
        raise ValueError(f"Invalid relay cutoff: {path}")
    mount = Path(data["mount"])
    folder = mount / "TradingDatabase"
    marker = folder / ".tdm-volume"
    cold = Path(data.get("cold_root", folder / "offline/history_before_2026"))
    if (not mount.is_absolute() or (mount.parts[:2] == ("/", "Volumes") and not mount.is_mount())
            or not data["marker"] or not marker.is_file()
            or marker.read_text(encoding="utf-8").strip() != data["marker"]
            or not cold.resolve().is_relative_to(folder.resolve())
            or (cold / COLD_NAME).is_symlink()):
        raise FileNotFoundError(f"Relay archive volume unavailable or mismatched: {mount}")
    return cold / COLD_NAME


def _reader(path):
    if not path.is_file():
        raise FileNotFoundError(path)
    return closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=20))


def _writer(path):
    path.parent.mkdir(exist_ok=True, parents=True)
    db = sqlite3.connect(path, timeout=20)
    try:
        if db.execute("PRAGMA journal_mode=PERSIST").fetchone()[0].lower() != "persist":
            raise RuntimeError("Cannot use a rollback journal on relay archive")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA fullfsync=ON")
        db.execute("""CREATE TABLE IF NOT EXISTS objects (
            api TEXT NOT NULL, digest TEXT NOT NULL, payload BLOB NOT NULL, PRIMARY KEY(api,digest)
        ) WITHOUT ROWID""")
        return closing(db)
    except BaseException:
        db.close()
        raise


def _checked(blob, digest):
    raw = zlib.decompress(blob)
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("Corrupt relay payload")
    return raw


def _get(db, key):
    row = db.execute("SELECT payload FROM objects WHERE api=? AND digest=?", key).fetchone()
    if not row:
        raise LookupError(f"Missing relay object for {key[0]} {key[1]}")
    _checked(row[0], key[1])
    return row[0]


def payload(db, api, digest):
    """Resolve an exact event. Never silently fall through to an earlier version."""
    item = db.execute("SELECT payload FROM objects WHERE api=? AND digest=?", (api, digest)).fetchone()
    if item:
        return item[0]
    root = Path(db.execute("PRAGMA database_list").fetchone()[2]).parent
    from . import staging
    if staging.enabled(root):
        data = staging.get(root, api, digest)
        if data is not None:
            return data
    cold = location(root)
    if cold is None:
        raise LookupError(f"Missing local relay object for {api} {digest}")
    with _reader(cold) as reader:
        return _get(reader, (api, digest))


def publish(root, job, digest, packed):
    """Persist the staged or archived payload before publishing any reference."""
    if not historical(job.day):
        return False
    from . import staging
    if staging.enabled(root):
        staging.put(root, [(job.name, digest, packed)])
        return True
    path = location(root)
    if path is None:
        return False
    if not path.is_file():
        raise FileNotFoundError(f"Initialize the relay archive with copy first: {path}")
    with _writer(path) as writer, writer:
        writer.execute("INSERT OR IGNORE INTO objects VALUES (?,?,?)", (job.name, digest, packed))
    with _reader(path) as reader:
        _get(reader, (job.name, digest))
    return True


def _keys(db):
    db.create_function("is_history", 1, historical)
    return db.execute("""SELECT e.api,e.digest, min(is_history(e.day)),o.digest IS NOT NULL
        FROM events AS e LEFT JOIN objects AS o USING(api,digest)
        WHERE e.digest IS NOT NULL GROUP BY e.api,e.digest""").fetchall()


def _copy(db, path, keys):
    with _writer(path) as dest:
        for i in range(0, len(keys), 64):
            with dest:
                for key in keys[i:i+64]:
                    blob = _get(db, key)
                    dest.execute("INSERT OR IGNORE INTO objects VALUES (?,?,?)", (*key, blob))


def run(root, mode="verify", config=None, control=CONTROL):
    root = Path(root).resolve()
    if mode not in ("copy", "verify", "prune") or (mode == "prune" and config is not None):
        raise ValueError("prune requires the active local configuration")
    path = location(root, config)
    if path is None:
        raise RuntimeError("Relay archive is inactive")
    from . import staging
    if staging.enabled(root) and staging.status(root)["pending"]:
        raise RuntimeError("Drain pending local history with staging flush before full archive maintenance")
    source = root / "catalog.sqlite3"
    if not source.is_file():
        raise FileNotFoundError(source)
    with ExitStack() as stack:
        if mode == "prune":
            for name in LOCKS:
                lock = stack.enter_context((control / name).open("a"))
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            db = stack.enter_context(closing(sqlite3.connect(source.resolve().as_uri()+"?mode=rw", uri=True, timeout=20)))
            db.execute("BEGIN IMMEDIATE")
        else:
            db = stack.enter_context(_reader(source))
            db.execute("BEGIN")
        keys = _keys(db)
        if any(not hist and not local for _, _, hist, local in keys):
            raise ValueError("Missing hot or shared relay payload")
        history = [(a,d) for a,d,h,_ in keys if h]
        local = [(a,d) for a,d,h,present in keys if h and present]
        if mode == "copy":
            _copy(db, path, local)
        verified_bytes = 0
        with _reader(path) as archive:
            archive.execute("BEGIN")
            if archive.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise ValueError("Relay archive integrity check failed")
            for key in history:
                verified_bytes += len(_get(archive, key))
            for key in local:
                _get(db, key)
            if mode == "prune":
                if location(root) != path:
                    raise RuntimeError("Relay archive changed during verification")
                deleted = db.executemany("DELETE FROM objects WHERE api=? AND digest=?", local).rowcount
                if deleted != len(local):
                    raise RuntimeError("Relay prune count mismatch")
                db.commit()
        return dict(mode=mode, archive=str(path), historical=len(history), verified_bytes=verified_bytes,
                    local_history=len(local), hot_or_shared=len(keys)-len(history),
                    pruned=len(local) if mode=="prune" else 0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["copy", "verify", "prune"])
    parser.add_argument("--root", type=Path, default=Path(os.getenv("TRADING_DATABASE_ROOT",
                        Path.home() / "TradingDatabase")) / "offline/tushare_relay")
    parser.add_argument("--config", type=Path, help="Pre-activation volume config for copy or verify")
    args = parser.parse_args()
    print(json.dumps(run(args.root, args.mode, args.config), ensure_ascii=False))


if __name__ == "__main__":
    main()

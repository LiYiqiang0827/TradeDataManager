"""Read-only eligibility checks across the original TDM and relay stores."""
from collections import Counter, defaultdict
from contextlib import closing
from datetime import timedelta
from functools import lru_cache
import json

from coreClient.history_reader import connect_readonly
from . import archive
from .auction import save_json
from .monitor import read_db
from .ordered_history import Targets
from .transport import RelayError


def stamp(offline, filenames):
    cold = archive.location(offline / "tushare_relay")
    folders = (offline, cold.parent) if cold else (offline,)
    signature = []
    for folder in folders:
        for name in filenames:
            for suffix in ("", "-wal"):
                path = folder / (name + suffix)
                try:
                    stat = path.stat()
                except FileNotFoundError:
                    continue
                # SQLite can create or touch an empty WAL even on a read.
                # Real writes change the populated WAL or main file.
                if suffix == "-wal" and stat.st_size == 0:
                    continue
                signature.append((str(path), stat.st_mtime_ns, stat.st_size))
    return tuple(signature)


def index_coverage(root, name):
    if name not in ("index_daily", "index_weight") or root is None:
        return {}
    file = "db_cn_index.db" if name == "index_daily" else "db_cn_index_weights.db"
    path = root.parent / file
    if not path.is_file():
        return {}
    return _index(path, name, stamp(root.parent, [file]))


@lru_cache(maxsize=4)
def _index(path, name, signature):
    # Both partitions are routed by the normal read-only client. An estimated
    # snapshot or an incomplete membership list cannot stand in for Tushare.
    result = defaultdict(set)
    with closing(connect_readonly(path)) as db:
        if name == "index_daily":
            rows = db.execute("""
                SELECT ts_code,trade_date FROM tbl_cn_index_daily
                WHERE trade_date >= '20150101' AND close IS NOT NULL AND open IS NOT NULL
                AND high IS NOT NULL AND low IS NOT NULL AND vol IS NOT NULL AND amount IS NOT NULL""")
        else:
            rows = db.execute("""
                SELECT s.index_code,s.snapshot_date FROM index_weight_snapshots s
                JOIN index_weight_members m ON m.index_code=s.index_code AND m.snapshot_date=s.snapshot_date
                WHERE s.snapshot_date >= '20150101' AND s.source='tushare.index_weight'
                GROUP BY s.index_code,s.snapshot_date
                HAVING COUNT(DISTINCT m.stock_code)=s.member_count AND COUNT(m.weight_pct)=s.member_count
                AND MIN(m.weight_pct)>=0 AND ABS(SUM(m.weight_pct)-100)<=0.5
                AND ABS(SUM(m.weight_pct)-s.weight_sum_pct)<0.01""")
        for code, day in rows:
            result[code].add(day)
    return dict(result)


def relay_presence(root, sources):
    """Only published heads with a backing object qualify. No payload copies."""
    cold = archive.location(root)
    if cold is None or not cold.is_file():
        raise RelayError("archive_offline")
    with read_db(root / "catalog.sqlite3") as db:
        db.execute("BEGIN")
        rows = [(a, d, n) for a, d, n in db.execute("SELECT api,digest,n FROM published")
                if a in sources]
        hot = set(db.execute("SELECT api,digest FROM objects"))
    with read_db(cold) as db:
        external = set(db.execute("SELECT api,digest FROM objects"))
    summary = defaultdict(Counter)
    for api, digest, n in rows:
        if (api, digest) in hot:
            tier = "internal"
        elif (api, digest) in external:
            tier = "external"
        else:
            raise RelayError("missing_object")
        summary[api][tier] += 1
        summary[api]["rows"] += n
    return dict(summary)


def preflight(root, control, clock):
    """Refresh the date/source audit after a change, once before launching lanes."""
    from tools.data_checks.audit_tushare_legacy import audit

    sources = {name for _, name in Targets()}
    presence = relay_presence(root, sources)
    path = control / "legacy_coverage.json"
    end = (clock.date() - timedelta(days=int((clock.hour, clock.minute) < (21, 37)))).strftime("%Y%m%d")
    files = ["db_cn_basic.db", "db_cn_news.db", "db_cn_kpl.db", "db_cn_index.db"]
    signature = stamp(root.parent, files)
    try:
        report = json.loads(path.read_text())
    except (FileNotFoundError, ValueError):
        report = {}
    if (report.get("end") != end or report.get("start") != "20150101"
            or report.get("files") != [list(row) for row in signature]):
        report = audit(root.parent, end=end)
        if signature != stamp(root.parent, files):
            raise RelayError("local_data_changed")
        report["files"] = signature
        save_json(path, report)
    for name in ("index_daily", "index_weight"):
        by_code = index_coverage(root, name)
        presence.setdefault(name, {})["original_keys"] = sum(map(len, by_code.values()))
    save_json(control / "history_presence.json", dict(at=clock.isoformat(), apis=presence,
              original_at=report["generated_at"], original_tables=len(report["apis"])))

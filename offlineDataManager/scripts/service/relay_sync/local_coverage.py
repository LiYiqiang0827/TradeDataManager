"""Read-only eligibility checks across the original TDM and relay stores."""
from collections import Counter, defaultdict
from contextlib import closing
from datetime import timedelta
from functools import lru_cache
from pathlib import Path
import json

from coreClient.history_reader import connect_readonly
from . import archive, staging
from .auction import save_json
from .catalog_summary import accepted_heads
from .monitor import read_db
from .ordered_history import Targets
from .transport import RelayError


def stamp(offline, filenames):
    cold = archive.location(offline / "tushare_relay")
    folders = (offline, cold.parent) if cold else (offline,)
    return _signature(folders, filenames)


def _signature(folders, filenames):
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
    summary = defaultdict(Counter)
    pending = defaultdict(dict)

    def consume(db, tier):
        for api, digest in db.execute("SELECT api,digest FROM objects"):
            counts = pending.get(api)
            if counts and (heads := counts.pop(digest, 0)):
                summary[api][tier] += heads

    with read_db(root / "catalog.sqlite3") as db:
        db.execute("BEGIN")
        # Repeated payloads can back multiple heads. Count references once,
        # then discard matched keys as each disk streams its object index.
        # The published view probes events once per head. Stream both tables
        # instead, keeping the exact same current versions in this transaction.
        accepted = accepted_heads(db)
        for event_id, api, digest, n in db.execute("SELECT id,api,digest,n FROM events ORDER BY id"):
            if api in sources and accepted[event_id >> 13][event_id & 8191]:
                counts = pending[api]
                counts[digest] = counts.get(digest, 0) + 1
                summary[api]["rows"] += n
        consume(db, "internal")
    if staging.enabled(root):
        with staging._db(root) as db:
            consume(db, "internal")
    with read_db(cold) as db:
        consume(db, "external")
    if any(pending.values()):
        raise RelayError("missing_object")
    return dict(summary)


def reusable_audit(root, control, clock):
    """Reuse a completed two-tier audit for the same cutoff and unchanged original databases."""
    try:
        presence = json.loads((control / "history_presence.json").read_text())
        report = json.loads((control / "legacy_coverage.json").read_text())
        end = (clock.date() - timedelta(days=int((clock.hour, clock.minute) < (21, 37)))).strftime("%Y%m%d")
        if (not presence.get("apis") or not report.get("apis") or report.get("start") != "20150101"
                or report.get("end") != end or not presence.get("original_at")
                or presence["original_at"] != report.get("generated_at")):
            return False
        # Check the local signature only. Archive files are immutable. Readers
        # still validate the actual volume before accessing any archived row.
        local = [row for row in report["files"] if Path(row[0]).parent == root.parent]
        files = ["db_cn_basic.db", "db_cn_news.db", "db_cn_kpl.db", "db_cn_index.db"]
        return bool(local) and local == [list(row) for row in _signature((root.parent,), files)]
    except (OSError, KeyError, ValueError, TypeError, IndexError):
        return False


def refresh_news_only(root, control, clock):
    """Keep the existing relay audit timestamp when only local news changed.

    As in reusable_audit, the original audit must be paired and for this
    cutoff. Require an exact match for both tiers outside the local news
    files, then validate all signatures again before publishing either file.
    """
    from tools.data_checks.audit_tushare_legacy import TABLES, news_coverage

    presence_file = control / "history_presence.json"
    legacy_file = control / "legacy_coverage.json"
    end = (clock.date() - timedelta(days=int((clock.hour, clock.minute) < (21, 37)))).strftime("%Y%m%d")
    files = ["db_cn_basic.db", "db_cn_news.db", "db_cn_kpl.db", "db_cn_index.db"]
    local = {str(root.parent / ("db_cn_news.db" + suffix)) for suffix in ("", "-wal")}
    try:
        presence = json.loads(presence_file.read_text())
        report = json.loads(legacy_file.read_text())
        expected = {"trade_cal", "index_basic"}.union(*TABLES.values())
        if (report["start"] != "20150101" or report["end"] != end
                or set(report["apis"]) != expected or not presence["apis"]
                or not presence["at"] or not presence["original_at"]
                or presence["original_at"] != report["generated_at"]
                or presence["original_tables"] != len(expected)):
            return False
        before = [list(r) for r in stamp(root.parent, files)]
        def fixed(rows):
            return [r for r in rows if r[0] not in local]
        if (fixed(before) != fixed(report["files"]) or before == report["files"]
                or not all(str(root.parent / f) in {r[0] for r in before} for f in files)
                or not any(Path(r[0]).parent != root.parent for r in before)):
            return False
    except (OSError, ValueError, TypeError, KeyError, IndexError):
        return False
    # A local news commit during the scan only invalidates the news counts.
    # Retry that slice before falling back to a full cross-volume audit.
    for _ in range(2):
        news = news_coverage(root.parent, report["start"], end)
        after = [list(r) for r in stamp(root.parent, files)]
        if before == after:
            break
        if fixed(before) != fixed(after):
            return False
        before = after
    else:
        return False
    report["apis"].update(news)
    report.update(files=before, generated_at=clock.isoformat())
    presence.update(original_at=report["generated_at"])
    save_json(legacy_file, report)
    save_json(presence_file, presence)
    return True


def preflight(root, control, clock):
    """Refresh the date/source audit after a change, once before launching lanes."""
    from tools.data_checks.audit_tushare_legacy import audit

    if staging.enabled(root) and refresh_news_only(root, control, clock):
        return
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
        # A scheduled news write can land during the legacy scan. Discard
        # the mixed result and retry once against a fresh signature without
        # repeating the independent cross-volume object scan.
        for _ in range(2):
            report = audit(root.parent, end=end)
            after = stamp(root.parent, files)
            if signature == after:
                break
            signature = after
        else:
            raise RelayError("local_data_changed")
        report["files"] = signature
        save_json(path, report)
    for name in ("index_daily", "index_weight"):
        by_code = index_coverage(root, name)
        presence.setdefault(name, {})["original_keys"] = sum(map(len, by_code.values()))
    save_json(control / "history_presence.json", dict(at=clock.isoformat(), apis=presence,
              original_at=report["generated_at"], original_tables=len(report["apis"])))

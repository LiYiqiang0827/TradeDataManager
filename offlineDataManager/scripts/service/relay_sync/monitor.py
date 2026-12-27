"""Local, read-only inspection of the daily plan, checkpoints and shared quota."""

from collections import Counter, defaultdict
from contextlib import closing
import csv
import fcntl
import json
import os
from pathlib import Path
import sqlite3
from coreClient.history_sqlite import connect as history_connect
from tempfile import NamedTemporaryFile

from .plan import default_names
from .store import encode
from .transport import AUCTION_APIS, AUCTION_CAP, HISTORY_CAP, LOCAL_BARS, MINUTE_CAP, MINUTE_APIS, SUPPLEMENT_CAP
from datetime import datetime

DAILY_CAP = 1500


def read_db(path):
    return closing(history_connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10))


def is_running(control, filename="worker.lock"):
    # Probe without waiting or holding the lock during the queries.
    path = control / filename
    if not path.exists():
        return False
    with path.open("rb") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(f, fcntl.LOCK_UN)
        return False


def quota(control, clock):
    midnight = clock.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    path = control / "relay_quota.sqlite3"
    if not path.exists():
        return {"calls": 0, "remaining": DAILY_CAP, "gates": [], "last_call": None}
    with read_db(path) as db:
        db.execute("BEGIN")
        used, latest = db.execute(
            "SELECT count(*),max(at) FROM calls WHERE at>=?", (midnight,)
        ).fetchone()
        auction = minute = rolling = supplement = 0
        if "pool" in {r[1] for r in db.execute("PRAGMA table_info(calls)")}:
            supplement = db.execute(
                "SELECT count(*) FROM calls WHERE pool='supplement' AND at>=?", (midnight,)
            ).fetchone()[0]
            auction = db.execute(
                "SELECT count(*) FROM calls WHERE pool='auction' AND at>=?", (midnight,)
            ).fetchone()[0]
            minute, rolling = db.execute(
                "SELECT count(CASE WHEN at>=? THEN 1 END),count(*) FROM calls WHERE pool='minute' AND at>=?",
                (midnight, clock.timestamp() - 86400),
            ).fetchone()
        pace = {}
        if db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='auction_pace'"
        ).fetchone():
            pace = {
                api: dict(rpm=rpm, last_error=error, error_at=at)
                for api, rpm, error, at in db.execute(
                    "SELECT api,rpm,last_error,error_at FROM auction_pace"
                )
            }
        gates = db.execute(
            "SELECT scope,kind,until FROM gates WHERE until>?", (clock.timestamp(),)
        ).fetchall()
    fast = (control / "history.ordered").is_file() and (control / "history.fast").is_file()
    cap = HISTORY_CAP if fast else SUPPLEMENT_CAP
    return dict(
        calls=used,
        regular_calls=used - auction - minute - supplement,
        supplement_calls=supplement,
        supplement_remaining=max(0, cap - supplement),
        supplement_cap=cap,
        remaining=max(0, DAILY_CAP - used + auction + minute + supplement),
        auction_calls=auction,
        auction_pace={k: v for k, v in pace.items() if k in AUCTION_APIS},
        history_pace={k: v for k, v in pace.items() if k not in MINUTE_APIS and k not in AUCTION_APIS},
        minute_pace={k: v for k, v in pace.items() if k in MINUTE_APIS},
        minute_calls_24h=rolling,
        minute_remaining=max(0, MINUTE_CAP - rolling),
        auction_remaining=max(0, AUCTION_CAP - auction),
        gates=gates,
        last_call=latest,
    )


def atomic_write(target, emit):
    target.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        mode="w", dir=target.parent, encoding="utf-8", newline="", delete=False
    ) as f:
        tmp = Path(f.name)
        try:
            emit(f)
            f.close()
            os.replace(tmp, target)
        finally:
            tmp.unlink(missing_ok=True)


def batch_progress(control, name, clock):
    path = control / (name + ".json")
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text())
        data["locked"] = is_running(control, name + ".lock")
        at = data.get("at") or data.get("started")
        data["stalled"] = bool(data["locked"] and at and
                               clock.timestamp() - datetime.fromisoformat(at).timestamp() > 600)
        return data
    except (TypeError, ValueError):
        return {"state": "invalid_checkpoint"}


def inspect(root, control, meta, jobs, gaps, clock):
    from .remaining_specs import SPECS
    scheduled = set(default_names(meta))
    q = quota(control, clock)
    running = is_running(control)
    with read_db(root / "catalog.sqlite3") as db:
        db.execute("BEGIN")
        pub = {
            r[0]: r[1:]
            for r in db.execute(
                "SELECT api,count(*),sum(n),min(day),max(day) FROM published GROUP BY api"
            )
        }
        latest = {tuple(r[:3]): r[3] for r in db.execute("SELECT api,day,variant,state FROM latest")}
        checked = db.execute("SELECT max(checked_at) FROM events").fetchone()[0]
        markets(db, control)
    pending = Counter(j.name for j in jobs if j.id not in latest)
    by_api = defaultdict(Counter)
    blocked = []
    for (api, day, variant), state in latest.items():
        by_api[api][state] += 1
        if state not in ("ok", "no_event"):
            blocked.append([api, day, variant, state])
    rows = []
    statuses = Counter()
    for api, entry in sorted(meta.items()):
        parts, n, first, last = pub.get(api, (0, 0, "", ""))
        states = by_api[api]
        errors = sum(states.values()) - states["ok"] - states["no_event"]
        if parts:
            status = "已发布但有异常" if errors else "有发布记录"
        elif errors:
            status = "异常未发布"
        elif states:
            status = "仅无事件"
        else:
            status = "未尝试"
        statuses[status] += 1
        rows.append(
            [
                api,
                entry["title"],
                entry["tier"],
                "日线合成" if api in LOCAL_BARS else "是" if api in scheduled else
                "独立增量" if api in SPECS or api in MINUTE_APIS else "否",
                status,
                n,
                parts,
                first,
                last,
                states["no_event"],
                errors,
                pending[api],
            ]
        )

    def write_csv(f):
        f.write("\ufeff")
        out = csv.writer(f)
        out.writerow(
            [
                "接口",
                "名称",
                "批次",
                "默认日更",
                "状态",
                "发布行数",
                "发布分区",
                "最早分区",
                "最晚分区",
                "无事件分区",
                "异常分区",
                "计划待尝试",
            ]
        )
        out.writerows(rows)

    atomic_write(control / "coverage.csv", write_csv)
    last_activity = max(
        q["last_call"] or 0, datetime.fromisoformat(checked).timestamp() if checked else 0
    )
    summary = dict(
        supplement=batch_progress(control, "supplement", clock),
        history=batch_progress(control, "history", clock),
        at=clock.isoformat(),
        running=running,
        auction=auction_progress(control),
        minutes=minute_progress(control),
        quota=q,
        last_checkpoint=checked,
        stalled=bool(running and last_activity and clock.timestamp() - last_activity > 600),
        scheduled=len(scheduled),
        published=len(pub),
        rows=sum(row[1] for row in pub.values()),
        states=dict(statuses),
        pending=dict(pending),
        calendar_gaps=gaps,
        blocked=blocked,
    )
    atomic_write(control / "monitor.json", lambda f: f.write(encode(summary)))
    return summary


def auction_progress(control):
    jobs = {}
    for mode in ("bars", "ticks"):
        label = "auction_" + mode
        path = control / (label + ".json")
        if path.exists():
            try:
                jobs[mode] = dict(
                    json.loads(path.read_text()), locked=is_running(control, label + ".lock")
                )
            except (ValueError, TypeError):
                jobs[mode] = dict(state="invalid_checkpoint")
    return jobs


def markets(db, control):
    """Report exchange counts for published partitions. Reuse unchanged digests."""
    from .auction_ticks import unpack
    from .archive import payload

    target = control / "auction_markets.csv"
    cache = {}
    if target.is_file():
        with target.open(encoding="utf-8-sig", newline="") as handle:
            for row in csv.reader(handle):
                if len(row) == 7:
                    cache[tuple(row[:3])] = row
    entries = []
    for api, day, digest in db.execute(
        """SELECT api,day,digest FROM published
        WHERE api IN ('stk_auction','stk_auction_o','stk_auction_c','etf_auction') AND variant='' ORDER BY api,day"""
    ):
        key = (api, day, digest)
        if key not in cache:
            fields, records = unpack(digest, payload(db, api, digest))
            index = fields.index("ts_code")
            counts = Counter(str(r[index]).split(".")[-1] for r in records)
            cache[key] = [*key, counts["SH"], counts["SZ"], counts["BJ"], len(records)]
        entries.append(cache[key])

    def write(f):
        f.write("\ufeff")
        out = csv.writer(f)
        out.writerow(["api", "day", "digest", "SH", "SZ", "BJ", "total"])
        out.writerows(entries)

    atomic_write(target, write)


def minute_progress(control):
    path = control / "minutes.json"
    if not path.is_file():
        return {}
    try:
        return dict(json.loads(path.read_text()), locked=is_running(control, "minutes.lock"))
    except (TypeError, ValueError):
        return {"state": "invalid_checkpoint"}

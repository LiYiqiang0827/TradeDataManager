"""Local, read-only inspection of the daily plan, checkpoints and shared quota."""

from collections import Counter, defaultdict
from contextlib import closing
import csv
import fcntl
import os
from pathlib import Path
import sqlite3
from tempfile import NamedTemporaryFile

from .plan import default_names
from .store import encode
from datetime import datetime

DAILY_CAP = 1500


def read_db(path):
    return closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10))


def is_running(control):
    # Probe without waiting or holding the lock during the queries.
    path = control / "worker.lock"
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
        gates = db.execute(
            "SELECT scope,kind,until FROM gates WHERE until>?", (clock.timestamp(),)
        ).fetchall()
    return dict(calls=used, remaining=max(0, DAILY_CAP - used), gates=gates, last_call=latest)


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


def inspect(root, control, meta, jobs, gaps, clock):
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
                "是" if api in scheduled else "否",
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
        at=clock.isoformat(),
        running=running,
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

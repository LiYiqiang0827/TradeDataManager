"""Daily runner. User-owned launchd job; never load the old token or restart existing daemons."""

from __future__ import annotations
import argparse, fcntl, hashlib, json, os, re, shutil, sqlite3, sys, time
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path

from .plan import catalog, default_names, plan, ymd, EVENTS, MONTHS, SNAP
from .store import Job, Store, CST, encode, now, fetch_partition
from .transport import AUCTION_APIS, Client, RelayError
from .monitor import inspect, DAILY_CAP


def parse_day(s):
    if not re.fullmatch(r"[0-9]{8}", s):
        raise ValueError("YYYYMMDD")
    return datetime.strptime(s, "%Y%m%d").date()


def parameters():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["plan", "daily", "status", "batch", "describe", "monitor"])
    p.add_argument("--apis", help="comma-separated registered names, or a single name to describe")
    p.add_argument("--start", type=parse_day, help="inclusive YYYYMMDD")
    p.add_argument("--end", type=parse_day)
    p.add_argument("--force", action="store_true", help="recheck the requested partitions")
    p.add_argument("--requests", type=Path, help="explicit batch JSON list")
    p.add_argument("--max-minutes", type=int, default=45)
    return p.parse_args()


def targeted(meta, file):
    """One-off scoped requests never replace the daily partitions."""
    jobs = []
    data = json.loads(file.read_text())
    if not isinstance(data, list) or not data or len(data) > 500:
        raise ValueError("expected 1-500 batch entries")
    for req in data:
        n = req["api"]
        p = req["params"]
        day = req["day"]
        parse_day(day)
        fields = req.get("fields", "")
        if (
            n not in meta
            or not isinstance(p, dict)
            or any(
                k.lower() in ("api_name", "token", "url", "fields", "offset", "limit", "ts_type_name")
                or not re.fullmatch(r"[A-Za-z_][a-z_0-9A-Z]*", k)
                for k in p
            )
            or not re.fullmatch(r"[a-zA-Z0-9_,]*", fields)
            or any(type(x) not in (str, int, float) for x in p.values())
        ):
            raise ValueError("invalid batch inputs")
        tag = hashlib.sha256(encode([p, fields]).encode()).hexdigest()[:16]
        jobs.append(Job(n, day, p, "manual-" + tag, fields))
    if len(set(j.id for j in jobs)) != len(jobs):
        raise ValueError("duplicate batch entry")
    return jobs


def anchor(db, calendar_path, cutoff, write):
    old = db.execute("SELECT value FROM settings WHERE name='first_day'").fetchone() if db else None
    if old:
        return parse_day(old[0])
    uri = calendar_path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as cal:
        last = cal.execute(
            """SELECT max(cal_date) FROM tbl_cn_tradecal
            WHERE cal_date<=? AND exchange='SSE' AND is_open=1""",
            (ymd(cutoff),),
        ).fetchone()[0]
    if not last or (cutoff - parse_day(last)).days > 20:
        raise ValueError("no recent local SSE calendar")
    if write:
        with db:
            db.execute("INSERT OR IGNORE INTO settings VALUES ('first_day',?)", (last,))
    return parse_day(last)


def due(store, jobs, clock, force=False, manual=False):
    """Each date is its own checkpoint. A later success never masks an earlier hole."""
    if not store or force:
        yield from jobs
        return
    # Resolve only this plan's keys in one snapshot. Release the snapshot
    # before yielding, even if the caller consumes the generator slowly.
    jobs = list(jobs)
    store.db.execute("SAVEPOINT daily_plan")
    try:
        latest = {job.id: store.db.execute(
            "SELECT state,checked_at FROM events WHERE api=? AND day=? AND variant=? "
            "ORDER BY id DESC LIMIT 1", job.id
        ).fetchone() for job in jobs}
    finally:
        store.db.execute("RELEASE daily_plan")
    recent = ymd(clock.date() - timedelta(days=4))
    # Morning recheck for revisions; evening picks up today's new observations.
    slot = clock.replace(
        hour=21 if clock.hour >= 21 else 9 if clock.hour >= 9 else 0, minute=0, second=0, microsecond=0
    ).isoformat()
    for job in jobs:
        prev = latest.get(job.id)
        if not prev:
            yield job
            continue
        state, checked = prev
        # A newer failed attempt must not cause a replay of a published auction.
        if job.name in AUCTION_APIS and (state == "ok" or store.published(job)):
            continue
        if state.startswith("quarantine_") and (
            checked >= slot or (len(job.day) == 8 and job.day < recent)
        ):
            continue
        if state not in ("ok", "no_event"):
            yield job
            continue
        if manual or checked >= slot:
            continue
        if job.variant.startswith("extra-") and job.optional and job.day >= recent:
            yield job
        elif job.name == "hibor" and state == "no_event":
            # Late rate publications can exceed the usual revision window.
            if job.day >= ymd(clock.date() - timedelta(days=14)):
                yield job
        elif job.name in EVENTS or job.name in {"etf_share_size", "hm_detail", "limit_cpt_list"}:
            if job.day >= recent:
                yield job
        elif job.name in MONTHS or job.name in {"cn_schedule", "cn_gdp"}:
            if job.day[:6] >= (clock.date() - timedelta(days=95)).strftime("%Y%m") or (
                job.name == "cn_gdp" and job.day[:4] >= str(clock.year - 1)
            ):
                yield job
        elif job.name in SNAP and job.day == ymd(clock.date()) and clock.hour >= 21:
            yield job


class BoundedClient:
    def __init__(self, client, deadline, root):
        self.client = client
        self.deadline = deadline
        self.root = root

    def fetch(self, *a, **kw):
        if time.monotonic() >= self.deadline or shutil.disk_usage(self.root).free < 12 * 1024**3:
            raise RelayError("deferred")
        return self.client.fetch(*a, **kw)


def runner(store, client, jobs, meta, minutes):
    counts = Counter()
    denied = set()
    start = time.monotonic()
    bound = BoundedClient(client, start + minutes * 60, store.root)
    for job in jobs:
        if job.name in denied:
            counts["permission_deferred"] += 1
            continue
        if time.monotonic() - start > minutes * 60 or shutil.disk_usage(store.root).free < 12 * 1024**3:
            counts["deferred"] += 1
            break
        try:
            if (
                job.name in SNAP
                and not job.variant.startswith(("manual-", "extra-"))
                and job.day != ymd(datetime.now(CST).date())
            ):
                raise RelayError("day_changed")
            state = fetch_partition(store, bound, job, meta[job.name])
        except Exception as exc:
            state = exc.kind if isinstance(exc, RelayError) else type(exc).__name__
            store.record(job, state)
        counts[state] += 1
        print(now(), *job.id, state, flush=True)
        if state in ("budget", "rate", "state", "deferred", "day_changed"):
            break
        if state == "permission":
            denied.add(job.name)
        if len(denied) >= 8 or counts["transient"] >= 3:
            break
    return counts


def status(root, jobs, gaps):
    from .quality import health

    stats = health(root)
    print(encode(stats))
    uri = (root / "catalog.sqlite3").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        print("Latest attempts", dict(db.execute("SELECT state,count(*) FROM latest GROUP BY state")))
        print(
            "Published partitions, interfaces, rows",
            db.execute("SELECT count(*),count(distinct api),sum(n) FROM published").fetchone(),
        )
        for r in db.execute(
            """SELECT api,day,variant,state,checked_at FROM latest
            WHERE state NOT IN ('ok','no_event') ORDER BY checked_at DESC LIMIT 100"""
        ):
            print(*r)
        for row in db.execute(
            "SELECT api,max(day),count(*),sum(n) FROM published GROUP BY api ORDER BY api"
        ):
            print(*row)
        checked = {tuple(x[:3]): x[3] for x in db.execute("SELECT api,day,variant,state FROM latest")}
        pending = [j.id for j in jobs if j.id not in checked]
        problem = [j.id for j in jobs if j.id in checked and checked[j.id] not in ("ok", "no_event")]
        print(
            "Not attempted:",
            len(pending),
            pending[:12],
            "unresolved:",
            len(problem),
            "calendar gaps:",
            len(gaps),
        )
    return 2 if pending or problem or gaps else 0


def main():
    args = parameters()
    os.umask(0o077)
    meta = catalog()
    base = Path(__file__).resolve().parents[4]
    folder = Path(os.environ.get("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase"))
    if not folder.is_absolute() or not (folder / "offline").is_dir():
        raise ValueError("database root")
    root = folder / "offline/tushare_relay"
    calendar_path = folder / "offline/db_cn_basic.db"
    names = args.apis.split(",") if args.apis else default_names(meta)
    if len(names) != len(set(names)) or any(n not in meta for n in names):
        raise ValueError("unknown or repeated interface")
    if args.action == "describe":
        print(json.dumps({n: meta[n] for n in names}, ensure_ascii=False, indent=2))
        return 0
    clock = datetime.now(CST)
    today = clock.date()
    last_day = today if (clock.hour, clock.minute) >= (21, 30) else today - timedelta(days=1)
    cutoff = args.end or last_day
    if cutoff > last_day or (args.start and args.start > cutoff) or not 1 <= args.max_minutes <= 180:
        raise ValueError("invalid interval")
    codes = os.environ.get("TDM_RELAY_TICK_CODES", "000001.SZ").split(",")
    if (
        len(codes) > 30
        or len(set(codes)) != len(codes)
        or any(not re.fullmatch(r"\d{6}\.(SH|SZ|BJ)", s) for s in codes)
    ):
        raise ValueError("invalid tick codes")
    manual = args.action == "batch"
    if manual != bool(args.requests) or (manual and (args.start or args.end or args.apis)):
        raise ValueError("batch needs only --requests")

    def build(start):
        jobs, gaps = plan(meta, names, today, cutoff, start, calendar_path, codes)
        extras = base / ".runtime/relay.extra.json"
        if not args.apis and extras.exists():
            from .extensions import extension_jobs

            jobs += extension_jobs(
                meta, json.loads(extras.read_text()), today, cutoff, start, calendar_path
            )
        return jobs, gaps

    if args.action in ("plan", "status", "monitor"):
        if (root / "catalog.sqlite3").exists() and not args.end:
            with closing(
                sqlite3.connect((root / "catalog.sqlite3").resolve().as_uri() + "?mode=ro", uri=True)
            ) as db:
                start = args.start or anchor(db, calendar_path, cutoff, False)
        else:
            start = args.start or anchor(None, calendar_path, cutoff, False)
        jobs, gaps = build(start)
        if args.action == "monitor":
            report = inspect(root, base / ".runtime/relay_control", meta, jobs, gaps, clock)
            print(encode(report))
            return 2 if report["stalled"] or gaps else 0
        if args.action == "status":
            return status(root, jobs, gaps)
        print(
            encode(dict(apis=len(set(j.name for j in jobs)), partitions=len(jobs), calendar_gaps=gaps))
        )
        for j in jobs:
            print(*j.id, encode(j.params))
        return int(bool(gaps))
    runtime = base / ".runtime"
    control = runtime / "relay_control"
    control.mkdir(parents=True, exist_ok=True)
    with open(control / "worker.lock", "a") as lock:
        # A monitor can briefly take a shared lock to detect an active writer.
        for attempt in range(2):
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if attempt:
                    print("relay busy")
                    return 75
                time.sleep(0.1)
        with closing(Store(root)) as store:
            if manual:
                jobs, gaps = targeted(meta, args.requests), []
            else:
                start = args.start or anchor(store.db, calendar_path, cutoff, not args.end)
                jobs, gaps = build(start)
            if gaps:
                print("missing SSE calendar", len(gaps), gaps[:3])
            queue = list(due(store, jobs, clock, args.force, manual))
            # Leave the largest cross sections to the end. Start from missing compact partitions.
            queue.sort(
                key=lambda j: (
                    j.name in ("dc_member", "ts_member", "namechange", "index_member_all"),
                    j.day,
                )
            )
            counts = Counter()
            if queue:
                key = runtime / "relay.token"
                if key.is_symlink() or key.stat().st_mode & 0o077 or key.stat().st_uid != os.getuid():
                    raise ValueError("unsafe permissions")
                url = runtime / "relay.url"
                if url.is_symlink() or url.stat().st_mode & 0o077 or url.stat().st_uid != os.getuid():
                    raise ValueError("unsafe endpoint permissions")
                with closing(
                    Client(
                        url.read_text().strip(),
                        key.read_text().strip(),
                        control,
                        rpm=30,
                        daily_cap=DAILY_CAP,
                    )
                ) as client:
                    counts = runner(store, client, queue, meta, args.max_minutes)
            failed = len(queue) - counts["ok"] - counts["no_event"]
            summary = dict(
                at=now(),
                planned=len(jobs),
                due=len(queue),
                outcomes=dict(counts),
                failed_or_unfinished=failed,
                calendar_gaps=gaps,
                action=args.action,
            )
            from .quality import health

            summary["health"] = health(root)
            print(encode(summary))
            target = control / (args.action + ".json")
            target.with_suffix(".tmp").write_text(encode(summary))
            os.replace(target.with_suffix(".tmp"), target)
            current = {j.id for j in jobs if j.day >= ymd(today - timedelta(days=4))}
            blocked = any(tuple(row[:3]) in current for row in summary["health"]["blocked"])
            return 2 if failed or gaps or blocked else 0


if __name__ == "__main__":
    try:
        result = main()
    except Exception as exc:
        print("relay fatal:", type(exc).__name__, file=sys.stderr)
        result = 1
    raise SystemExit(result)

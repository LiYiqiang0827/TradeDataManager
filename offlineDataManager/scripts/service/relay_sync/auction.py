"""Resumable auction history and rolling catch-up. All dates are Asia/Shanghai."""

from __future__ import annotations
import argparse
from collections import Counter
from contextlib import closing
from datetime import date, datetime, timedelta
import fcntl
import json
import os
from pathlib import Path
import shutil
import time

from .monitor import atomic_write, is_running
from .plan import catalog, ymd
from .store import CST, Job, Store, encode, fetch_partition, now
from .transport import AUCTION_CAP, AUCTION_RPM, TICK_API, TICK_MAX, Client, RelayError

BASE = Path(__file__).resolve().parents[4]
START = date(2015, 1, 1)
FIRST = {
    "stk_auction_o": "20150101",
    "stk_auction_c": "20150101",
    "stk_auction": "20250116",
    "etf_auction": "20250116",
}
TICK = TICK_API
STOP = {"budget", "rate", "state", "deferred", "permission", "transient"}
GOOD = {"ok", "no_event"}
MIN_DISK = 15 * 1024**3
RECENT_START = "20260101"


def save_json(file, obj):
    atomic_write(file, lambda f: f.write(encode(obj)))


def checked_days(rows, start, end):
    expected = (end - start).days + 1
    days = {r[1]: int(r[2]) for r in rows if len(r) == 3 and r[0] == "SSE" and str(r[2]) in ("0", "1")}
    if (
        len(rows) != expected
        or len(days) != expected
        or any(ymd(start + timedelta(days=i)) not in days for i in range(expected))
    ):
        raise RelayError("calendar_invalid")
    return {d for d, v in days.items() if v}


def sessions(control, cutoff, client):
    # Both workers reach the same cutoff. Only one may extend the shared calendar.
    with (control / "auction_calendar.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return _sessions(control, cutoff, client)


def _sessions(control, cutoff, client):
    opened = set()
    for year in range(START.year, cutoff.year + 1, 6):
        start = date(year, 1, 1)
        end = min(date(year + 5, 12, 31), cutoff)
        cache = control / f"auction_sse_{year}_{year+5}.json"
        rows = json.loads(cache.read_text()) if cache.exists() else []
        missing = start
        if rows:
            last = datetime.strptime(max(r[1] for r in rows), "%Y%m%d").date()
            checked_days(rows, start, last)
            missing = last + timedelta(days=1)
        if missing <= end:
            cols, extra, more = client.fetch(
                "trade_cal",
                dict(exchange="SSE", start_date=ymd(missing), end_date=ymd(end), limit=3000),
                fields="exchange,cal_date,is_open",
            )
            if more or cols != ["exchange", "cal_date", "is_open"]:
                raise RelayError("calendar_schema")
            checked_days(extra, missing, end)
            rows.extend(extra)
            save_json(cache, rows)
        opened.update(checked_days([r for r in rows if r[1] <= ymd(end)], start, end))
    return sorted(opened)


def history_end(store, dates):
    """Freeze the initial backfill boundary. Later sessions are daily increments."""
    with store.db:
        store.db.execute(
            "INSERT OR IGNORE INTO settings VALUES ('auction_history_end',?)", (dates[-1],)
        )
    return store.db.execute("SELECT value FROM settings WHERE name='auction_history_end'").fetchone()[0]


def outside_daily(clock):
    minute = clock.hour * 60 + clock.minute
    return all(not (t - 3 <= minute <= t + 1) for t in (590, 1295))


class Guard:
    def __init__(self, client, root, control, until):
        self.client, self.root, self.control, self.until = client, root, control, until

    def check(self):
        if (
            time.monotonic() >= self.until
            or shutil.disk_usage(self.root).free < MIN_DISK
            or not outside_daily(datetime.now(CST))
            or is_running(self.control)
        ):
            raise RelayError("deferred")

    def fetch(self, name, *args, **kwargs):
        self.check()
        # Keep catalog limits unchanged for the regular daily and manual paths.
        if name == TICK:
            kwargs["rpm"] = TICK_MAX
        return self.client.fetch(name, *args, **kwargs)


def bar_queue(store, dates, clock, *, recent=False):
    # Only fetch the four small auction series, without materializing the
    # full catalog's latest/published views for every scheduler invocation.
    seen = {
        (n, d): (s, at)
        for n, d, s, at in store.db.execute(
            """SELECT e.api,e.day,e.state,e.checked_at FROM events e JOIN (
            SELECT max(id) id FROM events WHERE variant='' AND api IN (?,?,?,?)
            GROUP BY api,day) last USING(id)""", tuple(FIRST),
        )
    }
    done = {
        (n, d)
        for n, d in store.db.execute(
            "SELECT api,day FROM heads WHERE variant='' AND api IN (?,?,?,?)", tuple(FIRST)
        )
    }
    counts = {}
    queues = []
    dates = [day for day in dates if day >= ymd(START)]
    for name, first in FIRST.items():
        target = [d for d in dates if d >= first]
        fresh = []
        retry = []
        for day in target:
            if (name, day) in done:
                continue
            prev = seen.get((name, day))
            if not prev:
                fresh.append(day)
            elif prev[0] not in GOOD and prev[1] < (clock - timedelta(hours=12)).isoformat():
                retry.append(day)
        # Start with the latest trading day, then alternate oldest/newest.
        order = []
        while fresh:
            order.append(fresh.pop())
            if fresh:
                order.append(fresh.pop(0))
        order.extend(retry[::-1])
        if recent:
            order.sort(reverse=True)
        jobs = [Job(name, d, {"trade_date": d}) for d in order]
        early = [d for d in dates if d < first]
        # Even before the first observed non-empty date, ask once for each session.
        # Never fill an empty response from another endpoint.
        for d in reversed(early):
            if (name, d) in done:
                continue
            prev = seen.get((name, d))
            if not prev or (
                prev[0] not in GOOD and prev[1] < (clock - timedelta(hours=12)).isoformat()
            ):
                jobs.append(Job(name, d, {"trade_date": d}, optional=True))
        queues.append(jobs)
        counts[name] = dict(
            early_sessions=len(early),
            early_published=sum((name, d) in done for d in early),
            early_empty=sum(seen.get((name, d), (None,))[0] == "no_event" for d in early),
            expected=len(target),
            published=sum((name, d) in done for d in target),
            outstanding=sum((name, d) not in done for d in target),
        )
    from itertools import zip_longest

    return [j for batch in zip_longest(*queues) for j in batch if j], counts


def run_bars(store, dates, client, meta, report, checkpoint):
    jobs, counts = bar_queue(store, dates, datetime.now(CST), recent=report.get("recent", False))
    report.update(coverage=counts, queued=len(jobs))
    checkpoint()
    failures = Counter()
    for job in jobs:
        if failures[job.name] >= 3 or store.published(job):
            continue
        try:
            state = fetch_partition(store, client, job, meta[job.name])
        except RelayError as err:
            if err.kind in STOP:
                raise
            state = store.record(job, err.kind)
        if job.optional and state in GOOD:
            counts[job.name]["early_published" if state == "ok" else "early_empty"] += 1
            failures[job.name] = 0
        elif state == "ok":
            counts[job.name]["published"] += 1
            counts[job.name]["outstanding"] -= 1
            failures[job.name] = 0
        else:
            failures[job.name] += 1
        report["outcomes"][state] += 1
        report["last"] = [job.name, job.day, state]
        checkpoint()
    return (
        "complete"
        if not sum(
            x["outstanding"] + x["early_sessions"] - x["early_published"] - x["early_empty"]
            for x in counts.values()
        )
        else "gaps"
    )


def credentials(path):
    if path.is_symlink() or path.stat().st_mode & 0o077 or path.stat().st_uid != os.getuid():
        raise ValueError("unsafe config")
    return path.read_text().strip()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["bars", "ticks"])
    parser.add_argument("--minutes", type=int, default=25, choices=range(1, 61))
    args = parser.parse_args()
    os.umask(0o077)
    offline = Path(os.environ.get("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase")) / "offline"
    if not offline.is_absolute() or not (offline / "db_cn_basic.db").is_file():
        raise ValueError("missing data root")
    runtime = BASE / ".runtime"
    control = runtime / "relay_control"
    control.mkdir(exist_ok=True)
    label = "auction_" + args.action
    with (control / (label + ".lock")).open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 75
        clock = datetime.now(CST)
        cutoff = clock.date() - timedelta(days=int((clock.hour, clock.minute) < (21, 30)))
        report = dict(started=now(), cutoff=ymd(cutoff), state="running", outcomes=Counter())

        def checkpoint():
            report["at"] = now()
            path = control / (label + ".json")
            if "coverage" not in report and path.exists():
                try:
                    previous = json.loads(path.read_text())
                    if "coverage" in previous:
                        report.update(
                            coverage=previous["coverage"],
                            coverage_as_of=previous.get("coverage_as_of", previous["at"]),
                        )
                except (KeyError, ValueError):
                    pass
            save_json(path, report)

        try:
            with closing(Store(offline / "tushare_relay")) as store, closing(
                Client(
                    credentials(runtime / "relay.url"),
                    credentials(runtime / "relay.token"),
                    control,
                    rpm=AUCTION_RPM,
                    daily_cap=AUCTION_CAP,
                    auction=True,
                )
            ) as raw:
                client = Guard(raw, store.root, control, time.monotonic() + args.minutes * 60)
                client.check()
                dates = sessions(control, cutoff, client)
                report["history_end"] = history_end(store, dates)
                if (control / "recent_market").exists():
                    report["recent"] = True
                    dates = [day for day in dates if day >= RECENT_START]
                if args.action == "ticks":
                    from .auction_ticks import run_ticks

                    runner = run_ticks
                else:
                    runner = run_bars
                report["state"] = runner(store, dates, client, catalog(), report, checkpoint)
        except RelayError as e:
            report["state"] = e.kind
        except Exception as e:
            report["state"] = type(e).__name__
        checkpoint()
        print(encode(report), flush=True)
        return 0 if report["state"] in ("complete", "deferred", "budget", "idle") else 2


if __name__ == "__main__":
    raise SystemExit(main())

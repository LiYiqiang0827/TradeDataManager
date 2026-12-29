"""Fetch one disclosed CCASS security partition. Never publish as a full day."""
from __future__ import annotations

from contextlib import closing
import os
from pathlib import Path
import time

from .auction import BASE, credentials, save_json
from .history import HistoryGuard
from .history_lock import history_slot
from .plan import catalog
from .store import Store, Job, now, read
from .supplement import Request, collect, publish
from .transport import Client, RelayError, SUPPLEMENT_CAP, SUPPLEMENT_RPM

API = "ccass_hold_detail"


class RecoveryGuard(HistoryGuard):
    def fetch(self, *args, **kwargs):
        self.check()
        cols, rows, hint = self.client.fetch(*args, **kwargs)
        self.report["pages"] += 1
        self.report["staged_rows"] += len(rows)
        self.report.update(at=now(), last_rows=len(rows), more=hint)
        save_json(self.control / "ccass_recovery.json", self.report)
        self.check()
        return cols, rows, hint


def next_detail(db, root):
    for (day,) in db.execute(
        "SELECT day FROM heads h WHERE api='ccass_hold' AND variant='' AND NOT EXISTS "
        "(SELECT 1 FROM heads d WHERE d.api=? AND d.day=h.day AND d.variant='') ORDER BY day DESC", (API,)
    ):
        # Filter before grouping. Filtering the global latest view can re-scan
        # the entire event index for each previously disclosed security.
        done = {v for v, in db.execute(
            "SELECT variant FROM events WHERE id IN ("
            "SELECT max(id) FROM events WHERE api=? AND day=? GROUP BY variant"
            ") AND state NOT IN ('transient','deferred')", (API, day)
        )}
        done.update(v for v, in db.execute("SELECT variant FROM heads WHERE api=? AND day=?", (API, day)))
        frame = read("ccass_hold", day, root=root)
        if frame.ts_code.duplicated().any():
            raise RelayError("duplicate_key")
        for total, code in sorted(((int(r.hold_nums), str(r.ts_code)) for r in frame.itertuples()),
                                  key=lambda r: (-r[0], r[1])):
            if total > 0 and "disclosed-" + code not in done:
                return Request(Job(API, day, dict(ts_code=code, trade_date=day), "disclosed-" + code, optional=True),
                               "trade_date", (day,), "daily_date"), total
    return None, 0


def validate(req, buckets, expected):
    if not 0 < len(buckets.get(req.job.day, ())) <= expected:
        raise RelayError("participant_count")


def recover(store, client, control, report):
    req, total = next_detail(store.db, store.root)
    if not req:
        return "nothing_due"
    report.update(active=list(req.job.id), pages=0, expected=total, staged_rows=0)
    guard = RecoveryGuard(client, store.root, control, time.monotonic() + 10*60, report)
    client.before_reserve = guard.before_reserve
    guard.check()
    fields, buckets, pages = collect(guard, req, catalog()[API])
    validate(req, buckets, total)
    report["scope"] = "disclosed_only"
    guard.check()
    return publish(store, req, fields, buckets, pages)


def main():
    os.umask(0o077)
    control = BASE / ".runtime/relay_control"
    root = Path(os.environ.get("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase")) / "offline/tushare_relay"
    if not (root / "catalog.sqlite3").is_file():
        return 2
    with history_slot(control, API) as acquired:
        if not acquired:
            return 75
        report = dict(started=now(), state="running")
        try:
            with closing(Store(root, require_archive=True)) as store, closing(Client(
                credentials(control.parent / "relay.url"), credentials(control.parent / "relay.token"),
                control, supplement=True, rpm=SUPPLEMENT_RPM, daily_cap=SUPPLEMENT_CAP,
            )) as client:
                report["state"] = recover(store, client, control, report)
        except RelayError as exc:
            report["state"] = exc.kind
        except Exception as exc:
            report["state"] = type(exc).__name__
        report.update(at=now(), active=None)
        save_json(control / "ccass_recovery.json", report)
        print(report["state"], report.get("pages"), report.get("staged_rows"))
        return 0 if report["state"] in {"ok", "nothing_due"} else 2


if __name__ == "__main__":
    raise SystemExit(main())

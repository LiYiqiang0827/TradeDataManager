"""Concurrent API owners under one history.lock, quota ledger and checkpoint."""
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from copy import deepcopy
from threading import Condition, Lock
from time import monotonic

from .auction import credentials, save_json
from .ordered_history import Targets
from .store import Store, now
from .transport import Client, HISTORY_CAP, HISTORY_RPM, RelayError

LANES = 20
PASS_MINUTES = 50
_WRITE = Lock()


class ReservationQueue:
    """One waiting request per API, in arrival order. The ledger still decides."""
    def __init__(self):
        self._condition = Condition()
        self._waiting = deque()
        self._next = 0

    @contextmanager
    def turn(self):
        ticket = object()
        with self._condition:
            self._waiting.append(ticket)
            try:
                self._condition.wait_for(lambda: self._waiting[0] is ticket)
                while (left := self._next - monotonic()) > 0:
                    # Background timers can be coalesced on macOS. Recheck
                    # near the deadline without spinning or sending early.
                    self._condition.wait(left * .80 if left > .025 else left)
                yield
            finally:
                self._waiting.remove(ticket)
                self._condition.notify_all()

    def reserved(self, rpm):
        # Called only on accepted reservations, before releasing the turn.
        self._next = monotonic() + 60 / rpm


class LaneStore(Store):
    def record(self, *args, **kwargs):
        # A thread owns its own SQLite connection. Serialize the historical payload
        # and hot catalog publication together, never the remote requests.
        with _WRITE:
            return super().record(*args, **kwargs)


class LaneReport(dict):
    def __init__(self, coordinator, slot):
        super().__init__(started=coordinator.started, slot=slot, state="planning",
                         outcomes=Counter(), active=None)
        self.coordinator = coordinator
        self.capacity = 1


@contextmanager
def worker_budget(report, requested):
    """One slot per API. Lend spare workers to independent-date windows."""
    if not isinstance(report, LaneReport):
        yield
        return
    coordinator = report.coordinator
    with coordinator.lock:
        extra = min(coordinator.spare, 4, requested - 1)
        coordinator.spare -= extra
        report.capacity = extra + 1
    try:
        yield
    finally:
        with coordinator.lock:
            coordinator.spare += extra
            report.capacity = 1
            report.update(workers=0, inflight=0)
            coordinator.snapshots[report["slot"] - 1].update(workers=0, inflight=0)


def checkpoint(path, report):
    if isinstance(report, LaneReport):
        report.coordinator.update(report)
    else:
        save_json(path, report)


class Coordinator:
    def __init__(self, control, workers, *, preflight_seconds=0):
        self.path = control / "history.json"
        self.started = now()
        # A multi-minute cross-volume audit plus the launchd interval can
        # idle every lane for eight minutes. Amortize it over at most two
        # normal passes without reusing a previous run's coverage checks.
        self.preflight_seconds = preflight_seconds
        self.pass_minutes = PASS_MINUTES * (2 if preflight_seconds >= 180 else 1)
        self.lock = Lock()
        self.targets = Targets()
        self.dispatch = ReservationQueue()
        count = min(LANES, workers)
        self.spare = workers - count
        self.reports = [LaneReport(self, i+1) for i in range(count)]
        self.snapshots = [dict(r) for r in self.reports]

    def update(self, report):
        # Only the owning thread reads its mutable report. Merge stable copies
        # so one lane cannot overwrite another's counters or active cursor.
        snap = deepcopy(dict(report))
        with self.lock:
            self.snapshots[report["slot"]-1] = snap
            lanes = self.snapshots
            active = [r for r in lanes if r["state"] == "running"]
            states = [r["state"] for r in lanes]
            state = "running" if active else "planning" if "planning" in states else next(
                (s for s in states if s not in {"review", "deferred"}),
                "deferred" if "deferred" in states else "review")
            main = active[0] if active else snap
            info = {k: main[k] for k in ("api", "category", "active", "history_end", "batch_size",
                                         "pages", "batch_start", "coverage_at") if k in main}
            info.update(at=now(), started=self.started, mode="ordered", fast=True,
                        preflight_seconds=round(self.preflight_seconds, 2), pass_minutes=self.pass_minutes,
                        parallel=len(lanes), state=state, outcomes=Counter(),
                        lanes=[{k: v for k, v in r.items() if k not in ("coverage","extended","blocked")}
                               for r in lanes])
            for field in ("coverage", "extended", "blocked"):
                info[field] = {k: v for r in lanes for k, v in r.get(field, {}).items()}
            for field in ("inflight", "workers", "ready"):
                info[field] = sum(r.get(field, 0) for r in active)
            for r in lanes:
                info["outcomes"].update(r["outcomes"])
            if snap.get("last"):
                info["last"] = snap["last"]
            save_json(self.path, info)
            return info


def run_parallel(root, control, run, workers, *, preflight_seconds=0):
    coordinator = Coordinator(control, workers, preflight_seconds=preflight_seconds)
    coordinator.update(coordinator.reports[0])

    def lane(report):
        try:
            with closing(LaneStore(root, require_archive=True)) as store, closing(Client(
                    credentials(control.parent / "relay.url"), credentials(control.parent / "relay.token"),
                    control, supplement=True, fast_history=True, rpm=HISTORY_RPM, daily_cap=HISTORY_CAP,
            )) as client:
                client.history_dispatch = coordinator.dispatch
                state = run(store, client, control, report, ordered=True, include_replay=True,
                            targets=coordinator.targets)
        except RelayError as exc:
            state = exc.kind
        except Exception as exc:
            state = type(exc).__name__
        report.update(state=state, active=None, at=now(), inflight=0, workers=0)
        coordinator.update(report)
        return state

    with ThreadPoolExecutor(LANES, thread_name_prefix="tdm-api") as pool:
        results = list(pool.map(lane, coordinator.reports))
    print(now(), results, [dict(r["outcomes"]) for r in coordinator.reports], flush=True)
    return 0 if set(results) <= {"deferred", "review"} else 2

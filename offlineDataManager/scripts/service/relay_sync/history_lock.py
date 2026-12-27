"""Non-blocking process-shared lock for APIs owned by the history queue."""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
from pathlib import Path

OVERSEAS_SHARED = frozenset({
    "us_daily",
    "us_daily_adj",
    "us_adjfactor",
    "hk_daily_adj",
    "hk_adjfactor",
    "us_tradecal",
    "hk_tradecal",
})


@contextmanager
def history_slot(control, api: str):
    """Yield whether the caller owns this API's shared history slot.

    Unshared APIs do not acquire a lock. Shared APIs use one stable file under
    the relay control directory so the daily history and supplement processes
    can coordinate without blocking or holding a lock during queue construction.
    """
    if api not in OVERSEAS_SHARED and api != "ccass_hold_detail":
        yield True
        return
    path = Path(control) / f"history-{api}.lock"
    with path.open("a") as lock_file:
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

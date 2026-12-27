import sqlite3
from types import SimpleNamespace

from offlineDataManager.scripts.service.relay_sync.history_lock import (
    OVERSEAS_SHARED,
    history_slot,
)
from offlineDataManager.scripts.service.relay_sync.supplement import published_since


def test_shared_history_api_lock_is_nonblocking(tmp_path):
    assert OVERSEAS_SHARED == {
        "us_daily", "us_daily_adj", "us_adjfactor", "hk_daily_adj",
        "hk_adjfactor", "us_tradecal", "hk_tradecal",
    }
    with history_slot(tmp_path, "us_daily") as acquired:
        assert acquired
        with history_slot(tmp_path, "us_daily") as competing:
            assert not competing
    with history_slot(tmp_path, "us_daily") as released:
        assert released


def test_published_after_queue_skips_only_success_or_no_event():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE events(api TEXT, day TEXT, variant TEXT, state TEXT, checked_at TEXT, id INTEGER)")
    req = SimpleNamespace(job=SimpleNamespace(name="us_daily", variant=""), dates=("20261223", "20261222"))
    queued_at = "2026-12-27T10:00:00+08:00"
    db.execute("INSERT INTO events VALUES (?,?,?,?,?,?)", ("us_daily", "20261223", "", "ok", "2026-12-27T10:01:00+08:00", 1))
    assert published_since(db, req, queued_at)
    db.execute("DELETE FROM events")
    db.execute("INSERT INTO events VALUES (?,?,?,?,?,?)", ("us_daily", "20261223", "", "rate", "2026-12-27T10:01:00+08:00", 2))
    assert not published_since(db, req, queued_at)
    db.execute("UPDATE events SET state='no_event'")
    assert published_since(db, req, queued_at)


def test_us_basic_failed_eq_partition_does_not_stall_other_classes(tmp_path):
    from contextlib import closing
    from datetime import datetime
    from offlineDataManager.scripts.service.relay_sync import supplement as s

    clock = datetime(2026, 1, 6, 22, tzinfo=s.CST)
    with closing(s.Store(tmp_path)) as store:
        failed = s.Job("us_basic", "20260106", {"classify": "EQ"}, "EQ")
        store.record(failed, "duplicate")
        jobs = s.candidates(store.db, clock, [], clock.date(), {"us_basic": s.SPECS["us_basic"]})
    assert {req.job.variant for req in jobs} == {"ADR", "GDR", "PF"}


def test_overseas_daily_queue_advances_from_recent_partition_to_older_day(tmp_path):
    from contextlib import closing
    from datetime import datetime, timedelta
    from offlineDataManager.scripts.service.relay_sync import supplement as s

    clock = datetime(2026, 1, 6, 22, tzinfo=s.CST)
    with closing(s.Store(tmp_path)) as store:
        spec = {"us_daily": s.SPECS["us_daily"]}
        first, = s.candidates(store.db, clock, [], clock.date(), spec)
        assert first.job.day == "20260106"
        store.save(first.job, ["trade_date", "ts_code"], [["20260106", "AAA"]], 1)
        next_req, = s.candidates(store.db, clock + timedelta(minutes=5), [], clock.date(), spec)
    assert next_req.job.day == "20260105"


def test_permission_failure_still_blocks_all_classes(tmp_path):
    from contextlib import closing
    from datetime import datetime
    from offlineDataManager.scripts.service.relay_sync import supplement as s

    clock = datetime.now(s.CST)
    with closing(s.Store(tmp_path)) as store:
        store.record(s.Job("us_basic", clock.strftime("%Y%m%d"), {"classify": "EQ"}, "EQ"), "permission")
        waiting = {}
        assert not s.candidates(store.db, clock, [], clock.date(), {"us_basic": s.SPECS["us_basic"]}, waiting)
        assert waiting == {"us_basic": "permission"}

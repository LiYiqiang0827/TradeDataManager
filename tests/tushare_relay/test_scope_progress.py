from datetime import datetime
from contextlib import closing

from offlineDataManager.scripts.service.relay_sync import supplement as s
from offlineDataManager.scripts.service.relay_sync.scope_progress import (
    annual_batch,
    fair_scope_order,
    progress_by_scope,
)


def test_scope_order_rotates_to_unserved_then_least_recent_security():
    choices = [("A", "20150101", "99991231"), ("B", "20150101", "99991231")]
    seen = {("us_income", "20260106", "A"): ("ok", "2026-01-06T10:00:00+08:00")}
    progress = progress_by_scope(seen)
    assert [row[0] for row in fair_scope_order("us_income", choices, progress)] == ["B", "A"]

    seen[("us_income", "20260106", "B")] = ("ok", "2026-01-06T10:01:00+08:00")
    progress = progress_by_scope(seen)
    assert [row[0] for row in fair_scope_order("us_income", choices, progress)] == ["A", "B"]


def test_annual_batch_is_bounded_and_stops_at_year_or_known_partition():
    days = ("20260106", "20260105", "20260104", "20251231", "20251230")
    batch = annual_batch(days, 0, "20150101", "99991231", {}, "us_income", "A", 120)
    assert batch == ("20260106", "20260105", "20260104")
    seen = {("us_income", "20260105", "A"): ("ok", "2026-01-06T10:00:00+08:00")}
    assert annual_batch(days, 0, "20150101", "99991231", seen, "us_income", "A", 120) == ("20260106",)


def test_candidates_uses_scope_fairness_before_date_first_symbol_sweep(tmp_path, monkeypatch):
    name = "us_income"
    clock = datetime(2026, 1, 6, 22, tzinfo=s.CST)
    choices = [("B", "20150101", "99991231"), ("A", "20150101", "99991231")]
    monkeypatch.setattr(s, "scopes", lambda *args: choices)
    with closing(s.Store(tmp_path)) as store:
        for code, checked in (("A", "2026-01-06T21:00:00+08:00"), ("B", "2026-01-06T21:05:00+08:00")):
            job = s.Job(name, "20260106", {"ts_code": code}, code)
            store.record(job, "ok")
            store.db.execute("UPDATE events SET checked_at=? WHERE api=? AND day=? AND variant=?",
                             (checked, name, "20260106", code))
        req, = s.candidates(store.db, clock, [], clock.date(), {name: s.SPECS[name]})
    assert req.job.variant == "A"
    assert req.job.day == "20260105"
    assert req.dates and all(day[:4] == req.job.day[:4] for day in req.dates)
    assert len(req.dates) > 1


def test_four_completed_windows_schedule_one_earlier_window(tmp_path):
    from offlineDataManager.scripts.service.relay_sync.scope_progress import (
        completed_window_counts,
        earlier_turn,
    )
    with closing(s.Store(tmp_path)) as store:
        dates = ("20260106", "20260105", "20260104", "20260103", "20260102", "20260101")
        for code in ("A", "B", "C"):
            params = {"ts_code": code, "start_date": "20260106", "end_date": "20260106"}
            store.record(s.Job("us_income", "20260106", params, code), "ok")
        assert completed_window_counts(store.db, "us_income", dates) == (3, 0)
        assert earlier_turn(store.db, "us_income", dates, True)
        params = {"ts_code": "A", "start_date": "20260103", "end_date": "20260103"}
        store.record(s.Job("us_income", "20260103", params, "A"), "no_event")
        assert completed_window_counts(store.db, "us_income", dates) == (3, 1)
        assert not earlier_turn(store.db, "us_income", dates, True)
        assert earlier_turn(store.db, "us_income", dates, False)


def test_candidates_uses_earlier_window_after_three_recent_code_windows(tmp_path, monkeypatch):
    name = "us_income"
    clock = datetime(2026, 1, 15, 22, tzinfo=s.CST)
    codes = ("A", "B", "C")
    monkeypatch.setattr(s, "scopes", lambda *args: [(c, "20150101", "99991231") for c in codes])
    with closing(s.Store(tmp_path)) as store:
        for i, code in enumerate(codes):
            params = {"ts_code": code, "start_date": "20260115", "end_date": "20260115"}
            job = s.Job(name, "20260115", params, code)
            store.record(job, "ok")
            store.db.execute("UPDATE events SET checked_at=? WHERE api=? AND day=? AND variant=?",
                             (f"2026-01-15T21:0{i}:00+08:00", name, "20260115", code))
        req, = s.candidates(store.db, clock, [], clock.date(), {name: s.SPECS[name]})
    assert req.job.variant in codes
    assert req.job.day == "20260110"
    assert len(req.dates) > 1


def test_snapshot_success_is_eligible_after_six_hours(tmp_path):
    from contextlib import closing
    name = "us_basic"
    clock = datetime(2026, 1, 6, 22, tzinfo=s.CST)
    with closing(s.Store(tmp_path)) as store:
        job = s.Job(name, "20260106", {"classify": "EQ"}, "EQ")
        store.record(job, "ok")
        store.db.execute("UPDATE events SET checked_at=? WHERE api=? AND day=? AND variant=?",
                         ("2026-01-06T14:00:00+08:00", name, "20260106", "EQ"))
        jobs = s.candidates(store.db, clock, [], clock.date(), {name: s.SPECS[name]})
    assert any(req.job.variant == "EQ" for req in jobs)


def test_retryable_first_partition_is_kept_as_single_day_window():
    seen = {("us_income", "20260105", "A"): ("invalid", "2026-01-01T10:00:00+08:00")}
    batch = annual_batch(
        ("20260105", "20260104", "20260103"), 0,
        "20150101", "99991231", seen, "us_income", "A", 120,
    )
    assert batch == ("20260105",)


def test_new_scopes_keep_reference_order_and_include_expired_snapshots(tmp_path, monkeypatch):
    choices = [("Z", "20200101", "99991231"), ("A", "20150101", "20200101")]
    assert fair_scope_order("cb_rate", choices, {}) == choices
    monkeypatch.setattr(s, "scopes", lambda *args: choices[1:])
    clock = datetime(2026, 1, 6, 22, tzinfo=s.CST)
    with closing(s.Store(tmp_path)) as store:
        req, = s.candidates(store.db, clock, [], clock.date(), {"cb_rate": s.SPECS["cb_rate"]})
        assert req.job.variant == "A" and req.job.day == "20260106"


def test_nanhua_code_window_replaces_unscoped_rejection(tmp_path):
    from offlineDataManager.scripts.service.relay_sync.scope_sources import NANHUA

    assert "CU.NH" in NANHUA and len(set(NANHUA)) == 56
    clock = datetime(2026, 12, 26, 22, tzinfo=s.CST)
    api = "fut_index_daily"
    with closing(s.Store(tmp_path)) as store:
        store.record(s.Job(api, "20261226", {}), "invalid")
        req, = s.candidates(store.db, clock, [], clock.date(), {api: s.SPECS[api]})
    assert req.job.params == {"ts_code": req.job.variant, "start_date": "20260101", "end_date": "20261226"}

from contextlib import closing
from datetime import date, datetime, timedelta
import json
import sqlite3
from unittest.mock import Mock

import pytest

from offlineDataManager.scripts.service.relay_sync import history as h
from offlineDataManager.scripts.service.relay_sync.store import Job, Store, read
from scripts.install_relay_job import plist

CLOCK = datetime(2015, 1, 6, 12, tzinfo=h.CST)


@pytest.fixture
def store(tmp_path):
    with closing(sqlite3.connect(tmp_path / "db_cn_basic.db")) as db, db:
        db.execute("CREATE TABLE tbl_cn_tradecal(exchange,cal_date,is_open)")
        db.executemany("INSERT INTO tbl_cn_tradecal VALUES ('SSE',?,?)",
                       [(f"2015010{i}", int(i == 5)) for i in range(1, 6)])
    with closing(Store(tmp_path / "tushare_relay")) as s:
        with s.db:
            s.db.execute("INSERT INTO settings VALUES ('first_day','20150106')")
        yield s


def test_inventory_history_limits_and_install(store, tmp_path):
    apis = h.historical_apis()
    assert len(apis) == 97 and apis.isdisjoint(h.SNAP | h.AUCTION_APIS | set(h.SPECS))
    queue, stats = h.backlog(store.db, store.root, CLOCK)
    assert len(stats) == 104
    assert stats["stock_hsgt"] == {"unattempted": 4}
    assert stats["dc_index"] == {"unattempted": 3}
    assert stats["dividend"] == {"unattempted": 10}
    assert not stats["cn_cpi"] and not stats["cn_gdp"]
    assert stats["cn_schedule"] == {"unattempted": 1}
    assert not any(r.job.name in h.MEMBERS for r in queue)
    assert all("2015" <= r.job.day < "20150106" for r in queue)
    assert h.bounds(store.db) == date(2015, 1, 5)
    cfg = plist(tmp_path, tmp_path, history=True)
    assert cfg["Label"].endswith(".history") and cfg["StartInterval"] == 120
    assert cfg["ProgramArguments"][-1].endswith(".history")
    assert "ProcessType" not in cfg
    assert plist(tmp_path, tmp_path)["ProcessType"] == "Background"
    assert plist(tmp_path, tmp_path, supplement=True)["ProcessType"] == "Background"
    assert "StartCalendarInterval" not in cfg and "history.lock" in h.archive.LOCKS
    with pytest.raises(ValueError):
        plist(tmp_path, tmp_path, history=True, supplement=True)


def test_checkpoints_dont_replay_or_invent_gaps(store):
    key = Job("dc_index", "20150105", {}, "概念板块")
    store.save(key, ["test"], [["ok"]], 1)
    store.record(key, "deferred")
    store.record(Job("dc_index", "20150105", {}, "行业板块"), "no_event")
    store.record(Job("ts_index", "20150105", {}), "quarantine_duplicate")
    store.save(Job("dc_daily", "20150105", {}), ["a"], [[1]], 1)
    queue, stats = h.backlog(store.db, store.root, CLOCK,
                             names={"dc_index", "ts_index", "ts_member", "dc_member"})
    assert {r.job.id for r in queue} == {("dc_index", "20150105", "地域板块"), ("dc_member", "20150105", "")}
    assert stats["dc_index"] == {"published": 1, "no_event": 1, "unattempted": 1}
    assert stats["ts_index"] == {"quarantine_duplicate": 1}
    assert h.ready(("transient", (CLOCK - timedelta(hours=1)).isoformat()), CLOCK)
    assert not h.ready(("transient", CLOCK.isoformat()), CLOCK)
    assert not h.ready(("empty", CLOCK.isoformat()), CLOCK)


def test_historical_board_recheck_waits_then_runs_once(store):
    j = Job("ts_member", "20150105", {})
    store.save(Job("ts_index", j.day, {}), ["ts_code", "count"], [["A", 1000]], 1)
    store.isolate(j, ["ts_code"], [["A"]], 1, "count")
    at = datetime.fromisoformat(store.db.execute(
        "SELECT checked_at FROM events WHERE api='ts_member'").fetchone()[0])
    later = at + timedelta(minutes=31)
    assert not h.backlog(store.db, store.root, at, names={j.name})[0]
    queue, stats = h.backlog(store.db, store.root, later, names={j.name})
    assert stats[j.name] == {"quarantine_count": 1}
    assert len(queue) == 1 and queue[0].job.id == j.id
    assert h.still_needed(store.db, queue[0], clock=later)
    store.isolate(j, ["ts_code"], [["A"]], 1, "count")
    assert not h.still_needed(store.db, queue[0], clock=later)
    assert not h.backlog(store.db, store.root, later, names={j.name})[0]


def test_market_sessions_and_recheck(store):
    names = {"hk_daily", "us_daily", "hk_tradecal", "us_tradecal"}
    jobs, stats = h.backlog(store.db, store.root, CLOCK, names=names)
    assert {j.job.name for j in jobs} == h.CALENDARS
    assert stats["us_daily"] == {"await_calendar": 5}
    assert all(len(j.dates) == 5 for j in jobs)
    for api, trading in [("hk_tradecal", 2), ("us_tradecal", 3)]:
        for d in range(1, 6):
            day = f"2015010{d}"
            store.save(Job(api, day, {}), ["cal_date", "is_open"], [[day, int(d == trading)]], 1)
    assert not h.still_needed(store.db, jobs[0])
    jobs, stats = h.backlog(store.db, store.root, CLOCK, names=names)
    assert stats["us_daily"] == {"closed": 4, "unattempted": 1}
    assert [q.job.id for q in jobs] == [("hk_daily", "20150102", ""), ("us_daily", "20150103", "")]
    store.record(jobs[1].job, "no_event")
    assert not h.still_needed(store.db, jobs[1])


def test_hk_factor_window_uses_only_verified_missing_market_sessions(store):
    name = "hk_adjfactor"
    def plan(width=3, **changes):
        bound = dict(state="verified", floor="20150101")
        bound.update(changes)
        return h.backlog(store.db, store.root, CLOCK, names={name}, parallel=True,
                         batch_limit=width, bound=bound)[0][0]
    for day in ("20150101", "20150102", "20150103", "20150105"):
        store.save(Job("hk_tradecal", day, {}), ["cal_date", "is_open"], [[day, 1]], 1)
    assert plan().job.params == {"trade_date": "20150105"}  # unknown calendar day
    store.save(Job("hk_tradecal", "20150104", {}), ["cal_date", "is_open"], [["20150104", 0]], 1)
    assert plan(1).dates == ("20150105",)
    assert plan(state="awaiting_publication", candidate="20150105").dates == ("20150105",)
    assert plan().dates == ("20150105", "20150103")
    fields = ["trade_date", "ts_code", "cum_adjfactor", "close_price"]
    store.save(Job(name, "20150106", {}), fields, [["20150106", "A", 1, 3]], 1)
    req = plan()
    assert req.dates == ("20150105", "20150103", "20150102")
    assert req.job.params == {"start_date": "20150102", "end_date": "20150105"}
    assert plan(floor="20150103").dates == ("20150105", "20150103")
    store.record(Job(name, "20150103", {}), "empty")
    assert plan().dates == ("20150105",)


def test_hk_factor_pages_validate_entire_window_before_write(store):
    name = "hk_adjfactor"
    fields = ["trade_date", "ts_code", "cum_adjfactor", "close_price"]
    days = ("20150105", "20150102")
    req = h.Request(Job(name, days[0], dict(start_date=days[1], end_date=days[0])),
                    "trade_date", days, "market_pages")
    rows = [[day, str(i), 1, 3] for day in days for i in range(10)]
    guard = Mock(fast_history=True)
    for data, error in [(rows[:10], "incomplete_range"), (rows[:16], "incomplete_range"),
                        (rows + [[days[0], "0", 1, 4]], "duplicate_key"),
                        (rows + [["20150103", "0", 1, 4]], "scope_date")]:
        guard.fetch.return_value = fields, data, False
        with pytest.raises(h.RelayError, match=error):
            h.history_batch.publish_pages(store, guard, req, h.catalog()[name])
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
    guard.fetch.side_effect = [(fields, rows[:12], True), (fields, rows[12:], False)]
    assert h.history_batch.publish_pages(store, guard, req, h.catalog()[name]) == "ok"
    assert guard.fetch.call_args.args[1]["offset"] == 12
    assert guard.fetch.call_args.args[1]["limit"] == 6000
    assert store.db.execute("SELECT day,n FROM published ORDER BY day DESC").fetchall() == [
        (day, 10) for day in days]


def test_daily_calendar_must_be_complete(store):
    with closing(sqlite3.connect(store.root.parent / "db_cn_basic.db")) as db, db:
        db.execute("DELETE FROM tbl_cn_tradecal WHERE cal_date='20150101'")
    with pytest.raises(h.RelayError, match="calendar_gap"):
        h.backlog(store.db, store.root, CLOCK)


def test_pause_and_archive_fail_closed(store, tmp_path, monkeypatch):
    guard = h.HistoryGuard(Mock(), store.root, tmp_path, h.time.monotonic()+10, {})
    monkeypatch.setattr(h.Guard, "check", lambda self: None)
    with pytest.raises(h.RelayError, match="archive_offline"):
        guard.check()
    (tmp_path / "history.pause").touch()
    with pytest.raises(h.RelayError, match="deferred"):
        guard.fetch("hk_daily", {})
    guard.client.fetch.assert_not_called()


def test_market_validation_and_store(store):
    name = "us_daily"
    request = h.build_request(name, h.SPECS[name], ("20150102",))
    fake = Mock()
    fake.fetch.return_value = ["ts_code", "trade_date", "close"], [
        ["ABC", "20150102", 11], ["ABC", "20150102", 12]], False
    with pytest.raises(h.RelayError, match="duplicate"):
        h.execute(store, fake, request, h.catalog()[name])
    assert not store.published(request.job)
    fake.fetch.return_value = ["ts_code", "trade_date", "close"], [["ABC", "20150102", 11]], False
    assert h.execute(store, fake, request, h.catalog()[name]) == "ok"
    assert read(name, "20150102", root=store.root).close.to_list() == [11]
    assert not h.still_needed(store.db, request)


def test_per_api_rotation_and_client_guard(tmp_path):
    assert list(h.order({"hk_daily", "us_daily", "us_adjfactor"}, {"hk_daily": "1"})) == [
        "us_daily", "us_adjfactor", "hk_daily"]
    with closing(h.Client("https://example.invalid", "dummy", tmp_path, supplement=True)) as client:
        client.before_reserve = Mock(side_effect=h.RelayError("deferred"))
        with pytest.raises(h.RelayError, match="deferred"):
            client._reserve("hk_daily", 10)
        assert h.quota(tmp_path, CLOCK)["supplement_calls"] == 0

def test_archive_policy_does_not_fall_back(store):
    with closing(Store(store.root, require_archive=True)) as strict:
        for key in ("20150101", "202510", "2015Q1"):
            job = Job("example", key, {})
            with pytest.raises(h.RelayError, match="archive_offline"):
                strict.save(job, ["id"], [[1]], 1)
            assert not strict.published(job)
        assert not strict.db.execute("SELECT 1 FROM objects").fetchone()
        assert strict.save(Job("example", "20260101", {}), ["id"], [[2]], 1) == "ok"


def test_mixed_market_interleave_and_pause_in_wait(store, tmp_path, monkeypatch):
    names = {"hk_daily", "us_daily", "hk_tradecal", "us_tradecal", "ts_index",
             "dc_daily", "cn_gdp", "cn_cpi", "ts_member"}
    assert list(h.order(names, {}))[:6] == ["hk_daily", "us_daily", "ts_index", "dc_daily",
                                           "cn_gdp", "hk_tradecal"]
    assert list(h.order({"ts_member", "ts_index"}, {"ts_index": "yesterday"}))[0] == "ts_member"
    guard = h.HistoryGuard(Mock(), store.root, tmp_path, h.time.monotonic()+50, {})
    guard.check = Mock(side_effect=[None, h.RelayError("deferred")])
    guard.next_slot = h.time.monotonic() + 4
    monkeypatch.setattr(h, "is_running", lambda *a: True)
    monkeypatch.setattr(h.time, "sleep", Mock())
    with pytest.raises(h.RelayError, match="deferred"):
        guard.before_reserve()
    assert guard.check.call_count == 2

def test_monitor_and_denied_api_are_independent(store, tmp_path):
    from offlineDataManager.scripts.service.relay_sync.monitor import batch_progress
    h.save_json(tmp_path / "history.json", {"started": CLOCK.isoformat(), "state": "planning"})
    assert batch_progress(tmp_path, "history", CLOCK)["locked"] is False
    store.record(Job("anns_d", "20150105", {}), "permission")
    jobs, stats = h.backlog(store.db, store.root, datetime.now(h.CST), names={"anns_d", "dc_daily"})
    assert [r.job.name for r in jobs] == ["dc_daily"]
    assert stats["anns_d"]["permission"] == 1



def test_worker_resume_and_budget(store, tmp_path, monkeypatch):
    monkeypatch.setattr(h.HistoryGuard, "check", lambda self: None)
    monkeypatch.setattr(h, "historical_apis", lambda: {"anns_d"})
    monkeypatch.setattr(h, "OVERSEAS_SHARED", frozenset())
    monkeypatch.setattr(h, "quota", lambda *a: {"supplement_remaining": 3, "gates": []})
    client = Mock()
    client.fetch.return_value = ([], [], False)
    for day in ("20150105", "20150104"):
        report = dict(outcomes=h.Counter())
        assert h.run(store, client, tmp_path, report, limit=1) == "limited"
        assert report["last"] == ["anns_d", day, "", "no_event"]
        assert report["outcomes"] == {"no_event": 1}
    assert client.fetch.call_count == 2
    assert not store.db.execute("SELECT 1 FROM heads").fetchone()
    assert h.bounds(store.db) == date(2015, 1, 5)
    monkeypatch.setattr(h, "quota", lambda *a: {"supplement_remaining": 0, "gates": []})
    assert h.run(store, client, tmp_path, {}) == "budget"
    assert client.fetch.call_count == 2


def test_multi_page_history_can_finish_at_rotation_but_not_ignore_pause(store, tmp_path, monkeypatch):
    cold = tmp_path / "archive"
    cold.touch()
    monkeypatch.setattr(h.archive, "location", lambda _: cold)
    monkeypatch.setattr(h.time, "monotonic", lambda: 1000)
    monkeypatch.setattr(h.Guard, "check", lambda self: None)
    guard = h.HistoryGuard(Mock(), store.root, tmp_path, 1010, {"pages": 0})
    # The fixture's archive is on the test machine's temporary volume.
    # Test both sides of the cold-volume guard independently of host space.
    usage = Mock(free=18 * 1024**3 - 1)
    monkeypatch.setattr(h.shutil, "disk_usage", lambda _: usage)
    with pytest.raises(h.RelayError, match="low_disk"):
        guard.fetch("concept_detail", {})
    guard.client.fetch.assert_not_called()
    usage.free += 1
    guard.fetch("concept_detail", {})
    assert guard.until == 1010
    guard.fetch("concept_detail", {})
    assert guard.until == 2500
    monkeypatch.setattr(h.time, "monotonic", lambda: 1100)
    guard.fetch("concept_detail", {})
    assert guard.until == 2500
    (tmp_path / "history.pause").touch()
    guard.report["pages"] = 1
    with pytest.raises(h.RelayError, match="deferred"):
        guard.fetch("concept_detail", {})
    assert guard.until == 2500 and guard.client.fetch.call_count == 3


def test_second_page_never_revives_expired_history(store, tmp_path):
    guard = h.HistoryGuard(Mock(), store.root, tmp_path, 0, {"pages": 1})
    with pytest.raises(h.RelayError, match="deferred"):
        guard.fetch("concept_detail", {})
    assert guard.until == 0
    guard.client.fetch.assert_not_called()


@pytest.mark.parametrize("result", ["ok", "factor_conflict", "factor_coverage", "factor_schema"])
def test_us_factor_review_preserves_prior_values(store, result):
    day = "20150105"
    name = "us_adjfactor"
    factor = h.build_request(name, h.SPECS[name], (day,)).job
    daily = h.build_request("us_daily", h.SPECS["us_daily"], (day,)).job
    fields = ["ts_code", "trade_date", "cum_adjfactor"]
    store.save(daily, fields[:2], [["A", day], ["B", day]], 1)
    store.save(factor, fields, [["A", day, 1.0]], 1)
    at = datetime.fromisoformat(store.db.execute(
        "SELECT checked_at FROM published WHERE api=?", (name,)).fetchone()[0])
    assert not h.factor_review(store.db, at)
    clock = at + timedelta(minutes=31)
    jobs, stats = h.backlog(store.db, store.root, clock, names={name})
    req, = jobs
    assert req.kind == "factor_review" and stats[name]["published"] == 1
    assert h.still_needed(store.db, req, clock=clock)
    assert not h.backlog(store.db, store.root, clock, names={name}, disabled={name})[0]
    fake = Mock()
    rows = [["B", day, 1.5], ["A", day, 1.0]]
    if result == "factor_conflict":
        rows[1][-1] = 9.0
    if result == "factor_coverage":
        rows[0][0] = "C"
    if result == "factor_schema":
        rows = []
    fake.fetch.return_value = fields, rows, False
    if result == "ok":
        assert h.execute(store, fake, req, h.catalog()[name]) == "ok"
    else:
        with pytest.raises(h.RelayError, match=result):
            h.execute(store, fake, req, h.catalog()[name])
        store.record(factor, result)
    assert fake.fetch.call_args.args[1]["limit"] <= 1000
    assert not h.still_needed(store.db, req, clock=clock + timedelta(days=1))
    frame = read(name, day, root=store.root)
    assert frame.cum_adjfactor.to_list() == ([1.0, 1.5] if result == "ok" else [1.0])


@pytest.mark.parametrize("name", ["hk_tradecal", "us_tradecal"])
def test_ordered_calendar_packs_year_and_respects_checkpoint(store, monkeypatch, name):
    monkeypatch.setattr(h, "bounds", lambda _: date(2016, 12, 31))
    monkeypatch.setattr(h, "calendar", lambda *_: (set(), []))

    def first(width, fast=True):
        jobs, _ = h.backlog(store.db, store.root, CLOCK, names={name}, batch_limit=width,
                            parallel=fast, bound={"method": "range"})
        return jobs[0]

    assert len(first(366, False).dates) == 31
    assert len(first(7).dates) == 7
    req = first(366)
    assert len(req.dates) == 365
    assert req.job.params == {"start_date": "20150101", "end_date": "20151231"}
    store.save(Job(name, "20151001", {}), ["cal_date", "is_open"], [["20151001", 0]], 1)
    assert first(366).dates[-1] == "20151002"
    guard = Mock(fast_history=True)
    guard.fetch.return_value = ["cal_date", "is_open"], [[d, 0] for d in req.dates[1:]], False
    with pytest.raises(h.RelayError, match="calendar_gap"):
        h.execute(store, guard, req, h.catalog()[name])
    assert store.db.execute("SELECT count(*) FROM events").fetchone() == (1,)


def test_idle_wal_recovery_preserves_pinned_snapshot_and_committed_rows(store, tmp_path, monkeypatch):
    monkeypatch.setattr(h, "outside_daily", lambda _: True)
    wal = store.root / "catalog.sqlite3-wal"
    monkeypatch.setattr(h.shutil, "disk_usage", lambda _: Mock(free=h.MIN_DISK - int(wal.stat().st_size > 0)))
    with closing(sqlite3.connect(store.root / "catalog.sqlite3")) as reader:
        reader.execute("BEGIN")
        assert reader.execute("SELECT count(*) FROM events").fetchone() == (0,)
        store.record(Job("dc_index", "20150105", {}), "no_event")
        with pytest.raises(h.RelayError, match="low_disk"):
            h.recover_idle_wal(store.root, tmp_path)
        assert reader.execute("SELECT count(*) FROM events").fetchone() == (0,)
    h.recover_idle_wal(store.root, tmp_path)
    assert wal.stat().st_size == 0
    assert store.db.execute("SELECT state FROM events").fetchall() == [("no_event",)]
    assert h.bounds(store.db) == date(2015, 1, 5)


@pytest.mark.parametrize("reason", ["daily", "paused", "active", "space"])
def test_idle_wal_recovery_yields_before_opening_catalog(store, tmp_path, monkeypatch, reason):
    monkeypatch.setattr(h, "outside_daily", lambda _: reason != "daily")
    monkeypatch.setattr(h, "is_running", lambda _, lock: reason == "active" and lock == "worker.lock")
    monkeypatch.setattr(h.shutil, "disk_usage", lambda _: Mock(free=h.MIN_DISK - int(reason != "space")))
    if reason == "paused":
        (tmp_path / "history.pause").touch()
    monkeypatch.setattr(h.sqlite3, "connect", lambda *a, **kw: pytest.fail("unexpected open"))
    h.recover_idle_wal(store.root, tmp_path)


def test_deferred_startup_keeps_audit_timestamp_without_replaying_jobs(tmp_path):
    path = tmp_path / "history.json"
    stamp = CLOCK.isoformat()
    audits = {"coverage": {"daily": {"published": 7}}, "extended": {"hk_daily": {"errors": 1}}}
    h.save_json(path, dict(audits, coverage_at=stamp, at="later", lanes=[{"api": "hk_daily"}],
                           blocked={"hk_daily": "rate"}, active=["daily"], outcomes={"ok": 7}))
    for state in ("deferred", "low_disk", "deferred", "planning"):
        current = {"state": state, "at": "next", "active": None, "outcomes": {}}
        h.startup_checkpoint(path, current)
        assert json.loads(path.read_text()) == dict(current, coverage_as_of=stamp, **audits)
        assert "coverage" not in current and "extended" not in current
    fresh = dict(state="deferred", coverage={}, extended={"other": {"published": 1}})
    h.startup_checkpoint(path, fresh)
    assert json.loads(path.read_text()) == fresh


@pytest.mark.parametrize("prior", ["{", "null", '{"coverage": "broken", "at": "old"}'])
def test_deferred_startup_discards_invalid_previous_audits(tmp_path, prior):
    path = tmp_path / "history.json"
    path.write_text(prior)
    current = {"state": "deferred"}
    h.startup_checkpoint(path, current)
    assert json.loads(path.read_text()) == current

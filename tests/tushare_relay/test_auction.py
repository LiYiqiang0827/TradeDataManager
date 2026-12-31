import csv
from datetime import date, datetime
from unittest.mock import Mock
import pytest
from offlineDataManager.scripts.service.relay_sync import transport as tr
from offlineDataManager.scripts.service.relay_sync.auction import (
    FIRST,
    TICK,
    bar_queue,
    checked_days,
    outside_daily,
)
from offlineDataManager.scripts.service.relay_sync.auction_ticks import restore, run_ticks, schedule
from offlineDataManager.scripts.service.relay_sync.monitor import quota, markets
from offlineDataManager.scripts.service.relay_sync.plan import dated_jobs, catalog, default_names
from offlineDataManager.scripts.service.relay_sync.store import CST, Job, Store, fetch_partition, read
from scripts.install_relay_job import plist

CLOCK = datetime(2026, 12, 25, 21, 35, tzinfo=CST)
CODE = "000001.SZ"
DAY = "20261225"
COLS = "ts_code trade_time price volume amount ts_ms".split()
TJOB = next(dated_jobs(TICK, CLOCK.date(), [CODE]))


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path)
    yield s
    s.close()


def source(s, d=DAY, n=1):
    s.save(
        Job("stk_auction", d, {}),
        ["ts_code", "price", "vol", "amount"],
        [[f"{i+1:06d}.SZ", 10, 104, 1040] for i in range(n)],
        1,
    )


def snapshot(t, volume=1, amount=1000):
    at = CLOCK.replace(hour=9, minute=t)
    return [CODE, at.strftime("%Y-%m-%d %H:%M:%S"), 10, volume, amount, int(at.timestamp()) * 1000]


def put(s, rows):
    f = Mock()
    f.fetch.return_value = (COLS, rows, False)
    return fetch_partition(s, f, TJOB, catalog()[TICK])


def test_replay_and_revision(store):
    a, b = snapshot(15), snapshot(25)
    assert put(store, [a, a, b]) == "quarantine_reference"
    source(store)
    assert restore(store) == 1
    assert restore(store) == 0
    df = read(*TJOB.id, root=store.root)
    assert list(df.repeat_count) == [2, 1]
    assert put(store, [a, b, b]) == "ok"
    assert store.db.execute("select n from events where state='raw_tick'").fetchone() == (3,)
    assert put(store, [a, b, snapshot(25, 2)]) == "quarantine_conflict"
    assert put(store, [a, snapshot(25, 3)]) == "quarantine_terminal_volume"
    assert put(store, [a, snapshot(25, 1, 900)]) == "quarantine_terminal_volume"
    assert put(store, [a, b[:-1] + [0]]) == "quarantine_clock"
    assert list(read(*TJOB.id, root=store.root).repeat_count) == [1, 2]


def test_date_contract_and_install(tmp_path):
    day = date(2009, 1, 5)
    assert checked_days([["SSE", "20090105", 1]], day, day) == {"20090105"}
    with pytest.raises(tr.RelayError):
        checked_days([["SSE", "20090106", 1]], day, day)
    assert not outside_daily(CLOCK)
    assert outside_daily(CLOCK.replace(hour=22))
    assert set(FIRST) | {TICK} <= set(default_names(catalog()))
    for mode in ("bars", "ticks"):
        job = plist(tmp_path, tmp_path, auction=mode)
        assert job["RunAtLoad"] and job["StartInterval"] == 120
        assert job["ProgramArguments"][-1] == mode
        assert "StartCalendarInterval" not in job


def test_resume_and_market_coverage(store, tmp_path):
    source(store)
    jobs, counts = bar_queue(store, ["20090105", "20150105", "20250116", DAY], CLOCK)
    assert len(jobs) == 11 and counts["stk_auction"]["outstanding"] == 1
    assert jobs[0].day == DAY and all(j.day >= "20150101" for j in jobs)
    assert {j.name for j in jobs if j.optional} == {"stk_auction", "etf_auction"}
    assert ("stk_auction", DAY, "") not in [j.id for j in jobs]
    for _ in range(2):
        markets(store.db, tmp_path)
    with (tmp_path / "auction_markets.csv").open(encoding="utf-8-sig") as f:
        row = next(csv.DictReader(f))
        assert row["SZ"] == "1" and row["SH"] == "0"


def test_market_report_skips_unrelated_heads_and_uses_current_revision(store, tmp_path):
    source(store)
    markets(store.db, tmp_path)
    source(store, n=2)
    store.save(Job("stk_auction", DAY, {}, CODE), ["ts_code"], [[CODE]], 1)
    with store.db as db:
        db.executemany(
            "INSERT INTO events (api,day,variant,state) VALUES ('other', ?, ?, 'ok')",
            [(DAY, str(i)) for i in range(5000)],
        )
        db.execute("INSERT INTO heads SELECT api,day,variant,id FROM events WHERE api='other'")
    # A scan of all heads would exhaust this SQLite instruction budget.
    db.set_progress_handler(lambda: 1, 5000)
    try:
        markets(db, tmp_path)
    finally:
        db.set_progress_handler(None, 0)
    with (tmp_path / "auction_markets.csv").open(encoding="utf-8-sig") as f:
        row, = csv.DictReader(f)
        assert row["day"] == DAY and row["SZ"] == row["total"] == "2"


def test_ticks_share_slots_and_skip_published(store):
    dates = ["20261223", "20261224", DAY]
    for d in dates:
        source(store, d, 20)
    store.save(Job(TICK, dates[1], {}, CODE), COLS, [snapshot(15)], 1)
    stats = {}
    jobs = list(schedule(store, dates, CLOCK, stats))
    assert jobs[2].day == dates[1] and jobs[6].day == dates[0]
    assert len({j.id for j in jobs}) == len(jobs) == 20 + 19 + 3
    assert stats["latest_expected"] == 20 and stats["confirmed_days"] == 1
    assert all(j.optional for j in jobs)


def test_pools_preserve_rate_and_breaker(tmp_path, monkeypatch):
    t = [CLOCK.timestamp()]
    monkeypatch.setattr(tr, "time", lambda: t[0])
    monkeypatch.setattr(tr, "sleep", lambda s: t.__setitem__(0, t[0] + s))
    clients = [
        tr.Client("https://example.invalid", "dummy", tmp_path, rpm=1, daily_cap=1, auction=v)
        for v in (False, True)
    ]
    daily, auction = clients
    daily._reserve("daily", 10)
    with pytest.raises(tr.RelayError, match="budget"):
        daily._reserve("daily", 10)
    with pytest.raises(tr.RelayError, match="invalid"):
        auction.fetch("daily", {})
    auction._reserve(TICK, 5)
    assert t[0] == CLOCK.timestamp() + 60
    q = quota(tmp_path, CLOCK)
    assert q["regular_calls"] == q["auction_calls"] == 1
    assert q["remaining"] == 1499 and q["auction_remaining"] == tr.AUCTION_CAP - 1
    daily._record("daily", "rate", "120")
    with pytest.raises(tr.RelayError, match="rate"):
        tr.Client("https://example.invalid", "dummy", tmp_path, auction=True)._reserve(TICK, 5)
    for client in clients:
        client.close()


def test_tushare_calendar_cache_rolls_forward(tmp_path):
    from offlineDataManager.scripts.service.relay_sync.auction import sessions

    client = Mock()
    cols = ["exchange", "cal_date", "is_open"]
    rows = [["SSE", "2015010" + str(i), int(i >= 5)] for i in range(1, 7)]
    client.fetch.side_effect = [(cols, rows[:5], False), (cols, rows[5:], False)]
    for _ in range(2):
        assert sessions(tmp_path, date(2015, 1, 5), client) == ["20150105"]
    assert sessions(tmp_path, date(2015, 1, 6), client) == ["20150105", "20150106"]
    assert client.fetch.call_count == 2
    assert client.fetch.call_args.args[0] == "trade_cal"
    assert client.fetch.call_args.args[1]["start_date"] == "20150106"


def test_early_empty_does_not_publish_or_requeue(store):
    day = "20150105"
    jobs, counts = bar_queue(store, [day], CLOCK)
    assert len(jobs) == 4
    for job in jobs:
        if job.optional:
            store.record(job, "no_event")
    jobs, counts = bar_queue(store, [day], CLOCK)
    assert {j.name for j in jobs} == {"stk_auction_o", "stk_auction_c"}
    assert counts["stk_auction"]["early_empty"] == 1
    assert counts["etf_auction"]["early_published"] == 0


def test_adaptive_ramp_and_shared_cooldown(tmp_path, monkeypatch):
    t = [CLOCK.timestamp()]
    monkeypatch.setattr(tr, "time", lambda: t[0])
    monkeypatch.setattr(tr, "sleep", lambda s: t.__setitem__(0, t[0] + s))

    def client():
        return tr.Client("https://example.invalid", "dummy", tmp_path, rpm=tr.AUCTION_RPM, auction=True)

    def rate():
        return quota(tmp_path, CLOCK)["auction_pace"][TICK]["rpm"]

    def good(c):
        c._reserve(TICK, tr.TICK_MAX)
        c._record(TICK, None, "")

    c = client()
    for _ in range(15):
        good(c)
    assert t[0] == CLOCK.timestamp() + 28 and rate() == 30
    good(c)
    assert rate() == 45
    for _ in range(24):
        good(c)
    assert rate() == 60 and t[0] >= CLOCK.timestamp() + 60
    c._record(TICK, "rate", "120")
    c.close()
    c = client()
    assert rate() == 30
    t[0] += 119
    with pytest.raises(tr.RelayError, match="rate"):
        c._reserve("stk_auction", 10)
    t[0] += 1
    for _ in range(20):
        good(c)
    assert rate() == 30
    t[0] += 1800
    good(c)
    assert rate() == 45
    c._record(TICK, "transient", "")
    assert rate() == 22
    c.close()


def test_auction_override_is_scoped(tmp_path, monkeypatch):
    from offlineDataManager.scripts.service.relay_sync.auction import Guard

    raw = Mock()
    g = Guard(raw, tmp_path, tmp_path, 0)
    monkeypatch.setattr(g, "check", lambda: None)
    g.fetch(TICK, {}, rpm=5)
    raw.fetch.assert_called_with(TICK, {}, rpm=60)
    g.fetch("etf_auction", {}, rpm=10)
    raw.fetch.assert_called_with("etf_auction", {}, rpm=10)
    assert catalog()[TICK]["rpm"] == 5


def test_one_time_history_survives_new_session_and_restarts(store):
    from offlineDataManager.scripts.service.relay_sync.auction import history_end
    from offlineDataManager.scripts.service.relay_sync.auction_ticks import pending
    from offlineDataManager.scripts.service.relay_sync.__main__ import due
    from datetime import timedelta

    source(store)
    assert history_end(store, [DAY]) == DAY
    later = "20261228"
    assert history_end(store, [DAY, later]) == DAY
    store.record(TJOB, "no_event")
    future = datetime.now(CST) + timedelta(days=10)
    for _ in range(2):
        assert not list(pending(store, [DAY], False, future))
    # A changed symbol list adds the missing code only.
    source(store, DAY, 2)
    assert [j.variant for j in pending(store, [DAY], False, future)] == ["000002.SZ"]
    source(store, later)
    assert [j.day for j in pending(store, [later], False, future)] == [later]
    previous = Job("stk_auction", DAY, {"trade_date": DAY})
    store.record(previous, "transient")
    assert not list(due(store, [previous], future))
    assert list(due(store, [previous], future, force=True)) == [previous]


def test_daily_catchup_only_schedules_unpublished_days(store):
    later = "20261228"
    for name in FIRST:
        store.save(Job(name, DAY, {}), ["ts_code"], [[CODE]], 1)
    jobs, _ = bar_queue(store, [DAY, later], CLOCK)
    assert len(jobs) == 4 and all(j.day == later for j in jobs)
    for job in jobs:
        store.save(job, ["ts_code"], [[CODE]], 1)
    assert not bar_queue(store, [DAY, later], CLOCK)[0]


def test_relay_range_reports_available_no_event_and_failed_partitions(store):
    from coreClient.tushare_relay import get_relay_range

    old, new = "20251231", "20260102"
    store.save(Job("stk_auction", old, {"trade_date": old}),
               ["trade_date", "ts_code", "price"], [[old, CODE, 10.0]], 1)
    store.record(Job("stk_auction", "20260101", {"trade_date": "20260101"}), "no_event")
    frame = get_relay_range("stk_auction", old, new, root=store.root)
    assert frame.trade_date.tolist() == [old]
    assert frame.attrs["available_days"] == [old]
    assert frame.attrs["no_event_days"] == ["20260101"]
    assert frame.attrs["failed_days"] == {}

    store.save(Job("stk_auction", new, {"trade_date": new}),
               ["trade_date", "ts_code", "price"], [[new, CODE, 11.0]], 1)
    successful_at = store.db.execute(
        "SELECT checked_at FROM events WHERE api='stk_auction' AND day=? AND state='ok' ORDER BY id DESC LIMIT 1",
        (new,),
    ).fetchone()[0]
    store.record(Job("stk_auction", new, {"trade_date": new}), "transient")
    frame = get_relay_range("stk_auction", old, new, root=store.root)
    assert frame.trade_date.tolist() == [old, new]
    assert frame.attrs["failed_days"] == {new: "transient"}
    before_retry = get_relay_range("stk_auction", old, new, as_of=successful_at, root=store.root)
    assert before_retry.trade_date.tolist() == [old, new]
    assert before_retry.attrs["failed_days"] == {}


@pytest.mark.parametrize("elapsed,prior_calls,wait", [
    (0, 129, 0), (0, 130, 59), (2100, 130, 59), (86399, 130, 59),
    (86400, 130, 0), (86400, 135, 59), (172800, 135, 0),
])
def test_shared_recovery_holds_a_day_across_pools(tmp_path, monkeypatch, elapsed, prior_calls, wait):
    t = [CLOCK.timestamp()]
    monkeypatch.setattr(tr, "time", lambda: t[0])
    monkeypatch.setattr(tr, "sleep", lambda seconds: t.__setitem__(0, t[0] + seconds))
    c = tr.Client("https://example.invalid", "dummy", tmp_path, rpm=tr.AUCTION_RPM, auction=True)
    try:
        c._record(TICK, "rate", "120")
        t[0] += 120 + elapsed
        with c._transaction() as db:
            db.executemany("INSERT INTO calls(at,api,pool) VALUES (?,?,?)",
                           [(t[0] - 1, "stk_mins", "minute")] * prior_calls)
        start = t[0]
        c._reserve("stk_auction", 10)
        assert t[0] == start + wait
    finally:
        c.close()


def test_busy_minutes_space_only_background_ticks(tmp_path, monkeypatch):
    clock = [CLOCK.timestamp()]
    monkeypatch.setattr(tr, "time", lambda: clock[0])
    monkeypatch.setattr(tr, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))
    client = tr.Client("https://example.invalid", "dummy", tmp_path, rpm=tr.AUCTION_RPM, auction=True)
    try:
        client._record(TICK, "rate", "60")
        clock[0] += 61
        with client._transaction() as db:
            db.executemany("INSERT INTO calls(at,api,pool) VALUES (?,?,?)",
                           [(clock[0] - 1, "stk_mins", "minute")] * 110)
        start = clock[0]
        client._reserve(TICK, tr.TICK_MAX)
        client._reserve("stk_auction_o", 10)
        assert clock[0] == start
        client._reserve(TICK, tr.TICK_MAX)
        assert clock[0] == start + 5
        clock[0] += 10
        client._reserve(TICK, tr.TICK_MAX)
        client._reserve(TICK, tr.TICK_MAX)
        assert clock[0] == start + 17  # no recent minute requests
    finally:
        client.close()


def test_retry_only_days_do_not_starve_fresh_auction_history(store):
    from datetime import timedelta

    dates = ["20261223", "20261224", DAY]
    for d in dates:
        source(store, d, 12)
    for d in dates[1:]:
        for i in range(12):
            store.record(Job(TICK, d, {}, f"{i+1:06d}.SZ"), "quarantine_terminal_price")
    store.save(Job(TICK, dates[1], {}, CODE), COLS, [snapshot(15)], 1)
    store.save(Job(TICK, dates[0], {}, CODE), COLS, [snapshot(15)], 1)
    jobs = list(schedule(store, dates, datetime.now(CST) + timedelta(days=1), {}))
    assert [j.day for j in jobs[:5]] == [dates[0]] * 4 + [DAY]
    assert len({j.id for j in jobs}) == len(jobs) == 12 + 11 + 11


def test_fresh_codes_and_cooldown_on_same_date(store):
    source(store, DAY, 3)
    store.record(TJOB, "quarantine_session")
    jobs = list(schedule(store, [DAY], datetime.now(CST), {}))
    assert [j.variant for j in jobs] == ["000002.SZ", "000003.SZ"]


def test_rejected_auction_day_yields_temporarily_to_older_dates(store):
    from datetime import timedelta

    dates = ["20261224", DAY]
    source(store, dates[0])
    source(store, DAY, 6)
    for i in range(1, 6):
        store.record(Job(TICK, DAY, {}, f"{i:06d}.SZ"), "invalid")
    now = datetime.now(CST)
    jobs = list(schedule(store, dates, now, {}, recent_only=True))
    assert [job.day for job in jobs] == [dates[0]]
    jobs = list(schedule(store, dates, now + timedelta(minutes=31), {}, recent_only=True))
    assert [(job.day, job.variant) for job in jobs] == [(DAY, "000006.SZ"), (dates[0], CODE)]


@pytest.mark.parametrize("conflicts", [True, False])
def test_recent_market_continues_after_isolated_ticks_only(store, conflicts):
    from collections import Counter

    source(store, n=6)
    client = Mock()
    def fetch(name, params, **kwargs):
        code = params["ts_code"]
        if not conflicts:
            raise tr.RelayError("invalid")
        rows = [snapshot(15), snapshot(25)]
        if code != "000006.SZ":
            rows.append(snapshot(25, 2))
        return COLS, [[code, *row[1:]] for row in rows], False

    client.fetch.side_effect = fetch
    report = dict(recent=True, outcomes=Counter())
    state = run_ticks(store, [DAY], client, catalog(), report, lambda: None)
    assert state == ("idle" if conflicts else "gaps")
    assert report["outcomes"] == ({"quarantine_conflict": 5, "ok": 1} if conflicts else {"invalid": 5})
    assert report["coverage"]["published"] == int(conflicts)
    assert store.db.execute("SELECT count(*) FROM heads WHERE api=?", (TICK,)).fetchone()[0] == int(conflicts)


def test_single_snapshot_feed_yields_to_older_dates_without_exhausting_retries(store):
    from collections import Counter
    from datetime import timedelta

    previous = "20261224"
    source(store, previous)
    source(store, DAY, 8)
    client = Mock()

    def fetch(name, params, **kwargs):
        code = params["ts_code"]
        if params["start_date"].startswith("2026-12-25"):
            row = [code, *snapshot(25)[1:]]
            return COLS, [row] * 20, False
        return COLS, [], False

    client.fetch.side_effect = fetch
    report = dict(recent=True, outcomes=Counter())
    assert run_ticks(store, [previous, DAY], client, catalog(), report, lambda: None) == "idle"
    assert report["outcomes"] == {"quarantine_duplicate": 5, "no_event": 1}
    assert restore(store) == 0
    assert store.db.execute("SELECT count(*) FROM events WHERE api=? AND day=?", (TICK, DAY)).fetchone() == (5,)
    now = datetime.now(CST)
    assert not list(schedule(store, [DAY], now, {}, recent_only=True))
    jobs = list(schedule(store, [DAY], now + timedelta(minutes=31), {}, recent_only=True))
    assert [j.variant for j in jobs] == ["000006.SZ", "000007.SZ", "000008.SZ"]


def test_recent_market_finishes_newest_day_before_older_samples(store):
    dates = ["20261223", "20261224", DAY]
    for day in dates:
        source(store, day, 3)
    store.save(TJOB, COLS, [snapshot(15)], 1)
    jobs = list(schedule(store, dates, CLOCK, {}, recent_only=True))
    assert [job.day for job in jobs] == [DAY] * 2 + [dates[1]] * 3 + [dates[0]] * 3
    assert TJOB.id not in [job.id for job in jobs]
    bars, _ = bar_queue(store, dates, CLOCK, recent=True)
    assert [job.day for job in bars if job.name == "etf_auction"] == dates[::-1]


def test_recent_market_reserves_capacity_only_while_both_queues_are_active(tmp_path, monkeypatch):
    clock = [CLOCK.timestamp()]
    monkeypatch.setattr(tr, "time", lambda: clock[0])
    monkeypatch.setattr(tr, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay))
    (tmp_path / "recent_market").touch()
    client = tr.Client("https://example.invalid", "dummy", tmp_path, rpm=120, daily_cap=1000,
                       supplement=True, fast_history=True)
    try:
        start = clock[0]
        with client._transaction() as db:
            db.executemany("INSERT INTO calls(at,api,pool) VALUES (?,?,?)",
                           [(start - 5, "stk_mins", "minute"), (start - 5, TICK, "auction")]
                           + [(start - 1, "daily", "supplement")] * 30)
        client._reserve("daily", 120)
        assert clock[0] == start + 55
    finally:
        client.close()


def test_finished_minute_pass_releases_only_its_reservation(tmp_path, monkeypatch):
    import fcntl

    clock = [CLOCK.timestamp()]
    monkeypatch.setattr(tr, "time", lambda: clock[0])
    monkeypatch.setattr(tr, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay))
    (tmp_path / "recent_market").touch()
    client = tr.Client("https://example.invalid", "dummy", tmp_path, rpm=120, daily_cap=1000,
                       supplement=True, fast_history=True)
    try:
        start = clock[0]
        with (tmp_path / "minutes.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with client._transaction() as db:
                db.executemany("INSERT INTO calls(at,api,pool) VALUES (?,?,?)",
                               [(start - 5, "stk_mins", "minute"), (start - 5, TICK, "auction")]
                               + [(start - 1, "daily", "supplement")] * 29)
            client._reserve("daily", 120)
            assert clock[0] == start + 1
        client._reserve("fund_nav", 120)
        assert clock[0] == start + 2
        with client._transaction() as db:
            assert db.execute("SELECT count(*) FROM calls WHERE pool='minute'").fetchone()[0] == 1
    finally:
        client.close()


def test_waiting_tick_worker_gets_capacity_before_its_first_request(tmp_path, monkeypatch):
    import fcntl

    clock = [CLOCK.timestamp()]
    monkeypatch.setattr(tr, "time", lambda: clock[0])
    monkeypatch.setattr(tr, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay))
    (tmp_path / "recent_market").touch()
    client = tr.Client("https://example.invalid", "dummy", tmp_path, rpm=120, daily_cap=1000,
                       supplement=True, fast_history=True)
    try:
        with (tmp_path / "auction_ticks.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            start = clock[0]
            for api in ("daily", "fund_daily", "index_daily"):
                client._reserve(api, 120)
            assert clock[0] == start + 2
        client._reserve("fund_nav", 120)
        assert clock[0] == start + 2.5
    finally:
        client.close()


def test_opening_bar_confirms_exact_price_for_rounded_summary(store):
    store.save(Job("stk_auction", DAY, {}), ["ts_code", "price", "vol", "amount"],
               [[CODE, 7.40002, 17709, 131047]], 1)
    rows = [snapshot(15), snapshot(25, 177, 131000)]
    for row in rows:
        row[2] = 7.4
    assert put(store, rows) == "quarantine_terminal_price"
    cols = "ts_code trade_date open close high low vwap vol amount".split()
    bar = [CODE, DAY, 7.4, 7.4, 7.4, 7.4, 7.4, 17709, 131047]
    store.save(Job("stk_auction_o", DAY, {}), cols, [bar], 1)
    assert restore(store) == 1
    assert read(*TJOB.id, root=store.root).price.tolist() == [7.4, 7.4]
    rows[-1][2] = 7.41
    assert put(store, rows) == "quarantine_terminal_price"
    assert restore(store) == 0


def test_four_decimal_summary_requires_matching_cash_and_opening_bar(store):
    cols = "ts_code trade_date open close high low vwap vol amount".split()
    bar = [CODE, DAY, 15.99, 15.99, 15.99, 15.99, 15.99, 5543, 88633]
    store.save(Job("stk_auction_o", DAY, {}), cols, [bar], 1)
    store.save(Job("stk_auction", DAY, {}), ["ts_code", "price", "vol", "amount"],
               [[CODE, 15.9901, 5543, 88633]], 1)
    rows = [snapshot(15), snapshot(25, 55, 88600)]
    for row in rows:
        row[2] = 15.99
    assert put(store, rows) == "ok"
    rows[-1][2] = 16.00
    assert put(store, rows) == "quarantine_terminal_price"

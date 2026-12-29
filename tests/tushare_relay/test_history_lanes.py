from contextlib import closing
from datetime import date, datetime
import json
from threading import Barrier
from unittest.mock import Mock

import pytest

from offlineDataManager.scripts.service.relay_sync import (
    history as h, history_lanes as lanes, transport as tr,
)


def test_parallel_claims_reports_and_serial_publication(tmp_path, monkeypatch):
    root = tmp_path / "relay"
    with closing(h.Store(root)):
        pass
    monkeypatch.setattr(lanes, "credentials", lambda p: "http://example.invalid/" if p.suffix == ".url" else "test")
    expected = ("bak_basic stk_premarket st margin cyq_perf bak_daily suspend stk_factor "
                "cyq_chips income_vip cashflow_vip balancesheet_vip "
                "forecast_vip cashflow fina_audit daily_info express fina_mainbz income fina_indicator").split()
    monkeypatch.setattr(h.ordered_history, "GROUPS", (("A", "bak_basic weekly stk_premarket st"),
                                                    ("B", " ".join([*expected[3:], "fund_nav"]))))
    assert lanes.LANES == len(expected)
    barrier = Barrier(len(expected), timeout=5)
    live, claimed = [], []

    def run(store, client, control, report, *, targets, **kwargs):
        category, name = next(targets)
        claimed.append(name)
        assert client.history_dispatch is report.coordinator.dispatch
        with lanes.worker_budget(report, 256):
            report.update(state="running", category=category, api=name, workers=report.capacity)
            lanes.checkpoint(control/"history.json", report)
            barrier.wait()
            if report["slot"] == 1:
                live.append(json.loads((control/"history.json").read_text()))
            barrier.wait()
        job = h.supplement.Job(name, "20261204", {})
        store.save(job, ["x"], [[name]], 1)
        report["outcomes"]["ok"] += 1
        claimed.extend(n for _, n in targets)
        return "review"

    assert lanes.run_parallel(root, tmp_path, run, 24) == 0
    assert sorted(claimed) == sorted([*expected, "fund_nav"])
    assert {x["api"] for x in live[0]["lanes"]} == set(expected)
    assert live[0]["parallel"] == 20
    assert sorted(x["workers"] for x in live[0]["lanes"]) == [1]*19 + [5]
    assert live[0]["state"] == "running" and live[0]["workers"] == 24
    final = json.loads((tmp_path/"history.json").read_text())
    assert final["workers"] == 0 and final["outcomes"] == {"ok":20}
    with closing(h.Store(root)) as store:
        assert store.db.execute("SELECT count(*) FROM published").fetchone()[0] == 20


@pytest.mark.parametrize("fast, shared, limit, minutes", [
    (True, True, None, 50),
    (False, True, None, 25),
    (True, False, None, 25),
    (True, True, 1, 25),
])
def test_parallel_pass_deadline_and_pause(tmp_path, monkeypatch, fast, shared, limit, minutes):
    from types import SimpleNamespace

    # Stop at the first guard. Neither a longer pass nor a short manual
    # invocation may skip a pause to start planning or reserve any quota.
    monkeypatch.setattr(h, "time", SimpleNamespace(monotonic=lambda: 100.0))
    monkeypatch.setattr(h.Guard, "check", lambda self: None)
    (tmp_path / "history.pause").touch()
    client = SimpleNamespace(fast_history=fast)
    with pytest.raises(h.RelayError, match="deferred"):
        h.run(SimpleNamespace(root=tmp_path), client, tmp_path, {}, limit=limit,
              ordered=True, targets=iter(()) if shared else None)
    assert client.before_reserve.__self__.until == 100 + minutes * 60
    with pytest.raises(h.RelayError, match="deferred"):
        client.before_reserve()


@pytest.mark.parametrize("elapsed,minutes", [(179.9, 50), (180, 100), (900, 100)])
def test_expensive_preflight_extends_parallel_pass_but_preserves_guards(
        tmp_path, monkeypatch, elapsed, minutes):
    from types import SimpleNamespace

    coord = lanes.Coordinator(tmp_path, 24, preflight_seconds=elapsed)
    lane = coord.reports[0]
    snapshot = coord.update(lane)
    assert snapshot["pass_minutes"] == minutes
    assert snapshot["preflight_seconds"] == elapsed
    monkeypatch.setattr(h, "time", SimpleNamespace(monotonic=lambda: 100.0))
    monkeypatch.setattr(h.Guard, "check", lambda self: None)
    (tmp_path / "history.pause").touch()
    for limit, expected in ((None, minutes), (1, 25)):
        client = SimpleNamespace(fast_history=True)
        with pytest.raises(h.RelayError, match="deferred"):
            h.run(SimpleNamespace(root=tmp_path), client, tmp_path, lane, limit=limit,
                  ordered=True, targets=coord.targets)
        assert client.before_reserve.__self__.until == 100 + expected * 60
        with pytest.raises(h.RelayError, match="deferred"):
            client.before_reserve()


def test_local_bars_never_request_or_consume_quota(tmp_path, monkeypatch):
    sources = {name for _,name in h.ordered_history.Targets()}
    assert len(sources) == 240 and not (sources & tr.LOCAL_BARS)
    assert not (tr.LOCAL_BARS & set(h.default_names(h.catalog())))
    assert {"fut_inv_weekly", "fut_weekly_detail", "cn_cpi", "fut_daily"} <= sources
    clock = datetime(2026, 12, 4, 22, tzinfo=h.CST)
    day = date(2026, 12, 4)
    monkeypatch.setattr(h.replay, "calendar", lambda *a: ({"20261204"}, []))
    with closing(h.Store(tmp_path)) as store:
        jobs, _ = h.replay.candidates(store.db, tmp_path, clock, names=tr.LOCAL_BARS)
        assert not jobs
        assert not h.supplement.candidates(store.db, clock, ["20261204"], day,
            specs={"fut_weekly_monthly":h.SPECS["fut_weekly_monthly"]})
    with closing(tr.Client("http://example.invalid", "test", tmp_path)) as client:
        monkeypatch.setattr(client, "_reserve", Mock())
        for api in tr.LOCAL_BARS:
            with pytest.raises(tr.RelayError, match="local_aggregation"):
                client.fetch(api, {})
        client._reserve.assert_not_called()

def test_worker_slots_return_on_failure(tmp_path):
    coord = lanes.Coordinator(tmp_path, lanes.LANES + 8)
    first, second, third = coord.reports[:3]
    with pytest.raises(tr.RelayError), lanes.worker_budget(first, 100), lanes.worker_budget(second, 2):
        assert (first.capacity, second.capacity, coord.spare) == (5, 2, 3)
        with lanes.worker_budget(third, 40):
            assert coord.spare == 0 and third.capacity == 4
            raise tr.RelayError("deferred")
    assert coord.spare == 8 and all(r.capacity == 1 for r in coord.reports)


def test_shared_dispatch_across_connections_and_guard_cleanup(tmp_path):
    queue = lanes.ReservationQueue()
    with closing(tr.Client("http://example.invalid", "test", tmp_path, supplement=True,
                           fast_history=True, rpm=120, daily_cap=1000)) as client:
        client.history_dispatch = queue
        with closing(client.history_worker()) as worker:
            assert worker.history_dispatch is queue
            worker.before_reserve = Mock(side_effect=tr.RelayError("deferred"))
            with pytest.raises(tr.RelayError, match="deferred"):
                worker._reserve("st",120)
            assert not queue._waiting
            worker.before_reserve = None
            worker._reserve("st",120)
            client._reserve("bak_basic",120)
            with client._transaction() as db:
                stamps = db.execute("SELECT at FROM calls ORDER BY at").fetchall()
            assert len(stamps) == 2 and stamps[1][0] - stamps[0][0] >= .5


@pytest.mark.parametrize("probe", [True,False])
def test_transient_does_not_retire_parallel_lane(tmp_path, monkeypatch, probe):
    from collections import Counter
    from types import SimpleNamespace
    monkeypatch.setattr(h.HistoryGuard, "check", lambda _: None)
    monkeypatch.setattr(h, "quota", lambda *a: dict(supplement_remaining=100, gates=[]))
    monkeypatch.setattr(h, "is_running", lambda *a: False)
    attempts = []
    def planned(self, store, clock, denied, report, **kwargs):
        name = "bak_basic" if "st" in denied else "st"
        attempts.append(name)
        self.current = ("A",name)
        report.setdefault("blocked", {})
        if name == "st" and probe:
            raise h.RelayError("transient")
        if name == "bak_basic":
            assert "st" in denied
        return [SimpleNamespace(job=SimpleNamespace(name=name), kind="main")]
    def execute(store, client, guard, jobs, meta, needed, report):
        kind = "transient" if jobs[0].job.name == "st" else "ok"
        report["outcomes"][kind] += 1
        return kind if kind != "ok" else None
    monkeypatch.setattr(h.ordered_history.Queue, "next", planned)
    monkeypatch.setattr(h.history_pool, "run", execute)
    with closing(h.Store(tmp_path)) as store:
        store.db.execute("INSERT INTO settings VALUES ('first_day', '20150106')")
        report = dict(outcomes=Counter())
        failures = 1 if probe else 2
        assert h.run(store, SimpleNamespace(fast_history=True), tmp_path, report, limit=failures+1,
                     ordered=True, targets=iter(())) == "limited"
        assert attempts == ["st"] * failures + ["bak_basic"]
        assert report["outcomes"] == {"ok":1, "transient":failures}

def test_slow_feed_yields_while_waiting_for_its_next_slot(tmp_path, monkeypatch):
    from contextlib import contextmanager
    # Simulate quota time without waiting twelve real seconds.
    clock = [1737025200.]
    monkeypatch.setattr(tr, "time", lambda: clock[0])

    class Dispatch:
        inside = False

        @contextmanager
        def turn(self):
            assert not self.inside
            self.inside = True
            try:
                yield
            finally:
                self.inside = False

        def reserved(self, rpm):
            assert self.inside and rpm == 120

    with closing(tr.Client("http://example.invalid", "test", tmp_path, supplement=True,
                           fast_history=True, rpm=120, daily_cap=1000)) as client:
        client.history_dispatch = Dispatch()
        client._reserve("suspend_d", 5)
        def sleep(seconds):
            assert not client.history_dispatch.inside and seconds <= 1
            clock[0] += seconds
            if clock[0] == 1737025201.:
                client._reserve("st", 120)
        monkeypatch.setattr(tr, "sleep", sleep)
        client._reserve("suspend_d", 5)
        with client._transaction() as db:
            assert db.execute("SELECT api,at FROM calls ORDER BY at").fetchall() == [
                ("suspend_d",1737025200.), ("st",1737025201.), ("suspend_d",1737025212.)]


@pytest.mark.parametrize(("kind", "delay", "expected"),
                         [("transient", 1, "review"), ("transient", 60, "transient"), ("rate", 1, "rate")])
def test_short_error_gate_waits_without_releasing_the_lane(tmp_path, monkeypatch, kind, delay, expected):
    from collections import Counter
    from types import SimpleNamespace
    monkeypatch.setattr(h.HistoryGuard, "check", lambda _: None)
    monkeypatch.setattr(h, "quota", lambda control, now: dict(
        supplement_remaining=10, gates=[("", kind, now.timestamp() + delay)]))
    monkeypatch.setattr(h, "is_running", lambda *a: False)
    sleep = Mock()
    monkeypatch.setattr(h.time, "sleep", sleep)
    with closing(h.Store(tmp_path)) as store:
        store.db.execute("INSERT INTO settings VALUES ('first_day', '20150106')")
        result = h.run(store, SimpleNamespace(fast_history=True), tmp_path, dict(outcomes=Counter()),
                       ordered=True, targets=iter(()))
        assert result == expected
        if expected == "review":
            sleep.assert_called_once_with(1)
        else:
            sleep.assert_not_called()

@pytest.mark.parametrize("code,kind,seconds", [(429, "rate", 60), (503, "transient", 2)])
def test_parallel_page_waits_rechecks_and_reuses_offset(tmp_path, monkeypatch, code, kind, seconds):
    from contextlib import nullcontext
    start = 1798513200.
    clock = [start]
    monkeypatch.setattr(tr, "time", lambda: clock[0])
    monkeypatch.setattr(tr, "sleep", lambda t: clock.__setitem__(0, clock[0] + t))
    with closing(tr.Client("http://example.invalid", "test", tmp_path, supplement=True,
                           fast_history=True, rpm=120, daily_cap=1000)) as client:
        client.history_dispatch = Mock()
        client.history_dispatch.turn.side_effect = nullcontext
        client.before_reserve = Mock()
        ok = Mock(status_code=200, headers={})
        ok.json.return_value = {"code": 0, "data": {"fields": ["x"], "items": [[1]]}}
        post = Mock(side_effect=[Mock(status_code=code, headers={}), ok])
        monkeypatch.setattr(client._session, "post", post)
        assert client.fetch("hk_adjfactor", {"offset": 4700, "limit": 6000})[1] == [[1]]
        assert [c.kwargs["json"]["params"]["offset"] for c in post.call_args_list] == [4700, 4700]
        with client._transaction() as db:
            assert db.execute("SELECT at FROM calls ORDER BY at").fetchall() == [(start,), (start + seconds,)]
            assert db.execute("SELECT off,n FROM history_pages").fetchall() == [(4700, 1)]
            assert db.execute("SELECT last_error FROM auction_pace").fetchone() == (kind,)
        client.history_dispatch.reserved.assert_called_with(90 if code == 429 else 120)
        assert client.before_reserve.call_count >= seconds


@pytest.mark.parametrize("kind,delay", [("budget", 20), ("permission", 20), ("rate", 90)])
def test_parallel_gate_still_rejects_other_limits(tmp_path, monkeypatch, kind, delay):
    with closing(tr.Client("http://example.invalid", "test", tmp_path, supplement=True,
                           fast_history=True)) as client:
        client.history_dispatch = lanes.ReservationQueue()
        with client._transaction() as db:
            db.execute("INSERT INTO gates VALUES(?,?,?,0)",
                       ("st" if kind == "permission" else "", kind, tr.time() + delay))
        monkeypatch.setattr(tr, "sleep", Mock(side_effect=AssertionError))
        with pytest.raises(tr.RelayError, match=kind):
            client._reserve("st", 10)
        with client._transaction() as db:
            assert not db.execute("SELECT 1 FROM calls").fetchone()


def test_parallel_three_failures_yield_to_pause_during_cooldown(tmp_path, monkeypatch):
    with closing(tr.Client("http://example.invalid", "test", tmp_path, supplement=True,
                           fast_history=True)) as client:
        client.history_dispatch = lanes.ReservationQueue()
        for _ in range(3):
            client._record("st", "transient", "")
        def pause(seconds):
            assert seconds <= 1 and not client.history_dispatch._waiting
            with client._transaction() as db:
                assert not db.execute("SELECT 1 FROM calls").fetchone()
            client.before_reserve = Mock(side_effect=tr.RelayError("deferred"))
        monkeypatch.setattr(tr, "sleep", pause)
        with pytest.raises(tr.RelayError, match="deferred"):
            client._reserve("st", 10)


def test_planner_waits_for_short_shared_gate_with_daily_checks(tmp_path, monkeypatch):
    from collections import Counter
    from types import SimpleNamespace
    until = datetime.now(h.CST).timestamp() + 55
    clock = [until - 55]
    monkeypatch.setattr(h, "time", SimpleNamespace(time=lambda: clock[0], monotonic=lambda: 100.,
                        sleep=lambda t: clock.__setitem__(0, clock[0] + t)))
    checks = Mock()
    monkeypatch.setattr(h.HistoryGuard, "check", checks)
    monkeypatch.setattr(h, "quota", lambda *a: dict(supplement_remaining=10, gates=[("", "rate", until)]))
    monkeypatch.setattr(h, "is_running", lambda *a: False)
    client = SimpleNamespace(fast_history=True, history_dispatch=lanes.ReservationQueue())
    with closing(h.Store(tmp_path)) as store:
        store.db.execute("INSERT INTO settings VALUES ('first_day', '20150106')")
        assert h.run(store, client, tmp_path, dict(outcomes=Counter()), ordered=True, targets=iter(())) == "review"
        assert clock[0] == until and checks.call_count >= 55


def test_sparse_lane_yields_only_once_after_consecutive_empty_checkpoints(monkeypatch):
    ordered = h.ordered_history
    monkeypatch.setattr(ordered, "GROUPS", (("test", "dc_hot us_income"),))
    targets = ordered.Targets()
    q = ordered.Queue(parallel=True, targets=targets)
    q.current = next(targets)
    for _ in range(targets.RECENT_TURN - 1):
        q.completed("dc_hot", "no_event")
    q.completed("dc_hot", "ok")
    for _ in range(targets.RECENT_TURN - 1):
        q.completed("dc_hot", "no_event")
    assert q.current == ("test", "dc_hot")
    q.completed("dc_hot", "no_event")
    assert q.current is None
    assert next(targets) == ("test", "us_income")
    resumed = ordered.Queue(parallel=True, targets=targets)
    resumed.current = next(targets)
    for _ in range(targets.RECENT_TURN * 2):
        resumed.completed("dc_hot", "no_event")
    assert resumed.current == ("test", "dc_hot")
    assert not list(targets)

from collections import Counter
from contextlib import closing
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from offlineDataManager.scripts.service.relay_sync import (
    history as h, history_pool as pool, replay, supplement, transport,
)
from offlineDataManager.scripts.service.relay_sync.store import Job, Store


@pytest.mark.parametrize("name,reason", [
    ("ccass_hold", "duplicate"), ("ccass_hold", "duplicate_key"),
    ("fut_wsr", "duplicate"), ("stk_trend_kofia", "duplicate"),
])
def test_history_isolates_source_duplicate_without_relaxing_daily_or_permission(tmp_path, name, reason):
    clock = datetime(2026, 1, 6, 23, tzinfo=h.CST)
    with closing(Store(tmp_path)) as store:
        spec = {name: supplement.SPECS[name]}
        store.record(Job(name, "20260106", {}), reason)
        args = store.db, clock, [], date(2026, 1, 6), spec
        assert not supplement.candidates(*args)
        assert supplement.candidates(*args, history_only=True)[0].job.day == "20260105"
        later = clock + timedelta(days=4)
        assert supplement.candidates(store.db, later, [], clock.date(), spec,
                                     history_only=True)[0].job.day == "20260105"
        store.record(Job(name, "20260105", {}), "permission")
        assert not supplement.candidates(*args, history_only=True)


def test_duplicate_holdings_evidence_is_bound_to_the_rejected_day(tmp_path, monkeypatch):
    import json
    from offlineDataManager.scripts.service.relay_sync import archive

    monkeypatch.setattr(h.HistoryGuard, "check", lambda _: None)
    monkeypatch.setattr(h, "is_running", lambda *a: False)
    monkeypatch.setattr(h, "quota", lambda *a: dict(supplement_remaining=100, gates=[]))
    api = "ccass_hold"
    days = iter(["20260106", "20260105"])
    def planned(self, store, clock, denied, report, **kwargs):
        assert api not in denied
        return [supplement.build_request(api, supplement.SPECS[api], (next(days),))]
    monkeypatch.setattr(h.ordered_history.Queue, "next", planned)
    fields = ["trade_date", "ts_code", "hold_nums"]
    page = [["20260106", "00001.HK", 2]] * 2 + [["20260106", "00002.HK", 3]]
    replies = [(fields, page, True), (fields, [["20260105", "00001.HK", 2]], False)]
    client = SimpleNamespace(fast_history=True, fetch=Mock(side_effect=replies))
    with closing(Store(tmp_path)) as store:
        store.db.execute("INSERT INTO settings VALUES ('first_day','20260109')")
        report = dict(outcomes=Counter())
        assert h.run(store, client, tmp_path, report, limit=2, ordered=True,
                     targets=iter(())) == "limited"
        assert report["outcomes"] == {"duplicate": 1, "ok": 1}
        rows = store.db.execute("SELECT day,state,n,pages,digest FROM events ORDER BY id").fetchall()
        assert len(rows) == 2
        assert rows[0][:4] == ("20260106", "duplicate", len(page), 1)
        digest = rows[0][4]
        assert json.loads(archive._checked(archive.payload(store.db, api, digest), digest)) == [fields, page]
        assert store.db.execute("SELECT day FROM heads").fetchall() == [("20260105",)]
        assert client.fetch.call_count == 2


def test_duplicate_holdings_rejects_mixed_dates_without_attaching_evidence():
    api = "ccass_hold"
    req = supplement.build_request(api, supplement.SPECS[api], ("20260106",))
    page = [["20260106", "00001.HK"]] * 2 + [["20260105", "00002.HK"]]
    client = SimpleNamespace(fast_history=True, fetch=Mock(return_value=(["trade_date", "ts_code"], page, True)))
    with pytest.raises(transport.RelayError, match="duplicate") as caught:
        supplement.collect(client, req, supplement.catalog()[api])
    assert not isinstance(caught.value, supplement.DuplicateHoldingsPage)


def test_suspend_scope_review_does_not_hold_other_days(tmp_path, monkeypatch):
    monkeypatch.setattr(replay, "calendar", lambda *_: ({"20190603", "20190604"}, []))
    with closing(Store(tmp_path)) as store:
        store.record(Job("suspend", "20190603", {}), "review_scope")
        jobs, _ = replay.candidates(store.db, tmp_path, datetime.now(h.CST), names={"suspend"})
        assert jobs and jobs[0].job.day != "20190603"
        store.record(Job("suspend", jobs[0].job.day, {}), "permission")
        assert not replay.candidates(store.db, tmp_path, datetime.now(h.CST), names={"suspend"})[0]


def test_hotlist_error_only_holds_one_group(tmp_path, monkeypatch):
    monkeypatch.setattr(replay, "calendar", lambda *_: ({"20260106"}, []))
    with closing(Store(tmp_path)) as store:
        api = "ths_hot"
        var = replay.variants(api)[0][0]
        store.record(Job(api, "20260106", {}, var), "missing_code")
        jobs, stats = replay.candidates(store.db, tmp_path, datetime.now(h.CST), names={api})
        assert jobs and jobs[0].job.variant != var
        assert stats[api]["held_variants"] == [var]


def test_duplicate_response_does_not_cancel_other_dates_in_pool(tmp_path, monkeypatch):
    name = "repurchase"
    client = Mock()
    monkeypatch.setattr(pool, "checkpoint", lambda *_: None)
    monkeypatch.setattr(pool, "WORKERS", 1)
    def download(self, req, meta):
        staged = pool.PendingPartition(req.job)
        if req.job.day.endswith("2"):
            staged.isolate(req.job, ["id"], [[1], [1]], 1, "duplicate")
        else:
            staged.save(req.job, ["id"], [[1]], 1)
        return staged
    monkeypatch.setattr(pool.Reader, "download", download)
    jobs = [h.Request(Job(name, d, {"ann_date": d}), "", (d,), "main")
            for d in ["20260102", "20260103"]]
    with closing(Store(tmp_path)) as store:
        report = dict(outcomes=Counter(), blocked={})
        assert pool.run(store, client, Mock(control=tmp_path), jobs, {}, h.still_needed, report) is None
        assert report["outcomes"] == {"quarantine_duplicate": 1, "ok": 1}
        assert not store.published(jobs[0].job)
        assert store.published(jobs[1].job)
        assert not h.still_needed(store.db, jobs[0])


@pytest.mark.parametrize("api,reason", [
    ("ts_member", "quarantine_count"), ("dc_member", "quarantine_boards"),
    ("ts_member", "empty_chunk"), ("dc_member", "empty_chunk"),
])
def test_member_quarantine_yields_to_next_day(tmp_path, monkeypatch, api, reason):
    monkeypatch.setattr(h.HistoryGuard, "check", lambda _: None)
    monkeypatch.setattr(h, "is_running", lambda *a: False)
    monkeypatch.setattr(h, "quota", lambda *a: dict(supplement_remaining=100, gates=[]))
    days = iter(["20260106","20260105"])
    def planned(self, store, clock, denied, report, **kwargs):
        assert api not in denied
        day = next(days)
        return [h.Request(Job(api, day, {"trade_date": day}), "", (day,), "main")]
    monkeypatch.setattr(h.ordered_history.Queue, "next", planned)
    monkeypatch.setattr(h, "execute", Mock(side_effect=[reason, "ok"]))
    with closing(Store(tmp_path)) as store:
        store.db.execute("INSERT INTO settings VALUES ('first_day','20260109')")
        report = dict(outcomes=Counter())
        assert h.run(store, SimpleNamespace(fast_history=True), tmp_path, report,
                     limit=2, ordered=True, targets=iter(())) == "limited"
        assert report["outcomes"] == {reason: 1, "ok": 1}


@pytest.mark.parametrize("api", ["pledge_detail", "repurchase"])
def test_disclosure_dedup_preserves_distinct_events_and_raw_evidence(tmp_path, api):
    day = "20260106"
    job = Job(api, day, {"ann_date": day})
    meta = supplement.catalog()[api]
    fields = list(meta["columns"])
    row = [None] * len(fields)
    row[fields.index("ann_date")] = day
    row[fields.index("ts_code")] = "000001.SZ"
    changed = row.copy()
    changed[-1] = 0
    client = SimpleNamespace(fast_history=True, fetch=Mock(return_value=(fields, [row, changed, row], False)))
    pending = pool.PendingPartition(job)
    pool.fetch_partition(pending, client, job, meta)
    with closing(Store(tmp_path)) as store:
        assert pending.commit(store) == "ok"
        assert store.db.execute("SELECT state,n FROM events ORDER BY id").fetchall() == [
            ("quarantine_duplicate", 3), ("ok", 2)
        ]


def test_holdings_dedup_counts_raw_offsets_and_rejects_conflicts():
    api = "ccass_hold"
    day = "20260106"
    req = supplement.build_request(api, supplement.SPECS[api], (day,))
    meta = supplement.catalog()[api]
    fields = ["trade_date", "ts_code", "name", "shareholding", "hold_nums", "hold_ratio"]
    first = [day, "00001.HK", "A", 100, 2, 0.5]
    other = [day, "00002.HK", "B", 200, 3, 0.8]
    client = SimpleNamespace(fast_history=True, fetch=Mock(side_effect=[
        (fields, [first, first], True), (fields, [other], False)
    ]))
    _, buckets, pages = supplement.collect(client, req, meta)
    assert buckets[day] == [first, other]
    assert pages == 2
    assert client.fetch.call_args.args[1]["offset"] == 2
    client.fetch.side_effect = [(fields, [first, first, [day, "00001.HK", "B", 100, 2, 0.5]], False)]
    with pytest.raises(supplement.DuplicateHoldingsPage):
        supplement.collect(client, req, meta)
    client.fetch.side_effect = [(fields, [first, first], True), (fields, [first], False)]
    with pytest.raises(transport.RelayError, match="page_overlap"):
        supplement.collect(client, req, meta)


def test_repurchase_range_uses_raw_offsets_after_dedup():
    api = "repurchase"
    days = ("20260106", "20260105")
    job = Job(api, days[0], {"start_date": days[1], "end_date": days[0]})
    req = supplement.Request(job, "ann_date", days, "history_range")
    meta = supplement.catalog()[api]
    fields = list(meta["columns"])
    first = [None] * len(fields)
    first[fields.index("ann_date")] = days[0]
    first[fields.index("ts_code")] = "000001.SZ"
    second = first.copy()
    second[fields.index("ann_date")] = days[1]
    client = SimpleNamespace(fast_history=True, fetch=Mock(side_effect=[
        (fields, [first, first], True), (fields, [second], False), (fields, [], False)
    ]))
    _, buckets, pages = supplement.collect(client, req, meta)
    assert buckets == {days[0]: [first], days[1]: [second]}
    assert pages == 3
    assert [call.args[1]["offset"] for call in client.fetch.call_args_list] == [0, 2, 3]


@pytest.mark.parametrize("conflict", [False, True])
def test_fund_div_only_repairs_exact_repeats_with_unique_disclosure_keys(tmp_path, conflict):
    day = "20260106"
    api = "fund_div"
    meta = supplement.catalog()[api]
    job = Job(api, day, {"ann_date": day})
    fields = list(meta["columns"])
    values = dict(ts_code="000001.OF", ann_date=day, base_date="20251231", div_proc="实施")
    row = [values.get(k) for k in fields]
    other = row.copy()
    other[fields.index("div_cash" if conflict else "ts_code")] = 1 if conflict else "000002.OF"
    client = SimpleNamespace(fast_history=True, fetch=Mock(return_value=(fields, [row, row, other], False)))
    pending = pool.PendingPartition(job)
    pool.fetch_partition(pending, client, job, meta)
    with closing(Store(tmp_path)) as store:
        assert pending.commit(store) == ("quarantine_duplicate" if conflict else "ok")
        assert bool(store.published(job)) == (not conflict)
        assert store.db.execute("SELECT n FROM events WHERE state='quarantine_duplicate'").fetchone() == (3,)

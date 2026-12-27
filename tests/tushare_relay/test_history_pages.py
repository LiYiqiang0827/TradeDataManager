"""Run real history planning, pagination and partition publication offline."""
from contextlib import closing
from datetime import date
from unittest.mock import Mock

import pytest

from offlineDataManager.scripts.service.relay_sync import (
    history as h, history_batch as batch, page_limits, transport,
)
from offlineDataManager.scripts.service.relay_sync.store import Job

DAYS = ("20251229", "20251230", "20251231")
END = date(2025, 12, 31)
CAT = h.catalog()


def request(store, name, dates=DAYS, end=END):
    first = h.Request(Job(name, dates[-1], {}), "", (dates[-1],), "main")
    return batch.paged(store, first, end, 366, {"floor": dates[0]})


def test_market_open_tail_offset_and_daily_resume(tmp_path, monkeypatch):
    name = "stk_nineturn"
    monkeypatch.setitem(page_limits.PAGES, name, (3, 364))
    monkeypatch.setattr(batch, "calendar", lambda *a: (set(DAYS), []))
    fields = ["ts_code", "trade_date", "freq"]
    rows = [[code, f"2025-12-{d[-2:]} 00:00:00", "daily"] for d in reversed(DAYS)
            for code in ("A", "B")]
    guard = Mock(fast_history=True)
    # The second page starts in the middle of a date. A full page with no
    # has_more flag still needs the next offset.
    guard.fetch.side_effect = [(fields, rows[:3], True), (fields, rows[3:], False), ([], [], False)]
    with closing(h.Store(tmp_path)) as store:
        req = request(store, name)
        assert req.job.params == {"start_date": "2025-12-29 00:00:00", "freq": "daily"}
        assert batch.publish_pages(store, guard, req, CAT[name]) == "ok"
        assert [(c.args[1]["limit"], c.args[1]["offset"]) for c in guard.fetch.call_args_list] == [
            (3, 0), (3, 3), (3, 6)]
        assert sorted(store.db.execute("SELECT day,n FROM published")) == [(d, 2) for d in DAYS]
        assert request(store, name) is None


def test_internal_gap_does_not_request_published_data_or_cross_year(tmp_path, monkeypatch):
    name = "bak_daily"
    monkeypatch.setattr(batch, "calendar", lambda *a: (set(DAYS), []))
    with closing(h.Store(tmp_path)) as store:
        store.save(Job(name, DAYS[-1], {}), ["ts_code"], [["X"]], 1)
        req = request(store, name, DAYS[:2], date(2026, 1, 2))
        assert req.dates == DAYS[1::-1]
        assert req.job.params == {"start_date": DAYS[0], "end_date": DAYS[1]}
        assert batch.paged(store, req, END, 1, {}) is None


@pytest.mark.parametrize("failure", ["page_overlap", "scope_date", "truncated", "incomplete_range"])
def test_untrusted_page_keeps_all_dates_pending(tmp_path, monkeypatch, failure):
    name = "stk_premarket"
    monkeypatch.setattr(batch, "calendar", lambda *a: (set(DAYS), []))
    guard = Mock(fast_history=True)
    fields = ["ts_code", "trade_date", "total_share", "float_share"]
    row = ["A", DAYS[0], 20, 10]
    tail = {"page_overlap": [row], "scope_date": [["B", "20260102", 10, 2]],
            "truncated": [], "incomplete_range": [["B", DAYS[1], 10, 2]]}[failure]
    guard.fetch.side_effect = [(fields, [row], True), (fields, tail, False)]
    with closing(h.Store(tmp_path)) as store:
        req = request(store, name)
        with pytest.raises(h.RelayError, match=failure):
            batch.publish_pages(store, guard, req, CAT[name])
        assert not store.db.execute("SELECT 1 FROM events").fetchone()
        assert h.still_needed(store.db, req)


def test_financial_pages_preserve_versions_and_empty_dates(tmp_path):
    guard = Mock(fast_history=True)
    fields = ["ts_code", "ann_date", "end_date", "revenue"]
    guard.fetch.return_value = fields, [["A", DAYS[1], d, 10] for d in ("20250930", "20250630")], False
    with closing(h.Store(tmp_path)) as store:
        req = request(store, "express_vip")
        assert req.key == "ann_date" and req.dates == DAYS[::-1]
        batch.publish_pages(store, guard, req, CAT["express_vip"])
        assert guard.fetch.call_args.args[1] == dict(start_date=DAYS[0], end_date=DAYS[2],
                                                    offset=0, limit=3000)
        assert sorted(store.db.execute("SELECT day,state,n FROM events")) == [
            (DAYS[0], "no_event", 0), (DAYS[1], "ok", 2), (DAYS[2], "no_event", 0)]


@pytest.mark.parametrize("changed", [False, True])
def test_st_unfiltered_paging_reconciles_existing_days(tmp_path, monkeypatch, changed):
    fields = ["ts_code", "pub_date", "imp_date", "st_type"]
    def row(day, code="A"):
        return [code, day, day, "ST"]
    monkeypatch.setitem(page_limits.PAGES, "st", (2, 423))
    guard = Mock(fast_history=True)
    guard.fetch.side_effect = [
        (fields, [row(DAYS[2]), row(DAYS[1], "B" if changed else "A")], True),
        (fields, [row("19980428")], False)]
    with closing(h.Store(tmp_path)) as store:
        store.save(Job("st", DAYS[1], {}), fields, [row(DAYS[1])], 1)
        req = request(store, "st")
        assert req.dates == (DAYS[2], DAYS[0])
        if changed:
            with pytest.raises(h.RelayError, match="incomplete_range"):
                batch.publish_pages(store, guard, req, CAT["st"])
            assert store.db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1
            return
        batch.publish_pages(store, guard, req, CAT["st"])
        assert guard.fetch.call_args.args[1]["offset"] == 2
        assert sorted(store.db.execute("SELECT day,state FROM events")) == [
            (DAYS[0], "no_event"), (DAYS[1], "ok"), (DAYS[2], "ok")]


def test_only_history_pages_count_and_daily_sizes_unchanged(tmp_path):
    with closing(transport.Client("https://example.invalid/", "test", tmp_path,
                                  supplement=True, fast_history=True)) as client:
        client._reserve = Mock()
        reply = Mock(status_code=200, headers={})
        reply.json.return_value = {"code": 0, "data": {"fields": ["x"], "items": [[1]]}}
        client._session.post = Mock(return_value=reply)
        client.track_pages = False
        client.fetch("stk_factor", {"limit": 8, "offset": 0})
        client.track_pages = True
        client.fetch("stk_factor", {"limit": 6000, "offset": 6000})
        with client._transaction() as db:
            assert db.execute("SELECT api,lim,off,n,more FROM history_pages").fetchall() == [
                ("stk_factor", 6000, 6000, 1, None)]
        assert page_limits.page_size(client, "stk_factor", 100) == 6000
        assert page_limits.page_size(Mock(fast_history=False), "stk_factor", 100) == 100


def test_one_legacy_factor_retry_keeps_audit_and_daily_backoff(tmp_path):
    name = "stk_factor_pro"
    spec = {name: h.SPECS[name]}
    clock = h.datetime.now(h.CST)
    day = h.ymd(clock.date())
    with closing(h.Store(tmp_path)) as store:
        def candidates(**options):
            return h.supplement.candidates(store.db, clock, [day], clock.date(), specs=spec, **options)
        job = Job(name, day, {"trade_date": day})
        store.record(job, "schema", pages=0)
        assert not candidates()
        assert candidates(history_only=True)[0].job.id == job.id
        bound = {"method": "range"}
        assert candidates(history_only=True, bound=bound)[0].job.id == job.id
        store.record(job, "schema", pages=0)
        assert not candidates(history_only=True, bound=bound)
        assert store.db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 2

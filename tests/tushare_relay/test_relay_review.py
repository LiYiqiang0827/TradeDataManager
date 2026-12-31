from contextlib import closing
from unittest.mock import Mock

import pytest

from offlineDataManager.scripts.service.relay_sync import (
    equity_scope as eq, history as h, local_coverage, scope_sources, store as st, supplement as s,
)


def test_equity_scope_two_independent_paging_runs_and_duplicate_control(tmp_path):
    fields = "ts_code name enname classify list_status list_date delist_date".split()
    a = ["A", "A", "A", "EQ", "L", "20201201", None]
    b = ["A", "B", "B", "EQ", "L", None, None]
    client = Mock()
    tail = ([], [], False)
    client.fetch.side_effect = [
        (fields, [a, a, b], False), tail, (fields, [b, a, a], False), tail,
        (fields, [a, a, b], False), tail]
    with closing(st.Store(tmp_path)) as store:
        assert eq.review(store, client) == "ok"
        assert not store.db.execute("SELECT 1 FROM heads WHERE api='us_basic'").fetchone()
        assert store.db.execute("SELECT n,state FROM events WHERE api='us_basic'").fetchone() == (
            3, "quarantine_duplicate")
        assert scope_sources.scopes("us_income", store.db, {}, "20260101") == [
            ("A", "20150101", "99991231")]
        assert [c.args[1]["offset"] for c in client.fetch.call_args_list] == [0, 3, 0, 3, 0, 3]
        with pytest.raises(h.RelayError, match="scope_changed"):
            eq.verified_codes(fields, [a, a], [a])
        with pytest.raises(h.RelayError, match="scope_ts_code"):
            eq.verified_codes(fields, [[None] + a[1:]], [[None] + a[1:]])


def test_vip_original_and_amended_coexist_only_if_versions_distinct(tmp_path):
    name, day = "fina_indicator_vip", "20260430"
    fields = "ts_code end_date ann_date eps update_flag".split()
    meta = dict(columns=fields, key=fields[:3], page=5000, rpm=10)
    job = st.Job(name, day, {"ann_date": day})
    client = Mock(fast_history=True)
    row = ["A", "20251231", day, 1, "0"]
    with closing(st.Store(tmp_path)) as store:
        for flag, result in (("1", "ok"), ("0", "quarantine_duplicate")):
            client.fetch.return_value = fields, [row, row[:3]+[2, flag]], False
            assert st.fetch_partition(store, client, job, meta) == result
            assert client.fetch.call_args.kwargs["fields"] == ",".join(fields)
        assert list(st.read(name, day, root=tmp_path).update_flag) == ["0", "1"]


@pytest.mark.parametrize("tail_ok", [True, False])
def test_exact_page_needs_shifted_tail_confirmation(tail_ok, monkeypatch):
    name, day = "ths_member", "20260105"
    monkeypatch.setitem(s.page_limits.TESTED_PAGES, name, 2)
    client = Mock(fast_history=True)
    req = s.build_request(name, s.SPECS[name], (day,))
    fields = ["ts_code", "trade_date", "con_code"]
    rows = [["A", day, "1"], ["B", day, "2"]]
    client.fetch.side_effect = [(fields, rows, True), ([], [], False),
                                (fields, rows[-1:] if tail_ok else rows[:1], False)]
    if tail_ok:
        _, buckets, pages = s.collect(client, req, h.catalog()[name])
        assert buckets[day] == rows and pages == 3
    else:
        with pytest.raises(h.RelayError, match="truncated"):
            s.collect(client, req, h.catalog()[name])
    assert client.fetch.call_args.args[1]["offset"] == 1


@pytest.mark.parametrize("complete", [True, False])
@pytest.mark.parametrize("fast,size", [(False, 1000), (True, 5000)])
def test_fund_portfolio_spurious_last_page_needs_full_day_confirmation(tmp_path, complete, fast, size):
    name, day = "fund_portfolio", "20150720"
    job = st.Job(name, day, {"ann_date": day})
    meta = h.catalog()[name]
    fields = list(meta["columns"])
    rows = [[f"{i:06d}.OF", day, "20150630", "600000.SH", i, 1, 1, 1] for i in range(5000)]
    client = Mock(fast_history=fast)
    client.fetch.side_effect = [
        *((fields, rows[i:i + size], True) for i in range(0, 5000, size)),
        ([], [], False), (fields, rows[-1:], False),
        (fields, rows if complete else rows[:-1], True),
    ]
    with closing(st.Store(tmp_path)) as store:
        if complete:
            assert st.fetch_partition(store, client, job, meta) == "ok"
            assert len(st.read(name, day, root=tmp_path)) == 5000
        else:
            with pytest.raises(h.RelayError, match="truncated"):
                st.fetch_partition(store, client, job, meta)
            assert not store.published(job)
    assert [call.args[1]["offset"] for call in client.fetch.call_args_list] == [
        *range(0, 5000, size), 5000, 4999, 0]
    assert client.fetch.call_args_list[0].args[1]["limit"] == size


def test_only_real_non_sse_index_rows_are_added_inside_interval(tmp_path, monkeypatch):
    monkeypatch.setattr(local_coverage, "index_coverage", lambda *args: {})
    name, code = "index_daily", "000500.CSI"
    days = ("20260105", "20260102")
    params = dict(ts_code=code, start_date=days[1], end_date=days[0])
    req = s.Request(st.Job(name, days[0], params, code), "trade_date", days, "date_range")
    client = Mock(fast_history=True)
    fields = ["ts_code", "trade_date", "close"]
    with closing(st.Store(tmp_path)) as store:
        client.fetch.return_value = fields, [[code, "20260103", 1]], False
        assert h.replay.execute(store, client, req) == "ok"
        assert set(store.db.execute("SELECT day FROM events")) == {(d,) for d in (*days, "20260103")}
        client.fetch.return_value = fields, [[code, "20260101", 1]], False
        with pytest.raises(h.RelayError, match="scope_date"):
            h.replay.execute(store, client, req)


def test_verified_prefix_requires_all_groups_and_keeps_later_errors(tmp_path, monkeypatch):
    from offlineDataManager.scripts.service.relay_sync import dashboard, history_bounds as hb
    api = "dc_index"
    variants = ["地域板块", "行业板块", "概念板块"]
    days = ["20150105", "20150106", "20150107", "20150108", "20150109"]
    monkeypatch.setattr(hb, "calendar", lambda *args: ({d for d in days if d <= hb.ymd(args[-1])}, []))
    reviews = []
    with closing(st.Store(tmp_path)) as store:
        for var in variants:
            n = 2 if var == "概念板块" else 3
            for day in days[:n]:
                store.record(st.Job(api, day, {}, var), "empty")
            store.save(st.Job(api, days[n], {}, var), ["x"], [[1]], 1)
            reviews.append(dict(api=api, variant=var, first=days[n], sessions=n, emptyChecks=[
                {"trade_date": days[n-1]}, {"trade_date": days[0]},
                {"start_date": "20150101", "end_date": days[0]},
                {"start_date": days[1], "end_date": days[n-1]}]))
        store.record(st.Job(api, days[-1], {}, variants[0]), "empty")
        with pytest.raises(h.RelayError, match="scope"):
            hb.accept_prefix(store, api, reviews[:-1])
        guard = Mock()
        def fetch(name, args, **kwargs):
            var = args["idx_type"]
            first = days[2 if var == "概念板块" else 3]
            rows = [[first, var]] if first in args.values() else []
            return ["trade_date", "idx_type"], rows, False
        guard.fetch.side_effect = fetch
        hb.review_prefix(store, guard, api, {"rpm": 10})
        assert guard.fetch.call_count == 18

        def status():
            return dashboard.rows_for(store.db, {api: (set(days), variants, "日期")}, {})[api]
        r = status()
        assert (r["goal"], r["checked"], r["errors"]) == (7, 3, 1)
        store.save(st.Job(api, days[0], {}, variants[0]), ["x"], [[1]], 1)
        assert status()["errors"] == 8


@pytest.mark.parametrize("api", ["top10_holders", "top10_floatholders"])
def test_holders_bulk_limits_and_shifted_end(api, tmp_path):
    day = "20260429"
    job = st.Job(api, day, {"ann_date": day})
    fields = ["ts_code", "ann_date", "end_date", "holder_name", "hold_amount"]
    rows = [[str(i), day, "20260331", "股东", 10] for i in range(5000)]
    client = Mock(fast_history=True)
    meta = h.catalog()[api]
    with closing(st.Store(tmp_path)) as store:
        client.fetch.side_effect = [(fields, rows, True), ([], [], False), (fields, rows[-1:], False)]
        assert st.fetch_partition(store, client, job, meta) == "ok"
        assert [(c.args[1]["limit"], c.args[1]["offset"]) for c in client.fetch.call_args_list] == [
            (5000, 0), (5000, 5000), (2, 4999)]
        client.fetch.side_effect = [(fields, rows, True), ([], [], False), (fields, rows[:1], False)]
        with pytest.raises(h.RelayError, match="truncated"):
            st.fetch_partition(store, client, job, meta)
        assert store.published(job)[0] == 5000


def test_shifted_end_preserves_last_wire_row_for_interleaved_dates(monkeypatch):
    api, code = "cyq_chips", "000001.SZ"
    days = ("20261223", "20261222")
    fields = ["ts_code", "trade_date", "price", "percent"]
    rows = [[code, day, 10, 100] for day in days]
    req = s.build_request(api, s.SPECS[api], days, code, {"ts_code": code})
    client = Mock(fast_history=True)
    monkeypatch.setitem(s.page_limits.PAGES, api, (2, 294))
    client.fetch.side_effect = [(fields, rows, True), ([], [], False), (fields, rows[-1:], False)]
    _, buckets, pages = s.collect(client, req, h.catalog()[api])
    assert set(buckets) == set(days) and pages == 3

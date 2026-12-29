import json, sqlite3
from datetime import datetime, date, timedelta
from pathlib import Path
import pytest
from offlineDataManager.scripts.service.relay_sync import store as st
from offlineDataManager.scripts.service.relay_sync.plan import plan, default_names, catalog
from offlineDataManager.scripts.service.relay_sync.store import Job, Store, read, fetch_partition, CST
from offlineDataManager.scripts.service.relay_sync.transport import RelayError
from offlineDataManager.scripts.service.relay_sync.__main__ import due, targeted, runner


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path)
    yield s
    s.close()


class Fake:
    def __init__(self, *pages):
        self.pages = iter(pages)
        self.calls = []

    def fetch(self, api, p, **kw):
        self.calls.append(p)
        return next(self.pages)


META = dict(page=2, rpm=3)
AJOB = Job("news_test", "20261225", {"trade_date": "20261225"})
COLS = ["trade_date", "value"]
A = ["20261225", 1]
B = ["20261225", 2]
C = ["20261225", 3]


def test_paged_exact_and_idempotent(store):
    for _ in range(2):
        f = Fake((COLS, [A, B], False), (COLS, [C], False))
        assert fetch_partition(store, f, AJOB, META) == "ok"
        assert [p["offset"] for p in f.calls] == [0, 2]
    assert store.db.execute("select count(*) from objects").fetchone()[0] == 1
    assert len(read(*AJOB.id, root=store.root)) == 3


@pytest.mark.parametrize(
    "second,kind",
    [
        ((COLS, [A, B], True), "repeated_page"),
        ((COLS, [], False), "truncated"),
        ((["x", "y"], [A], False), "schema"),
        ((COLS, [["20261224", 1]], False), "scope_trade_date"),
    ],
)
def test_keep_previous_on_failure(store, second, kind):
    fetch_partition(store, Fake((COLS, [A], False)), AJOB, META)
    with pytest.raises(RelayError, match=kind):
        fetch_partition(store, Fake((COLS, [A, B], True), second), AJOB, META)
    assert store.published(AJOB)[0] == 1


def test_do_not_ignore_null_key_or_wrong_market(store):
    j = Job("dc_index", "20261225", {"trade_date": "20261225", "idx_type": "概念板块"})
    cols = ["trade_date", "ts_code", "name", "idx_type"]
    for code, typ in [("abc", "地域板块"), (None, "概念板块")]:
        with pytest.raises(RelayError):
            fetch_partition(store, Fake((cols, [["20261225", code, "a", typ]], False)), j, META)
    assert not store.published(j)


def test_ignored_limits_and_empty(store):
    with pytest.raises(RelayError, match="oversize"):
        fetch_partition(store, Fake((COLS, [A, B, C], False)), AJOB, META)
    assert fetch_partition(store, Fake(([], [], False)), AJOB, META) == "empty"
    j = Job("income_vip", "20261225", {"ann_date": "20261225"}, optional=True)
    assert fetch_partition(store, Fake(([], [], False)), j, META) == "no_event"
    with pytest.raises(RelayError, match="fields"):
        fetch_partition(store, Fake((["ann_date"], [["20261225"]], False)), j, META)
    assert not store.published(j)


def test_asof_and_shrink(store, monkeypatch):
    monkeypatch.setattr(st, "now", lambda: "2026-12-25T10:01:00.000000+08:00")
    store.save(AJOB, COLS, [A, B], 1)
    monkeypatch.setattr(st, "now", lambda: "2026-12-25T11:01:00.000000+08:00")
    store.save(AJOB, COLS, [A, C], 1)
    assert read(*AJOB.id, root=store.root, as_of="2026-12-25T02:30:00+00:00").value.tolist() == [1, 2]
    with pytest.raises(KeyError):
        read(*AJOB.id, root=store.root, as_of="2026-12-25T02:00:00Z")
    with pytest.raises(RelayError, match="shrink"):
        store.save(AJOB, COLS, [B], 1)
    assert read(*AJOB.id, root=store.root).value.tolist() == [1, 3]


def test_no_missing_session_hidden(store):
    day = date(2026, 12, 25)
    db = store.db
    db.executescript(
        """create table tbl_cn_tradecal(cal_date,exchange,is_open);
        insert into tbl_cn_tradecal values ('20261225','SSE',1),('20261226','SSE',0);"""
    )
    m = catalog()
    jobs, gaps = plan(
        m,
        default_names(m),
        day + timedelta(days=2),
        day + timedelta(days=2),
        day,
        store.root / "catalog.sqlite3",
        ["000001.SZ"],
    )
    assert len(default_names(m)) == 122 and gaps == ["20261227"]
    assert len(set(j.id for j in jobs)) == len(jobs)
    assert [j.day for j in jobs if j.name == "ts_member"] == ["20261225"]
    assert len([j for j in jobs if j.name == "anns_d"]) == 3
    assert len([j for j in jobs if j.name == "dc_index"]) == 3
    assert all(j.params["ann_date"] == j.day for j in jobs if j.name.endswith("_vip"))
    assert len([j for j in jobs if j.name == "etf_share_size"]) == 1
    with pytest.raises(ValueError):
        plan(m, ["us_daily"], day, day, day, store.root / "catalog.sqlite3", [])
    a, b, c = [Job("ts_daily", str(d), {}) for d in (20261221, 20261222, 20261223)]
    store.save(a, ["a"], [[1]], 1)
    store.record(b, "failed")
    store.save(c, ["a"], [[1]], 1)
    assert list(due(store, [a, b, c], datetime.now(CST))) == [b]


def test_fatal_code_stops_batch(store):
    class C:
        def fetch(self, *a, **kw):
            raise RelayError("rate")

    result = runner(store, C(), [AJOB, AJOB], {AJOB.name: META}, 10)
    assert result == {"rate": 1}
    assert store.published(AJOB) is None


def test_batch_reject_writes_and_secrets(tmp_path):
    f = tmp_path / "batch.json"
    for n, p in [("p_delete", {}), ("cn_m", {"token": "x"}), ("us_income", {"limit": 1})]:
        f.write_text(json.dumps([dict(api=n, params=p, day="20261001")]))
        with pytest.raises(ValueError):
            targeted(catalog(), f)


def test_tick_quarantine_never_published(store):
    j = Job(
        "stk_auction_tick",
        "20261225",
        dict(ts_code="X", start_date="2026-12-25 09:15:00", end_date="2026-12-25 09:30:00"),
        "X",
    )
    row = ["X", "2026-12-25 09:15:00", 1, 0, 0, 100]
    f = Fake((["ts_code", "trade_time", "price", "volume", "amount", "ts_ms"], [row, row], False))
    assert fetch_partition(store, f, j, META) == "quarantine_duplicate"
    assert store.published(j) is None
    assert store.db.execute("select count(*) from objects").fetchone()[0] == 1
    with pytest.raises(KeyError):
        read(*j.id, root=store.root)


def test_small_etf_and_curve_alias(store):
    j = Job("etf_basic", "20261226", {"list_status": "P"}, "P")
    assert (
        fetch_partition(
            store,
            Fake((["ts_code", "csname", "index_code", "list_status"], [["X", "ETF", None, "P"]], False)),
            j,
            META,
        )
        == "ok"
    )
    c = Job(
        "yc_cb", "20261225", {"ts_code": "1001.CB", "trade_date": "20261225", "curve_type": "1"}, "1"
    )
    cols = ["trade_date", "ts_code", "curve_name", "curve_type", "curve_term", "yield"]
    row = ["20261225", "101", "中债国债收益率曲线", "1", "10.00", "2.2"]
    assert fetch_partition(store, Fake((cols, [row], False)), c, META) == "ok"
    row[2] = "其他曲线"
    with pytest.raises(RelayError, match="curve_identity"):
        fetch_partition(store, Fake((cols, [row], False)), c, META)


def test_members_reconcile(store):
    j = Job("ts_member", "20261225", {"trade_date": "20261225"})
    base = Job("ts_index", "20261225", {})
    store.save(base, ["ts_code", "count"], [["A", 1000], ["B", 1]], 1)
    cols = ["ts_code", "con_code", "name", "trade_date"]
    rows = [["A", str(i), "x", "20261225"] for i in range(1000)]
    assert fetch_partition(store, Fake((cols, rows, False)), j, META) == "quarantine_count"
    assert not store.published(j)
    more = [["B", "y", "x", "20261225"]]
    f = Fake((cols, more, False))
    assert fetch_partition(store, f, j, META) == "ok"
    assert len(f.calls) == 1 and f.calls[0]["ts_code"] == "B"
    with pytest.raises(RelayError, match="board_scope"):
        fetch_partition(store, Fake((cols, [["C", "x", "x", "20261225"]], False)), j, META)


def test_partial_board_requires_consistent_full_replacement(store):
    j = Job("ts_member", "20261218", {"trade_date": "20261218"})
    store.save(Job("ts_index", j.day, {}), ["ts_code", "count"], [["A", 1000], ["B", 2]], 1)
    cols = ["ts_code", "con_code", "name", "trade_date"]
    known = ["B", "0", "original", j.day]
    new = ["B", "1", "other", j.day]
    rows = [["A", str(i), "x", j.day] for i in range(1000)] + [known]
    assert fetch_partition(store, Fake((cols, rows, False)), j, META) == "quarantine_count"
    for group, more in [([known], False), ([known, new], True), ([new, new], False),
                        ([["B", "0", "changed", j.day], new], False)]:
        f = Fake((cols, group, more))
        assert fetch_partition(store, f, j, META) == "quarantine_count"
        assert f.calls == [dict(trade_date=j.day, ts_code="B", limit=6000, offset=0)]
        assert not store.published(j)
    assert fetch_partition(store, Fake((cols, [known, new], False)), j, META) == "ok"
    assert store.published(j)[0] == 1002


def test_permission_isolation(store):
    class Client:
        def fetch(self, n, *a, **kw):
            if n == "denied":
                raise RelayError("permission")
            return COLS, [A], False

    jobs = [Job("denied", str(i), {}) for i in range(5)] + [AJOB]
    counts = runner(store, Client(), jobs, {"denied": META, AJOB.name: META}, 10)
    assert counts["ok"] == counts["permission"] == 1
    assert counts["permission_deferred"] == 4


def test_extra_scopes(store):
    from offlineDataManager.scripts.service.relay_sync.extensions import extension_jobs

    store.db.execute("create table tbl_cn_tradecal(cal_date,exchange,is_open)")
    day = date(2026, 12, 25)
    rule = dict(id="hongkong", api="hk_daily", params={"trade_date": "{day}"}, calendar="natural")
    args = (day, day, day, store.root / "catalog.sqlite3")
    jobs = extension_jobs(catalog(), [rule], *args)
    assert jobs[0].params == {"trade_date": "20261225"}
    with pytest.raises(ValueError):
        extension_jobs(catalog(), [dict(rule, params={})], *args)
    with pytest.raises(ValueError):
        extension_jobs(catalog(), [dict(rule, api="p_delete")], *args)


def test_incremental_recheck(store):
    day = datetime(2026, 12, 26, 21, 35, tzinfo=CST)
    st_job = Job("stock_st", "20261225", {"trade_date": "20261225"})
    etf = Job("etf_share_size", "20261225", {"trade_date": "20261225"})
    event = Job("dividend", "20261225", {"ann_date": "20261225"}, optional=True)
    for j in [st_job, etf]:
        store.save(j, ["value"], [[1]], 1)
    store.record(event, "no_event")
    store.db.execute("update events set checked_at='2026-12-26T09:50:00.000000+08:00'")
    assert list(due(store, [st_job, etf, event], day)) == [etf, event]


def test_member_balancing_limits_codes_and_isolates_oversize_boards():
    weights = {f"B{i:03d}": 50 for i in range(150)}
    weights.update(large=5100, medium=2400)
    groups = st.balanced_members(weights, 5000)
    assert sorted(code for group in groups for code in group) == sorted(weights)
    assert all(0 < len(group) <= 70 for group in groups)
    assert all(sum(weights[c] for c in group) <= 5000 or group == ["large"] for group in groups)
    assert st.balanced_members(dict(reversed(list(weights.items()))), 5000) == groups


def test_fast_ts_members_avoid_small_tail_without_changing_daily(store):
    expected = {"A": 3000, "B": 2700, "C": 2000, "D": 2300}
    j = Job("ts_member", "20261225", {"trade_date": "20261225"})
    assert st.member_chunks(store, j, expected, True) == [["A", "C"], ["B", "D"]]
    assert st.member_chunks(store, j, expected, False) == [["A", "B"], ["C", "D"]]
    store.save(Job("ts_index", j.day, {}), ["ts_code", "count"], list(map(list, expected.items())), 1)
    cols = ["ts_code", "con_code", "name", "trade_date"]
    rows = {c: [[c, str(i), "x", j.day] for i in range(n)] for c, n in expected.items()}
    client = Fake((cols, rows["A"], True), (cols, rows["C"], False),
                  (cols, rows["B"] + rows["D"], False))
    client.fast_history = True
    assert fetch_partition(store, client, j, META) == "ok"
    assert [p["offset"] for p in client.calls] == [0, 3000, 0]
    assert store.published(j)[0] == 10000


def test_fast_dc_members_use_nearby_counts_but_only_target_boards(store):
    j = Job("dc_member", "20261221", {"trade_date": "20261221"})
    expected = {"A": 1, "B": 1, "new": 1}
    store.save(Job("dc_daily", j.day, {}), ["ts_code"], [[c] for c in expected], 1)
    for day in ("20261101", "20261222"):
        store.save(Job("dc_member", day, {}), ["ts_code", "con_code"],
                   [[c, str(i)] for c in ("A", "B") for i in range(4000)] + [["retired", "old"]], 1)
        groups = st.member_chunks(store, j, expected, True)
        assert len(groups) == (1 if day == "20261101" else 2)
        assert sorted(c for g in groups for c in g) == sorted(expected)
    fields = ["ts_code", "con_code", "name", "trade_date"]
    client = Fake(*[(fields, [[c, str(i), "x", j.day] for c in g if c != "new" for i in range(600)], False)
                    for g in groups])
    client.fast_history = True
    assert fetch_partition(store, client, j, META) == "quarantine_boards"
    assert not store.published(j)


def test_daily_plan_and_health_use_latest_attempt_and_keep_accepted_head(store):
    from offlineDataManager.scripts.service.relay_sync.quality import health

    first = Job("ts_daily", "20261222", {}, "a")
    second = Job("ts_daily", "20261222", {}, "b")
    store.save(first, ["x"], [[1]], 1)
    store.record(first, "transient")
    store.record(second, "failed")
    store.record(second, "no_event")
    store.save(Job("ts_daily", "20261223", {}, "manual-one"), ["x"], [[1], [2]], 1)
    store.save(Job("ts_daily", "20261224", {}, "extra-two"), ["x"], [[3]], 1)
    pending = due(store, iter([first, second]), datetime.now(CST), manual=True)
    assert next(pending) == first and not store.db.in_transaction
    assert not list(pending)
    report = health(store.root)
    assert report["observed"] == {"ts_daily": "20261222"}
    assert report["last_outcomes"] == {"ok": 2, "transient": 1, "no_event": 1}
    assert report["blocked"] == [[*first.id, "transient"]]
    assert (report["partitions"], report["interfaces"], report["rows"]) == (3, 1, 4)


def test_published_lookup_uses_current_head_without_scanning_unrelated_partitions(store):
    job = Job("cn_cpi", "202611", {})
    store.save(job, ["x"], [[1]], 1)
    store.save(job, ["x"], [[1], [2]], 1)
    accepted = store.published(job)
    assert accepted[0] == 2
    store.record(job, "transient")
    store.isolate(job, ["x"], [[3]], 1, "duplicate")
    store.save(Job(job.name, job.day, {}, "other"), ["x"], [[4]], 1)
    with store.db:
        store.db.executemany("INSERT INTO heads VALUES(?,?,?,?)",
                             [("unrelated", str(i), "", None) for i in range(2000)])
    # Abort any accidental full scan while allowing indexed lookups.
    store.db.set_progress_handler(lambda: 1, 1000)
    try:
        assert store.published(job) == accepted
        assert store.published(Job("cn_cpi", "202612", {})) is None
        with pytest.raises(RelayError, match="shrink"):
            store.save(job, ["x"], [[1]], 1)
    finally:
        store.db.set_progress_handler(None, 0)

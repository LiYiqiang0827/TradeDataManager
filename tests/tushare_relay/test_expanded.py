import csv
import fcntl
import json
import sqlite3
from datetime import date, datetime, timedelta
import pytest

from offlineDataManager.scripts.service.relay_sync import expanded as ex
from offlineDataManager.scripts.service.relay_sync.plan import catalog, default_names, plan
from offlineDataManager.scripts.service.relay_sync.store import Job, Store, CST, fetch_partition
from offlineDataManager.scripts.service.relay_sync.transport import RelayError
from offlineDataManager.scripts.service.relay_sync.monitor import inspect
from scripts.install_relay_job import plist


@pytest.fixture
def store(tmp_path):
    db = Store(tmp_path)
    yield db
    db.close()


def test_expansion_contract_and_dates(store):
    store.db.executescript(
        """
        CREATE TABLE tbl_cn_tradecal (cal_date,exchange,is_open);
        INSERT INTO tbl_cn_tradecal VALUES ('20261225','SSE',1),('20261226','SSE',0);
    """
    )
    meta = catalog()
    assert set(ex.CONTRACTS) <= set(default_names(meta))
    for api, fields in ex.CONTRACTS.items():
        assert set(fields.split()) <= set(meta[api]["columns"]), api
    today = date(2026, 12, 26)
    jobs, gaps = plan(
        meta, ex.CONTRACTS, today, today, today - timedelta(days=1), store.root / "catalog.sqlite3", []
    )
    assert not gaps
    assert len({j.id for j in jobs}) == len(jobs)
    for j in jobs:
        assert set(j.params) <= set(meta[j.name]["params"])
        if j.name in ex.SNAPSHOTS:
            assert j.day == "20261226"
        if j.name in ex.LAGGED or j.name in ex.SESSIONS:
            assert j.day == "20261225"
        if j.name in ex.ANNOUNCED:
            assert j.params == {"ann_date": j.day} and j.optional
    assert {j.variant for j in jobs if j.name == "stock_company"} == {"SSE", "SZSE", "BSE"}
    assert {j.variant for j in jobs if j.name == "fund_basic"} == {"E", "O"}
    assert len([j for j in jobs if j.name == "repurchase"]) == 2
    assert len([j for j in jobs if j.name == "ggt_top10"]) == 1


class Replies:
    def __init__(self, *pages):
        self.pages = iter(pages)

    def fetch(self, *args, **kwargs):
        return next(self.pages)


@pytest.mark.parametrize(
    "api,params,col",
    [
        ("fx_reserves", {"month": "202612"}, "month"),
        ("stock_hsgt", {"type": "HK_SZ"}, "type"),
        ("stock_company", {"exchange": "BSE"}, "exchange"),
        ("fund_basic", {"market": "O"}, "market"),
        ("report_rc", {"report_date": "20261225"}, "report_date"),
        ("st", {"pub_date": "20261225"}, "pub_date"),
        ("eco_cal", {"date": "20261225"}, "date"),
        ("new_share", {"start_date": "20261225", "end_date": "20261225"}, "ipo_date"),
        ("stk_surv", {"trade_date": "20261225"}, "surv_date"),
    ],
)
def test_wrong_scope(store, api, params, col):
    job = Job(api, "20261225", params)
    fields = ex.CONTRACTS[api].split()
    row = ["20261224" if k == col else "x" for k in fields]
    with pytest.raises(RelayError, match="scope_" + col):
        fetch_partition(store, Replies((fields, [row], False)), job, catalog()[api])
    assert not store.published(job)


def test_overlap_and_repeated_events(store):
    job = Job("top10_holders", "20261225", dict(ann_date="20261225"))
    cols = ["ts_code", "ann_date", "end_date", "holder_name", "hold_amount"]
    a = ["X", "20261225", "20260930", "A", 100]
    b = a[:3] + ["B", 50]
    c = a[:3] + ["C", 40]
    meta = dict(rpm=5, page=2)
    assert fetch_partition(store, Replies((cols, [a, b], True), (cols, [c], False)), job, meta) == "ok"
    assert (
        fetch_partition(store, Replies((cols, [a, b], True), (cols, [a], False)), job, meta)
        == "quarantine_page_overlap"
    )
    assert (
        fetch_partition(store, Replies((cols, [a, a], False), (cols, [], False)), job, meta)
        == "quarantine_duplicate"
    )
    assert store.published(job)[0] == 3


def test_ths_single_snapshot(store):
    cols = ex.CONTRACTS["ths_index"].split()
    job = Job("ths_index", "20261226", {})
    with pytest.raises(RelayError, match="snapshot_cap"):
        fetch_partition(store, Replies((cols, [["x"] * len(cols)], True)), job, catalog()[job.name])


def test_read_only_monitor(store, tmp_path):
    m = catalog()
    c = tmp_path / "control"
    c.mkdir()
    job = Job("repurchase", "20261225", {})
    store.save(job, ["a"], [[1]], 1)
    store.record(job, "quarantine_duplicate")
    store.record(Job("cb_call", "20261225", {}), "no_event")
    clock = datetime.now(CST) + timedelta(minutes=20)
    with sqlite3.connect(c / "relay_quota.sqlite3") as db:
        db.executescript("create table calls(at real); create table gates(scope,kind,until);")
        db.execute("insert into calls values(?)", (clock.timestamp() - 1,))
        db.execute("insert into gates values('','rate',?)", (clock.timestamp() + 10,))
    with (c / "worker.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        report = inspect(tmp_path, c, m, [job, Job("st", "20261225", {})], [], clock)
        assert report["running"] and not report["stalled"]
        assert report["quota"]["calls"] == 1 and report["quota"]["gates"]
        assert report["pending"] == {"st": 1}
        assert inspect(tmp_path, c, m, [], [], clock + timedelta(minutes=11))["stalled"]
    assert not inspect(tmp_path, c, m, [], [], clock)["running"]
    assert json.loads((c / "monitor.json").read_text())["rows"] == 1
    with (c / "coverage.csv").open(encoding="utf-8-sig") as f:
        rows = {r["接口"]: r["状态"] for r in csv.DictReader(f)}
    assert len(rows) == 257 and rows["cb_call"] == "仅无事件" and rows["repurchase"] == "已发布但有异常"
    assert store.db.execute("select count(*) from events").fetchone() == (3,)


def test_monitor_job_is_independent(tmp_path):
    task = plist(tmp_path, tmp_path, monitor=True)
    main = plist(tmp_path, tmp_path)
    assert task["Label"] != main["Label"]
    assert "StartCalendarInterval" not in task
    assert task["StartInterval"] == 300
    assert task["ProgramArguments"][-1] == "monitor"
    assert main["ProgramArguments"][-1] == "daily" and len(main["StartCalendarInterval"]) == 2


def test_scope_and_month_parameters(store):
    store.db.executescript(
        """
        CREATE TABLE tbl_cn_tradecal (cal_date,exchange,is_open);
        INSERT INTO tbl_cn_tradecal VALUES ('20261225','SSE',1);
    """
    )
    day = date(2026, 12, 25)
    jobs, _ = plan(
        catalog(),
        ["stock_hsgt", "fx_reserves", "gold_reserves", "cn_m", "hk_basic"],
        day,
        day,
        day,
        store.root / "catalog.sqlite3",
        [],
    )
    assert {j.params["type"] for j in jobs if j.name == "stock_hsgt"} == {
        "SH_HK",
        "SZ_HK",
        "HK_SH",
        "HK_SZ",
    }
    assert [j.params for j in jobs if j.name == "hk_basic"] == [dict(list_status="L")]
    assert [j.params for j in jobs if j.name == "fx_reserves"] == [
        dict(month="202610"),
        dict(month="202611"),
    ]
    assert [j.params for j in jobs if j.name == "cn_m"] == [dict(m="202610"), dict(m="202611")]


def test_research_report_can_be_industry_wide(store):
    j = Job("research_report", "20261221", {"trade_date": "20261221"})
    cols = ["trade_date", "title", "inst_csname", "report_type", "ts_code"]
    page = (cols, [["20261221", "分析", "机构", "行业研报", None]], False)
    assert fetch_partition(store, Replies(page), j, catalog()[j.name]) == "ok"


def test_holdertrade_keeps_distinct_windows(store):
    from offlineDataManager.scripts.service.relay_sync.plan import dated_jobs

    (job,) = dated_jobs("stk_holdertrade", date(2026, 12, 24), [])
    cols = job.fields.split(",")
    assert cols[-2:] == ["begin_date", "close_date"]
    row = ["X", "20261224", "A", "P", "IN", 100, 1, 200, 2, 10, 10000, "20260101", "20260103"]
    page = (cols, [row, row[:-1] + ["20260104"]], False)
    assert fetch_partition(store, Replies(page), job, catalog()[job.name]) == "ok"
    with pytest.raises(RelayError, match="fields"):
        fetch_partition(store, Replies((cols[:-2], [row[:-2]], False)), job, catalog()[job.name])
    assert store.published(job)[0] == 2


def test_late_rate_and_tdx_warnings(store):
    from offlineDataManager.scripts.service.relay_sync.__main__ import due
    from offlineDataManager.scripts.service.relay_sync.quality import health

    day = "20261225"
    store.save(Job("tdx_index", day, {}), ["ts_code"], [["A"]], 1)
    store.save(Job("tdx_daily", day, {}), ["ts_code"], [["A"], ["B"]], 1)
    rate = Job("hibor", day, {"date": day}, optional=True)
    store.record(rate, "no_event")
    store.db.execute("UPDATE events SET checked_at='2026-12-26T10:00:00+08:00'")
    store.db.commit()
    assert list(due(store, [rate], datetime(2027, 1, 4, 10, tzinfo=CST))) == [rate]
    assert not list(due(store, [rate], datetime(2027, 1, 10, 10, tzinfo=CST)))
    assert ["tdx_index", day, "directory_only", 0, "bars_only", 1] in health(store.root)["warnings"]

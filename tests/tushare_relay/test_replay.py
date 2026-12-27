from contextlib import closing
from datetime import date
from unittest.mock import Mock

import pytest

from coreClient.tushare_relay import get_relay_range, get_relay_schema
from offlineDataManager.scripts.service.relay_sync import replay as r, eligibility
from offlineDataManager.scripts.service.relay_sync.store import Store
from offlineDataManager.scripts.service.relay_sync.transport import RelayError


def test_legacy_gap_types_and_sparse_news():
    data = {
        "margin": dict(groups={"SSE": dict(missing_dates=["20260106"])}),
        "moneyflow": dict(day_counts={"20260105": 2, "20260106": 99}, missing_dates=["20251231"]),
        "daily": dict(day_counts={"20260105": 100, "20260106": 100}),
        "margin_detail": dict(day_counts={"20260105": 100, "20260106": 48, "20260107": 99}),
        "news": dict(groups={v: dict(review_dates=days, missing_dates=[]) for v, days in (
            ("cls", []), ("sina", ["20260105"]))}),
    }
    gaps = r.gaps_from_audit(data)
    assert gaps["margin"] == ["20260106"]
    assert gaps["moneyflow"] == ["20260105", "20251231"]
    assert gaps["margin_detail"] == ["20260106"]
    job = r.pick(None, None, "news", gaps["news"], {}, {"audit": data}).job
    assert job.variant == "sina"
    assert job.params == dict(src="sina", start_date="2026-01-05 00:00:00", end_date="2026-01-05 23:59:59")


def test_completed_periods_and_split_windows():
    dates = ["20260107", "20260106", "20260105", "20251231", "20251230"]
    assert r.period_ends(dates, date(2026, 1, 7), True) == ["20251231"]
    assert r.period_ends(dates, date(2026, 1, 7), False) == ["20251231"]
    assert r.pick(None, None, "shibor", dates, {}, {}).dates == tuple(dates[:3])
    cache = {"index": {"000001.SH": ("20150101", "99991231")}}
    req = r.scoped_request(None, None, "idx_mins", dates, {}, cache)
    assert req.dates == tuple(dates[:3]) and req.job.variant == "000001.SH"
    assert req.job.params["start_date"] == "2026-01-05 00:00:00"
    assert r.pick(None, None, "slb_sec", ["20230602", "20230601", "20230531"], {}, {}).job.day == "20230601"


def test_replay_rejects_wrong_index_and_duplicate_constituent(tmp_path):
    client = Mock()
    day = "20260106"
    with closing(Store(tmp_path)) as store:
        req = r.pick(store.db, tmp_path, "index_weight", [day], {}, {
            "index": {"000001.SH": ("20150101", "99991231")}})
        fields = ["trade_date", "con_code", "index_code", "weight"]
        for rows, kind in (
            ([[day, "S", "000300.SH", 1]], "scope_index_code"),
            ([[day, "S", "000001.SH", i] for i in (1, 2)], "duplicate_key"),
        ):
            client.fetch.return_value = fields, rows, False
            with pytest.raises(RelayError, match=kind):
                r.execute(store, client, req)
        assert not store.published(req.job)
        client.fetch.return_value = fields, [[day, "S", "000001.SH", 2]], False
        assert r.execute(store, client, req) == "ok"
    assert get_relay_range("index_weight", day, day, "000001.SH", root=tmp_path).weight.tolist() == [2]
    with pytest.raises(ValueError, match="variant"):
        get_relay_range("idx_mins", day, day, root=tmp_path)
    assert "on" in get_relay_schema("shibor")["columns"]


def test_eligibility_is_one_off_and_samples_never_publish(tmp_path, monkeypatch):
    assert len(eligibility.CHECKS) == 28 and not any(n.startswith("p_") for n in eligibility.CHECKS)
    monkeypatch.setattr(eligibility, "CHECKS", {"concept": {}, "bo_daily": {"date": "20191001"}})
    out = tmp_path / "check.json"
    client = Mock()
    client.fetch.side_effect = [RelayError("invalid"), (["date"], [["20191001"]], True)]
    for i in range(2):
        eligibility.recheck(client, Mock(), out)
    assert client.fetch.call_count == 2
    assert sorted(r["state"] for r in eligibility.json.loads(out.read_text()).values()) == ["invalid", "sample"]
    assert not (tmp_path / "catalog.sqlite3").exists()



def test_late_release_retry_after_three_days_only_once():
    from datetime import datetime
    clock = datetime(2026, 1, 7, 22, tzinfo=r.CST)
    first = ("no_event", "2026-01-04T22:00:00+08:00")
    assert r.retry_empty("20260104", first, clock)
    assert not r.retry_empty("20260104", ("no_event", clock.isoformat()), clock)
    assert not r.retry_empty("20260104", ("ok", first[1]), clock)
    assert not r.retry_empty("20251215", first, clock)
    assert set(get_relay_schema("idx_mins")["params"]) == {"ts_code","freq","start_date","end_date"}


@pytest.mark.parametrize("name", ["weekly", "monthly", "moneyflow"])
def test_retry_pins_sample_and_preserves_schema_checks(tmp_path, name):
    from datetime import datetime, timedelta
    from offlineDataManager.scripts.service.relay_sync import history

    day = "20261130"
    fields = "ts_code trade_date amount change close high low open pct_chg pre_close vol".split()
    if name == "moneyflow":
        fields = ["ts_code", "trade_date"] + [
            f"{category}_{unit}" for category in
            "buy_elg buy_lg buy_md buy_sm net_mf sell_elg sell_lg sell_md sell_sm".split()
            for unit in ("amount", "vol")
        ]
    a = ["A", day, *range(len(fields)-2)]
    b = ["B", day, *range(len(fields)-2)]
    with closing(Store(tmp_path)) as store:
        req = r.pick(store.db, tmp_path, name, [day], {}, {})
        store.record(req.job, "schema", pages=2)
        at = datetime.fromisoformat(store.db.execute("SELECT checked_at FROM events").fetchone()[0])
        assert not history.still_needed(store.db, req, clock=at+timedelta(hours=23))
        assert history.still_needed(store.db, req, clock=at+timedelta(days=1))
        client = Mock()
        client.fetch.side_effect = [(fields, [a], True), (fields[::-1], [b[::-1]], False)]
        with pytest.raises(RelayError, match="schema_order"):
            r.execute(store, client, req)
        assert not store.published(req.job)
        assert all(set(c.kwargs["fields"].split(",")) == set(fields) for c in client.fetch.call_args_list)
        store.record(req.job, "schema_order", pages=2)
        assert not history.still_needed(store.db, req, clock=at+timedelta(days=3))
        client.fetch.side_effect = [(fields, [a], True), (fields, [b], False)]
        assert r.execute(store, client, req) == "ok"
        assert store.published(req.job)[0] == 2


def test_partial_margin_rechecks_once_without_dropping_venues(tmp_path):
    from datetime import datetime, timedelta
    from offlineDataManager.scripts.service.relay_sync import history

    day = "20261225"
    clock = datetime(2026, 12, 28, 21, 30, tzinfo=r.CST)
    fields = ["trade_date", "exchange_id", "rzye"]
    sse, szse = [day, "SSE", 12], [day, "SZSE", 13]
    client = Mock()
    with closing(Store(tmp_path)) as store:
        req = r.pick(store.db, tmp_path, "margin", [day], {}, {})
        store.save(req.job, fields, [sse], 1)
        store.db.execute("UPDATE events SET checked_at=?", ((clock - timedelta(days=2)).isoformat(),))
        store.db.commit()
        assert r.margin_review(store.db, tmp_path, clock) == ({day: ["SZSE"]}, [day])
        assert not history.still_needed(store.db, req, clock=clock-timedelta(seconds=1))
        assert history.still_needed(store.db, req, clock=clock)
        client.fetch.return_value = fields, [szse], False
        with pytest.raises(RelayError, match="shrink"):
            r.execute(store, client, req)
        assert store.published(req.job)[0] == 1
        client.fetch.return_value = fields, [sse, szse], False
        assert r.execute(store, client, req) == "ok"
        assert not history.still_needed(store.db, req, clock=clock)
        assert r.margin_review(store.db, tmp_path, clock) == ({}, [])


def test_member_scopes_rotate_across_dates_and_reject_other_industries(tmp_path):
    from datetime import datetime

    day = datetime.now(r.CST).strftime("%Y%m%d")
    prior = {("20180102", "Y"): ("page_overlap", "2018-01-02T10:00:00+08:00"),
             ("20180102", "801010.SI-Y"): ("ok", "2018-01-02T11:00:00+08:00")}
    with closing(Store(tmp_path)) as store:
        assert not r.pick(store.db, tmp_path, "index_member", [day], prior, {})
        store.save(r.Job("index_classify", day, {}, "L1"), ["index_code", "level"],
                   [["801010.SI", "L1"], ["801020.SI", "L1"]], 1)
        req = r.pick(store.db, tmp_path, "index_member", [day], prior, {})
        assert req.job.variant == "801010.SI-N"
        assert req.job.params == {"index_code": "801010.SI", "is_new": "N"}
        fields = ["index_code", "con_code", "in_date", "out_date", "is_new"]
        client = Mock()
        client.fetch.return_value = fields, [["801020.SI", "S", "20100101", "20150101", "N"]], False
        with pytest.raises(RelayError, match="scope_index_code"):
            r.execute(store, client, req)
        assert not store.published(req.job)
        client.fetch.return_value = fields, [["801010.SI", "S", "20100101", "20150101", "N"]], False
        assert r.execute(store, client, req) == "ok"
        assert store.published(req.job)[0] == 1

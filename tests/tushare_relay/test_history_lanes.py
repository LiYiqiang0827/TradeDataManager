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
    monkeypatch.setattr(h.ordered_history, "GROUPS", (("A", "bak_basic weekly stk_premarket st"), ("B","margin")))
    barrier = Barrier(3, timeout=5)
    live, claimed = [], []

    def run(store, client, control, report, *, targets, **kwargs):
        category, name = next(targets)
        claimed.append(name)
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

    assert lanes.run_parallel(root, tmp_path, run, 16) == 0
    assert sorted(claimed) == sorted(["bak_basic", "stk_premarket", "st", "margin"])
    assert {x["api"] for x in live[0]["lanes"]} == {"bak_basic","stk_premarket","st"}
    assert live[0]["state"] == "running" and live[0]["workers"] == 16
    final = json.loads((tmp_path/"history.json").read_text())
    assert final["workers"] == 0 and final["outcomes"] == {"ok":3}
    with closing(h.Store(root)) as store:
        assert store.db.execute("SELECT count(*) FROM published").fetchone()[0] == 3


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

from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from offlineDataManager.scripts.service.relay_sync import ordered_history, tdx_tail
from offlineDataManager.scripts.service.relay_sync.store import Job
from offlineDataManager.scripts.service.relay_sync.transport import RelayError


def test_ths_hot_yields_a_lane_after_empty_first_pages(monkeypatch):
    monkeypatch.setattr(ordered_history, "GROUPS", (("test", "ths_hot us_income"),))
    targets = ordered_history.Targets()
    q = ordered_history.Queue(parallel=True, targets=targets)
    q.current = next(targets)
    for _ in range(targets.RECENT_TURN):
        q.completed("ths_hot", "no_event")
    assert q.current is None
    assert list(targets) == [("test", "us_income"), ("test", "ths_hot")]


@pytest.mark.parametrize("error", [None, "page_overlap", "member_count", "review_changed",
                                   "review_conflict", "board_scope", "duplicate_member"])
def test_tail_requires_matching_scoped_queries_and_directory(monkeypatch, error):
    day = "20261130"
    fields = ["ts_code", "trade_date", "con_code", "con_name"]
    job = Job("tdx_member", day, {"trade_date": day})
    store = SimpleNamespace(db=Mock(), root=None)
    store.db.execute.side_effect = [[], [("20261201",)]]
    data = {
        "tdx_index": pd.DataFrame({"ts_code": ["A", "B"], "idx_count": [100000, 3001]}),
        "tdx_daily": pd.DataFrame({"ts_code": ["B", "C"]}),
        "tdx_member": pd.DataFrame({"ts_code": ["D"]}),
    }
    monkeypatch.setattr(tdx_tail, "read", lambda api, *args, **kw: data[api])
    prefix = [["A", day, str(i), ""] for i in range(100000)]
    page = [["B" if i < 2989 else "C", day, str(i), ""] for i in range(3000)]
    prefix.extend(page[:2000])
    if error == "page_overlap":
        prefix[-1] = ["B", day, "x", ""]
    if error == "duplicate_member":
        prefix[1] = prefix[0]
    extra = [["B", day, "2999", ""], ["B", day, "3000", ""]]
    full = {"B": page[:2989] + extra, "C": page[2989:], "D": []}
    data["tdx_index"].loc[1, "idx_count"] = len(full["B"]) + int(error == "member_count")
    if error == "review_conflict":
        full["B"] = full["B"][1:]
    if error == "board_scope":
        full["B"] = [["B", "20261020", "0", ""]]

    class Client:
        def fetch(self, name, params, rpm):
            assert rpm == 10 and params["trade_date"] == day
            if "ts_code" not in params:
                assert params["offset"] == 100000
                return fields, page, True
            codes = params["ts_code"].split(",")
            rows = [r for k in codes for r in full[k]]
            if error == "review_changed" and len(codes) > 1 and "C" in codes:
                rows = rows[:-1]
            return fields, rows[:3000], len(rows) >= 3000

    if error:
        with pytest.raises(RelayError) as exc:
            tdx_tail.complete(store, Client(), job, fields, prefix, 10)
        assert exc.value.kind == error
    else:
        rows, calls = tdx_tail.complete(store, Client(), job, fields, prefix, 10)
        assert calls == 7 and len(rows) == 103002
        assert rows[:100000] == prefix[:100000]

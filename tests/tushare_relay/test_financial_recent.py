from contextlib import closing
from datetime import date, datetime
from unittest.mock import Mock

import pytest

from offlineDataManager.scripts.service.relay_sync import financial_history as fh, history as h
from offlineDataManager.scripts.service.relay_sync.store import Store

END = date(2026, 1, 8)
CUTOFF = datetime(2026, 1, 8, 22, tzinfo=h.CST)
CAT = h.catalog()


def previous(store, monkeypatch, api, n=40):
    stocks = [(f"{i:05}.HK", "20251201", "99991231") for i in range(n)]
    monkeypatch.setattr(h.supplement, "scopes", lambda *args: stocks)
    spans = [(code, lo, "20260107") for code, lo, _ in stocks]
    job = fh.request(api, spans).job
    fh.history_write.commit(store, Mock(), job, [], 1, windows=spans)
    return [s[0] for s in stocks]


@pytest.mark.parametrize("api", ["income", "fina_indicator", "margin_coll", "hk_income",
                                 "hk_fina_indicator", "us_income", "us_cashflow"])
def test_recent_empty_batch_rotates_and_resumes_individually(tmp_path, monkeypatch, api):
    ordered = h.ordered_history
    monkeypatch.setattr(ordered, "GROUPS", (("test", api + " us_balancesheet"),))
    targets = ordered.Targets()
    guard, report = Mock(fast_history=True), {}
    guard.fetch.return_value = [], [], False
    with closing(Store(tmp_path)) as store:
        codes = previous(store, monkeypatch, api)
        queue = ordered.Queue(parallel=True, targets=targets)
        singles = []
        while True:
            req, = queue.next(store, CUTOFF, set(), report)
            if req.job.name != api:
                assert req.job.name == "us_balancesheet"
                break
            if len(req.spans) == 1:
                singles.append(req.spans[0][0])
            fh.execute(store, guard, req, CAT[api], queue.financial, report)
        assert singles == codes[:4]
        assert report["recent_pending"][api] == 36
        assert report["financial_windows"] == 4
        assert not store.db.execute("SELECT 1 FROM heads").fetchone()
    # Restarting cannot infer any missing company's data from a group miss.
    with closing(Store(tmp_path)) as store:
        assert [s[0] for s in fh.pending(store.db, api, END)] == codes[4:]
        retry = ordered.Queue(parallel=True, targets=targets)
        for code in codes[4:32]:
            req, = retry.next(store, CUTOFF, set(), {})
            assert req.spans == ((code, "20260108", "20260108"),)
            fh.execute(store, guard, req, CAT[api], retry.financial, {})
        assert [s[0] for s in fh.pending(store.db, api, END)] == codes[32:]
        del retry
        assert not fh.Plan(store.db, api, END).remaining_recent


def test_hints_match_only_still_open_exact_windows(tmp_path, monkeypatch):
    with closing(Store(tmp_path)) as store:
        api = "hk_income"
        codes = previous(store, monkeypatch, api)
        guard = Mock(fast_history=True)
        guard.fetch.return_value = [], [], False
        queue = fh.Plan(store.db, api, END, recent_limit=32)
        req = queue.next()
        fh.execute(store, guard, req, CAT[api], queue, {})
        assert len(fh.pending(store.db, api, END)) == len(codes)
        assert fh.Plan(store.db, api, END).next().spans == req.spans[:1]
        # With a changed cutoff the gap can be queried in one wider batch.
        later = fh.Plan(store.db, api, date(2026, 1, 9)).next()
        assert len(later.spans) == len(req.spans)
        assert later.dates == ("20260109", "20260108")


def test_first_turn_publishes_positive_companies_keeps_others_pending(tmp_path, monkeypatch):
    with closing(Store(tmp_path)) as store:
        api = "hk_income"
        codes = previous(store, monkeypatch, api)
        guard = Mock(fast_history=True)
        fields = ["ts_code", "end_date", "ind_name", "ind_value"]
        queue = fh.Plan(store.db, api, END, recent_limit=32)
        req = queue.next()
        guard.fetch.return_value = fields, [[codes[6], "20260108", "a", 1]], False
        fh.execute(store, guard, req, CAT[api], queue, {})
        missing = [s[0] for s in fh.pending(store.db, api, END)]
        assert codes[6] not in missing and len(missing) == 39
        assert store.db.execute("SELECT variant FROM heads").fetchall() == [(codes[6],)]
        assert queue.remaining_recent == 8 + 5

from unittest.mock import Mock

import pytest

from offlineDataManager.scripts.service.relay_sync import store as s
from offlineDataManager.scripts.service.relay_sync.plan import catalog
from offlineDataManager.scripts.service.relay_sync.transport import RelayError
from offlineDataManager.scripts.service.relay_sync.verified_snapshots import reconcile

API = "stk_holdernumber"
META = catalog()[API]
DAY = "20260601"
JOB = s.Job(API, DAY, {"ann_date": DAY})
COLS = list(META["columns"])
ROW = ["000001.SZ", DAY, "20260331", 120]


def test_two_full_reads_keep_raw_and_only_publish_unique(tmp_path):
    client = Mock()
    client.fast_history = False
    client.fetch.side_effect = [
        (COLS, [ROW, ROW], False), (COLS[::-1], [ROW[::-1], ROW[::-1]], False)]
    store = s.Store(tmp_path)
    try:
        assert s.fetch_partition(store, client, JOB, META) == "ok"
        assert store.db.execute("select state,n from events order by id").fetchall() == [
            ("quarantine_duplicate", 2), ("ok", 1)]
        assert len(s.read(API, DAY, root=tmp_path)) == 1
    finally:
        store.close()


@pytest.mark.parametrize("other", [[ROW], [ROW, ROW, ROW],
    [ROW, ROW[:-1] + [121]], [["000001.SZ", "20260531", "20260331", 120]] * 2])
def test_reject_different_response(other):
    with pytest.raises(RelayError):
        reconcile(JOB, COLS, [ROW, ROW], COLS, other, META)


def test_cannot_remove_conflicting_values_or_events():
    for job, rows in [(JOB, [ROW, ROW, ROW[:-1] + [121]]),
                      (s.Job("pledge_detail", DAY, JOB.params), [ROW, ROW])]:
        with pytest.raises(RelayError):
            reconcile(job, COLS, rows, COLS, rows, META)


def test_does_not_publish_incomplete_second_page(tmp_path):
    client = Mock()
    client.fast_history = False
    client.fetch.side_effect = [(COLS, [ROW, ROW], False),
                                (COLS, [ROW, ROW], True), ([], [], False)]
    store = s.Store(tmp_path)
    try:
        assert s.fetch_partition(store, client, JOB, META) == "quarantine_duplicate"
        assert not store.published(JOB)
    finally:
        store.close()


def test_suspension_replay_verifies_each_reason(tmp_path):
    from offlineDataManager.scripts.service.relay_sync import replay, supplement

    job = s.Job("suspend", DAY, {"suspend_date": DAY})
    req = supplement.Request(job, "suspend_date", (DAY,), "daily_date")
    cols = ["ts_code", "suspend_date", "resume_date", "ann_date", "suspend_reason", "reason_type"]
    row = ["000001.SZ", DAY, None, DAY, "A", "1"]
    data = [row, row, row[:4] + ["B", "1"]]
    client = Mock(fast_history=False)
    client.fetch.return_value = cols, data, False
    store = s.Store(tmp_path)
    try:
        assert replay.execute(store, client, req) == "ok"
        assert store.published(job)[0] == 2
        assert client.fetch.call_count == 3
        assert [x.args[1]["limit"] for x in client.fetch.call_args_list[-2:]] == [3000, 6000]
    finally:
        store.close()


def test_parallel_snapshot_keeps_both_results_on_coordinator(tmp_path):
    from offlineDataManager.scripts.service.relay_sync.history_pool import PendingPartition

    staged = PendingPartition(JOB)
    client = Mock(fast_history=True)
    client.fetch.side_effect = [(COLS, [ROW, ROW], False),
                                (COLS[::-1], [ROW[::-1], ROW[::-1]], False)]
    s.fetch_partition(staged, client, JOB, META)
    with pytest.raises(RelayError, match="scope_date"):
        staged.save(JOB, COLS, [ROW], 3)
    store = s.Store(tmp_path)
    try:
        assert staged.commit(store) == "ok"
        assert store.db.execute("SELECT state,n FROM events ORDER BY id").fetchall() == [
            ("quarantine_duplicate", 2), ("ok", 1)]
    finally:
        store.close()

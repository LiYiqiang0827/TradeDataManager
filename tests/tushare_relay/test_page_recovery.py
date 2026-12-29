from unittest.mock import Mock
import pytest

from offlineDataManager.scripts.service.relay_sync import supplement as s
from offlineDataManager.scripts.service.relay_sync.history_lock import history_slot

DAY = "20261225"
API = "ccass_hold_detail"
FIELDS = ["ts_code", "trade_date", "col_participant_id", "col_shareholding"]


def test_ccass_uses_actual_offset_across_gateway_cap_and_serializes(tmp_path):
    with history_slot(tmp_path, API) as held, history_slot(tmp_path, API) as competing:
        assert held and not competing
    client = Mock()
    rows = [["00001.HK", DAY, str(i), i] for i in range(101)]
    client.fetch.side_effect = [(FIELDS, rows[:100], False), (FIELDS, rows[100:], None), (FIELDS, [], False)]
    req = s.build_request(API, s.SPECS[API], (DAY,))
    _, buckets, pages = s.collect(client, req, s.catalog()[API])
    assert buckets[DAY] == rows and pages == 3
    assert [c.args[1]["offset"] for c in client.fetch.call_args_list] == [0, 100, 101]
    assert all(c.args[1]["limit"] == 6000 and c.kwargs["rpm"] == 5 for c in client.fetch.call_args_list)


def test_ccass_rejects_conflicting_keys_and_unfinished_pagination():
    client = Mock()
    rows = [["00001.HK", DAY, "A", i] for i in range(2)]
    client.fetch.return_value = (FIELDS, rows, False)
    req = s.build_request(API, s.SPECS[API], (DAY,))
    with pytest.raises(s.RelayError, match="duplicate_key"):
        s.collect(client, req, s.catalog()[API])
    client.fetch.return_value = (FIELDS, rows[:1], True)
    with pytest.raises(s.RelayError, match="page_limit"):
        s.collect(client, req, s.catalog()[API], max_pages=1)


def test_disclosed_holdings_never_advance_whole_day(tmp_path):
    from contextlib import closing
    from offlineDataManager.scripts.service.relay_sync import page_recovery as p

    with closing(s.Store(tmp_path)) as store:
        store.save(s.Job("ccass_hold", DAY, {}), ["trade_date", "ts_code", "hold_nums"],
                   [[DAY, "00001.HK", "23"], [DAY, "00002.HK", "3"]], 1)
        req, total = p.next_detail(store.db, tmp_path)
        assert req.job.variant == "disclosed-00001.HK" and total == 23
        client = Mock()
        rows = [["00001.HK", DAY, None, 10, "named"]]
        client.fetch.return_value = (FIELDS + ["col_participant_name"], rows, False)
        data = s.collect(client, req, s.catalog()[API])
        p.validate(req, data[1], total)
        s.publish(store, req, *data)
        assert not store.published(s.Job(API, DAY, {}))
        assert p.next_detail(store.db, tmp_path)[0].job.variant == "disclosed-00002.HK"
        with pytest.raises(s.RelayError, match="participant_count"):
            p.validate(req, data[1], 0)


def test_detail_planning_limits_latest_attempt_to_day_and_variant(tmp_path):
    from contextlib import closing
    from offlineDataManager.scripts.service.relay_sync import page_recovery as p

    with closing(s.Store(tmp_path)) as store:
        store.save(s.Job("ccass_hold", DAY, {}), ["trade_date", "ts_code", "hold_nums"],
                   [[DAY, "00001.HK", "23"], [DAY, "00002.HK", "3"]], 1)
        first = s.Job(API, DAY, {}, "disclosed-00001.HK")
        store.record(first, "quarantine_count")
        store.record(first, "transient")
        store.record(s.Job(API, "20261224", {}, first.variant), "ok")
        store.record(s.Job("other", DAY, {}, first.variant), "ok")
        req, total = p.next_detail(store.db, tmp_path)
        assert req.job.id == first.id and total == 23
        store.record(first, "no_event")
        assert p.next_detail(store.db, tmp_path)[0].job.variant == "disclosed-00002.HK"

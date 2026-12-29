from contextlib import closing
import sqlite3

import pandas as pd
import pytest

from coreClient.relay_inventory import get_relay_inventory
from offlineDataManager.scripts.service.relay_sync import replay
from offlineDataManager.scripts.service.relay_sync.plan import catalog


@pytest.fixture
def offline(tmp_path):
    for source in ("relay", "minutes"):
        (tmp_path / ("tushare_" + source)).mkdir()
    with closing(sqlite3.connect(tmp_path / "tushare_relay/catalog.sqlite3")) as db:
        db.executescript("""
            CREATE TABLE events(id INTEGER PRIMARY KEY,api,day,variant,state,n,checked_at);
            CREATE TABLE heads(event_id INTEGER);
            CREATE VIEW published AS SELECT e.* FROM events e JOIN heads h ON h.event_id=e.id;
            CREATE VIEW latest AS SELECT * FROM events WHERE id IN (
                SELECT max(id) FROM events GROUP BY api,day,variant
            );
            INSERT INTO events VALUES
              (1,'ts_member','20251230','','ok',10,'2025-12-30T22:00'),
              (2,'ts_member','20260105','','ok',12,'2026-01-05T22:00'),
              (3,'ts_member','20260105','','quarantine_count',5,'2026-01-06T22:00'),
              (4,'hibor','20260105','','empty',0,'2026-01-05T22:00'),
              (5,'pledge_detail','20260105','','no_event',0,'2026-01-05T22:00');
            INSERT INTO heads VALUES(1),(2);
        """)
    with closing(sqlite3.connect(tmp_path / "tushare_minutes/catalog.sqlite3")) as db:
        db.executescript("""
            CREATE TABLE jobs(id INTEGER PRIMARY KEY,api,lo,hi,state,attempts,n,checked);
            INSERT INTO jobs VALUES
              (1,'stk_mins','20251201','20251231','ok',2,500,'2026-01-07T10:00'),
              (2,'stk_mins','20260105','20260108','empty',1,0,'2026-01-08T10:00'),
              (3,'stk_mins','20240102','20240131','pending',0,0,NULL),
              (4,'etf_mins','20260105','20260108','pending',0,0,NULL);
        """)
    return tmp_path


def test_relay_counts_published_heads_separately_from_latest_attempt(offline):
    result = get_relay_inventory(root=offline)
    assert result.api.is_unique
    assert set(result.api) == set(catalog()) | {"stk_mins"} | set(replay.RULES)
    by_api = result.set_index("api")
    assert by_api.loc["shibor", "status"] == "unattempted"
    member = by_api.loc["ts_member"]
    assert member.status == "published"
    assert (member.published_partitions, member.published_rows) == (2, 22)
    assert (member.first_date, member.last_date) == ("20251230", "20260105")
    assert (member.attempted_partitions, member.error_partitions) == (2, 1)
    assert (member.latest_state, member.last_checked_at) == ("quarantine_count", "2026-01-06T22:00")
    assert by_api.loc["hibor", "status"] == "unpublished"
    assert by_api.loc["pledge_detail", "status"] == "unpublished"
    assert by_api.loc["pledge_detail", "no_event_partitions"] == 1
    assert by_api.loc["pledge_detail", "error_partitions"] == 0
    assert by_api.loc["ts_index", "status"] == "unattempted"


def test_minute_jobs_exclude_pending_and_unsuccessful_windows(offline):
    selected = get_relay_inventory(["stk_mins", "etf_mins"], root=offline).set_index("api")
    assert len(selected) == 2
    stock = selected.loc["stk_mins"]
    assert (stock.source, stock.unit, stock.status) == ("minutes", "window", "published")
    assert (stock.published_partitions, stock.published_rows) == (1, 500)
    assert (stock.first_date, stock.last_date) == ("20251201", "20251231")
    assert (stock.attempted_partitions, stock.pending_windows, stock.latest_state) == (2, 1, "empty")
    assert selected.loc["etf_mins", "status"] == "unattempted"
    assert selected.loc["etf_mins", "pending_windows"] == 1
    assert pd.isna(selected.loc["etf_mins", "latest_state"])


def test_absent_catalog_is_not_unattempted_and_does_not_create_files(tmp_path):
    missing = tmp_path / "missing"
    row = get_relay_inventory("ts_member", root=missing).iloc[0]
    assert row.status == "unavailable" and pd.isna(row.published_rows)
    assert not missing.exists()
    assert get_relay_inventory("unknown_api", root=missing).empty


def test_filter_skips_unrelated_database_and_uses_read_only_connections(offline, monkeypatch):
    connect = sqlite3.connect
    opened = []

    def observe(database, **kwargs):
        assert kwargs["uri"] and database.endswith("?mode=ro")
        opened.append(database)
        return connect(database, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", observe)
    row = get_relay_inventory("stk_mins", root=offline).iloc[0]
    assert row.published_rows == 500
    assert len(opened) == 1 and "tushare_minutes" in opened[0]


def test_discover_api_scope_and_empty_days(tmp_path):
    from coreClient.relay_inventory import get_relay_partitions
    from offlineDataManager.scripts.service.relay_sync.store import Store, Job

    with closing(Store(tmp_path / "tushare_relay")) as store:
        job = Job("balancesheet", "20261024", {}, "000001.SZ")
        store.save(job, ["ann_date"], [["20261024"]], 1)
        store.record(job, "quarantine_shrink")
        store.record(Job("balancesheet", "20261025", {}, "000001.SZ"), "no_event")
    f = get_relay_partitions("balancesheet", "2026-10-24", "20261025", root=tmp_path)
    assert f.variant.tolist() == ["000001.SZ", "000001.SZ"]
    assert f.published_rows.tolist() == [1, 0]
    assert f.latest_state.tolist() == ["quarantine_shrink", "no_event"]
    with pytest.raises(ValueError):
        get_relay_partitions("balancesheet", "20261025", "20261024", root=tmp_path)


def test_discover_overlapping_minute_windows(offline):
    from coreClient.relay_inventory import get_relay_partitions
    with closing(sqlite3.connect(offline / "tushare_minutes/catalog.sqlite3")) as db, db:
        db.execute("ALTER TABLE jobs ADD COLUMN code TEXT DEFAULT '000001.SZ'")
    f = get_relay_partitions("stk_mins", "20251231", "20260105", root=offline)
    assert f.latest_state.tolist() == ["ok", "empty"]
    assert f.published_rows.tolist() == [500, 0]
    pending = get_relay_partitions("etf_mins", "20260105", "20260105", root=offline)
    assert pending.latest_state.tolist() == ["pending"] and pending.published_rows.tolist() == [0]


def test_summary_matches_latest_attempts_across_sparse_ids_and_scope(offline):
    from offlineDataManager.scripts.service.relay_sync.catalog_summary import summarize

    with closing(sqlite3.connect(offline / "tushare_relay/catalog.sqlite3")) as db:
        db.executescript("""
            INSERT INTO events VALUES
              (8191,'us_etf_daily','20260105','','ok',8,'2026-01-06T10:00'),
              (8192,'us_etf_daily','20260105','ABC','ok',2,'2026-01-06T10:00'),
              (4294967297,'ts_member','20251230','','no_event',0,'2026-01-06T22:00');
            INSERT INTO heads VALUES(8191),(8192);
        """)
        summary = summarize(db)
        assert summary.published["us_etf_daily"] == [2, 10, "20260105", "20260105"]
        assert summary.blocked == [list(r) for r in db.execute(
            "SELECT api,day,variant,state FROM latest WHERE state NOT IN ('ok','no_event') ORDER BY 1,2,3"
        )]
        assert summary.checked == "2026-01-06T22:00"
    rows = get_relay_inventory(root=offline).set_index("api")
    assert rows.loc["ts_member", "latest_state"] == "no_event"
    etf = rows.loc["us_etf_daily"]
    assert (etf.published_partitions, etf.published_rows, etf.error_partitions) == (1, 2, 1)
    assert etf.latest_state == "ok"

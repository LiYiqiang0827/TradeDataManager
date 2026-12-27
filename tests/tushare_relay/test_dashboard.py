from contextlib import closing
from datetime import datetime, timedelta
import json
import sqlite3

from offlineDataManager.scripts.service.relay_sync import dashboard as d
from offlineDataManager.scripts.service.relay_sync.store import Job, Store


def test_groups_and_distinct_results(tmp_path):
    assert len(d.NAMES) == len(set(d.NAMES)) == 247
    assert len(d.GROUPS) == 13 and len(d.PAGES) == 192
    assert set(d.PAGES) <= set(d.NAMES)
    assert all((d.ASSETS / f).is_file() for f in ("index.html", "app.js", "style.css"))
    job = Job("bak_basic","20260106",{})
    with closing(Store(tmp_path)) as store:
        store.save(job, ["ts_code"], [["A"]], 1)
        store.save(job, ["ts_code"], [["A"],["B"]], 1)
        store.record(job, "transient")
        store.record(Job("bak_basic","20151231",{}), "empty")
        store.record(Job("bak_basic","20260107",{}), "empty")
        store.record(Job("new_share","20260106",{}), "no_event")
        store.record(Job("stock_st","20260106",{},"manual-1"), "no_event")
        goals = {api: ({"20260106","20260107"},{""},"天") for api in ("bak_basic","new_share")}
        data = d.rows_for(store.db,goals,{})
        a = data["bak_basic"]
        assert (a["rows"],a["count"],a["goal"],a["hits"],a["checked"]) == (2,1,2,1,1)
        assert a["errors"] == 2 and set(a["dates"]) == {"20260106","20260107"}
        assert data["new_share"]["checked"] == 1 and data["new_share"]["hits"] == 0
        assert data["stock_st"]["empty"] == 0
        assert json.dumps(data)


def test_speed_windows_isolate_queues_and_duplicate_versions(tmp_path):
    with closing(Store(tmp_path)) as store, closing(sqlite3.connect(":memory:")) as ledger:
        job = Job("bak_basic","20260106",{})
        store.save(job, ["x"], [[1]], 1)
        store.save(job, ["x"], [[1],[2]], 1)
        store.save(Job("stk_mins","20260106",{}), ["x"], [[1]], 1)
        current = datetime.now(d.CST)
        ledger.execute("CREATE TABLE calls (api,at,pool)")
        ledger.executemany("INSERT INTO calls VALUES ('bak_basic',?,?)",
                           [(current.timestamp()-s, pool) for s,pool in
                            [(59,"supplement"),(62,"supplement"),(30,"regular")]])
        rows = d.rows_for(store.db,{}, {})
        speeds = d.speeds(store.db,ledger,current,rows)
        assert len(speeds) == 60 and speeds[-1] == [2,1,1] and speeds[-2] == [0,0,1]
        assert rows["bak_basic"]["calls"] == 1

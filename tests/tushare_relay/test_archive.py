from contextlib import closing
import fcntl
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from offlineDataManager.scripts.service.relay_sync import archive
from offlineDataManager.scripts.service.relay_sync.auction_ticks import universe
from offlineDataManager.scripts.service.relay_sync.monitor import markets
from offlineDataManager.scripts.service.relay_sync.store import Store, read, Job, pending_members


@pytest.fixture
def setup(tmp_path):
    root = tmp_path / "offline/tushare_relay"
    mount = tmp_path / "external"
    folder = mount / "TradingDatabase"
    folder.mkdir(parents=True)
    marker = folder / ".tdm-volume"
    marker.write_text("correct\n")
    control = tmp_path / "control"
    control.mkdir()
    conf = control / "minute_storage.json"
    data = dict(mount=str(mount), marker="correct", cutover="20260101")
    conf.write_text(json.dumps(data))

    def activate():
        (root.parent / "history_before_2026.json").write_text(json.dumps(
            dict(data, cutoff="20260101", relay=True, cold_root=str(folder/"offline/history_before_2026"))
        ))

    with closing(Store(root)) as store:
        yield store, control, conf, marker, activate


def test_copy_shared_versions_prune_and_live_writes(setup):
    s, control, conf, marker, activate = setup
    first = Job("data", "20251231", {})
    hot = Job("data", "20260105", {})
    s.save(first, ["value"], [[1]], 1)
    as_of = s.db.execute("SELECT checked_at FROM events").fetchone()[0]
    s.save(first, ["value"], [[2]], 1)
    s.save(hot, ["value"], [[2]], 1)
    s.save(first, ["value"], [[3]], 1)
    assert archive.run(s.root, "copy", conf)["historical"] == 2
    assert archive.run(s.root, "copy", conf)["local_history"] == 2
    assert len(s.db.execute("SELECT * FROM objects").fetchall()) == 3
    activate()
    with (control / "auction_bars.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with pytest.raises(BlockingIOError):
            archive.run(s.root, "prune", control=control)
    assert archive.run(s.root, "prune", control=control)["pruned"] == 2
    assert archive.run(s.root, "verify")["local_history"] == 0
    assert s.db.execute("SELECT count(*) FROM objects").fetchone()[0] == 1
    assert s.db.execute("SELECT count(*) FROM events").fetchone()[0] == 4
    assert read(*first.id, root=s.root, as_of=as_of).value.tolist() == [1]
    assert read(*first.id, root=s.root).value.tolist() == [3]
    s.save(first, ["value"], [[4]], 1)
    assert read(*first.id, root=s.root).value.tolist() == [4]
    marker.write_text("wrong")
    with pytest.raises(FileNotFoundError):
        read(*first.id, root=s.root)
    with pytest.raises(FileNotFoundError):
        s.save(first, ["value"], [[5]], 1)
    s.save(hot, ["value"], [[6]], 1)
    assert read(*hot.id, root=s.root).value.tolist() == [6]
    marker.write_text("correct")
    assert read(*first.id, root=s.root).value.tolist() == [4]


def test_corrupt_archive_blocks_prune_and_missing_head_never_falls_back(setup):
    s, control, conf, marker, activate = setup
    job = Job("a", "20251201", {})
    s.save(job, ["value"], [[1]], 1)
    s.save(job, ["value"], [[2]], 1)
    path = archive.run(s.root, "copy", conf)["archive"]
    activate()
    digest = s.published(job)[1]
    with closing(sqlite3.connect(path)) as db, db:
        assert db.execute("PRAGMA journal_mode").fetchone()[0] != "wal"
        db.execute("UPDATE objects SET payload=(SELECT payload FROM objects WHERE digest<>?) WHERE digest=?",
                   (digest,digest))
    with pytest.raises(ValueError, match="Corrupt"):
        archive.run(s.root, "prune", control=control)
    assert s.db.execute("SELECT count(*) FROM objects").fetchone()[0] == 2
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DELETE FROM objects WHERE digest=?", (digest,))
    archive.run(s.root, "copy")
    archive.run(s.root, "prune", control=control)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DELETE FROM objects WHERE digest=?", (digest,))
    with pytest.raises(LookupError, match="Missing relay"):
        read(*job.id, root=s.root)


def test_auction_reference_monitor_and_pending(setup):
    s, control, conf, marker, activate = setup
    archive.run(s.root, "copy", conf)
    activate()
    job = Job("stk_auction", "20250121", {})
    s.save(job, ["ts_code", "price", "vol", "amount"], [["000001.SZ",12,100,1200]], 1)
    assert universe(s, job.day)["000001.SZ"] == (12,100,1200)
    markets(s.db, control)
    assert "stk_auction,20250121" in (control/"auction_markets.csv").read_text()
    s.isolate(Job("ts_member", job.day, {}), ["ts_code"], [["000001.SZ"]], 1, "count")
    assert pending_members(s.db, job.day)[1] == [["000001.SZ"]]


def test_concurrent_historical_and_hot_writers(setup):
    s, control, conf, marker, activate = setup
    archive.run(s.root, "copy", conf)
    activate()
    def publish(i):
        with closing(Store(s.root)) as worker:
            day = "2025Q4" if i % 2 == 0 else "202601"
            worker.save(Job("data", day, {}, str(i)), ["n"], [[i]], 1)
            return read("data", day, str(i), root=s.root).n.iloc[0]
    with ThreadPoolExecutor(max_workers=4) as pool:
        assert list(pool.map(publish, range(20))) == list(range(20))
    assert archive.run(s.root)["historical"] == 10
    assert archive.run(s.root)["hot_or_shared"] == 10

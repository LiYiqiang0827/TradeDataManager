from contextlib import closing
import fcntl
import json
import sqlite3
import zlib
from concurrent.futures import ThreadPoolExecutor

import pytest

from offlineDataManager.scripts.service.relay_sync import archive
from offlineDataManager.scripts.service.relay_sync.auction_ticks import universe
from offlineDataManager.scripts.service.relay_sync.monitor import markets
from offlineDataManager.scripts.service.relay_sync.store import Store, read, Job, pending_members


@pytest.fixture
def setup(tmp_path, monkeypatch):
    # Model both test volumes independently of disk pressure on the host.
    from types import SimpleNamespace
    from offlineDataManager.scripts.service.relay_sync import staging
    usage = SimpleNamespace(free=32 * staging.GIB)
    monkeypatch.setattr(staging, "shutil", SimpleNamespace(disk_usage=lambda _: usage))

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


def test_stage_local_versions_shared_and_flush(setup, monkeypatch):
    from offlineDataManager.scripts.service.relay_sync import staging, local_coverage
    s, control, conf, marker, activate = setup
    archive.run(s.root, "copy", conf)
    activate()
    assert staging.enable(s.root)["pending"] == 0
    a = Job("data", "20251231", {})
    b = Job("data", "20260105", {})
    marker.write_text("wrong")
    with monkeypatch.context() as m:
        m.setattr(archive, "location", lambda *a: pytest.fail("direct external access"))
        s.save(a, ["value"], [[1]], 1)
        stamp = s.db.execute("SELECT checked_at FROM events").fetchone()[0]
        s.save(a, ["value"], [[2]], 1)
        s.save(b, ["value"], [[2]], 1)
        assert staging.status(s.root)["pending"] == 2
        assert read(*a.id, root=s.root, as_of=stamp).value.tolist() == [1]
        assert read(*a.id, root=s.root).value.tolist() == [2]
        assert staging.flush(s.root)["pending"] == 2
    with pytest.raises(FileNotFoundError):
        staging.flush(s.root, force=True)
    assert staging.status(s.root)["pending"] == 2
    marker.write_text("correct")
    path = archive.location(s.root)
    with archive._reader(path) as db:
        assert db.execute("SELECT COUNT(*) FROM objects").fetchone() == (0,)
    assert local_coverage.relay_presence(s.root, {"data"})["data"]["internal"] == 2
    monkeypatch.setattr(staging, "BATCH", 1)
    info = staging.flush(s.root)
    assert (info["pending"], info["bytes"], info["transferred"]) == (0, 0, 2)
    assert staging.flush(s.root, force=True)["transferred"] == 2
    assert read(*a.id, root=s.root, as_of=stamp).value.tolist() == [1]
    assert read(*a.id, root=s.root).value.tolist() == [2]
    marker.write_text("wrong")
    assert read(*b.id, root=s.root).value.tolist() == [2]
    with pytest.raises(FileNotFoundError):
        read(*a.id, root=s.root, as_of=stamp)


def test_stage_rejects_corrupt_destination_and_retries(setup):
    from offlineDataManager.scripts.service.relay_sync import staging
    s, control, conf, marker, activate = setup
    archive.run(s.root, "copy", conf)
    activate()
    staging.enable(s.root)
    first = Job("data", "20241231", {})
    s.save(first, ["value"], [[3]], 1)
    digest = s.published(first)[1]
    with archive._writer(archive.location(s.root)) as db, db:
        db.execute("INSERT INTO objects VALUES(?,?,?)", ("data", digest, zlib.compress(b"bad")))
    with pytest.raises(ValueError, match="Corrupt"):
        staging.flush(s.root, force=True)
    assert staging.status(s.root)["pending"] == 1
    assert read(*first.id, root=s.root).value.tolist() == [3]
    with archive._writer(archive.location(s.root)) as db, db:
        db.execute("DELETE FROM objects")
    assert staging.flush(s.root, force=True)["transferred"] == 1
    assert read(*first.id, root=s.root).value.tolist() == [3]


def test_stage_cross_year_batch_and_low_disk(setup, monkeypatch):
    from unittest.mock import Mock
    from offlineDataManager.scripts.service.relay_sync import staging, history_write as hw, history as h
    from offlineDataManager.scripts.service.relay_sync.store import read_range
    s, control, conf, marker, activate = setup
    archive.run(s.root, "copy", conf)
    activate()
    staging.enable(s.root)
    marker.write_text("wrong")
    monkeypatch.setattr(h, "outside_daily", lambda _: True)
    monkeypatch.setattr(h.Guard, "check", lambda self: None)
    guard = h.HistoryGuard(None, s.root, control, h.time.monotonic()+60, {})
    days = ["20251231", "20260105"]
    objects = [hw.pack(day, "", ["trade_date"], [[day]]) for day in days]
    job = Job("data", days[-1], {})
    with closing(Store(s.root, require_archive=True)) as worker:
        hw.commit(worker, guard, job, objects, 2)
        hw.commit(worker, guard, job, objects, 2)
        assert worker.db.execute("SELECT count(*) FROM heads").fetchone() == (2,)
        assert worker.db.execute("SELECT count(*) FROM objects").fetchone() == (1,)
    assert staging.status(s.root)["pending"] == 1
    assert read_range("data", *days, root=s.root).trade_date.tolist() == days
    with monkeypatch.context() as m:
        m.setattr(staging.shutil, "disk_usage", lambda _: Mock(free=staging.RESERVE-1))
        with pytest.raises(h.RelayError, match="low_disk"):
            s.save(Job("data", "20250101", {}), ["x"], [[1]], 1)
    marker.write_text("correct")
    assert staging.flush(s.root, force=True)["pending"] == 0
    assert read_range("data", *days, root=s.root).trade_date.tolist() == days
    (s.root / staging.DB).rename(s.root / "missing")
    with pytest.raises(h.RelayError, match="stage_unavailable"):
        s.save(Job("data", "20250101", {}), ["x"], [[1]], 1)
    assert not (s.root / staging.DB).exists()


def test_stage_snapshot_keeps_concurrent_arrivals_and_verifies_again_after_interruption(setup, monkeypatch):
    from offlineDataManager.scripts.service.relay_sync import staging
    s, control, conf, marker, activate = setup
    archive.run(s.root, "copy", conf)
    activate()
    staging.enable(s.root)
    first, later = Job("data", "20170101", {}), Job("data", "20180101", {})
    s.save(first, ["n"], [[1]], 1)
    original = archive._get

    def interrupt(db, key):
        original(db, key)
        raise OSError("readback interrupted")

    with monkeypatch.context() as m:
        m.setattr(archive, "_get", interrupt)
        with pytest.raises(OSError):
            staging.flush(s.root, force=True)
    assert staging.status(s.root)["pending"] == 1

    def arriving(db, key):
        result = original(db, key)
        s.save(later, ["n"], [[2]], 1)
        return result

    with monkeypatch.context() as m:
        m.setattr(archive, "_get", arriving)
        result = staging.flush(s.root, force=True)
    assert result["transferred"] == result["pending"] == 1
    assert read(*first.id, root=s.root).n.tolist() == [1]
    marker.write_text("wrong")
    assert read(*later.id, root=s.root).n.tolist() == [2]


def test_stage_drain_and_pause_boundaries(setup, monkeypatch):
    from types import SimpleNamespace
    from offlineDataManager.scripts.service.relay_sync import staging
    from offlineDataManager.scripts.service.relay_sync.transport import RelayError

    s, control, conf, marker, activate = setup
    archive.run(s.root, "copy", conf)
    activate()
    staging.enable(s.root)
    local = SimpleNamespace(free=25 * staging.GIB)
    cold = SimpleNamespace(free=32 * staging.GIB)
    monkeypatch.setattr(staging.shutil, "disk_usage", lambda p: local if p == s.root else cold)
    job = Job("data", "20251231", {})
    s.save(job, ["n"], [[1]], 1)
    assert not staging.status(s.root)["due"]
    local.free -= 1
    assert staging.status(s.root)["due"]
    local.free = 20 * staging.GIB
    staging.check(s.root)
    local.free -= 1
    with pytest.raises(RelayError, match="low_disk"):
        staging.check(s.root)
    cold.free = 18 * staging.GIB - 1
    with pytest.raises(RelayError, match="low_disk"):
        staging.flush(s.root)
    assert staging.status(s.root)["pending"] == 1
    cold.free += 1
    assert staging.flush(s.root)["pending"] == 0
    assert read(*job.id, root=s.root).n.tolist() == [1]


def test_stage_audit_only_reused_for_unchanged_originals(tmp_path):
    from datetime import datetime
    from offlineDataManager.scripts.service.relay_sync import local_coverage as lc
    root = tmp_path / "tushare_relay"
    clock = datetime(2026, 12, 29, 22)
    path = tmp_path / "db_cn_news.db"
    path.write_bytes(b"x")
    report = dict(apis={"news": {}}, start="20150101", end="20261229", generated_at="audit",
                  files=lc.stamp(tmp_path, [path.name]))
    (tmp_path / "legacy_coverage.json").write_text(json.dumps(report))
    assert not lc.reusable_audit(root, tmp_path, clock)
    (tmp_path / "history_presence.json").write_text(json.dumps(
        dict(original_at="audit", apis={"news": {"internal": 1}})))
    assert lc.reusable_audit(root, tmp_path, clock)
    assert not lc.reusable_audit(root, tmp_path, clock.replace(day=30))
    path.write_bytes(b"xx")
    assert not lc.reusable_audit(root, tmp_path, clock)

from contextlib import closing
import json
import sqlite3
import zipfile

import duckdb
import pytest

from coreClient.closed_storage import restore_batch
from coreClient.history_reader import connect_readonly
from onlineDataManager.scripts.core import sqlite_client as online


def register(root, relative, content):
    volume = root / "usb"
    dbroot = volume / "TradingDatabase"
    path = dbroot / "sealed" / relative
    path.parent.mkdir(parents=True)
    (dbroot / ".tdm-volume").write_text("expected")
    (root / "offline").mkdir(exist_ok=True)
    (root / "offline/history_before_2026.json").write_text(json.dumps({
        "mount": str(volume), "marker": "expected", "sqlite": {},
    }))
    content(path)
    (root / "closed_storage.json").write_text(json.dumps({
        "version": 1, "folder": "sealed", "files": {relative: path.stat().st_size},
    }))
    return path


def test_sealed_online_read_and_local_increment(tmp_path, monkeypatch):
    def init(file):
        with closing(sqlite3.connect(file)) as db:
            db.execute("create table sample as select 7 as n")
    rel = "online/online_data_202611.db"
    archived = register(tmp_path, rel, init)
    local = tmp_path / rel
    local.parent.mkdir()
    local.symlink_to(archived)
    monkeypatch.setattr(online, "DATA_DIR", local.parent)
    with closing(online.connect("202611", readonly=True)) as c:
        assert c.execute("select n from sample").fetchone()[0] == 7
        with pytest.raises(sqlite3.OperationalError):
            c.execute("delete from sample")
    with pytest.raises(PermissionError):
        online.connect("202611")
    (tmp_path / "usb/TradingDatabase/.tdm-volume").write_text("wrong")
    with pytest.raises(FileNotFoundError):
        online.connect("202611", readonly=True)
    with closing(online.connect("202612")) as c:
        online.ensure_table(c, "snapshot", "20261201")
        c.commit()
    with closing(online.connect("202612", readonly=True)) as c:
        assert "snapshot_20261201" in online.list_tables(c)
    assert not list(archived.parent.glob("*.db-*"))


@pytest.mark.parametrize("kind", ["provider_cache", "tdx_stage"])
def test_only_restore_requested_batch(tmp_path, kind):
    def init(file):
        with zipfile.ZipFile(file, "w") as z:
            z.writestr("sub/new", b"archive")
            z.writestr("sub/old", b"previous")
    rel = "offline/oneMinute/" + kind + "/batch"
    register(tmp_path, rel + ".zip", init)
    batch = tmp_path / rel
    (batch / "sub").mkdir(parents=True)
    (batch / "sub/old").write_bytes(b"updated")
    assert restore_batch(batch) == 1
    assert (batch / "sub/old").read_bytes() == b"updated"
    assert (batch / "sub/new").read_bytes() == b"archive"
    assert restore_batch(batch) == restore_batch(batch.parent / "other") == 0


def test_legacy_sealed_path(tmp_path):
    def init(file):
        with closing(sqlite3.connect(file)) as db:
            db.execute("create table prices as select 5 as price")
    rel = "offline/legacy/policy_ticks_v1.db"
    path = register(tmp_path, rel, init)
    local = tmp_path / rel
    local.parent.mkdir()
    local.symlink_to(path)
    with closing(connect_readonly(local)) as c:
        assert c.execute("select price from prices").fetchone() == (5,)
    path.rename(path.with_suffix(".missing"))
    with pytest.raises(FileNotFoundError):
        connect_readonly(local)


def test_new_minute_day_without_parquet_history(tmp_path):
    from core import one_min_years as years
    from core.one_min_store import get_one_min
    base = tmp_path / "oneMinute/parquet/schema_v2"
    hot = years.hot_dir(base)
    hot.mkdir(parents=True)
    (hot / "ACTIVE").touch()
    stage = tmp_path / "incoming.parquet"
    with duckdb.connect() as db:
        db.execute(years.SCHEMA)
        db.execute("""insert into one_min values ('000001.SZ','sample',20270104,
                    '2027-01-04 09:31:00',0,1,1,1,1,100,100,1)""")
        db.execute("copy one_min to ? (format parquet)", [str(stage)])
    meta = dict(trade_date=20270104, status="ok", target_size=stage.stat().st_size,
                rows=1, stock_count=1)
    for _ in range(2):
        assert years.publish(base, stage, meta) == hot / "2027.duckdb"
    rows = get_one_min(ts_code="000001.SZ", trade_date="20270104", root=base)
    assert rows.trade_date.tolist() == [20270104]
    assert not base.exists()

import json
import sqlite3
from contextlib import closing

import pandas as pd
import pytest

from coreClient.history_sqlite import connect
from tools.data_checks.seal_history import seal_hot


@pytest.fixture
def split(tmp_path):
    disk = tmp_path / "disk"
    archive = disk / "TradingDatabase" / "offline" / "history_before_2026"
    archive.mkdir(parents=True)
    marker = disk / "TradingDatabase" / ".tdm-volume"
    marker.write_text("right\n")
    hot = tmp_path / "example.db"
    tables = {"prices": ["trade_date", "20260101"], "news": ["datetime", "2026-01-01"]}
    for path, number, date, day in [
        (archive / hot.name, 1, "20251231", "2025-12-31"),
        (hot, 2, "20260105", "2026-01-05"),
    ]:
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("create table prices(trade_date text primary key, price real)")
            db.execute("create table news(datetime text primary key)")
            db.execute("insert into prices(rowid,trade_date,price) values(?,?,?)", (number, date, number))
            db.execute("insert into news values(?)", (day,))
    seal_hot(hot, tables, "wal")
    config = dict(
        cold_root=str(archive), mount=str(disk), marker="right", cutoff="20260101", sqlite={hot.name: tables}
    )
    (tmp_path / "history_before_2026.json").write_text(json.dumps(config))
    return hot, marker


def test_union_and_increment(split):
    hot, _ = split
    with closing(connect(hot)) as db:
        assert db.execute("select rowid,* from prices order by rowid").fetchall() == [
            (1, "20251231", 1.0),
            (2, "20260105", 2.0),
        ]
        assert db.execute("with q as (select * from prices) select count(*) from q").fetchone() == (2,)
        assert db.execute(
            "select count(*) from prices p join news n " "on p.trade_date=replace(n.datetime,'-','')"
        ).fetchone() == (2,)
        assert db.execute("pragma table_info(prices)").fetchone()[-1] == 1
        with db:
            db.executemany("insert into prices values(?,?)", [("20260106", 3)])
        assert db.execute("select count(*) from main.prices").fetchone() == (2,)
        with pytest.raises(sqlite3.IntegrityError), db:
            db.execute("insert or ignore into prices values('20251230',0)")
        with pytest.raises(sqlite3.IntegrityError), db:
            db.execute("update prices set trade_date='20251231'")
        with pytest.raises(sqlite3.OperationalError), db:
            db.execute("delete from tdm_cold.prices")
    with closing(connect(hot.as_uri() + "?mode=ro", uri=True)) as db:
        result = pd.read_sql_query(
            "SELECT * FROM prices WHERE trade_date >= ? ORDER BY trade_date", db, params=["20251230"]
        )
        assert result.price.tolist() == [1, 2, 3]


def test_disconnected_disk(split):
    hot, marker = split
    marker.write_text("wrong")
    with closing(connect(hot)) as db:
        assert db.execute(
            "SELECT * FROM prices WHERE trade_date BETWEEN ? AND ?", ("20260101", "20261231")
        ).fetchall() == [("20260105", 2)]
        assert db.execute("SELECT * FROM news WHERE datetime >= ?", ("2026-01-01",)).fetchall()
        for sql in [
            "SELECT * FROM prices WHERE trade_date <= ?",
            "SELECT * FROM prices WHERE trade_date >= ? OR price=1",
        ]:
            with pytest.raises(FileNotFoundError):
                db.execute(sql, ("20260105",))
        with pytest.raises(FileNotFoundError):
            db.execute("SELECT * FROM prices")
    with closing(connect(":memory:")) as db:
        assert db.execute("select 1").fetchone() == (1,)


def test_explicit_dates_choose_exact_tier(split):
    hot, marker = split
    with closing(connect(hot)) as db:
        reads = set()

        def track(op, table, col, schema, trigger):
            if op == sqlite3.SQLITE_READ and table == "prices":
                reads.add(schema)
            return sqlite3.SQLITE_OK

        db.set_authorizer(track)
        assert db.execute(
            'SELECT p.* FROM "prices" AS p WHERE p.[trade_date] < :end', {"end": "20260101"}
        ).fetchall() == [("20251231", 1)]
        assert reads == {"tdm_cold"}
        reads.clear()
        result = db.execute(
            "SELECT 'from news ?' AS note, p.* FROM [prices] p "
            "WHERE /* AND p.trade_date < ? */ ?1 <= p.`trade_date`",
            ("20260101",),
        ).fetchall()
        assert result == [("from news ?", "20260105", 2)]
        assert reads == {"main"}
        reads.clear()
        assert db.execute(
            "select count(*) from prices where trade_date between ? and ?", ("20250101", "20260106")
        ).fetchone() == (2,)
        assert reads == {"main", "tdm_cold"}
        reads.clear()
        assert db.execute(
            "select rowid,* from prices where trade_date IN ('20251231','20250101')"
        ).fetchall() == [(1, "20251231", 1)]
        assert reads == {"tdm_cold"}
        marker.write_text("wrong")
        with pytest.raises(FileNotFoundError):
            db.execute("select * from prices")


def test_quoted_cte_comments_and_dml(split):
    hot, marker = split
    marker.write_text("wrong")
    with closing(connect(hot)) as db, db:
        assert db.execute("/* FROM prices */ SELECT 'FROM prices' -- FROM prices").fetchone() == (
            "FROM prices",
        )
        assert db.execute('WITH "prices"(v) AS (SELECT 4) SELECT v FROM "prices"').fetchone() == (4,)
        assert db.execute(
            "WITH q AS (SELECT * FROM prices p WHERE (p.trade_date>=:d) AND p.price>0) "
            "SELECT COUNT(*) FROM q",
            {"d": "20260101"},
        ).fetchone() == (1,)
        assert db.execute("SELECT * FROM news n WHERE n.datetime >= '2026-01-01 00:00:00'").fetchall()
        assert db.execute(
            "SELECT * FROM prices WHERE trade_date=? OR trade_date=?", ("20260105", "20260106")
        ).fetchall()
        assert db.execute(
            "SELECT * FROM prices WHERE trade_date>=? AND (price<3 OR price>5)", ("20260101",)
        ).fetchall()
        db.execute(
            "WITH old AS (SELECT max(price) v FROM prices) UPDATE prices SET price=(SELECT v+1 FROM old)"
        )
        assert db.execute("SELECT price FROM main.prices").fetchone() == (3,)
        with pytest.raises(FileNotFoundError):
            db.execute("select * from prices p where p.price=2 or p.trade_date>=?", ("20260101",))
        with pytest.raises(FileNotFoundError):
            db.execute("select * from prices where trade_date>='20260101' or trade_date='20251231'")


def test_distinct_aliases_and_rowid(split):
    hot, _ = split
    with closing(connect(hot)) as db:
        assert db.execute(
            "SELECT p.rowid,p.*,n.* FROM prices p JOIN news n "
            "ON p.trade_date=replace(n.datetime,'-','') ORDER BY p.rowid"
        ).fetchall() == [(1, "20251231", 1, "2025-12-31"), (2, "20260105", 2, "2026-01-05")]
        assert db.execute(
            "SELECT p.trade_date,q.trade_date FROM prices p, prices q "
            "WHERE p.trade_date<'20260101' AND q.trade_date>='20260101'"
        ).fetchall() == [("20251231", "20260105")]
        assert db.execute("SELECT 'rowid',* FROM prices ORDER BY price").fetchall() == [
            ("rowid", "20251231", 1),
            ("rowid", "20260105", 2),
        ]
        assert db.execute(
            "SELECT price FROM prices WHERE trade_date<'20260101' UNION ALL "
            "SELECT price FROM prices WHERE trade_date>='20260101'"
        ).fetchall() == [(1,), (2,)]
        assert db.execute(
            "WITH q AS (SELECT _rowid_,* FROM prices) SELECT * FROM q ORDER BY 1"
        ).fetchall() == [(1, "20251231", 1), (2, "20260105", 2)]


def test_no_silent_truncation_without_manifest(split):
    hot, _ = split
    manifest = hot.parent / "history_before_2026.json"
    manifest.rename(manifest.with_suffix(".saved"))
    with pytest.raises(RuntimeError, match="清单缺失"):
        connect(hot)
    manifest.write_text(json.dumps({"sqlite": {}}))
    with pytest.raises(RuntimeError, match="清单缺失"):
        connect(hot.as_uri() + "?mode=ro", uri=True)


def test_date_join_clipping_and_outer_join_safety(split):
    hot, marker = split
    with closing(connect(hot)) as db:
        rows = db.execute(
            "select p.trade_date,q.price from prices p left join prices q "
            "on p.trade_date=q.trade_date and p.trade_date>='20260101' "
            "order by p.trade_date"
        ).fetchall()
        assert rows == [("20251231", None), ("20260105", 2)]
        marker.write_text("wrong")
        assert db.execute(
            "SELECT p.* FROM prices p JOIN prices q ON q.trade_date=p.trade_date " "WHERE p.trade_date>=?",
            ("20260101",),
        ).fetchall() == [("20260105", 2)]
        assert db.execute(
            "SELECT p.* FROM prices p JOIN prices q USING(trade_date) " "WHERE trade_date>=?", ("20260101",)
        ).fetchall() == [("20260105", 2)]

"""Synthetic SQLite fixtures only. No Tushare or production database access."""
from contextlib import closing
import json
import sqlite3
import sys

import pytest

from tools.data_checks import audit_tushare_legacy as legacy


@pytest.fixture
def offline(tmp_path):
    root = tmp_path / "offline"
    root.mkdir()
    for family, specs in legacy.TABLES.items():
        with closing(sqlite3.connect(root / f"db_cn_{family}.db")) as db, db:
            for suffix, _, group in specs.values():
                prefix, day = ("tbl_", "datetime") if family == "news" else ("tbl_cn_", "trade_date")
                extra = f", {group} TEXT" if group else ""
                db.execute(f"CREATE TABLE {prefix}{suffix}({day} TEXT{extra})")
            if family == "basic":
                db.execute("CREATE TABLE tbl_cn_tradecal(cal_date TEXT, exchange TEXT, is_open INTEGER)")
                for exchange in ("SSE", "SZSE"):
                    for day in ("20251230", "20251231", "20260101", "20260102"):
                        if exchange == "SZSE" and day == "20251230":
                            continue
                        db.execute("INSERT INTO tbl_cn_tradecal VALUES(?,?,?)",
                                   (day, exchange, int(day != "20260101")))
                db.execute("INSERT INTO tbl_cn_margin VALUES('20251231','SSE'),('20251231','SZSE'),"
                           "('20260102','SSE'),('20251231','BSE')")
                db.execute("INSERT INTO tbl_cn_day VALUES('20251230'),('20260102')")
                db.execute("INSERT INTO tbl_cn_cyq_perf VALUES('20251231')")
            if family == "kpl":
                db.execute("INSERT INTO tbl_cn_kpl_list VALUES('20251231')")
                db.execute("INSERT INTO tbl_cn_kpl_concept_cons VALUES('20260101')")
                db.execute("INSERT INTO tbl_cn_hsgt_top10 VALUES('20251231','1')")
            if family == "news":
                db.execute("INSERT INTO tbl_news VALUES('2026-01-01 00:00:00','sina'),"
                           "('2026-01-02 23:59:59','cls'),('2026-01-03 00:00:00','cls')")
                db.execute("INSERT INTO tbl_cctv_news VALUES('20260101')")
    with closing(sqlite3.connect(root / "db_cn_index.db")) as db, db:
        db.execute("CREATE TABLE tbl_cn_index_basic(market TEXT)")
        db.execute("INSERT INTO tbl_cn_index_basic VALUES('CSI'),('SSE'),('CSI')")
    return root


def _split_news(root):
    volume = root.parent / "volume"
    cold = volume / "TradingDatabase"
    cold.mkdir(parents=True)
    (cold / ".tdm-volume").write_text("fixture\n")
    name = "db_cn_news.db"
    with closing(sqlite3.connect(cold / name)) as db, db:
        db.execute("CREATE TABLE tbl_news(datetime TEXT,src TEXT)")
        db.execute("INSERT INTO tbl_news VALUES('2025-12-31 23:59:59','sina'),"
                   "('2025-12-31 23:59:58','sina'),('2025-12-29 13:00:00','cls')")
    with closing(sqlite3.connect(root / name)) as db, db:
        db.execute("CREATE TABLE tdm_history_partition(table_name TEXT,date_column TEXT,cutoff TEXT)")
        db.execute("INSERT INTO tdm_history_partition VALUES('tbl_news','datetime','2026-01-01')")
    (root / "history_before_2026.json").write_text(json.dumps({
        "mount": str(volume), "marker": "fixture", "cold_root": str(cold), "cutoff": "20260101",
        "sqlite": {name: {"tbl_news": ["datetime", "2026-01-01"]}},
    }))
    return cold


def test_calendar_coverage_and_events(offline):
    items = legacy.audit(offline, "20251230", "20260102")["apis"]
    assert len(items) == 22
    assert items["trade_cal"]["groups"]["SZSE"]["missing_dates"] == ["20251230"]
    assert items["daily"]["missing_dates"] == ["20251231"]
    assert items["cyq_perf"]["review_dates"] == ["20251230"]
    assert items["cyq_perf"]["missing_dates"] == ["20260102"]
    assert items["margin"]["groups"]["SZSE"]["missing_dates"] == ["20260102"]
    assert not items["margin"]["groups"]["BSE"]["missing_dates"]
    for api in ("suspend_d", "top_inst", "block_trade", "kpl_list", "limit_list_d", "ggt_daily",
                "hsgt_top10", "kpl_concept_cons", "cctv_news", "major_news", "news"):
        assert not items[api]["missing_dates"]
    assert items["kpl_list"]["review_dates"] == ["20251230", "20260102"]
    assert items["limit_list_d"]["review_ranges"] == [
        {"start": "20251230", "end": "20260102", "count": 3}]
    assert items["kpl_concept_cons"]["review_dates"] == ["20251230", "20251231", "20260102"]
    assert items["hsgt_top10"]["groups"]["3"]["rows"] == 0
    assert items["index_basic"]["market_counts"] == {"CSI": 2, "SSE": 1}


def test_news_cross_disk_and_fail_closed(offline):
    cold = _split_news(offline)
    paths = list(offline.glob("*.db")) + list(cold.glob("*.db"))
    original = [p.read_bytes() for p in paths]
    result = legacy.audit(offline, "2025-12-30", "2026-01-02")["apis"]
    news = result["news"]
    assert news["day_counts"] == {"20251231": 2, "20260101": 1, "20260102": 1}
    assert news["groups"]["sina"]["rows"] == 3
    assert news["groups"]["cls"]["review_dates"] == ["20251230", "20251231", "20260101"]
    assert result["cctv_news"]["first"] == "20260101"
    assert [p.read_bytes() for p in paths] == original
    (cold / ".tdm-volume").write_text("wrong")
    assert legacy.audit(offline, "20260101", "20260102")["apis"]["news"]["rows"] == 2
    with pytest.raises(FileNotFoundError):
        legacy.audit(offline, "20251231", "20260102")


def test_cli_preserves_last_report_on_failure(offline, tmp_path, monkeypatch):
    output = tmp_path / "coverage.json"
    monkeypatch.setattr(sys, "argv", ["audit", "--root", str(offline), "--output", str(output),
                                     "--start", "20251230", "--end", "20260102"])
    legacy.main()
    original = output.read_bytes()
    assert len(json.loads(original)["apis"]) == 22
    (offline / "db_cn_news.db").rename(offline / "unavailable.db")
    with pytest.raises(sqlite3.OperationalError):
        legacy.main()
    assert output.read_bytes() == original
    assert not (offline / "db_cn_news.db").exists()
    with pytest.raises(ValueError):
        legacy.audit(offline, "20260102", "20251231")


def test_refresh_news_only_keeps_paired_audit_and_checks_all_files(offline, tmp_path, monkeypatch):
    from datetime import datetime
    from offlineDataManager.scripts.service.relay_sync import local_coverage as lc

    archive = _split_news(offline)
    root = offline / "tushare_relay"
    clock = datetime(2026, 1, 2, 22)
    files = ["db_cn_basic.db", "db_cn_news.db", "db_cn_kpl.db", "db_cn_index.db"]
    monkeypatch.setattr(lc, "stamp", lambda base, names: lc._signature((base, archive), names))
    original = legacy.audit(offline, end="20260102")
    original["files"] = lc.stamp(offline, files)
    audit = tmp_path / "legacy_coverage.json"
    audit.write_text(json.dumps(original))
    presence = tmp_path / "history_presence.json"
    presence.write_text(json.dumps(dict(apis={"news": {"external": 3}}, at="old",
                                        original_at=original["generated_at"], original_tables=22)))
    assert not lc.refresh_news_only(root, tmp_path, clock)
    with closing(sqlite3.connect(offline / "db_cn_news.db")) as db, db:
        db.execute("INSERT INTO tbl_news VALUES('2026-01-02 12:00:00','sina')")
    assert not lc.refresh_news_only(root, tmp_path, clock.replace(day=3))
    assert lc.refresh_news_only(root, tmp_path, clock)
    saved = json.loads(audit.read_text())
    assert saved["apis"] == legacy.audit(offline, end="20260102")["apis"]
    assert saved["apis"]["news"]["rows"] == original["apis"]["news"]["rows"] + 1
    paired = json.loads(presence.read_text())
    assert paired["at"] == "old" and paired["original_at"] == saved["generated_at"]
    assert lc.reusable_audit(root, tmp_path, clock)
    old = legacy.news_coverage
    scans = []
    def concurrent_news(*args):
        result = old(*args)
        scans.append(1)
        if len(scans) == 1:
            with closing(sqlite3.connect(offline / "db_cn_news.db")) as db, db:
                db.execute("INSERT INTO tbl_news VALUES('2026-01-02 12:03:00','sina')")
        return result
    monkeypatch.setattr(legacy, "news_coverage", concurrent_news)
    with closing(sqlite3.connect(offline / "db_cn_news.db")) as db, db:
        db.execute("INSERT INTO tbl_news VALUES('2026-01-02 12:02:00','sina')")
    assert lc.refresh_news_only(root, tmp_path, clock)
    assert len(scans) == 2
    saved = json.loads(audit.read_text())
    paired = json.loads(presence.read_text())
    assert saved["apis"]["news"]["rows"] == original["apis"]["news"]["rows"] + 3
    assert lc.reusable_audit(root, tmp_path, clock)
    with closing(sqlite3.connect(offline / "db_cn_news.db")) as db, db:
        db.execute("INSERT INTO tbl_news VALUES('2026-01-02 12:05:00','sina')")
    def changed(*args):
        result = old(*args)
        (archive / "db_cn_news.db-wal").write_bytes(b"change")
        return result
    monkeypatch.setattr(legacy, "news_coverage", changed)
    assert not lc.refresh_news_only(root, tmp_path, clock)
    assert not lc.refresh_news_only(root, tmp_path, clock)
    assert json.loads(audit.read_text()) == saved
    assert json.loads(presence.read_text()) == paired

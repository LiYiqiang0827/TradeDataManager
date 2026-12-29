"""Read-only inventory of published Tushare relay partitions and minute windows."""
from __future__ import annotations

from contextlib import closing
from pathlib import Path
import sqlite3

import pandas as pd

from coreClient._paths import offline_data_dir
from offlineDataManager.scripts.service.relay_sync import replay
from offlineDataManager.scripts.service.relay_sync.catalog_summary import summarize
from offlineDataManager.scripts.service.relay_sync.plan import catalog, default_names
from offlineDataManager.scripts.service.relay_sync.transport import LOCAL_BARS, MINUTE_APIS
from offlineDataManager.scripts.service.relay_sync.remaining_specs import SPECS
from offlineDataManager.scripts.service.relay_sync.scope_sources import SOURCES


_COLUMNS = [
    "api", "title", "tier", "mode", "default_daily", "source", "unit", "status",
    "published_partitions", "published_rows", "first_date", "last_date", "latest_state",
    "last_checked_at", "attempted_partitions", "error_partitions", "no_event_partitions",
    "pending_windows", "schedule", "partition_scope", "date_field", "coverage_note",
]
_COUNTS = [
    "published_partitions", "published_rows", "attempted_partitions", "error_partitions",
    "no_event_partitions", "pending_windows",
]


def _snapshot(path, minutes):
    """Use one local read transaction per catalog, without opening any payloads."""
    if not path.is_file():
        return None
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10)) as db:
        db.execute("BEGIN")
        if not minutes:
            summary = summarize(db, inventory=True)
            result = {}
            for api, states in summary.states.items():
                at, _, state = summary.newest[api]
                n = sum(states.values())
                parts, rows, first, last = summary.published.get(api, (0, 0, None, None))
                result[api] = dict(
                    published_partitions=parts, published_rows=rows, first_date=first,
                    last_date=last, pending_windows=None, attempted_partitions=n,
                    error_partitions=n - states["ok"] - states["no_event"],
                    no_event_partitions=states["no_event"], latest_state=state, last_checked_at=at,
                )
            return result

        # Queued rows exist before any network call. Do not count them as attempts.
        counts = db.execute("""
            SELECT api, count(*) FILTER (WHERE state='ok'),
                   coalesce(sum(n) FILTER (WHERE state='ok'),0),
                   min(lo) FILTER (WHERE state='ok'), max(hi) FILTER (WHERE state='ok'),
                   count(*) FILTER (WHERE state='pending' AND attempts=0)
            FROM jobs GROUP BY api
        """)
        attempts = """SELECT api,id,state,checked AS at FROM jobs
                      WHERE attempts>0 OR state<>'pending'"""
        result = {
            api: dict(published_partitions=parts, published_rows=rows, first_date=first,
                      last_date=last, pending_windows=pending)
            for api, parts, rows, first, last, pending in counts
        }
        for api, n, errors, empty, state, at in db.execute(f"""
            WITH attempted AS ({attempts}), ranked AS (
                SELECT *,row_number() OVER (PARTITION BY api ORDER BY at DESC,id DESC) AS pos
                FROM attempted
            )
            SELECT api,count(*),count(*) FILTER (WHERE state NOT IN ('ok','no_event')),
                   count(*) FILTER (WHERE state='no_event'),max(state) FILTER (WHERE pos=1),max(at)
            FROM ranked GROUP BY api
        """):
            result.setdefault(api, {}).update(
                attempted_partitions=n, error_partitions=errors, no_event_partitions=empty,
                latest_state=state, last_checked_at=at,
            )
        return result


def get_relay_inventory(api=None, *, root=None):
    """Return one row per known API, optionally filtered by name or iterable of names.

    root is the offline directory. status is published when at least one accepted
    partition remains, unpublished for attempts without any accepted partition,
    unattempted for no attempts, or unavailable if the catalog is missing.
    Counts are per current partition or minute job, not per retry. Dates are the
    bounds of published business periods or requested minute windows and do not
    imply contiguous coverage. The inventory does not verify archived payloads.
    """
    base = Path(root).expanduser() if root is not None else offline_data_dir()
    names = None if api is None else ({api} if isinstance(api, str) else set(api))
    meta = catalog()
    daily = set(default_names(meta))
    meta.setdefault("stk_mins", dict(title="A股历史分钟", tier="独立任务"))
    rows = []
    for minutes, source in ((False, "relay"), (True, "minutes")):
        if names is not None and not any((name in MINUTE_APIS) == minutes for name in names):
            continue
        data = _snapshot(base / ("tushare_" + source) / "catalog.sqlite3", minutes)
        if not minutes:
            meta.update({n: replay.meta(n) for n in replay.RULES})
        for name in sorted(set(meta) | set(data or {})):
            if (name in MINUTE_APIS) != minutes or (names is not None and name not in names):
                continue
            info = meta.get(name, {})
            row = dict(
                api=name, title=info.get("title"), tier=info.get("tier"),
                mode="minutes" if minutes else info.get("mode"),
                default_daily=name in daily, source=source, unit="window" if minutes else "partition",
                first_date=None, last_date=None, latest_state=None, last_checked_at=None,
            )
            spec = SPECS.get(name)
            row.update(
                schedule="minutes" if minutes else spec.kind if spec else "default" if name in daily else "unknown",
                partition_scope="ts_code" if minutes else SOURCES[name][1] if name in SOURCES else spec.scope if spec else None,
                date_field="trade_time" if minutes else spec.date_key if spec else None,
                coverage_note=spec.reason if spec else info.get("note"),
            )
            if name == "ccass_hold_detail":
                row.update(partition_scope="disclosed-<ts_code>",
                           coverage_note="单股披露行，参与者数可能少于同日汇总。请勿当作整日或全部参与者。")
            if name in replay.RULES:
                key = replay.RULES[name][1]
                row.update(schedule=info["mode"], date_field=key, partition_scope=(
                    "index_code" if name == "index_weight" else "ts_code" if name in replay.SCOPED else "variant"))
            if name in LOCAL_BARS:
                row.update(schedule="local_daily_aggregation", default_daily=False,
                           coverage_note="周月线由日线合成。此处仅统计原有的中转分区。")
            if name == "index_member":
                row.update(partition_scope="<index_code>-Y/N",
                           coverage_note="按申万行业代码区分现有和历史成分，分区日期为采集日。")
            if data is None:
                row["status"] = "unavailable"
            else:
                row.update(dict.fromkeys(_COUNTS, 0))
                row["pending_windows"] = 0 if minutes else None
                row.update(data.get(name, {}))
                if row["published_partitions"]:
                    row["status"] = "published"
                elif row["attempted_partitions"]:
                    row["status"] = "unpublished"
                else:
                    row["status"] = "unattempted"
            rows.append(row)
    frame = pd.DataFrame.from_records(rows, columns=_COLUMNS)
    return frame.astype(dict.fromkeys(_COUNTS, "Int64")).sort_values("api", ignore_index=True)


def get_relay_partitions(api, start_date, end_date, *, root=None):
    """Discover exact day/variant keys, including failed attempts and minute windows."""
    from datetime import datetime

    def key(value):
        raw = str(value).strip().replace("-", "").replace("/", "")
        if len(raw) != 8 or not raw.isdigit():
            raise ValueError("expected YYYYMMDD")
        datetime.strptime(raw, "%Y%m%d")
        return raw

    lo, hi = key(start_date), key(end_date)
    if lo > hi or not isinstance(api, str) or api not in set(catalog()) | set(MINUTE_APIS) | set(replay.RULES):
        raise ValueError("unknown API or invalid range")
    base = Path(root).expanduser() if root is not None else offline_data_dir()
    minute = api in MINUTE_APIS
    path = base / ("tushare_minutes" if minute else "tushare_relay") / "catalog.sqlite3"
    if minute:
        sql = """SELECT api,lo AS start_date,hi AS end_date,code AS variant,state AS latest_state,
                 checked AS last_checked_at,CASE WHEN state='ok' THEN n ELSE 0 END AS published_rows,
                 CASE WHEN state='ok' THEN checked END AS published_at
                 FROM jobs WHERE api=? AND hi>=? AND lo<=? ORDER BY lo,code"""
    else:
        sql = """WITH keys AS (
                   SELECT api,day,variant,max(id) AS last FROM events
                   WHERE api=? AND day BETWEEN ? AND ? GROUP BY api,day,variant)
                 SELECT k.api,k.day AS start_date,k.day AS end_date,k.variant,
                 CASE WHEN k.api='us_etf_daily' AND k.variant='' AND a.state='ok'
                      THEN 'quarantine_scope' ELSE a.state END AS latest_state,a.checked_at AS last_checked_at,
                 coalesce(p.n,0) AS published_rows,p.checked_at AS published_at
                 FROM keys k JOIN events a ON a.id=k.last
                 LEFT JOIN heads h ON h.api=k.api AND h.day=k.day AND h.variant=k.variant
                 LEFT JOIN events p ON p.id=h.event_id AND NOT (k.api='us_etf_daily' AND k.variant='')
                 ORDER BY k.day,k.variant"""
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10)) as db:
        result = pd.read_sql_query(sql, db, params=(api, lo, hi))
        if not minute and db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                     "AND name='financial_windows'").fetchone():
            ranges = db.execute("""
                SELECT variant,max(lo,?),min(hi,?),checked_at FROM financial_windows
                WHERE api=? AND hi>=? AND lo<=? ORDER BY variant,lo""",
                (lo, hi, api, lo, hi)).fetchall()
            if ranges:
                # Sparse series can cover millions of empty security-days.
                # Daily partition rows remain exact keys, not fabricated events.
                result.attrs["financial_windows"] = ranges
        return result

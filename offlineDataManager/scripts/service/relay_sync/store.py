"""Atomic, versioned response partitions. All wall clocks are Beijing local time."""

from __future__ import annotations
import json, hashlib, sqlite3, zlib
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo
from .transport import RelayError
from . import expanded as ex
from . import archive, page_limits

CST = ZoneInfo("Asia/Shanghai")


def now():
    return datetime.now(CST).isoformat(timespec="microseconds")


def encode(v):
    return json.dumps(v, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False)


EXACT_DISCLOSURES = frozenset({"pledge_detail", "repurchase", "fund_div"})


def unique_disclosures(job, fields, rows, meta):
    """Keep first occurrences only for complete, single-day disclosures."""
    if (job.name not in EXACT_DISCLOSURES or job.variant
            or job.params != {"ann_date": job.day}
            or not meta.get("columns") or not set(meta["columns"]) <= set(fields)
            or len(fields) != len(set(fields))):
        return rows
    validate_fields(job, fields)
    positions = {name: i for i, name in enumerate(fields)}
    unique = {}
    for row in rows:
        if len(row) != len(fields) or not row[positions["ts_code"]]:
            raise RelayError("schema")
        check(job, positions, row)
        unique.setdefault(encode(row), row)
    if job.name == "fund_div":
        keys = {tuple(row[positions[k]] for k in meta["key"]) for row in unique.values()}
        if len(keys) != len(unique):
            return rows
    return list(unique.values())


@dataclass
class Job:
    name: str
    day: str
    params: dict
    variant: str = ""
    fields: str = ""
    optional: bool = False

    @property
    def id(self):
        return (self.name, self.day, self.variant)


class Store:
    def __init__(self, root, *, require_archive=False):
        self.require_archive = require_archive
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.root / "catalog.sqlite3", timeout=20)
        self.db.executescript(
            """
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        -- Trim retained WAL space on a successful reset. Active readers
        -- keep all frames they need. No forced checkpoint or writer stop.
        PRAGMA journal_size_limit=67108864;
        CREATE TABLE IF NOT EXISTS events(
            id INTEGER PRIMARY KEY, api TEXT, day TEXT, variant TEXT, checked_at TEXT,
            state TEXT, n INTEGER, pages INTEGER, params TEXT, digest TEXT);
        CREATE INDEX IF NOT EXISTS events_key ON events(api,day,variant,id);
        CREATE TABLE IF NOT EXISTS objects(
            api TEXT, digest TEXT, payload BLOB NOT NULL, PRIMARY KEY(api,digest));
        CREATE TABLE IF NOT EXISTS heads(
            api TEXT, day TEXT, variant TEXT, event_id INTEGER, PRIMARY KEY(api,day,variant));
        CREATE TABLE IF NOT EXISTS settings(name TEXT PRIMARY KEY,value TEXT);
        CREATE VIEW IF NOT EXISTS published AS
            SELECT e.* FROM heads h JOIN events e ON e.id=h.event_id;
        CREATE VIEW IF NOT EXISTS latest AS
            SELECT e.* FROM events e JOIN
            (SELECT max(id) id FROM events GROUP BY api,day,variant) t USING(id);
        """
        )

    def close(self):
        self.db.close()

    def record(self, job, state, n=0, pages=0, payload=None):
        digest = hashlib.sha256(payload).hexdigest() if payload is not None else None
        packed = zlib.compress(payload, 4) if payload is not None else None
        external = packed is not None and archive.publish(self.root, job, digest, packed)
        if packed is not None and self.require_archive and archive.historical(job.day) and not external:
            raise RelayError("archive_offline")
        with self.db:
            if packed is not None and not external:
                self.db.execute(
                    "INSERT OR IGNORE INTO objects VALUES (?,?,?)", (job.name, digest, packed)
                )
            row = self.db.execute(
                "INSERT INTO events VALUES (NULL,?,?,?,?,?,?,?,?,?)",
                (*job.id, now(), state, n, pages, encode(job.params), digest),
            )
            if payload is not None and state == "ok":
                self.db.execute(
                    "INSERT OR REPLACE INTO heads VALUES (?,?,?,?)", (*job.id, row.lastrowid)
                )
        return state

    def published(self, job):
        # Resolve the indexed head first. Filtering the published view by
        # event columns can scan every head for each historical revision.
        return self.db.execute(
            "SELECT e.n,e.digest FROM heads h JOIN events e ON e.id=h.event_id "
            "WHERE h.api=? AND h.day=? AND h.variant=?", job.id
        ).fetchone()

    def isolate(self, job, columns, rows, pages, reason):
        return self.record(
            job, "quarantine_" + reason, len(rows), pages, encode([columns, rows]).encode()
        )

    def save(self, job, columns, rows, pages):
        # Canonicalize row order without merging repeated public disclosures.
        payload = encode([columns, sorted(rows, key=encode)]).encode()
        prev = self.published(job)
        if prev and len(rows) < 0.8 * prev[0]:
            raise RelayError("shrink")
        return self.record(job, "ok", len(rows), pages, payload)


def read(api, day, variant="", *, as_of=None, root=None):
    """One exact partition. as_of is the local acquisition cutoff, never the upstream event time."""
    from .replay import SCOPED
    if api in SCOPED and not variant:
        raise ValueError(f"{api} requires a security or index code as variant")
    if api == "us_etf_daily" and not variant:
        raise ValueError("us_etf_daily requires ETF ts_code as variant; unscoped data includes equities")
    import pandas as pd

    if root is None:
        from coreClient._paths import offline_data_dir

        root = offline_data_dir() / "tushare_relay"
    if as_of is not None:
        instant = datetime.fromisoformat(as_of)
        if instant.tzinfo is None:
            raise ValueError("as_of needs a UTC offset")
        as_of = instant.astimezone(CST).isoformat(timespec="microseconds")
    uri = (Path(root) / "catalog.sqlite3").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        item = db.execute(
            """SELECT checked_at,params,digest FROM events
            WHERE api=? AND day=? AND variant=? AND state='ok'
            AND (? IS NULL OR checked_at<=?) ORDER BY id DESC LIMIT 1""",
            (api, day, variant, as_of, as_of),
        ).fetchone()
        if not item:
            raise KeyError((api, day, variant))
        raw = zlib.decompress(archive.payload(db, api, item[2]))
    if hashlib.sha256(raw).hexdigest() != item[2]:
        raise ValueError("corrupt response")
    columns, rows = json.loads(raw)
    frame = pd.DataFrame(rows, columns=columns)
    frame.attrs.update(source="tushare_relay", checked_at=item[0], params=json.loads(item[1]))
    return frame


def read_range(api, start_date, end_date, variant="", *, as_of=None, root=None):
    """Read all published exact partitions in an inclusive date window.

    The return attrs expose every known partition outcome in the window. A
    missing cold archive or corrupt payload raises through ``read`` instead of
    returning a partial frame. Sparse no-event days remain distinguishable from
    failed or never-published days.
    """
    import pandas as pd

    from .replay import SCOPED
    if api in SCOPED and not variant:
        raise ValueError(f"{api} requires a security or index code as variant")
    if api == "us_etf_daily" and not variant:
        raise ValueError("us_etf_daily requires ETF ts_code as variant; unscoped data includes equities")

    def day_key(value):
        value = str(value).strip().split(" ", 1)[0].replace("-", "").replace("/", "")
        if len(value) != 8 or not value.isdigit():
            raise ValueError(f"invalid relay range date: {value!r}")
        datetime.strptime(value, "%Y%m%d")
        return value

    start, end = day_key(start_date), day_key(end_date)
    if start > end:
        raise ValueError("start_date cannot be after end_date")
    if as_of is not None:
        instant = datetime.fromisoformat(as_of)
        if instant.tzinfo is None:
            raise ValueError("as_of needs a UTC offset")
        as_of = instant.astimezone(CST).isoformat(timespec="microseconds")
    if root is None:
        from coreClient._paths import offline_data_dir
        root = offline_data_dir() / "tushare_relay"
    uri = (Path(root) / "catalog.sqlite3").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        rows = db.execute(
            """SELECT day,state,checked_at FROM events
            WHERE api=? AND variant=? AND day BETWEEN ? AND ?
            AND (? IS NULL OR checked_at<=?) ORDER BY id DESC""",
            (api, variant, start, end, as_of, as_of),
        ).fetchall()
        windows = []
        if variant and db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                  "AND name='financial_windows'").fetchone():
            windows = db.execute("""
                SELECT max(lo,?),min(hi,?),checked_at FROM financial_windows
                WHERE api=? AND variant=? AND hi>=? AND lo<=?
                AND (? IS NULL OR checked_at<=?) ORDER BY checked_at DESC""",
                (start, end, api, variant, start, end, as_of, as_of)).fetchall()
    latest = {}
    ever_ok = set()
    for day, state, checked_at in rows:
        latest.setdefault(day, (state, checked_at))
        if state == "ok":
            ever_ok.add(day)
    if windows:
        from .financial_history import dates, parse
        sessions = None
        if api == "margin_coll":
            from .plan import calendar
            sessions, gaps = calendar(Path(root).parent / "db_cn_basic.db",
                                      parse(min(lo for lo, _, _ in windows)),
                                      parse(max(hi for _, hi, _ in windows)))
            if gaps:
                raise RelayError("calendar_gap")
        for lo, hi, stamp in windows:
            for day in dates(lo, hi):
                if sessions is not None and day not in sessions:
                    continue
                if api == "stk_rewards" and day[4:] not in {"0331", "0630", "0930", "1231"}:
                    continue
                # Preserve individual failures and all previously accepted rows.
                latest.setdefault(day, ("no_event", stamp))
    available = sorted(ever_ok)
    no_event = [day for day, (state, _) in sorted(latest.items())
                if state == "no_event" and day not in ever_ok]
    failed = {day: state for day, (state, _) in sorted(latest.items())
              if state not in ("ok", "no_event")}
    frames = [read(api, day, variant, as_of=as_of, root=root) for day in available]
    if frames:
        frame = pd.concat(frames, ignore_index=True, sort=False)
        sort = [key for key in ("trade_date", "cal_date", "date", "obs_date", "ann_date",
                                "trade_time", "ts_code") if key in frame.columns]
        if sort:
            frame = frame.sort_values(sort, kind="stable").reset_index(drop=True)
    else:
        try:
            from .plan import catalog
            from . import replay
            definition = replay.meta(api) if api in replay.RULES else catalog()[api]
            columns = list(definition.get("columns", {}))
        except (KeyError, ValueError):
            columns = []
        frame = pd.DataFrame(columns=columns)
    frame.attrs.update(
        source="tushare_relay",
        requested_range=(start, end),
        available_days=available,
        no_event_days=no_event,
        failed_days=failed,
        observed_days=sorted(latest),
        latest_states={day: state for day, (state, _) in sorted(latest.items())},
        as_of=as_of,
    )
    return frame


KEYS = {
    name: ("ts_code",)
    for name in "bak_basic stock_st ts_index ts_daily dc_index dc_daily sw_daily stk_auction stk_auction_o stk_auction_c etf_basic etf_index fund_daily fund_adj etf_share_size stock_basic".split()
}
KEYS.update(
    ts_member=("ts_code", "con_code"),
    dc_member=("ts_code", "con_code"),
    index_classify=("index_code",),
    bse_mapping=("o_code", "n_code"),
    stk_auction_tick=("ts_code", "trade_time", "ts_ms"),
    yc_cb=("ts_code", "curve_type", "curve_term"),
    shibor_lpr=("date",),
    cn_schedule=("month", "publish_date", "title", "issuing_org"),
)
MIN_ROWS = dict(
    bak_basic=1000,
    stk_auction=500,
    stk_auction_o=500,
    stk_auction_c=500,
    ts_member=1000,
    dc_member=1000,
    ts_index=100,
    dc_daily=100,
    sw_daily=30,
    fund_daily=200,
    etf_basic=100,
    fund_adj=200,
    etf_share_size=200,
)

# Data contract: presence and business keys are distinct from nullable measures.
CORE = {
    "stock_basic": "name list_status delist_date",
    "stock_st": "name type",
    "bak_basic": "name industry",
    "bse_mapping": "o_code n_code",
    "namechange": "ts_code name start_date end_date",
    "ts_index": "name count",
    "dc_index": "name idx_type",
    "ts_member": "name con_code",
    "dc_member": "name con_code",
    "index_classify": "industry_name level src",
    "index_member_all": "ts_code l1_code l2_code l3_code in_date out_date is_new",
    "stk_auction_tick": "trade_time price volume amount ts_ms",
    "stk_auction": "price vol amount",
    "cn_schedule": "month publish_date title issuing_org data_api",
    "cn_gdp": "gdp gdp_yoy",
    "cn_cpi": "nt_yoy",
    "cn_ppi": "ppi_yoy",
    "cn_pmi": "pmi010000",
    "cn_m": "m0 m1 m2",
    "sf_month": "inc_month inc_cumval stk_endval",
    "shibor_lpr": "date 1y 5y",
    "yc_cb": "curve_term curve_type yield",
    "etf_basic": "csname index_code list_status",
    "etf_index": "indx_name",
    "fund_adj": "adj_factor",
    "fund_portfolio": "ts_code end_date ann_date symbol mkv",
    "dividend": "ts_code end_date div_proc imp_ann_date cash_div_tax",
    "fina_indicator_vip": "ts_code end_date ann_date eps",
    "income_vip": "ts_code end_date ann_date f_ann_date report_type total_revenue",
    "balancesheet_vip": "ts_code end_date ann_date f_ann_date report_type total_assets",
    "cashflow_vip": "ts_code end_date ann_date f_ann_date report_type net_profit",
    "etf_limit": "ts_code up_limit down_limit",
    "margin_secs": "ts_code exchange",
    "stk_premarket": "ts_code total_share float_share",
    "fx_midrate": "ts_code mid_rate",
    "hm_detail": "ts_code buy_amount sell_amount",
    "hm_list": "name orgs",
    "cb_basic": "ts_code bond_short_name",
    "limit_cpt_list": "ts_code name up_nums",
    "aichain_ind": "ts_code ind_name unit freq",
    "daily_info": "ts_code com_count",
    "sz_daily_info": "ts_code count",
    "moneyflow_mkt_dc": "close_sh close_sz",
}
for (
    _n
) in "sw_daily ts_daily dc_daily stk_auction_o stk_auction_c fund_daily ths_daily ci_daily cb_daily repo_daily".split():
    CORE[_n] = "ts_code open high low close"
for _n in "moneyflow_cnt_ths moneyflow_dc moneyflow_ind_dc moneyflow_ind_ths moneyflow_ths".split():
    CORE[_n] = "ts_code net_amount"


CORE.update(ex.CONTRACTS)
KEYS.update(ex.UNIQUE)
MIN_ROWS.update(ex.MINIMUM)


def validate_fields(job, fields):
    expected = set(job.fields.split(",")) if job.fields else set()
    if not job.variant.startswith("manual-"):
        expected.update(CORE.get(job.name, "").split())
    if not expected <= set(fields):
        raise RelayError("fields")


def validate_range(job, cols, row):
    if "start_date" in job.params and "end_date" in job.params:
        key = next(
            (k for k in ("trade_time", "trade_date", "date", "obs_date", "ann_date") if k in cols), None
        )
        if key:

            def digits(v):
                return "".join(c for c in str(v) if c.isdigit())

            left, right = map(digits, (job.params["start_date"], job.params["end_date"]))
            actual = digits(row[cols[key]])
            if not left <= actual[: len(left)] or not actual[: len(right)] <= right:
                raise RelayError("range")


def check(job, cols, row):
    validate_range(job, cols, row)
    if job.name in ex.CONTRACTS:
        if (
            job.name == "stock_hsgt"
            and "type" in job.params
            and ("type" not in cols or row[cols["type"]] != job.params["type"])
        ):
            raise RelayError("scope_type")
        for key in ("month", "date", "report_date", "pub_date", "market", "exchange"):
            if key in job.params and (key not in cols or str(row[cols[key]]) != str(job.params[key])):
                raise RelayError("scope_" + key)
        if job.name == "new_share":
            ipo = str(row[cols["ipo_date"]])
            if (
                not str(job.params.get("start_date", ""))
                <= ipo
                <= str(job.params.get("end_date", "99999999"))
            ):
                raise RelayError("scope_ipo_date")
    for k in (
        "trade_date",
        "ann_date",
        "end_date",
        "is_new",
        "level",
        "src",
        "curve_type",
        "ts_code",
        "list_status",
        "m",
        "q",
        "period",
        "imp_ann_date",
        "idx_type",
    ):
        if k not in job.params:
            continue
        field = {"m": "month", "q": "quarter", "period": "end_date"}.get(k, k)
        if k == "trade_date" and job.name in ("stk_surv", "stk_alert"):
            field = "surv_date" if job.name == "stk_surv" else "start_date"
        if k == "end_date" and "start_date" in job.params:
            continue
        # This relay returns 101 for the documented 1001.CB. Do not generalize
        # the alias to another issuer, name, curve type or collection date.
        if k == "ts_code" and job.name == "yc_cb" and job.params[k] == "1001.CB":
            if (
                "curve_name" in cols
                and row[cols["curve_name"]] == "中债国债收益率曲线"
                and str(row[cols["ts_code"]]) in ("101", "1001.CB")
            ):
                continue
            raise RelayError("curve_identity")
        if field not in cols or str(row[cols[field]]) not in str(job.params[k]).split(","):
            raise RelayError("scope_" + field)
    if job.name == "stk_auction_tick" and "start_date" in job.params:
        t = str(row[cols["trade_time"]])
        if not job.params["start_date"] <= t <= job.params["end_date"]:
            raise RelayError("session")
    # Industry-wide research reports may have no security code.
    default_keys = ("ts_code",) if "ts_code" in cols and job.name != "research_report" else ()
    for k in KEYS.get(job.name, default_keys):
        if k not in cols or row[cols[k]] in (None, ""):
            raise RelayError("key_" + k)


def fetch_partition(store, client, job, meta, *, max_pages=400, review_empty=False):
    """Never publish a partial result. A capped page is probed even if has_more is false."""
    if job.name in ("ts_member", "dc_member") and not job.variant:
        return members(store, client, job, meta)
    page = {
        **ex.PAGE,
        "income_vip": 3000,
        "balancesheet_vip": 3000,
        "cashflow_vip": 3000,
        "stk_auction_tick": 1000,
        "ts_member": 6000,
        "dc_member": 8000,
        "bak_basic": 6000,
        "stk_auction": 6000,
        "stk_auction_o": 6000,
        "stk_auction_c": 6000,
        "index_member_all": 2000,
        "etf_basic": 3000,
        "etf_share_size": 3000,
    }.get(job.name, min(1000, meta["page"]))
    default = page
    page = 1000 if review_empty else page_limits.page_size(client, job.name, default)
    rpm = min(10, meta["rpm"])
    projection = job.fields
    if job.name == "fina_indicator_vip" and not projection:
        projection = ",".join(meta["columns"])
    rows, seen, keys, columns = [], set(), set(), None
    more = False
    collision = False
    cross_page = False
    for i in range(max_pages):
        fields, batch, hint, page = page_limits.fetch_page(
            client, job, projection, rpm, len(rows), page, default
        )
        if not batch:
            if (job.name == "fund_portfolio" and not job.variant
                    and job.params == {"ann_date": job.day}
                    and more and hint is False and len(rows) == 5000
                    and set(columns) == set(meta["columns"])
                    and len({tuple(r[cols[k]] for k in meta["key"]) for r in rows}) == len(rows)
                    and page_limits.confirmed_tail(client, job, projection, rpm, len(rows),
                                                   columns, rows[-1])):
                # A full fifth page can advertise a nonexistent sixth page.
                # Require the independent full-day response to match exactly.
                cols, whole, _ = client.fetch(
                    job.name, dict(job.params, limit=5000, offset=0), fields=projection, rpm=rpm)
                if cols == columns and whole == rows:
                    i += 2
                    break
            if (job.name in {"top10_holders", "top10_floatholders"} and more
                    and hint is False and rows and len(rows) % page == 0
                    and page_limits.confirmed_tail(client, job, projection, rpm, len(rows),
                                                   columns, rows[-1])):
                i += 1
                break
            if more or hint:
                raise RelayError("truncated")
            if not rows:
                return store.record(
                    job,
                    "no_event" if job.optional and not store.published(job) else "empty",
                    pages=i + 1,
                )
            break
        if len(batch) > page:
            raise RelayError("oversize")
        if columns is None:
            columns = fields
            validate_fields(job, fields)
            if job.name == "fina_indicator_vip" and not set(meta["columns"]) <= set(fields):
                raise RelayError("fields")
        if fields != columns:
            raise RelayError("schema")
        cols = {v: j for j, v in enumerate(fields)}
        signature = hashlib.sha256(encode(batch).encode()).digest()
        if signature in seen:
            raise RelayError("repeated_page")
        seen.add(signature)
        page_keys = set()
        for r in batch:
            check(job, cols, r)
            if (
                job.name in ex.CONTRACTS
                or job.name in KEYS
                or job.name
                in (
                    "fund_portfolio",
                    "anns_d",
                    "income_vip",
                    "cashflow_vip",
                    "balancesheet_vip",
                    "fina_indicator_vip",
                )
            ):
                if job.name == "fina_indicator_vip":
                    marker = r[cols["update_flag"]]
                    if marker is None or not str(marker).strip():
                        raise RelayError("fields_empty_update_flag")
                    key = tuple(r[cols[k]] for k in meta["key"]) + (str(marker).strip(),)
                elif job.name in KEYS and not job.variant.startswith(("manual-", "extra-")):
                    key = tuple(r[cols[k]] for k in KEYS[job.name])
                else:
                    key = tuple(r)
                if key in keys:
                    cross_page = True
                if key in page_keys:
                    collision = True
                page_keys.add(key)
        keys.update(page_keys)
        rows.extend(batch)
        if len(rows) > 400000:
            raise RelayError("row_limit")
        more = hint is True
        if job.name == "ths_index" and (more or len(batch) == page):
            raise RelayError("snapshot_cap")
        if (
            not more
            and len(batch) < page
            and not page_limits.probe_short(len(batch), page, default, hint)
            and (
                hint is False
                or job.name
                not in (
                    "ts_member",
                    "dc_member",
                    "index_member_all",
                    "fund_portfolio",
                    "namechange",
                    "anns_d",
                    "etf_basic",
                    "bak_basic",
                )
            )
        ):
            break
    else:
        raise RelayError("page_limit")
    if job.name == "stk_auction_tick" and job.variant == job.params.get("ts_code"):
        from .auction_ticks import publish_ticks

        return publish_ticks(store, job, columns, rows, i + 1)
    if cross_page and job.name in ex.CONTRACTS:
        return store.isolate(job, columns, rows, i + 1, "page_overlap")
    if collision or cross_page:
        state = store.isolate(job, columns, rows, i + 1, "duplicate")
        if (job.name == "fut_daily" and not job.variant and job.params == {"trade_date": job.day}
                and not getattr(client, "fast_history", False)):
            from .verified_snapshots import recheck_futures
            return recheck_futures(store, client, job, meta, columns, rows, i + 1)
        if collision and not cross_page and i == 0:
            unique = unique_disclosures(job, columns, rows, meta)
            if len(unique) < len(rows):
                return store.save(job, columns, unique, 1)
        if (collision and not cross_page and not job.variant
                and job.name in {"stk_holdernumber", "top10_holders", "top10_floatholders"}
                and job.params == {"ann_date": job.day}):
            from .verified_snapshots import recheck
            return recheck(store, client, job, meta, columns, rows, i + 1)
        return state
    if job.name == "stk_auction_tick" and not job.variant.startswith("manual-"):
        stamps = [str(r[cols["trade_time"]])[11:19] for r in rows]
        if min(stamps) > "09:16:00" or max(stamps) < "09:24:50":
            return store.isolate(job, columns, rows, i + 1, "session")
    minimum = MIN_ROWS.get(job.name, 1)
    if job.name == "etf_basic" and job.params.get("list_status") in ("D", "P"):
        minimum = 1
    if len(rows) < minimum and not job.variant.startswith(("manual-", "extra-")):
        raise RelayError("too_few")
    return store.save(job, columns, rows, i + 1)


def balanced_members(weights, target):
    """Spread large boards across pages while respecting the 70-code ceiling."""
    count = max((len(weights) + 69) // 70, (sum(weights.values()) + target - 1) // target)
    count = min(count, len(weights))
    groups = [[] for _ in range(count)]
    loads = [0] * count
    for code in sorted(weights, key=lambda k: (-weights[k], k)):
        size = weights[code]
        slot = min((i for i, load in enumerate(loads)
                    if len(groups[i]) < 70 and load + size <= target),
                   key=loads.__getitem__, default=None)
        if slot is None:
            # A single very large board still uses the offset loop.
            groups.append([code])
            loads.append(size)
        else:
            groups[slot].append(code)
            loads[slot] += size
    return [sorted(group) for group in groups if group]


def member_chunks(store, job, expected, fast):
    if fast and job.name == "ts_member":
        # The request accepts 6,000, but the observed response caps at 5,000.
        return balanced_members(expected, 5000)
    if fast and job.name == "dc_member":
        # Use the nearest verified snapshot only to estimate row counts.
        # Only the target date's board list and member rows can be published.
        near = []
        for op, order in (("<", "DESC"), (">", "ASC")):
            near.extend(d for d, in store.db.execute(
                f"SELECT day FROM heads WHERE api='dc_member' AND variant='' AND day {op} ? "
                f"ORDER BY day {order} LIMIT 1", (job.day,)))
        day = date.fromisoformat(job.day)
        def distance(value):
            return abs((date.fromisoformat(value) - day).days)

        anchor = min(near, key=distance, default=None)
        if anchor and distance(anchor) <= 31:
            frame = read("dc_member", anchor, root=store.root)
            sizes = frame.ts_code.value_counts().to_dict()
            average = max(1, round(len(frame) / max(1, len(sizes))))
            return balanced_members({k: sizes.get(k, average) for k in expected}, 7600)
    # Preserve the normal daily planner and the cold-start fallback.
    chunks = []
    group = []
    weight = 0
    for code in sorted(expected):
        if group and (len(group) >= 70 or weight + expected[code] > 5800):
            chunks.append(group)
            group = []
            weight = 0
        group.append(code)
        weight += expected[code]
    if group:
        chunks.append(group)
    return chunks


def members(store, client, job, meta):
    """Use short code lists so large snapshots do not run into the relay's offset ceiling."""
    from collections import Counter

    ts = job.name == "ts_member"
    source = "ts_index" if ts else "dc_daily"
    try:
        base = read(source, job.day, root=store.root)
    except KeyError:
        raise RelayError("dependency") from None
    if base.ts_code.duplicated().any():
        raise RelayError("duplicate_source")
    expected = {str(r.ts_code): int(r.count) if ts else 1 for r in base.itertuples(index=False)}
    # A datasource may omit whole boards. Keep previously verified groups
    # quarantined and retry only the missing ones, with their original date.
    if ts:
        repaired = repair_missing(store, client, job, meta, expected)
        if repaired is not None:
            return repaired
    chunks = member_chunks(store, job, expected, getattr(client, "fast_history", False) is True)
    rows = []
    keys = set()
    schema = None
    pages = 0
    size = 6000 if ts else 8000
    for chunk in chunks:
        offset = 0
        allowed = set(chunk)
        more = False
        while True:
            if offset > 96000:
                raise RelayError("offset_guard")
            cols, batch, hint = client.fetch(
                job.name,
                dict(job.params, ts_code=",".join(chunk), limit=size, offset=offset),
                rpm=meta["rpm"],
            )
            pages += 1
            if not batch:
                if offset == 0 or more or hint:
                    raise RelayError("empty_chunk")
                break
            if schema is None:
                validate_fields(job, cols)
                schema = cols
            if schema != cols or len(batch) > size:
                raise RelayError("schema")
            lookup = {k: i for i, k in enumerate(cols)}
            for r in batch:
                check(job, lookup, r)
                key = (r[lookup["ts_code"]], r[lookup["con_code"]])
                if key[0] not in allowed:
                    raise RelayError("board_scope")
                if key in keys:
                    raise RelayError("duplicate_member")
                keys.add(key)
            rows.extend(batch)
            offset += len(batch)
            more = hint is True
            if hint is False and len(batch) < size:
                break
    by_code = Counter(k[0] for k in keys)
    if ts and dict(by_code) != expected:
        return store.isolate(job, schema, rows, pages, "count")
    if not ts and set(by_code) != set(expected):
        return store.isolate(job, schema, rows, pages, "boards")
    if len(rows) < 1000:
        raise RelayError("too_few")
    return store.save(job, schema, rows, pages)


def pending_members(db, day):
    record = db.execute(
        """SELECT digest FROM events
        WHERE api='ts_member' AND day=? AND variant='' AND state='quarantine_count'
        AND id>coalesce((SELECT max(id) FROM events WHERE api='ts_member' AND day=?
        AND variant='' AND state='ok'),0) ORDER BY id DESC LIMIT 1""",
        (day, day),
    ).fetchone()
    if not record:
        return None
    raw = zlib.decompress(archive.payload(db, "ts_member", record[0]))
    if hashlib.sha256(raw).hexdigest() != record[0]:
        raise RelayError("corrupt")
    return json.loads(raw)


def repair_missing(store, client, job, meta, expected):
    from collections import Counter

    blocked = pending_members(store.db, job.day)
    if not blocked:
        return None
    fields, rows = blocked
    idx = {k: i for i, k in enumerate(fields)}
    counts = Counter(r[idx["ts_code"]] for r in rows)
    if any(k not in expected or v > expected[k] for k, v in counts.items()):
        return None
    missing = sorted(code for code, n in expected.items() if counts.get(code) != n)
    if not missing or len(missing) > 30:
        return None
    # Re-fetch a partial board in isolation. A conflicting snapshot stays quarantined.
    prior = {code: set() for code in missing}
    for row in rows:
        board = row[idx["ts_code"]]
        if board in prior:
            prior[board].add(tuple(row))
    replacements = {}
    for code in missing:
        cols, group, more = client.fetch(
            job.name, dict(job.params, ts_code=code, limit=6000, offset=0), rpm=meta["rpm"]
        )
        if more or not group or len(group) != expected[code] or cols != fields:
            continue
        for r in group:
            check(job, idx, r)
        if any(r[idx["ts_code"]] != code for r in group) or len(
            {r[idx["con_code"]] for r in group}
        ) != len(group):
            continue
        if not prior[code].issubset(map(tuple, group)):
            continue
        replacements[code] = group
        counts[code] = len(group)
    if replacements:
        rows = [row for row in rows if row[idx["ts_code"]] not in replacements]
        for group in replacements.values():
            rows.extend(group)
    if dict(counts) != expected or len(rows) < 1000:
        return store.isolate(job, fields, rows, len(missing), "count")
    return store.save(job, fields, rows, len(missing))

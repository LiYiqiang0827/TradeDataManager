"""Resumable Tushare 1min raw archive with a local catalog and verified cold storage."""

from __future__ import annotations
from bisect import bisect_left, bisect_right
from collections import deque
from dataclasses import dataclass
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
import fcntl, hashlib, json, os, re, shutil, sqlite3, threading, time
from .auction import BASE, RECENT_START, credentials, outside_daily, save_json, sessions
from .monitor import is_running, read_db
from .store import CST, now, read
from .transport import Client, MINUTE_CAP, MINUTE_RPM, MINUTE_APIS, RelayError

STOCK, ETF = "stk_mins", "etf_mins"
COLUMNS = "ts_code trade_time open close high low vol amount".split()
CLOCKS = {f"{m//60:02}:{m%60:02}:00" for m in [*range(570, 691), *range(781, 901)]}
STANDARD = CLOCKS - {"09:30:00"}
BJ_EXTENDED = {f"15:{minute:02}:00" for minute in range(1, 31)}
BJ_CLOCKS = CLOCKS | BJ_EXTENDED
CUT = RECENT_START
GIB = 1024**3


def cold_root(control):
    cfg = json.loads((control / "minute_storage.json").read_text())
    mount = Path(cfg["mount"])
    root = mount / "TradingDatabase"
    if (
        cfg.get("cutover") != CUT
        or not mount.is_absolute()
        or not mount.is_mount()
        or mount.is_symlink()
        or root.is_symlink()
        or not (root / ".tdm-volume").is_file()
        or (root / ".tdm-volume").read_text() != cfg["marker"]
    ):
        raise RelayError("archive_offline")
    path = root / "offline/tushare_minutes"
    if not path.is_dir() or path.resolve() != path or path.stat().st_dev != mount.stat().st_dev:
        raise RelayError("archive_offline")
    return path


def catalog(root):
    root.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(root / "catalog.sqlite3", timeout=20)
    db.executescript(
        """
    PRAGMA journal_mode=WAL;
    PRAGMA synchronous=FULL;
    CREATE TABLE IF NOT EXISTS plan(day TEXT PRIMARY KEY, end TEXT);
    CREATE TABLE IF NOT EXISTS jobs(
        id INTEGER PRIMARY KEY, api TEXT, code TEXT, lo TEXT, hi TEXT, priority INTEGER,
        state TEXT DEFAULT 'pending',attempts INTEGER DEFAULT 0,retry REAL DEFAULT 0,
        n INTEGER DEFAULT 0,days INTEGER DEFAULT 0,short INTEGER DEFAULT 0,
        checked TEXT, file TEXT, pos INTEGER, size INTEGER, digest TEXT,
        UNIQUE(api,code,lo,hi));
    CREATE INDEX IF NOT EXISTS queue ON jobs(priority,id) WHERE state!='ok' AND attempts<3;
    CREATE INDEX IF NOT EXISTS lookup ON jobs(api,code,hi);
    CREATE INDEX IF NOT EXISTS by_api_queue ON jobs(api,priority,id) WHERE state!='ok' AND attempts<3;
    CREATE TABLE IF NOT EXISTS gaps(
        api TEXT, code TEXT, day TEXT, kind TEXT, job_id INTEGER,
        PRIMARY KEY(api,code,day)) WITHOUT ROWID;
    CREATE VIEW IF NOT EXISTS published AS SELECT * FROM jobs WHERE state='ok';
    """
    )
    return db


def windows(dates):
    # BJ windows with up to 271 rows/day are subdivided before requesting.
    for group in ([d for d in dates if d < CUT], [d for d in dates if d >= CUT]):
        for i in range(0, len(group), 32):
            block = group[i : i + 32]
            yield block[0], block[-1]


def bound_delisted_etfs(etfs, retired, active, funds):
    """Return end dates agreed by both masters, for planning and queue selection."""
    confirmed = {}
    duplicates = set(funds.loc[funds.ts_code.duplicated(keep=False), "ts_code"])
    eligible = retired - active - duplicates
    for row in funds.itertuples(index=False):
        code = row.ts_code
        if code not in eligible or code not in etfs or getattr(row, "status", None) != "D":
            continue
        end = getattr(row, "delist_date", None)
        if not isinstance(end, str) or not re.fullmatch(r"[0-9]{8}", end):
            continue
        try:
            datetime.strptime(end, "%Y%m%d")
        except ValueError:
            continue
        start, previous = etfs[code]
        if isinstance(start, str) and start <= end and previous in ("99991231", end):
            etfs[code] = (start, end)
            confirmed[code] = end
    return confirmed


def universe(offline, *, confirmed_ends=None, named_etfs=None):
    stocks = {}
    with read_db(offline / "db_cn_basic.db") as src:
        for code, lo in src.execute("SELECT ts_code,list_date FROM tbl_cn_basic"):
            stocks[code] = (lo or "20150101", "99991231")
    root = offline / "tushare_relay"
    etfs = {}
    retired, active = set(), set()
    with read_db(root / "catalog.sqlite3") as db:
        for api, status in (("stock_basic", "D"), ("etf_basic", "D"), ("etf_basic", "L")):
            day = db.execute(
                "SELECT max(day) FROM heads WHERE api=? AND variant=?", (api, status)
            ).fetchone()[0]
            if not day:
                raise RelayError("missing_universe")
            for r in read(api, day, status, root=root).itertuples(index=False):
                if not re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", r.ts_code):
                    continue
                if api == "etf_basic":
                    (retired if status == "D" else active).add(r.ts_code)
                    # etf_basic also contains LOFs and linked funds. Only use
                    # this hint for ordering, never to drop a security.
                    name = str(getattr(r, "csname", "")).upper()
                    if named_etfs is not None and "ETF" in name and "联接" not in name:
                        named_etfs.add(r.ts_code)
                dest = stocks if api == "stock_basic" else etfs
                if r.ts_code not in dest:
                    dest[r.ts_code] = (
                        (
                            r.list_date
                            if isinstance(r.list_date, str) and r.list_date.isdigit()
                            else (getattr(r, "setup_date", None) or "20150101")
                        ),
                        (
                            r.delist_date
                            if isinstance(getattr(r, "delist_date", None), str)
                            and r.delist_date.isdigit()
                            else "99991231"
                        ),
                    )
        fund_day = db.execute(
            "SELECT max(day) FROM heads WHERE api='fund_basic' AND variant='E'"
        ).fetchone()[0]
        if fund_day:
            ends = bound_delisted_etfs(etfs, retired, active, read("fund_basic", fund_day, "E", root=root))
            if confirmed_ends is not None:
                confirmed_ends.update(ends)
    if len(stocks) < 1000 or len(etfs) < 200:
        raise RelayError("short_universe")
    return {STOCK: stocks, ETF: etfs}


def plan(db, dates, lists, *, recent=False):
    last = db.execute("SELECT max(end) FROM plan").fetchone()[0]
    todo = [d for d in dates if not last or d > last]
    if not todo:
        return
    spans = list(windows(todo)) if not last or recent else [(d, d) for d in todo]
    # Alternate newest and earliest blocks within each asset. New trading days always win.
    with db:
        for i, (lo, hi) in enumerate(spans):
            priority = min(2 * i + 1, 2 * (len(spans) - 1 - i))
            for api, symbols in lists.items():
                db.executemany(
                    "INSERT OR IGNORE INTO jobs(api,code,lo,hi,priority) VALUES(?,?,?,?,?)",
                    (
                        (
                            api,
                            code,
                            lo,
                            hi,
                            (
                                -int(lo)
                                if last
                                else priority + (0 if api == STOCK else 100000) + (rank // 48) * 2
                            ),
                        )
                        for rank, (code, (start, end)) in enumerate(sorted(symbols.items()))
                        if start <= hi and end >= lo
                    ),
                )
            db.execute("INSERT INTO plan VALUES(?,?)", (lo, hi))


def short_day(times):
    return (times - BJ_EXTENDED) not in (CLOCKS, STANDARD)


@dataclass(frozen=True)
class SplitWindow:
    parts: tuple


def fetch_window(client, job, dates):
    _, api, code, lo, hi = job
    bj = code.endswith(".BJ")

    def request(start, end):
        return client.fetch(
            api,
            dict(
                ts_code=code,
                freq="1min",
                start_date=stamp(start) + " 09:00:00",
                end_date=stamp(end) + (" 15:30:00" if bj else " 15:00:00"),
                limit=8000,
            ),
            rpm=MINUTE_APIS[api],
        )

    if bj:
        days = dates[bisect_left(dates, lo):bisect_right(dates, hi)]
        if len(days) > 29:
            # 30 * 271 exceeds the response limit. Validate each page separately,
            # including the case of a code listed in the middle of this window.
            parts = []
            for offset in range(0, len(days), 29):
                block = days[offset:offset + 29]
                page = request(block[0], block[-1])
                if page[2] or len(page[1]) >= 8000:
                    raise RelayError("truncated")
                if page[1]:
                    parts.append((block[0], block[-1], page))
            if not parts:
                raise RelayError("empty")
            return SplitWindow(tuple(parts))
    return request(lo, hi)


def encode_page(fields, rows, more, code, lo, hi, valid):
    if more or len(rows) >= 8000:
        raise RelayError("truncated")
    if not rows:
        raise RelayError("empty")
    if set(fields) != set(COLUMNS) or len(fields) != len(COLUMNS):
        raise RelayError("schema")
    ix = [fields.index(c) for c in COLUMNS]
    cols = list(zip(*rows))
    sym, times, *values = [cols[i] for i in ix]
    if set(sym) != {code}:
        raise RelayError("scope")
    if len(set(times)) != len(rows):
        raise RelayError("duplicate")
    byday = {}
    allowed = BJ_CLOCKS if code.endswith(".BJ") else CLOCKS
    for t in times:
        day = t[:10].replace("-", "")
        if len(t) != 19 or not lo <= day <= hi or day not in valid or t[11:] not in allowed:
            raise RelayError("session")
        byday.setdefault(day, set()).add(t[11:])
    short = sum(short_day(s) for s in byday.values())
    ordered = sorted(zip(sym, times, *values), key=lambda r: r[1])
    return ordered, byday, short


def path_for(root, control, lo):
    result = cold_root(control) if lo < CUT else root
    if shutil.disk_usage(result).free < 18 * GIB:
        raise RelayError("low_disk")
    return result


def fingerprint(rows):
    # Stable for numeric columns that SQLite stores as REAL instead of INTEGER.
    normal = [[r[0], r[1], *[None if v is None else float(v) for v in r[2:]]] for r in rows]
    raw = json.dumps(normal, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest(), len(raw)


def load_block(folder, names, code, lo, hi):
    values = []
    for name in names.split(","):
        if not re.fullmatch(r"(stk|etf)_mins-[0-9]{4}\.sqlite3", name):
            raise ValueError("invalid archive path")
        with read_db(folder / name) as src:
            values.extend(
                src.execute(
                    """SELECT ts_code,trade_time,open,close,high,low,vol,amount
                 FROM bars WHERE ts_code=? AND trade_time BETWEEN ? AND ? ORDER BY trade_time""",
                    (code, stamp(lo) + " 00:00:00", stamp(hi) + " 23:59:59"),
                )
            )
    return values


def publish(db, root, control, job, page, valid, *, migrating=False):
    from itertools import groupby

    idx, api, code, lo, hi = job
    if isinstance(page, SplitWindow):
        rows, days, short = [], {}, 0
        previous = ""
        for start, end, part in page.parts:
            if not (lo <= start <= end <= hi and previous < start):
                raise RelayError("scope")
            block, sessions_by_day, count = encode_page(*part, code, start, end, valid)
            rows.extend(block)
            days.update(sessions_by_day)
            short += count
            previous = end
    else:
        rows, days, short = encode_page(*page, code, lo, hi, valid)
    digest, size = fingerprint(rows)
    names = []
    if lo < CUT <= hi:
        raise RelayError("mixed_storage")
    folder = path_for(root, control, lo)
    for year, group in groupby(rows, lambda r: r[1][:4]):
        name = f"{api}-{year}.sqlite3"
        names.append(name)
        # One writer, real SQL columns. The catalog checkpoint follows durable readback.
        with closing(sqlite3.connect(folder / name, timeout=20)) as dst:
            dst.execute("PRAGMA journal_mode=PERSIST")
            dst.execute("PRAGMA synchronous=FULL")
            if lo < CUT:
                # On macOS ask SQLite to flush device caches on the removable
                # volume. Keep the journal and the independent window readback.
                dst.execute("PRAGMA fullfsync=ON")
            dst.execute("PRAGMA journal_size_limit=4194304")
            dst.execute(
                """CREATE TABLE IF NOT EXISTS bars(
                ts_code TEXT NOT NULL,trade_time TEXT NOT NULL,open REAL,close REAL,
                high REAL,low REAL,vol INTEGER,amount REAL,
                PRIMARY KEY(ts_code,trade_time)) WITHOUT ROWID"""
            )
            with dst:
                dst.executemany("INSERT OR IGNORE INTO bars VALUES(?,?,?,?,?,?,?,?)", group)
    name = ",".join(names)
    if load_block(folder, name, code, lo, hi) != rows:
        raise RelayError("readback")
    expected = set()
    basic = root.parent / "db_cn_basic.db"
    if api == STOCK and basic.exists():
        with read_db(basic) as prices:
            expected = {
                d
                for (d,) in prices.execute(
                    "SELECT trade_date FROM tbl_cn_day WHERE ts_code=? AND trade_date BETWEEN ? AND ? AND vol>0",
                    (code, lo, hi),
                )
            }
    with db:
        db.executemany(
            "DELETE FROM gaps WHERE api=? AND code=? AND day=?", ((api, code, d) for d in days)
        )
        db.executemany(
            "INSERT OR REPLACE INTO gaps VALUES(?,?,?,?,?)",
            (
                (api, code, d, "short", idx)
                for d, clocks in days.items()
                if short_day(clocks)
            ),
        )
        for day in expected - days.keys():
            db.execute(
                "INSERT OR REPLACE INTO gaps VALUES(?,?,?,?,?)", (api, code, day, "missing", idx)
            )
            db.execute(
                "INSERT OR IGNORE INTO jobs(api,code,lo,hi,priority,retry) VALUES(?,?,?,?,?,?)",
                (api, code, day, day, -1, time.time() + 43200),
            )
        db.execute(
            """UPDATE jobs SET state='ok',attempts=attempts+?,n=?,days=?,short=?,
            checked=CASE WHEN ? THEN checked ELSE ? END,file=?,pos=NULL,size=?,digest=? WHERE id=?""",
            (
                0 if migrating else 1,
                len(rows),
                len(days),
                short,
                int(migrating),
                now(),
                name,
                size,
                digest,
                idx,
            ),
        )
    return len(rows), len(days), short, size


def unpack_legacy(data):
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pq.ParquetFile(pa.BufferReader(data)).read()
    return table.column_names, list(zip(*(c.to_pylist() for c in table.columns))), False


def read_pack(folder, name, pos, size, digest):
    if not re.fullmatch(r"(stk|etf)_mins-\d{4}-\d{5}\.pack", name):
        raise ValueError("bad pack name")
    with open(folder / name, "rb") as f:
        f.seek(pos)
        data = f.read(size)
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("corrupt pack")
    return unpack_legacy(data)


def migrate(db, root, control, dates):
    existing = db.execute(
        """SELECT id,api,code,lo,hi,file,pos,size,digest FROM published
        WHERE file LIKE '%.pack' ORDER BY id"""
    ).fetchall()
    for r in existing:
        folder = path_for(root, control, r[3])
        page = read_pack(folder, *r[5:])
        publish(db, root, control, r[:5], page, set(dates), migrating=True)
    return len(existing)


def exclude_prelisting_placeholders(root, code, rows, as_of):
    """Suppress only all-blank pre-listing days with no daily price record."""
    basic = root.parent / "db_cn_basic.db"
    if not rows or not basic.is_file():
        return rows, {}
    blanks, active = {}, set()
    for row in rows:
        day = row[1][:10].replace("-", "")
        if row[2] is None and all(row[i] is None for i in (3, 4, 5)) and row[6] == row[7] == 0:
            blanks[day] = blanks.get(day, 0) + 1
        else:
            active.add(day)
    candidates = blanks.keys() - active
    if not candidates:
        return rows, {}
    with read_db(basic) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='tbl_cn_basic'").fetchone():
            return rows, {}
        listing = db.execute("SELECT list_date FROM tbl_cn_basic WHERE ts_code=?", (code,)).fetchall()
        if len(listing) != 1 or not re.fullmatch(r"[0-9]{8}", str(listing[0][0])):
            return rows, {}
        listed = str(listing[0][0])
        try:
            listing_day = datetime.strptime(listed, "%Y%m%d").date()
        except ValueError:
            return rows, {}
        cutoff = datetime.fromisoformat(as_of) if as_of else datetime.now(CST)
        if listing_day > cutoff.date():
            return rows, {}
        excluded = {d: blanks[d] for d in sorted(candidates) if d < listed and not db.execute(
            "SELECT 1 FROM tbl_cn_day WHERE ts_code=? AND trade_date=? LIMIT 1", (code, d)
        ).fetchone()}
    if not excluded:
        return rows, {}
    return [r for r in rows if r[1][:10].replace("-", "") not in excluded], excluded


def read_minutes(code, start, end, api=STOCK, *, root=None, control=None, as_of=None):
    """Exact local 1min bars, incl. 09:30. Fail closed on missing media or inconsistent content."""
    import pandas as pd

    def day_key(value):
        value = str(value).strip().split(" ", 1)[0].replace("-", "").replace("/", "")
        if len(value) != 8 or not value.isdigit():
            raise ValueError(f"invalid minute date: {value!r}")
        datetime.strptime(value, "%Y%m%d")
        return value

    start, end = day_key(start), day_key(end)
    if api not in MINUTE_APIS or start > end:
        raise ValueError("invalid minute selection")
    if as_of is not None:
        at = datetime.fromisoformat(as_of)
        if at.tzinfo is None:
            raise ValueError("as_of needs offset")
        as_of = at.astimezone(CST).isoformat(timespec="microseconds")
    root = (
        root
        or Path(os.environ.get("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase"))
        / "offline/tushare_minutes"
    )
    control = control or BASE / ".runtime/relay_control"
    result = []
    checked = []
    blocks = []
    gaps = []
    with read_db(root / "catalog.sqlite3") as db:
        planned = db.execute(
            """SELECT lo,hi,state,checked FROM jobs WHERE api=? AND code=?
            AND lo<=? AND hi>=? ORDER BY lo,hi""",
            (api, code, end, start),
        ).fetchall()
        incomplete = [
            (lo, hi, state, checked) for lo, hi, state, checked in planned
            if state != "ok" or (as_of is not None and (not checked or checked > as_of))
        ]
        if incomplete:
            raise KeyError(("incomplete minute relay range", api, code, start, end, incomplete))
        for lo, hi, name, pos, size, digest, at in db.execute(
            """SELECT lo,hi,file,pos,size,digest,checked FROM published
            WHERE api=? AND code=? AND lo<=? AND hi>=? AND (? IS NULL OR checked<=?) ORDER BY lo""",
            (api, code, end, start, as_of, as_of),
        ):
            folder = cold_root(control) if lo < CUT else root
            if name.endswith(".pack"):
                rows = read_pack(folder, name, pos, size, digest)[1]
            else:
                rows = load_block(folder, name, code, lo, hi)
                if fingerprint(rows)[0] != digest:
                    raise ValueError("corrupt minute data")
            result.extend(r for r in rows if start <= r[1][:10].replace("-", "") <= end)
            checked.append(at)
            blocks.append((lo, hi))
        gaps = db.execute(
            "SELECT day,kind FROM gaps WHERE api=? AND code=? AND day BETWEEN ? AND ? ORDER BY day,kind",
            (api, code, start, end),
        ).fetchall()
    excluded = {}
    if api == STOCK:
        result, excluded = exclude_prelisting_placeholders(root, code, result, as_of)
    if not result:
        raise KeyError((api, code, start, end))
    df = pd.DataFrame(result, columns=COLUMNS).sort_values("trade_time").reset_index(drop=True)
    df.attrs.update(source="tushare_relay", checked_at=max(checked), freq="1min", adjusted=False,
                    requested_range=(start, end), published_blocks=blocks, gaps=gaps,
                    prelisting_placeholders=excluded,
                    after_1500_rows=sum(row[1][11:] > "15:00:00" for row in result))
    return df


def stamp(day):
    return f"{day[:4]}-{day[4:6]}-{day[6:]}"


def stock_weight(control):
    # Reserve more of the pool for ETF work when the stock API is cooling down.
    quota = control / "relay_quota.sqlite3"
    if not quota.exists():
        return 4
    with read_db(quota) as db:
        rates = dict(db.execute("SELECT api,rpm FROM auction_pace WHERE api IN (?,?)", (STOCK, ETF)))
    stock = rates.get(STOCK, MINUTE_APIS[STOCK])
    if stock >= MINUTE_APIS[STOCK]:
        return 4
    return min(4, max(1, round(stock / max(1, rates.get(ETF, MINUTE_APIS[ETF])))))


def register_etf_bounds(db, confirmed_ends):
    # Connection-local predicate, rebuilt each run. Never rewrite job states,
    # attempts or published data when a reference snapshot changes.
    ends = dict(confirmed_ends)
    db.create_function("after_etf_delist", 2, lambda code, lo: lo > ends.get(code, "99991231"))
    return dict(db.execute(
        "SELECT state,count(*) FROM jobs WHERE api=? AND state IN ('pending','empty') "
        "AND after_etf_delist(code,lo) GROUP BY state", (ETF,)
    ))


def prepare_priority(db, named_etfs):
    # Local to this connection. Rebuild once per worker from the current
    # master, without rewriting existing priorities, retries or checkpoints.
    db.create_function("named_etf", 1, named_etfs.__contains__)
    with db:
        db.execute("DROP TABLE IF EXISTS temp.preferred_minutes")
        db.execute(
            """CREATE TEMP TABLE preferred_minutes AS
            SELECT id,api,hi,priority FROM jobs WHERE state='pending' AND priority>=0
              AND ((api=? AND lo>=?) OR (api=? AND named_etf(code)))""",
            (STOCK, CUT, ETF),
        )
        db.execute("CREATE INDEX temp.recent_minutes ON preferred_minutes(api,hi DESC,priority,id)")


def mix_priority(regular, preferred):
    # Daily increments and single-day repairs win. Then retain at least one
    # slot in four for the original queue, even during a long recent backfill.
    if not preferred:
        return [row[:5] for row in regular]
    chosen = {row[0]: row[:5] for row in regular if row[5] < 0}
    normal = deque(row[:5] for row in regular if row[5] >= 0)
    fast = deque(preferred)
    slot = 0
    while (fast or normal) and len(chosen) < 100:
        queue = fast if fast and (not normal or slot % 4 != 3) else normal
        row = queue.popleft()
        if row[0] not in chosen:
            chosen[row[0]] = row
            slot += 1
    return list(chosen.values())


def upcoming(db, online, clock, denied=(), weight=4, check_etf_bounds=False, prefer_recent=False,
             recent_only=False):
    # Recent daily jobs retain their ordering within each API.
    clause = "" if online and not recent_only else f" AND lo>='{CUT}'"
    groups = {}
    for api in MINUTE_APIS:
        if api in denied:
            groups[api] = []
            continue
        eligible = ""
        if api == ETF and check_etf_bounds:
            eligible = " AND NOT (state IN ('pending','empty') AND after_etf_delist(code,lo))"
        ready = " AND state!='ok' AND attempts<3 AND retry<=?" + clause + eligible
        if recent_only:
            # The ETF master includes linked funds and LOFs. Prefer listed ETFs
            # within a window, while preserving all other jobs and retries.
            order = "hi DESC,"
            if api == ETF and prefer_recent:
                # An empty LOF or linked-fund window can otherwise consume all
                # ETF slots on restart before untried listed funds are reached.
                order = "(state='empty' AND NOT named_etf(code)),hi DESC,named_etf(code) DESC,"
            groups[api] = db.execute(
                "SELECT id,api,code,lo,hi FROM jobs WHERE api=?" + ready
                + f" ORDER BY {order}priority,id LIMIT 100", (api, clock)
            ).fetchall()
            continue
        regular = db.execute(
            "SELECT id,api,code,lo,hi,coalesce(priority,0) FROM jobs WHERE api=?" + ready
            + " ORDER BY priority,id LIMIT 100", (api, clock)
        ).fetchall()
        preferred = []
        if prefer_recent:
            preferred = db.execute(
                """SELECT j.id,j.api,j.code,j.lo,j.hi
                FROM preferred_minutes p CROSS JOIN jobs j ON j.id=p.id
                WHERE p.api=? AND j.state='pending'""" + ready
                + " ORDER BY p.hi DESC,p.priority,p.id LIMIT 100", (api, clock)
            ).fetchall()
        groups[api] = mix_priority(regular, preferred)
    stocks, etfs = groups[STOCK], groups[ETF]
    ordered = []
    while (stocks or etfs) and len(ordered) < 100:
        ordered.extend(stocks[:weight])
        del stocks[:weight]
        if etfs:
            ordered.append(etfs.pop(0))
    return ordered[:100]


def worker_count():
    return max(1, min(24, int(os.environ.get("TDM_MINUTE_WORKERS", "12"))))


def worker(root, control, db, dates, report, checkpoint, confirmed_ends=None, named_etfs=None):
    if confirmed_ends:
        report["after_etf_delist"] = register_etf_bounds(db, confirmed_ends)
    valid = set(dates)
    recent_only = report.get("recent", False)
    if named_etfs is not None:
        if recent_only:
            db.create_function("named_etf", 1, named_etfs.__contains__)
        else:
            prepare_priority(db, named_etfs)
        report["priority_etfs"] = len(named_etfs)
    until = time.monotonic() + 90 * 60
    local = threading.local()
    clients = []
    denied = set()

    def fetch(job):
        if not hasattr(local, "client"):
            local.client = make_client(control)
            clients.append(local.client)
        return fetch_window(local.client, job, dates)

    for api in MINUTE_APIS:
        # A requeued recovery job can still carry the previous publication's metadata.
        values = db.execute(
            """SELECT count(*),sum(state='ok'),
                sum(n) FILTER (WHERE state='ok'),sum(days) FILTER (WHERE state='ok'),
                sum(short) FILTER (WHERE state='ok'),sum(size) FILTER (WHERE state='ok'),
                sum(state!='ok' AND attempts>=3) FROM jobs WHERE api=?""",
            (api,),
        ).fetchone()
        report[api] = dict(
            zip(
                ("planned", "published", "rows", "symbol_days", "short_days", "bytes", "unresolved"),
                [x or 0 for x in values],
            )
        )
    workers = report["workers"] = worker_count()
    checkpoint()
    try:
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="tdm-minute") as pool:
            # Refill each free slot independently, including across queue pages.
            # Only this coordinator writes SQLite. Drain outstanding work on stop.
            queue = iter(())
            pending = {}
            stop = None
            next_check = 0.0
            since_checkpoint = 0
            while True:
                clock = time.monotonic()
                if not stop and (clock >= until or clock >= next_check):
                    if clock >= until or not outside_daily(datetime.now(CST)) or is_running(control):
                        stop = "deferred"
                    next_check = clock + 1
                while not stop and len(pending) < workers:
                    job = next(queue, None)
                    if job is None:
                        if shutil.disk_usage(root).free < 18 * GIB:
                            stop = "low_disk"
                            break
                        try:
                            path_for(root, control, "20150101")
                            report["archive"] = "online"
                        except (OSError, RelayError):
                            report["archive"] = "unavailable"
                        online = report["archive"] == "online"
                        busy = {item[0] for item in pending.values()}
                        weight = report["stocks_per_etf"] = stock_weight(control)
                        jobs = upcoming(db, online, time.time(), denied, weight,
                                        bool(confirmed_ends), named_etfs is not None, recent_only)
                        queue = iter([item for item in jobs if item[0] not in busy])
                        job = next(queue, None)
                        if job is None:
                            if not pending:
                                stop = "idle" if online else "archive_offline"
                            break
                    if job[1] not in denied:
                        pending[pool.submit(fetch, job)] = job
                if not pending:
                    return stop
                done, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    job = pending.pop(future)
                    idx, api, code, lo, hi = job
                    stats = report[api]
                    try:
                        page = future.result()
                        n, d, s, b = publish(db, root, control, job, page, valid)
                        for k, v in zip(
                            ("published", "rows", "symbol_days", "short_days", "bytes"),
                            (1, n, d, s, b),
                        ):
                            stats[k] += v
                        state = "ok"
                    except sqlite3.DatabaseError:
                        report["failed_job"] = [api, code, lo, hi]
                        raise
                    except RelayError as e:
                        state = e.kind
                        if state == "permission":
                            denied.add(api)
                            report["permission_blocked"] = sorted(denied)
                        elif state in (
                            "rate",
                            "budget",
                            "transient",
                            "state",
                            "archive_offline",
                            "low_disk",
                        ):
                            stop = state
                        else:
                            with db:
                                db.execute(
                                    "UPDATE jobs SET state=?,checked=?,attempts=attempts+1,retry=? WHERE id=?",
                                    (state, now(), time.time() + 43200, idx),
                                )
                    report["last"] = [api, code, lo, hi, state]
                    totals = report["outcomes"]
                    totals[state] = totals.get(state, 0) + 1
                since_checkpoint += len(done)
                if since_checkpoint >= 5 or not pending or stop:
                    report["gaps"] = dict(db.execute("SELECT kind,count(*) FROM gaps GROUP BY kind"))
                    checkpoint()
                    since_checkpoint = 0
    finally:
        for c in clients:
            c.close()


def make_client(control):
    return Client(
        credentials(control.parent / "relay.url"),
        credentials(control.parent / "relay.token"),
        control,
        minutes=True,
        rpm=MINUTE_RPM,
        daily_cap=MINUTE_CAP,
    )


def database_diagnostic(exc):
    # Do not include SQL, request payloads, exception text or local variables.
    tb = exc.__traceback__
    frames = []
    while tb:
        code = tb.tb_frame.f_code
        frames.append(f"{Path(code.co_filename).name}:{code.co_name}:{tb.tb_lineno}")
        tb = tb.tb_next
    return dict(code=getattr(exc, "sqlite_errorcode", None),
                kind=getattr(exc, "sqlite_errorname", None), frames=frames[-8:])


def main():
    os.umask(0o077)
    offline = Path(os.environ.get("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase")) / "offline"
    root = offline / "tushare_minutes"
    control = BASE / ".runtime/relay_control"
    with (control / "minutes.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 75
        report = dict(started=now(), state="planning", outcomes={})

        def checkpoint():
            report["at"] = now()
            save_json(control / "minutes.json", report)

        try:
            clock = datetime.now(CST)
            cutoff = clock.date() - timedelta(days=int((clock.hour, clock.minute) < (21, 30)))
            with closing(catalog(root)) as db, closing(
                Client(
                    credentials(control.parent / "relay.url"),
                    credentials(control.parent / "relay.token"),
                    control,
                    auction=True,
                    rpm=100,
                    daily_cap=100000,
                )
            ) as calendar:
                dates = sessions(control, cutoff, calendar)
                report["recent"] = (control / "recent_market").exists()
                if report["recent"]:
                    dates = [day for day in dates if day >= CUT]
                else:
                    report["migrated"] = migrate(db, root, control, dates)
                confirmed_ends = {}
                named_etfs = set()
                symbols = universe(offline, confirmed_ends=confirmed_ends, named_etfs=named_etfs)
                if db.execute("SELECT max(end) FROM plan").fetchone()[0] != dates[-1]:
                    plan(db, dates, symbols, recent=report["recent"])
                report.update(state="running", latest=dates[-1])
                report["state"] = worker(root, control, db, dates, report, checkpoint, confirmed_ends, named_etfs)
        except RelayError as e:
            report["state"] = e.kind
        except Exception as e:
            report["state"] = type(e).__name__
            if isinstance(e, sqlite3.DatabaseError):
                report["database_error"] = database_diagnostic(e)
        checkpoint()
        print(json.dumps(report), flush=True)
        return 0 if report["state"] in ("idle", "deferred") else 2


if __name__ == "__main__":
    raise SystemExit(main())

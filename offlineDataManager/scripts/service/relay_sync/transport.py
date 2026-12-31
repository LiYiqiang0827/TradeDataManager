"""Tushare relay. Share one local state_dir and limit settings across workers."""

from __future__ import annotations

import math
import re
import sqlite3
from contextlib import closing, contextmanager, nullcontext
from email.utils import parsedate_to_datetime
from pathlib import Path
from threading import Lock
from time import sleep, time
from urllib.parse import urlsplit

import requests

from coreClient.direct_download import DirectRouteError, DirectSession


# Keep old partitions readable. Weekly/monthly price bars are built from
# daily OHLCV in TDM. Inventory reports and macro series are independent.
LOCAL_BARS = frozenset({
    "weekly", "monthly", "stk_week_month_adj", "stk_weekly_monthly",
    "index_weekly", "index_monthly", "fut_weekly_monthly",
})


class RelayError(RuntimeError):
    """Safe to log. Never include exception text, server messages or input data."""

    def __init__(self, kind: str):
        self.kind = kind
        super().__init__(kind)


def _midnight(now):
    # China Standard Time, independent of the worker's system timezone.
    return (now + 28800) // 86400 * 86400 - 28800


def _retry_after(header):
    try:
        delay = int(header) if header.isdigit() else parsedate_to_datetime(header).timestamp() - time()
        return min(86400, max(60, delay))
    except (ValueError, TypeError, OverflowError, OSError):
        return 60


def _decode(response):
    status = response.status_code
    if status in (401, 403):
        raise RelayError("permission")
    if status == 429:
        raise RelayError("rate")
    if status == 408 or status >= 500:
        raise RelayError("transient")
    if status != 200:
        raise RelayError("invalid" if 400 <= status < 500 else "protocol")

    try:
        body = response.json()
    except (ValueError, RecursionError):
        body = None
    if not isinstance(body, dict) or type(body.get("code")) not in (str, int):
        raise RelayError("protocol")
    code = str(body["code"])
    if not re.fullmatch(r"-?\d+", code):
        raise RelayError("protocol")
    if code != "0":
        msg = str(body.get("msg", "")).lower()
        if code in ("401", "403"):
            raise RelayError("permission")
        if re.search("每天最多|每日最多|日上限|daily limit", msg):
            raise RelayError("budget")
        if code == "429" or re.search("每分钟|每小时|限流|频率|频繁|rate limit|too many requests", msg):
            raise RelayError("rate")
        if re.search("权限|无权|积分不足|token无效|token不对|invalid token|permission|forbidden", msg):
            raise RelayError("permission")
        if code in ("500", "502", "503", "504"):
            raise RelayError("transient")
        # In particular, business code 200 means unsupported request.
        raise RelayError("invalid")

    data = body.get("data")
    if not isinstance(data, dict):
        raise RelayError("protocol")
    columns, items, more = data.get("fields"), data.get("items"), data.get("has_more")
    if (
        not isinstance(columns, list)
        or not all(isinstance(c, str) and c.strip() for c in columns)
        or len(set(columns)) != len(columns)
        or not isinstance(items, list)
        or (items and not columns)
        or any(not isinstance(row, list) or len(row) != len(columns) for row in items)
        or (more is not None and not isinstance(more, bool))
    ):
        raise RelayError("protocol")
    return columns, items, more


MINUTE_CAP = 240_000  # rolling 24h, including retries
MINUTE_RPM = 180
MINUTE_APIS = {"stk_mins": 180, "etf_mins": 60}
SUPPLEMENT_CAP = 12_000
SUPPLEMENT_RPM = 12
# The fast worker remains inside the shared post-throttle ceiling. Include
# retries in the full Beijing day budget while respecting remote daily gates.
HISTORY_RPM = 120
HISTORY_CAP = HISTORY_RPM * 1440
HISTORY_GATE_WAIT = 60  # keep parallel cursors only for short shared cooldowns
AUCTION_CAP = 100_000
TICK_API = "stk_auction_tick"
TICK_MAX = 60
AUCTION_RPM = TICK_MAX + 4 * 10
AUCTION_APIS = frozenset(
    {"stk_auction", "stk_auction_o", "stk_auction_c", "etf_auction", "stk_auction_tick", "trade_cal"}
)


class Client:
    def __init__(
        self,
        url: str,
        token: str,
        state_dir: Path,
        *,
        rpm=30,
        daily_cap=3000,
        timeout=25,
        auction=False,
        minutes=False,
        supplement=False,
        fast_history=False,
    ):
        try:
            parts = urlsplit(url)
            valid = (
                parts.scheme in ("http", "https")
                and parts.hostname
                and parts.username is None
                and not parts.query
                and not parts.fragment
                and parts.port != 0
            )
        except (ValueError, TypeError, AttributeError):
            valid = False
        if (
            not valid
            or not isinstance(token, str)
            or not token.strip()
            or any(type(x) is not int or x <= 0 for x in (rpm, daily_cap))
            or type(timeout) not in (float, int)
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise RelayError("invalid")
        if fast_history and not supplement:
            raise RelayError("invalid")
        self.fast_history = fast_history
        self.track_pages = fast_history
        self._dispatch = Lock() if fast_history else None
        if sum(map(bool, (auction, minutes, supplement))) > 1:
            raise RelayError("invalid")
        self.before_reserve = None
        self.history_dispatch = None
        self._pool = "minute" if minutes else "auction" if auction else "regular"
        if minutes:
            rpm, daily_cap = min(rpm, MINUTE_RPM), min(daily_cap, MINUTE_CAP)
        if supplement:
            self._pool = "supplement"
            maximum, budget = ((HISTORY_RPM, HISTORY_CAP) if fast_history
                               else (SUPPLEMENT_RPM, SUPPLEMENT_CAP))
            rpm, daily_cap = min(rpm, maximum), min(daily_cap, budget)
        self._url, self._token = url, token
        self._rpm, self._cap, self._timeout = rpm, daily_cap, timeout
        self._session = DirectSession()
        self._db = Path(state_dir) / "relay_quota.sqlite3"
        with self._transaction() as db:
            db.execute("CREATE TABLE IF NOT EXISTS calls (at REAL, api TEXT)")
            if "pool" not in {r[1] for r in db.execute("PRAGMA table_info(calls)")}:
                db.execute("ALTER TABLE calls ADD COLUMN pool TEXT NOT NULL DEFAULT 'regular'")
            db.execute("CREATE INDEX IF NOT EXISTS calls_pool ON calls(pool,at)")
            db.execute("CREATE INDEX IF NOT EXISTS calls_at ON calls(at)")
            db.execute("CREATE INDEX IF NOT EXISTS calls_api ON calls(api, at)")
            db.execute(
                """CREATE TABLE IF NOT EXISTS gates (
                scope TEXT, kind TEXT, until REAL, failures INTEGER, PRIMARY KEY(scope, kind))"""
            )

            if auction or minutes or fast_history:
                db.execute(
                    """CREATE TABLE IF NOT EXISTS auction_pace (
                    api TEXT PRIMARY KEY, rpm INTEGER NOT NULL, successes INTEGER NOT NULL,
                    raise_after REAL NOT NULL, last_error TEXT, error_at REAL)"""
                )

            if fast_history:
                db.execute("""CREATE TABLE IF NOT EXISTS history_pages (
                    at REAL, api TEXT, lim INTEGER, off INTEGER, n INTEGER, more INTEGER)""")
                db.execute("CREATE INDEX IF NOT EXISTS history_pages_at ON history_pages(at)")
                db.execute("DELETE FROM history_pages WHERE at < ?", (time() - 86400,))

            if minutes:
                db.execute(
                    """CREATE TABLE IF NOT EXISTS minute_transient (
                    api TEXT, reason TEXT, last_at REAL NOT NULL, failures INTEGER NOT NULL,
                    PRIMARY KEY(api, reason))"""
                )

    def history_worker(self):
        """Each thread owns a separate HTTP session, sharing the same quota DB."""
        if not self.fast_history:
            raise RelayError("invalid")
        worker = Client(self._url, self._token, self._db.parent, supplement=True, fast_history=True,
                        rpm=self._rpm, daily_cap=self._cap, timeout=self._timeout)
        # Queue only the reservation step. Avoid a dozen threads racing to
        # lock the same quota database on each tick. HTTP stays concurrent.
        worker._dispatch = self._dispatch
        worker.history_dispatch = self.history_dispatch
        worker.track_pages = self.track_pages
        return worker

    def close(self):
        self._session.close()

    @contextmanager
    def _transaction(self):
        try:
            self._db.parent.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(self._db, timeout=10)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                yield db
            return
        except (sqlite3.Error, OSError):
            pass
        raise RelayError("state")

    def _pace(self, db, name, requested, now):
        # Spacing is shared across processes for each backfill API.
        start = 60 if name in MINUTE_APIS or self.fast_history else (30 if name == TICK_API else 10)
        db.execute(
            "INSERT OR IGNORE INTO auction_pace VALUES(?,?,0,?,NULL,NULL)", (name, start, now + 30)
        )
        ceiling = db.execute("SELECT rpm FROM auction_pace WHERE api=?", (name,)).fetchone()[0]
        rpm = min(requested, ceiling)
        previous = db.execute("SELECT max(at) FROM calls WHERE api=?", (name,)).fetchone()[0]
        # Even a short burst can be rejected below the rolling ceiling.
        interval = 60 / rpm
        delay = 0 if previous is None else max(0, previous + interval - now)
        return rpm, delay

    def _feedback(self, db, name, kind, now, retry_after):
        row = db.execute(
            "SELECT rpm,successes,raise_after FROM auction_pace WHERE api=?", (name,)
        ).fetchone()
        if not row:
            return
        rpm, successes, after = row
        maximum = (HISTORY_RPM if self.fast_history else
                   MINUTE_APIS.get(name, TICK_MAX if name == TICK_API else 10))
        if kind in ("rate", "transient"):
            # Count a burst of failures from in-flight requests as one slowdown.
            # All responses still update the shared server gates in _record.
            if self.fast_history and db.execute(
                "SELECT 1 FROM auction_pace WHERE api=? AND error_at>? AND last_error=?",
                (name, now - 30, kind),
            ).fetchone():
                return
            # Keep the slower rate across process restarts and midnight.
            cooldown = max(1800, _retry_after(retry_after) + 300) if kind == "rate" else 300
            db.execute(
                """UPDATE auction_pace SET rpm=?, successes=0, raise_after=max(raise_after,?),
                       last_error=?,error_at=? WHERE api=?""",
                (max(1, rpm // 2), now + cooldown, kind, now, name),
            )
        elif kind:
            db.execute("UPDATE auction_pace SET successes=0 WHERE api=?", (name,))
        elif rpm < maximum:
            successes += 1
            if now >= after and successes >= 12:
                rpm = min(maximum, rpm + min(30 if name in MINUTE_APIS or self.fast_history else 15, max(1, rpm // 2)))
                successes, after = 0, now + 30
            db.execute(
                "UPDATE auction_pace SET rpm=?,successes=?,raise_after=? WHERE api=?",
                (rpm, successes, after, name),
            )

    @contextmanager
    def _reservation(self):
        # Release the shared turn before HTTP or a per-API cooldown.
        with self.history_dispatch.turn() if self.history_dispatch else nullcontext():
            if self.before_reserve is not None:
                self.before_reserve()
            with self._transaction() as db:
                yield db

    def _reserve(self, name, rpm):
        # Commit each attempt before I/O. Never hold the lock during sleep or HTTP.
        parallel = self.fast_history and self.history_dispatch is not None
        gate_deadline = None
        while True:
            with self._reservation() as db:
                now = time()
                start = now - 86400 if self._pool == "minute" else _midnight(now)
                db.execute("DELETE FROM calls WHERE at < ?", (now - 86400,))
                if (
                    db.execute(
                        "SELECT COUNT(*) FROM calls WHERE pool=? AND at >= ?", (self._pool, start)
                    ).fetchone()[0]
                    >= self._cap
                ):
                    raise RelayError("budget")
                wait = 0
                for scope, kind, until, failures in db.execute(
                    "SELECT scope, kind, until, failures FROM gates WHERE scope IN ('', ?) AND until > ?",
                    (name, now),
                ):
                    if kind != "transient" or failures >= 3:
                        # No call is charged or sent until the ledger is clear.
                        # Repeated extensions and long Retry-After values still
                        # yield to the scheduler, as do daily or permission gates.
                        if not parallel or scope or kind not in {"rate", "transient"}:
                            raise RelayError(kind)
                        if gate_deadline is None:
                            gate_deadline = now + HISTORY_GATE_WAIT
                        if until > gate_deadline:
                            raise RelayError(kind)
                    wait = max(wait, until - now)
                effective = rpm
                if self._pool in ("auction", "minute") or self.fast_history:
                    effective, delay = self._pace(db, name, rpm, now)
                    wait = max(wait, delay)
                # Preserve the aggregate ceiling and existing daily/auction windows.
                shared = AUCTION_RPM + MINUTE_RPM
                last_gate = db.execute(
                    "SELECT until FROM gates WHERE scope='' AND kind='rate'"
                ).fetchone()
                if last_gate:
                    # A recent shared rejection takes priority over pool targets.
                    # Shared rejections recurred at 135 calls per rolling
                    # minute. Leave five slots of headroom until a full day
                    # without a new rejection, then raise by five per day.
                    periods = max(0, int((now - last_gate[0]) // 86400))
                    shared = min(shared, 130 + periods * 5)
                if self._pool == "auction" and name == TICK_API:
                    # A busy minute backfill gets first use of the shared
                    # window. Only pace background snapshots, never daily jobs.
                    recent, total = db.execute(
                        "SELECT max(CASE WHEN pool='minute' THEN at END),count(*) "
                        "FROM calls WHERE at>?", (now - 60,)
                    ).fetchone()
                    if recent is not None and recent > now - 10 and total >= shared - 20:
                        last_tick = db.execute(
                            "SELECT max(at) FROM calls WHERE api=?", (TICK_API,)
                        ).fetchone()[0]
                        if last_tick is not None:
                            wait = max(wait, last_tick + 5 - now)
                # Avoid a full-speed burst from all lanes at cooldown expiry.
                pool_rpm = self._rpm
                if self._pool in ("supplement", "minute") and (self._db.parent / "recent_market").exists():
                    # Leave room for both recent queues under the existing shared ceiling.
                    # Release the reservation when a queue has been idle for a minute.
                    active = {row[0] for row in db.execute(
                        "SELECT DISTINCT pool FROM calls WHERE at>? AND pool IN ('auction','minute')",
                        (now - 60,),
                    )}
                    # A tick worker waiting for its first slot has no ledger
                    # entry yet. Reserve room while it holds the real task lock.
                    if self._pool == "supplement":
                        from .monitor import is_running
                        if "auction" not in active and is_running(self._db.parent, "auction_ticks.lock"):
                            active.add("auction")
                        # A short minute pass can leave a full minute of old
                        # calls in the ledger. Release only its reservation on
                        # exit. All calls still count against the shared window.
                        minute_lock = self._db.parent / "minutes.lock"
                        if minute_lock.is_file():
                            if is_running(self._db.parent, minute_lock.name):
                                active.add("minute")
                            else:
                                active.discard("minute")
                    if self._pool == "supplement" and active:
                        pool_rpm = min(pool_rpm, 30 if len(active) == 2 else 60)
                    elif self._pool == "minute" and "auction" in active:
                        pool_rpm = min(pool_rpm, 45)
                if parallel and last_gate and 0 <= now - last_gate[0] < 60:
                    pool_rpm = min(pool_rpm, 90)
                ceilings = [
                    ("1", (), shared),
                    ("pool=?", (self._pool,), pool_rpm),
                    ("api=?", (name,), effective),
                ]
                if self._pool != "minute":
                    combined = AUCTION_RPM if self._pool == "supplement" else min(AUCTION_RPM, self._rpm)
                    if self.fast_history:
                        combined = min(shared, HISTORY_RPM)
                    ceilings.append(("pool!='minute'", (), combined))
                if self._pool == "supplement":
                    last = db.execute("SELECT max(at) FROM calls WHERE pool='supplement'").fetchone()[0]
                    if last is not None:
                        interval = 60 / pool_rpm
                        wait = max(wait, last + interval - now)
                for clause, params, limit in ceilings:
                    sql = "SELECT at FROM calls WHERE at > ? AND " + clause
                    args = [now - 60, *params]
                    row = db.execute(
                        sql + " ORDER BY at DESC LIMIT 1 OFFSET ?", (*args, limit - 1)
                    ).fetchone()
                    if row:
                        wait = max(wait, row[0] + 60 - now)
                if wait <= 0:
                    db.execute("INSERT INTO calls(at,api,pool) VALUES (?,?,?)", (now, name, self._pool))
                    if self.history_dispatch:
                        self.history_dispatch.reserved(pool_rpm)
                    return
            if self.history_dispatch:
                # Wait outside the FIFO for a slow feed's own deadline. Keep
                # checking for daily ownership or cancellation once a second.
                while (remaining := now + wait - time()) > 1:
                    sleep(1)
                    if self.before_reserve is not None:
                        self.before_reserve()
            sleep(min(max(0, wait - (time() - now)), 1) if self.fast_history else wait)

    def _record(self, name, kind, retry_after, *, reason=None, page=None):
        with self._transaction() as db:
            now = time()
            if page is not None:
                db.execute("INSERT INTO history_pages(at,api,lim,off,n,more) VALUES(?,?,?,?,?,?)",
                           (now, name, *page))
            if self._pool in ("auction", "minute") or self.fast_history:
                self._feedback(db, name, kind, now, retry_after)
            scope, failures = "", 0
            if kind == "transient":
                # Only fixed categories. Never persist request data or exception text.
                if self._pool == "minute" and reason is not None:
                    db.execute(
                        """INSERT INTO minute_transient VALUES (?,?,?,1)
                        ON CONFLICT(api,reason) DO UPDATE SET
                        last_at=excluded.last_at, failures=minute_transient.failures+1""",
                        (name, reason, now),
                    )
                row = db.execute(
                    """SELECT failures, until FROM gates
                    WHERE scope = '' AND kind = 'transient'"""
                ).fetchone()
                if row and row[1] > now - 60 and (row[0] < 3 or row[1] > now):
                    failures = row[0]
                failures += 1
                delay = 60 if failures >= 3 else failures
            elif kind == "rate":
                delay = _retry_after(retry_after)
            elif kind == "budget":
                delay = 86400 if self._pool == "minute" else _midnight(now) + 86400 - now
            elif kind == "permission":
                scope, delay = name, 3600
            else:
                db.execute("DELETE FROM gates WHERE kind='transient' AND failures < 3")
                return
            db.execute(
                """INSERT INTO gates VALUES (?, ?, ?, ?)
                ON CONFLICT(scope, kind) DO UPDATE SET
                until = MAX(until, excluded.until), failures = excluded.failures""",
                (scope, kind, now + delay, failures),
            )

    def fetch(
        self, name: str, params: dict, *, rpm=10, fields=""
    ) -> tuple[list[str], list[list], bool | None]:
        if (
            not isinstance(name, str)
            or (self._pool == "auction" and name not in AUCTION_APIS)
            or (self._pool == "minute" and name not in MINUTE_APIS)
            or (self._pool == "supplement" and (name in MINUTE_APIS or name in AUCTION_APIS))
            or not re.fullmatch(r"[a-zA-Z0-9_]+", name)
            or type(rpm) is not int
            or rpm <= 0
            or not isinstance(params, dict)
            or not isinstance(fields, str)
        ):
            raise RelayError("invalid")
        if name in LOCAL_BARS:
            raise RelayError("local_aggregation")
        # Ten was the local default for generic relay requests. Retain explicit
        # lower endpoint limits, and never change the regular or live pools.
        if self.fast_history and rpm == 10:
            rpm = self._rpm
        payload = dict(api_name=name, params=params, fields=fields, token=self._token)
        for attempt in range(3):
            if self._dispatch is None:
                self._reserve(name, rpm)
            else:
                with self._dispatch:
                    self._reserve(name, rpm)
            retry_after = ""
            timed_out = False
            reason = None
            try:
                response = self._session.post(
                    self._url, json=payload, timeout=self._timeout, allow_redirects=False
                )
                retry_after = getattr(response, "headers", {}).get("Retry-After", "")
                result = _decode(response)
            except DirectRouteError:
                # Retain the cursor without recording an empty API response.
                raise RelayError("deferred") from None
            except requests.Timeout as exc:
                kind, timed_out = "transient", True
                reason = ("connect_timeout" if isinstance(exc, requests.ConnectTimeout)
                          else "read_timeout" if isinstance(exc, requests.ReadTimeout)
                          else "timeout")
            except (requests.exceptions.InvalidJSONError, ValueError, TypeError, OverflowError):
                kind = "invalid"
            except requests.RequestException as exc:
                kind = "transient"
                reason = "connection" if isinstance(exc, requests.ConnectionError) else "transport"
            except RelayError as exc:
                kind = exc.kind
                if kind == "transient":
                    status = response.status_code
                    reason = ("relay" if status == 200 else "http_408" if status == 408
                              else "http_5xx")
            else:
                page = None
                if self.track_pages and type(params.get("limit")) is int and params["limit"] > 0:
                    page = (params["limit"], params.get("offset", 0), len(result[1]), result[2])
                self._record(name, None, "", page=page)
                return result
            self._record(name, kind, retry_after, reason=reason)
            # A failed page can resume at the same offset once. Every retry
            # must acquire a fresh reservation, including the shared gate.
            if (self.fast_history and self.history_dispatch is not None
                    and kind in {"rate", "transient"} and attempt == 0):
                continue
            # Raise outside except blocks to avoid retaining a request exception as context.
            # A single broken connection should not idle all minute workers
            # until the next launchd cycle. Re-enter _reserve on every retry.
            if self._pool == "minute" and kind == "transient" and attempt == 0:
                continue
            if not timed_out or attempt == 2:
                raise RelayError(kind)

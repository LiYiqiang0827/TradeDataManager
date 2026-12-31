"""Per-symbol auction snapshots. Keep raw responses and verify the last match."""

from collections import Counter
from datetime import datetime, timedelta
from functools import lru_cache
import hashlib, json, math, zlib
from .plan import dated_jobs
from .archive import payload
from .store import CST, Job, check, encode, fetch_partition, validate_fields
from .transport import RelayError
from .auction import STOP, TICK, FIRST

SAMPLES = ("000001.SZ", "600000.SH", "600519.SH")


def unpack(digest, payload):
    raw = zlib.decompress(payload)
    if hashlib.sha256(raw).hexdigest() != digest:
        raise RelayError("corrupt")
    return json.loads(raw)


@lru_cache(8)
def reference(store, source, digest):
    fields, rows = unpack(digest, payload(store.db, source, digest))
    code = fields.index("ts_code")
    price = fields.index("price" if source == "stk_auction" else "open")
    volume = fields.index("vol") if source == "stk_auction" else None
    amount = fields.index("amount")
    return {r[code]: (r[price], r[volume] if volume is not None else None, r[amount]) for r in rows}


def source_partition(store, day):
    source = "stk_auction"
    part = store.published(Job(source, day, {}))
    if not part and day < FIRST["stk_auction"]:
        source = "stk_auction_o"
        part = store.published(Job(source, day, {}))
    return source, part


def universe(store, day):
    source, part = source_partition(store, day)
    return reference(store, source, part[1]) if part else {}


@lru_cache(8)
def opening_rows(store, digest):
    fields, rows = unpack(digest, payload(store.db, "stk_auction_o", digest))
    required = {"ts_code", "trade_date", "open", "high", "low", "close", "vwap", "vol", "amount"}
    if not required <= set(fields) or len(set(fields)) != len(fields):
        return {}
    by_code = {r[fields.index("ts_code")]: dict(zip(fields, r)) for r in rows}
    return by_code if len(by_code) == len(rows) else {}


def matches_opening_price(store, job, target, price):
    # Some summaries report cash / shares to four or five decimals. Require the
    # independent opening bar to confirm the exact tick price and totals.
    average, shares, cash = target
    if not shares or not cash or not price:
        return False
    if average != round(cash / shares, 5):
        # For four-decimal averages also require the independently observed
        # price times the exact share count to reproduce the rounded cash.
        if average != round(cash / shares, 4) or cash != round(price * shares):
            return False
    part = store.published(Job("stk_auction_o", job.day, {}))
    if not part:
        return False
    bar = opening_rows(store, part[1]).get(job.variant)
    return bool(bar and bar["trade_date"] == job.day and bar["vol"] == shares
                and bar["amount"] == cash and all(bar[k] == price for k in
                                                  ("open", "high", "low", "close", "vwap")))


def publish_ticks(store, job, fields, rows, pages, *, replay=False):
    col = {name: i for i, name in enumerate(fields)}

    def isolate(reason):
        return store.isolate(job, fields, rows, pages, reason)

    series = {}
    repeats = Counter()
    if "repeat_count" in col:
        return isolate("schema")
    for row in rows:
        stamp = row[col["trade_time"]]
        if stamp in series and row != series[stamp]:
            return isolate("conflict")
        series[stamp] = row
        repeats[stamp] += 1
    times = sorted(series)
    if times[0][11:] > "09:16:00" or not "09:24:50" <= times[-1][11:] <= "09:30:00":
        return isolate("duplicate" if not replay and len(series) < len(rows) else "session")
    for stamp, row in series.items():
        try:
            t = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S").replace(tzinfo=CST)
            if t.strftime("%Y%m%d") != job.day or int(row[col["ts_ms"]]) // 1000 != int(t.timestamp()):
                return isolate("clock")
            if any(
                not math.isfinite(float(row[col[k]])) or float(row[col[k]]) < 0
                for k in ("price", "volume", "amount")
            ):
                return isolate("value")
        except (TypeError, ValueError, OverflowError):
            return isolate("value")
    target = universe(store, job.day).get(job.variant)
    if not target:
        return isolate("reference")
    last = series[times[-1]]
    # The snapshots use whole lots and rounded yuan. Only tolerate an odd lot
    # when both price and the independently reported cash amount agree.
    if target[0] != last[col["price"]] and not matches_opening_price(
            store, job, target, last[col["price"]]):
        return isolate("terminal_price")
    if target[1] is not None:
        difference = abs(target[1] - float(last[col["volume"]]) * 100)
        if difference and (
            difference >= 100 or target[2] is None or abs(target[2] - float(last[col["amount"]])) > 50
        ):
            return isolate("terminal_volume")
    if not replay:
        store.record(job, "raw_tick", len(rows), pages, encode([fields, rows]).encode())
    return store.save(job, fields + ["repeat_count"], [series[t] + [repeats[t]] for t in times], pages)


def restore(store, since=""):
    # Reuse original responses after a crash, a missing reference or a former duplicate quarantine.
    events = store.db.execute(
        """SELECT e.day,e.variant,e.params,e.pages,e.digest,e.state FROM events e JOIN (
        SELECT max(id) id FROM events WHERE api=? AND day>=? AND variant NOT LIKE 'manual-%'
        GROUP BY day,variant) last USING(id)
        WHERE e.state IN ('quarantine_duplicate','quarantine_reference','quarantine_terminal','raw_tick','quarantine_terminal_price')
        ORDER BY e.day DESC LIMIT 200""",
        (TICK, since),
    ).fetchall()
    restored = 0
    for day, code, params, pages, digest, state in events:
        job = next(dated_jobs(TICK, datetime.strptime(day, "%Y%m%d").date(), [code]))
        if job.params != json.loads(params) or code not in universe(store, day):
            continue
        fields, rows = unpack(digest, payload(store.db, TICK, digest))
        validate_fields(job, fields)
        idx = {k: i for i, k in enumerate(fields)}
        for row in rows:
            check(job, idx, row)
        # A repeated snapshot cannot acquire missing timestamps on replay.
        # Keep the original evidence and do not consume another retry.
        if state == "quarantine_duplicate" and rows and all(row == rows[0] for row in rows):
            continue
        if state == "quarantine_terminal_price":
            last = max(rows, key=lambda r: r[idx["trade_time"]])
            if not matches_opening_price(store, job, universe(store, day)[code], last[idx["price"]]):
                continue
        if publish_ticks(store, job, fields, rows, pages, replay=True) == "ok":
            restored += 1
    return restored


def pending(store, days, probes, clock, *, recent_only=False):
    boundary = store.db.execute(
        "SELECT value FROM settings WHERE name='auction_history_end'"
    ).fetchone()
    for day in days:
        source, part = source_partition(store, day)
        if not part:
            continue
        # Memoize a completed pass, not a claim of full coverage. A new day,
        # changed reference or promotion from probe to full scan invalidates it.
        key = "auction_pass_" + day
        signature = encode([source, part[1], probes])
        if store.db.execute(
            "SELECT 1 FROM settings WHERE name=? AND value=?", (key, signature)
        ).fetchone():
            continue
        codes = reference(store, source, part[1])
        if not codes:
            continue
        seen = {
            c: (s, t, n)
            for c, s, t, n in store.db.execute(
                """SELECT variant,state,checked_at,attempts FROM events JOIN
          (SELECT max(id) id,count(*) attempts FROM events WHERE api=? AND day=? AND state!='raw_tick' GROUP BY variant)
          USING(id)""",
                (TICK, day),
            )
        }
        done = {
            r[0]
            for r in store.db.execute("SELECT variant FROM heads WHERE api=? AND day=?", (TICK, day))
        }
        # A rejected date can otherwise consume the five-failure allowance
        # on every launch. Keep each failed code pending and try the next day.
        if len(seen) >= 5:
            recent = sorted(seen.values(), key=lambda item: item[1], reverse=True)[:5]
            cutoff = (clock - timedelta(minutes=30)).isoformat()
            if all(state == "invalid" and at > cutoff for state, at, _ in recent):
                continue
            if recent_only and not done and all(
                    state in ("quarantine_duplicate", "quarantine_session") and at > cutoff
                    for state, at, _ in recent):
                # A delayed feed can return just one timestamp per security.
                # Give other trading days a turn, then probe fresh codes again.
                continue
        order = list(dict.fromkeys([c for c in SAMPLES if c in codes] + sorted(codes)))
        # Probe up to three actively traded names before bulk fetching an unconfirmed day.
        if probes:
            order = [c for c in order if codes[c][0] and codes[c][1] != 0][:3]
        # Within the same source day, visit unattempted codes before retries.
        # Preserve probe membership and the source's order within both groups.
        order.sort(key=lambda code: code in seen)
        settled = True
        incomplete = 0
        for code in order:
            if code in done:
                continue
            if code in seen:
                state, at, attempts = seen[code]
                if attempts >= 3 or (state == "no_event" and boundary and day <= boundary[0]):
                    continue
                if at > (clock - timedelta(hours=12)).isoformat():
                    settled = False
                    continue
            job = next(dated_jobs(TICK, datetime.strptime(day, "%Y%m%d").date(), [code]))
            job.optional = True
            yield job
            if not store.published(job):
                settled = False
                if recent_only and not done:
                    state = store.db.execute(
                        "SELECT state FROM events WHERE api=? AND day=? AND variant=? ORDER BY id DESC LIMIT 1",
                        job.id,
                    ).fetchone()
                    incomplete = incomplete + 1 if state and state[0] in (
                        "quarantine_duplicate", "quarantine_session") else 0
                    if incomplete >= 5:
                        break
            elif probes:
                break
            else:
                done.add(code)
        else:
            if settled:
                with store.db:
                    store.db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (key, signature))


def schedule(store, dates, clock, coverage, *, recent_only=False):
    sources = {
        d: n
        for d, n, api in store.db.execute(
            """SELECT h.day,e.n,h.api FROM heads h JOIN events e ON e.id=h.event_id
        WHERE h.variant='' AND h.api IN ('stk_auction','stk_auction_o') ORDER BY h.api DESC"""
        )
        if api == "stk_auction" or d < FIRST["stk_auction"]
    }
    confirmed = Counter(
        dict(
            store.db.execute(
                """SELECT day,count(*) FROM heads WHERE api=? AND variant NOT LIKE 'manual-%' GROUP BY day""",
                (TICK,),
            )
        )
    )
    active = [d for d in reversed(dates) if d in sources]
    recent = active[:1]
    backlog = [d for d in active[1:] if confirmed[d] and confirmed[d] < sources[d]]
    unknown = [d for d in active[1:] if not confirmed[d]]
    coverage.update(
        calendar_days=len(dates),
        reference_days=len(active),
        confirmed_days=sum(bool(confirmed[d]) for d in active),
        published=sum(confirmed[d] for d in active),
        latest_day=next(iter(recent), None),
        latest_expected=sum(sources[d] for d in recent),
        latest_published=sum(confirmed[d] for d in recent),
    )
    # On a fully attempted date the remaining requests often consist only
    # of quarantined snapshots. Keep those dates on a separate retry lane
    # so they cannot repeatedly trip the five-failure stop ahead of history.
    attempted = dict(store.db.execute(
        """SELECT day,count(DISTINCT variant) FROM events
           WHERE api=? AND state!='raw_tick' AND variant NOT LIKE 'manual-%'
           AND variant NOT LIKE 'extra-%' GROUP BY day""", (TICK,)
    ))
    revisits = [d for d in recent + backlog if attempted.get(d, 0) >= sources[d]]
    retry_days = set(revisits)
    live = pending(store, [d for d in recent if d not in retry_days], False, clock)
    history = pending(store, [d for d in backlog if d not in retry_days], False, clock)
    probe = pending(store, unknown, True, clock)
    retry = pending(store, revisits, False, clock)
    if recent_only:
        # Finish each day's unattempted securities before moving backwards.
        # Revisit isolated snapshots separately so they cannot stall the queue.
        yield from pending(store, [d for d in active if d not in retry_days], False, clock, recent_only=True)
        yield from retry
        return
    # Retain the priority for fresh daily data. When only history and
    # retries remain, spend at most one slot in five on retry dates.
    lanes = [live, live, history, live, live, live, probe, live, live, live]
    if revisits:
        lanes.extend([history, history, history, retry])
    while lanes:
        for lane in lanes.copy():
            job = next(lane, None)
            if job:
                yield job
            else:
                lanes = [x for x in lanes if x is not lane]


def run_ticks(store, dates, client, meta, report, checkpoint):
    report["restored"] = restore(store, dates[0] if dates and report.get("recent") else "")
    coverage = report["coverage"] = {}
    failures = 0
    for job in schedule(store, dates, datetime.now(CST), coverage,
                        recent_only=report.get("recent", False)):
        if "last" not in report:
            checkpoint()
        try:
            state = fetch_partition(store, client, job, meta[TICK])
        except RelayError as exc:
            if exc.kind in STOP:
                raise
            state = store.record(job, exc.kind)
        if state == "ok":
            coverage["published"] += 1
            if job.day == coverage["latest_day"]:
                coverage["latest_published"] += 1
            if (
                store.db.execute(
                    "SELECT count(*) FROM heads WHERE api=? AND day=?", (TICK, job.day)
                ).fetchone()[0]
                == 1
            ):
                coverage["confirmed_days"] += 1
        report["last"] = [job.day, job.variant, state]
        report["outcomes"][state] += 1
        checkpoint()
        # A complete per-security response can contain conflicting snapshots.
        # Keep it isolated, but let the recent queue reach the next security
        # without waiting for a new launch after each five such responses.
        if report.get("recent") and state in ("quarantine_conflict", "quarantine_terminal_price",
                                              "quarantine_duplicate"):
            continue
        failures = 0 if state in ("ok", "no_event") else failures + 1
        if failures >= 5:
            return "gaps"
    return "idle"

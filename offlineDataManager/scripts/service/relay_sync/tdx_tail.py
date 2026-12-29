"""Reconcile large TDX membership snapshots at the relay offset ceiling."""
from collections import Counter
from datetime import date

from .store import read
from .transport import RelayError


def complete(store, client, job, fields, prefix, rpm):
    """Verify a shifted page, then check the remaining boards by code twice."""
    if (fields != ["ts_code", "trade_date", "con_code", "con_name"]
            or job.params != {"trade_date": job.day} or not 100000 < len(prefix) <= 103000):
        raise RelayError("board_scope")
    calls = 0

    def fetch(codes=()):
        nonlocal calls
        params = dict(trade_date=job.day, offset=0 if codes else 100000, limit=3000)
        if codes:
            params["ts_code"] = ",".join(codes)
        cols, rows, more = client.fetch(job.name, params, rpm=rpm)
        calls += 1
        if len(rows) > 3000 or (rows and cols != fields):
            raise RelayError("schema")
        if any(len(r) != 4 or r[1] != job.day or not r[0] or not r[2]
               or (codes and r[0] not in codes) for r in rows):
            raise RelayError("board_scope")
        return rows, more

    def validate(rows):
        if any(not r[0] or not r[2] or r[1] != job.day for r in rows):
            raise RelayError("board_scope")
        if len({(r[0], r[2]) for r in rows}) != len(rows):
            raise RelayError("duplicate_member")

    page, more = fetch()
    if prefix[100000:] != page[:len(prefix)-100000]:
        raise RelayError("page_overlap")
    rows = prefix[:100000] + page
    validate(rows)
    if len(page) < 3000 and more is False:
        return rows, calls

    # Directory counts are authoritative for listed boards. Daily bars and
    # the adjacent snapshot only supply additional codes to query for this day.
    near = []
    for op, order in (("<", "DESC"), (">", "ASC")):
        near.extend(d for d, in store.db.execute(
            f"SELECT day FROM heads WHERE api='tdx_member' AND variant='' AND day {op} ? "
            f"ORDER BY day {order} LIMIT 1", (job.day,)))
    def distance(d):
        return abs((date.fromisoformat(job.day) - date.fromisoformat(d)).days)
    anchor = min(near, key=distance, default=None)
    if not anchor or distance(anchor) > 31:
        raise RelayError("dependency")
    try:
        directory = read("tdx_index", job.day, root=store.root)
        daily = read("tdx_daily", job.day, root=store.root)
        adjacent = read("tdx_member", anchor, root=store.root)
    except KeyError:
        raise RelayError("dependency") from None
    counts = dict(zip(directory.ts_code, directory.idx_count))
    if (not counts or len(counts) != len(directory) or daily.empty or adjacent.empty
            or any(not k or not (n > 0) for k, n in counts.items())):
        raise RelayError("board_scope")
    actual = Counter(r[0] for r in rows)
    needed = (set(daily.ts_code) | set(adjacent.ts_code)) - set(actual)
    needed.update(k for k in counts if counts[k] != actual[k])
    needed.add(rows[-1][0])
    if len(needed) > 60:
        raise RelayError("truncated")

    def group(codes):
        data, hint = fetch(codes)
        if hint is False and len(data) < 3000:
            return data
        if len(codes) == 1:
            raise RelayError("truncated")
        mid = len(codes) // 2
        return group(codes[:mid]) + group(codes[mid:])

    tail = [row for k in sorted(needed) for row in group([k])]
    if Counter(map(tuple, tail)) != Counter(map(tuple, group(sorted(needed)))):
        raise RelayError("review_changed")
    if not {tuple(r) for r in rows if r[0] in needed}.issubset(map(tuple, tail)):
        raise RelayError("review_conflict")
    result = [r for r in rows if r[0] not in needed] + tail
    validate(result)
    actual = Counter(r[0] for r in result)
    if any(actual[k] != n for k, n in counts.items()):
        raise RelayError("member_count")
    return result, calls

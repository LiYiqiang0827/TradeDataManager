"""Verify the EQ code set separately from issuer identity and raw publication."""
from collections import Counter, defaultdict
from datetime import datetime

from .store import CST, Job, encode
from .transport import RelayError


def _pages(client, size, fields, **params):
    rows = []
    previous_more = False
    for page in range(1, 401):
        names, batch, more = client.fetch(
            "us_basic", dict(params, classify="EQ", limit=size, offset=len(rows)),
            fields=",".join(fields), rpm=10)
        if not batch:
            if not rows or more or previous_more:
                raise RelayError("truncated")
            break
        if list(names) != fields or len(batch) > size or any(len(r) != len(fields) for r in batch):
            raise RelayError("schema")
        rows.extend(batch)
        if len(rows) > 400000:
            raise RelayError("row_limit")
        previous_more = more
        # Probe even short pages for silent caps.
    else:
        raise RelayError("page_limit")
    return rows, page


def verified_codes(fields, rows, other):
    if not rows or Counter(map(encode, rows)) != Counter(map(encode, other)):
        raise RelayError("scope_changed")
    groups = defaultdict(list)
    for row in rows:
        r = dict(zip(fields, row, strict=True))
        code = r.get("ts_code")
        if (r.get("classify") != "EQ" or not isinstance(code, str) or not code.strip()
                or code.strip() != code or "," in code or len(code) > 120):
            raise RelayError("scope_ts_code")
        groups[code].append(r)
    result = []
    for code, items in sorted(groups.items()):
        # A missing date on any issuer leaves that boundary open.
        def bound(key, pick):
            values = [r.get(key) for r in items]
            if not all(values):
                return None
            for value in values:
                try:
                    canonical = datetime.strptime(value, "%Y%m%d").strftime("%Y%m%d")
                except (TypeError, ValueError):
                    raise RelayError("scope_date") from None
                if canonical != value:
                    raise RelayError("scope_date")
            return pick(values)
        lo, hi = bound("list_date", min), bound("delist_date", max)
        if lo and hi and lo > hi:
            raise RelayError("scope_date")
        result.append([code, "EQ", lo, hi, len(items)])
    return result


def review(store, client):
    """On-demand only. Keep raw duplicates isolated and publish just search keys."""
    day = datetime.now(CST).strftime("%Y%m%d")
    raw = Job("us_basic", day, {"classify": "EQ"}, "EQ")
    scope = Job("us_basic_scope", day, {"source": "us_basic", "limits": [6000, 4700]}, "EQ")
    if store.published(raw) or store.published(scope):
        return "existing"
    fields = "ts_code name enname classify list_status list_date delist_date".split()
    first, n = _pages(client, 6000, fields)
    second, m = _pages(client, 4700, fields)
    codes = verified_codes(fields, first, second)
    repeats = {row[0] for row, num in Counter(map(tuple, first)).items() if num > 1}
    if not repeats or len(repeats) > 10:
        raise RelayError("review_required")
    for code in sorted(repeats):
        sample, pages = _pages(client, 1000, fields, ts_code=code)
        m += pages
        if Counter(map(tuple, sample)) != Counter(tuple(r) for r in first if r[0] == code):
            raise RelayError("scope_changed")
    client.check()
    if day != datetime.now(CST).strftime("%Y%m%d") or store.published(raw) or store.published(scope):
        raise RelayError("deferred")
    store.isolate(raw, fields, first, n, "duplicate")
    return store.save(scope, ["ts_code", "classify", "list_date", "delist_date", "source_rows"],
                      codes, n + m)

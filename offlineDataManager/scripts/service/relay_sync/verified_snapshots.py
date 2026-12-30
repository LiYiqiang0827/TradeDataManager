"""Verify identical repeated snapshot rows without collapsing transaction feeds."""
from collections import Counter

from .store import check, encode, read, validate_fields
from .transport import RelayError

KEYS = {
    "stk_holdernumber": ("ts_code", "ann_date", "end_date"),
    "top10_holders": ("ts_code", "ann_date", "end_date", "holder_name"),
    "top10_floatholders": ("ts_code", "ann_date", "end_date", "holder_name"),
    "suspend": ("ts_code", "suspend_date", "ann_date", "suspend_reason"),
}
SUSPEND = {"ts_code", "suspend_date", "resume_date", "ann_date", "suspend_reason", "reason_type"}


def reconcile(job, fields, original, other_fields, other, meta):
    """Require the entire multiset twice and exactly one value per business key."""
    if job.name not in KEYS or job.variant or not original:
        raise RelayError("unsupported_review")
    date = "suspend_date" if job.name == "suspend" else "ann_date"
    expected = SUSPEND if job.name == "suspend" else set(meta["columns"])
    if (job.params != {date: job.day} or set(fields) != expected
            or len(fields) != len(expected) or set(other_fields) != expected
            or len(other_fields) != len(expected)):
        raise RelayError("review_scope")
    validate_fields(job, fields)
    pos = {name: i for i, name in enumerate(fields)}
    indices = [other_fields.index(k) for k in fields]
    if any(len(r) != len(fields) for group in (original, other) for r in group):
        raise RelayError("schema")
    counts = Counter(map(encode, original))
    if counts != Counter(encode([row[i] for i in indices]) for row in other):
        raise RelayError("review_changed")
    unique = {}
    for row in original:
        check(job, pos, row)
        key = tuple(row[pos[k]] for k in KEYS[job.name])
        if row[pos[date]] != job.day or any(v is None or not str(v).strip() for v in key):
            raise RelayError("review_scope")
        if key in unique and encode(unique[key]) != encode(row):
            raise RelayError("review_conflict")
        unique[key] = row
    if len(unique) == len(original):
        raise RelayError("not_duplicate")
    return list(unique.values())


def recheck(store, client, job, meta, fields, rows, pages):
    """Keep the isolated payload. A different projection order and page size
    provide an independent read. Never replace a previously published snapshot.
    """
    if store.published(job):
        return "quarantine_duplicate"
    size = 937
    repeated = []
    schema = None
    for page in range(40):
        cols, batch, more = client.fetch(
            job.name, dict(job.params, limit=size, offset=len(repeated)),
            fields=",".join(reversed(fields)), rpm=min(10, meta["rpm"]))
        if (not batch or len(batch) > size or len(repeated) + len(batch) > len(rows)
                or (schema is not None and schema != cols)):
            return "quarantine_duplicate"
        schema = cols
        repeated.extend(batch)
        if more is False and len(batch) < size:
            break
    else:
        return "quarantine_duplicate"
    try:
        verified = reconcile(job, fields, rows, schema, repeated, meta)
    except RelayError:
        return "quarantine_duplicate"
    if store.published(job):
        return "quarantine_duplicate"
    return store.save(job, fields, verified, pages + page + 1)


def recheck_futures(store, client, job, meta, fields, rows, pages):
    """Confirm every contract against the full projection and latest complete day."""
    rejected = "quarantine_duplicate"
    expected = set(meta["columns"])
    if (store.published(job) or len(rows) >= 3000 or len(fields) != len(set(fields))
            or set(fields) not in (expected, expected - {"delv_settle"})):
        return rejected
    previous = store.db.execute(
        "SELECT max(day) FROM heads WHERE api=? AND variant='' AND day<?", (job.name, job.day)
    ).fetchone()[0]
    if not previous:
        return rejected
    prior = read(job.name, previous, root=store.root)
    if "ts_code" not in prior or prior.ts_code.duplicated().any():
        return rejected
    cols, raw, more = client.fetch(job.name, dict(job.params, limit=3000, offset=0),
                                   fields=",".join(meta["columns"]), rpm=min(10, meta["rpm"]))
    if (more is not False or len(raw) != len(rows) or set(cols) != expected
            or len(cols) != len(expected) or any(len(row) != len(cols) for row in raw)):
        return rejected
    pos = {name: i for i, name in enumerate(cols)}
    indices = [pos[k] for k in fields]
    if Counter(map(encode, rows)) != Counter(encode([r[i] for i in indices]) for r in raw):
        return rejected
    unique = {}
    for row in raw:
        check(job, pos, row)
        code = row[pos["ts_code"]]
        if not code or (code in unique and encode(unique[code]) != encode(row)):
            return rejected
        unique[code] = row
    if set(unique) != set(prior.ts_code) or len(unique) == len(raw) or store.published(job):
        return rejected
    return store.save(job, cols, list(unique.values()), pages + 1)


def retry_suspend(store, client, job, meta):
    """Verify a rejected one-day suspension snapshot with two complete short pages."""
    if (job.name != "suspend" or job.params != {"suspend_date": job.day}
            or job.variant or store.published(job)):
        raise RelayError("duplicate")
    reads = []
    for limit in (3000, 6000):
        fields, rows, more = client.fetch(
            job.name, dict(job.params, limit=limit, offset=0), fields="", rpm=min(10, meta["rpm"]))
        if more is not False or not rows or len(rows) >= limit:
            raise RelayError("truncated")
        reads.append((fields, rows))
    fields, rows = reads[0]
    verified = reconcile(job, fields, rows, *reads[1], meta)
    client.check()
    if store.published(job):
        raise RelayError("duplicate")
    store.isolate(job, fields, rows, 1, "duplicate")
    return store.save(job, fields, verified, 2)

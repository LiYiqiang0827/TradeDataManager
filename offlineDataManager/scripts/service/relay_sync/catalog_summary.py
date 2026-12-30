"""Summarize relay heads and latest attempts in a single catalog snapshot."""
from collections import Counter, defaultdict
from dataclasses import dataclass, field


@dataclass
class Summary:
    published: dict = field(default_factory=dict)
    states: dict = field(default_factory=lambda: defaultdict(Counter))
    newest: dict = field(default_factory=dict)
    checked: str | None = None
    blocked: list = field(default_factory=list)


def accepted_heads(db):
    """Mark current event IDs in sparse blocks without random event lookups."""
    flags = defaultdict(lambda: bytearray(8192))
    for (event_id,) in db.execute("SELECT event_id FROM heads WHERE event_id IS NOT NULL"):
        flags[event_id >> 13][event_id & 8191] = 1
    return flags


def summarize(db, *, inventory=False):
    """Caller holds a read transaction. No payload reads or temporary sorts.

    Mark accepted and last-attempt IDs independently, then scan events in
    rowid order. One byte per event in sparse blocks avoids materializing
    millions of partition keys, including when the first ID is large.
    """
    accepted, latest = 1, 2
    flags = accepted_heads(db)
    # The events_key index covers grouping and max(id).
    for (i,) in db.execute("SELECT max(id) FROM events GROUP BY api,day,variant"):
        flags[i >> 13][i & 8191] |= latest

    result = Summary()
    for i, api, day, variant, at, state, n in db.execute(
        "SELECT id,api,day,variant,checked_at,state,n FROM events ORDER BY id"
    ):
        if at and (result.checked is None or at > result.checked):
            result.checked = at
        mark = flags[i >> 13][i & 8191]
        unscoped = inventory and api == "us_etf_daily" and variant == ""
        if mark & accepted and not unscoped:
            row = result.published.get(api)
            if row is None:
                result.published[api] = [1, n, day, day]
            else:
                row[0] += 1
                row[1] += n
                if day < row[2]:
                    row[2] = day
                if day > row[3]:
                    row[3] = day
        if mark & latest:
            if unscoped and state == "ok":
                state = "quarantine_scope"
            result.states[api][state] += 1
            if inventory:
                prev = result.newest.get(api)
                if prev is None or (at or "", i) > (prev[0] or "", prev[1]):
                    result.newest[api] = (at, i, state)
            elif state not in ("ok", "no_event"):
                result.blocked.append([api, day, variant, state])
    result.blocked.sort()
    return result

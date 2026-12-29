"""Read-only controls independent of launchd exit status."""

from contextlib import closing
from collections import Counter
from datetime import datetime
import sqlite3

from .catalog_summary import summarize
from .store import read, CST, pending_members


def health(root):
    uri = (root / "catalog.sqlite3").resolve().as_uri() + "?mode=ro"
    out = {"observed": {}, "warnings": [], "blocked": []}
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("BEGIN")
        summary = summarize(db)
        out["blocked"] = summary.blocked
        states = Counter()
        for counts in summary.states.values():
            states.update(counts)
        out["last_outcomes"] = dict(states)
        out["partitions"] = sum(row[0] for row in summary.published.values())
        out["interfaces"] = len(summary.published)
        out["rows"] = sum(row[1] for row in summary.published.values())
        # The heads key covers all three columns, avoiding a payload join
        # and a temporary GROUP BY sort of the published view.
        days = dict(db.execute(
            "SELECT api,max(day) FROM heads WHERE variant NOT LIKE 'manual-%' "
            "AND variant NOT LIKE 'extra-%' GROUP BY api"
        ))
        db.rollback()
        out["observed"] = days

        def frame(n, tag=""):
            return read(n, days[n], tag, root=root)

        if "ts_index" in days:
            q = pending_members(db, days["ts_index"])
            if q:
                cols, rows = q
                counts = Counter(r[cols.index("ts_code")] for r in rows)
                base = frame("ts_index")
                out["ts_incomplete"] = {
                    "date": days["ts_index"],
                    "received": len(rows),
                    "expected": int(base["count"].sum()),
                    "mismatch": {
                        k: [counts[k], int(v)]
                        for k, v in zip(base.ts_code, base["count"])
                        if counts[k] != v
                    },
                }
        if "etf_share_size" in days:
            f = frame("etf_share_size")
            for col in ("total_share", "total_size", "nav", "close"):
                missing = int(f[col].isna().sum())
                if missing:
                    out["warnings"].append(
                        ["etf_share_size", days["etf_share_size"], col, "missing", missing, len(f)]
                    )
        if "hibor" in days:
            last = datetime.strptime(days["hibor"], "%Y%m%d").date()
            if (datetime.now(CST).date() - last).days > 7:
                out["warnings"].append(["hibor", "stale", days["hibor"]])
        if "tdx_daily" in days and days["tdx_daily"] == days.get("tdx_index"):
            directory = set(frame("tdx_index").ts_code)
            bars = set(frame("tdx_daily").ts_code)
            if directory != bars:
                out["warnings"].append(
                    [
                        "tdx_index",
                        days["tdx_daily"],
                        "directory_only",
                        len(directory - bars),
                        "bars_only",
                        len(bars - directory),
                    ]
                )
        if "shibor_lpr" in days:
            f = frame("shibor_lpr")
            ds = max(f.date)
            out["lpr_latest"] = ds
            if (datetime.now(CST).date() - datetime.strptime(ds, "%Y%m%d").date()).days > 34:
                out["warnings"].append(["shibor_lpr", "stale", ds])
            months = set(str(v)[:6] for v in f.date)
            for d in sorted(months)[-12:]:
                nxt = str(int(d) + 1) if d[-2:] != "12" else str(int(d[:4]) + 1) + "01"
                if nxt < ds[:6] and nxt not in months:
                    out["warnings"].append(["shibor_lpr", "month_gap_after", d])
        for name, ref in [("dc_member", "dc_daily"), ("ts_member", "ts_index")]:
            if name not in days or ref not in days:
                continue
            if days[name] != days[ref]:
                out["warnings"].append([name, "lag", days[name], days[ref]])
                continue
            m = frame(name)
            universe = frame(ref)
            counts = Counter(m.ts_code)
            diff = len(set(counts) ^ set(universe.ts_code))
            if name == "ts_member":
                diff += sum(
                    counts[k] != v for k, v in zip(universe.ts_code, universe["count"]) if k in counts
                )
            out[name] = {"date": days[name], "groups": len(counts), "rows": len(m), "differences": diff}
            if diff:
                out["warnings"].append([name, "membership", diff])
    return out

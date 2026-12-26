"""Bounded, offline acceptance test of public providers on an installed split database."""
from __future__ import annotations

import inspect
import json
from pathlib import Path
import sys

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from coreClient import data_provider
from coreClient.storage_status import storage_status


def cases():
    stock, index = {"ts_code": "000001.SZ"}, {"ts_code": "000001.SH"}
    for name in ("day", "week", "month", "adj_factor", "daily_basic", "stk_limit", "moneyflow",
                 "cyq_perf", "margin_detail", "oneMin", "fifteenMin"):
        yield "get_" + name, stock
    for name in ("daily", "weekly", "monthly", "oneMin", "fifteenMin"):
        yield "get_index_" + name, index
    for name in ("margin", "suspend", "kpl_list", "kpl_concept_cons", "kpl_limit_performance",
                 "limit_list", "top_list", "top_inst", "block_trade", "ggt_daily", "hsgt_top10",
                 "cctv_news"):
        yield "get_" + name, {}
    for name in ("get_news", "get_major_news"):
        yield name, {"limit": None}


def fingerprints(frame):
    # Keep multiplicities. Some sources contain several legitimate observations per key.
    return sorted(pd.util.hash_pandas_object(frame.astype("string"), index=False).tolist())


def check(name, params):
    function = getattr(data_provider, name)
    params = dict(params)
    if "source" in inspect.signature(function).parameters:
        params["source"] = "database_only"
    start, end = "20251231", "20260106"
    if name in ("get_month", "get_index_monthly"):
        start, end = "20251201", "20260131"
    elif name in ("get_week", "get_index_weekly"):
        start, end = "20251226", "20260109"
    elif name == "get_index_oneMin":
        # This feed first has rows in June 2026.
        end = "20260609"
    old = function(start_date=start, end_date="20251231", **params)
    recent = function(start_date="20260101", end_date=end, **params)
    both = function(start_date=start, end_date=end, **params)
    segments = [frame for frame in (old, recent) if not frame.empty]
    if len(both) != len(old) + len(recent):
        raise ValueError("row count mismatch")
    if segments:
        expected = pd.concat(segments, ignore_index=True)
        if list(both) != list(expected) or fingerprints(both) != fingerprints(expected):
            raise ValueError("merged records differ from separate reads")
    return {"cold": len(old), "hot": len(recent), "merged": len(both)}


def main():
    if not storage_status()["archive_available"]:
        raise RuntimeError("Archive unavailable. Check trading-data storage.")
    results = {}
    for name, params in cases():
        try:
            results[name] = check(name, params)
        except Exception as error:
            results[name] = {"error": type(error).__name__}
    print(json.dumps(results, ensure_ascii=False, indent=2))
    return int(any("error" in value for value in results.values()))


if __name__ == "__main__":
    raise SystemExit(main())

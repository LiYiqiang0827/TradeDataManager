"""Opt-in schedules for other catalog entries. No dynamic imports or eval."""

from datetime import timedelta
import re
from .plan import calendar, ymd
from .store import Job


def extension_jobs(meta, config, today, cutoff, start, calendar_path):
    """Generate isolated per-source jobs for explicitly configured feeds.

    Natural days, A-share sessions and current observations are intentionally
    separate. Today's list must never be replayed as a historical observation.
    """
    if not isinstance(config, list) or len(config) > 250:
        raise ValueError("invalid extensions")
    labels = set()
    jobs = []
    opens = calendar(calendar_path, start, cutoff)[0]
    for rule in config:
        name = rule["api"]
        tag = rule["id"]
        mode = rule["calendar"]
        if (
            name not in meta
            or name == "stock_basic"
            or tag in labels
            or not re.fullmatch("[a-z0-9_-]{1,40}", tag)
            or mode not in ("SSE", "natural", "snapshot")
        ):
            raise ValueError("invalid rule")
        labels.add(tag)
        params = rule["params"]
        fields = rule.get("fields", "")
        if (
            not isinstance(params, dict)
            or not set(params) <= set(meta[name]["params"])
            or any(
                k.lower() in ("token", "limit", "offset", "fields", "url", "api_name", "ts_type_name")
                for k in params
            )
            or any(type(v) not in (str, int, float) for v in params.values())
            or fields
            and not set(fields.split(",")) <= set(meta[name]["columns"])
        ):
            raise ValueError("invalid fields or params")
        if mode != "snapshot" and not any(
            "{day}" in str(v) or "{iso}" in str(v) for v in params.values()
        ):
            raise ValueError("historical jobs require a date filter")
        if name.startswith("rt_") and mode != "snapshot":
            raise ValueError("live only")
        for d in (
            [today]
            if mode == "snapshot"
            else (start + timedelta(days=i) for i in range((cutoff - start).days + 1))
        ):
            if mode == "SSE" and ymd(d) not in opens:
                continue
            resolved = {
                k: (
                    v.replace("{day}", ymd(d)).replace("{iso}", d.isoformat())
                    if isinstance(v, str)
                    else v
                )
                for k, v in params.items()
            }
            jobs.append(Job(name, ymd(d), resolved, "extra-" + tag, fields, rule.get("sparse") is True))
    return jobs

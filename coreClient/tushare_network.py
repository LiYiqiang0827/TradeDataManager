"""Limit proxy exclusions to Tushare SDK hosts in the current Python process."""
import os

def direct_tushare():
    existing = os.environ.get("no_proxy") or os.environ.get("NO_PROXY", "")
    entries = [value.strip() for value in existing.split(",") if value.strip()]
    if "*" in entries:
        return
    for host in ("api.waditu.com", "api.tushare.pro"):
        if host not in entries:
            entries.append(host)
    os.environ["no_proxy"] = os.environ["NO_PROXY"] = ",".join(entries)

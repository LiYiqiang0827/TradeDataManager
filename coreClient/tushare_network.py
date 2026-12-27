"""Process-local proxy exceptions for SDK and index research downloads."""
import os

# The index research job fetches bond yields with urllib after SDK startup.
DIRECT_HOSTS = ("api.waditu.com", "api.tushare.pro", "datacenter-web.eastmoney.com")


def direct_tushare(*extra_hosts):
    entries = [value.strip() for key in ("no_proxy", "NO_PROXY")
               for value in os.environ.get(key, "").split(",") if value.strip()]
    entries = list(dict.fromkeys([*entries, *DIRECT_HOSTS, *extra_hosts]))
    os.environ["no_proxy"] = os.environ["NO_PROXY"] = "*" if "*" in entries else ",".join(entries)

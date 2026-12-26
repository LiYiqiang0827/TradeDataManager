"""Read exact response partitions without triggering network access."""

from offlineDataManager.scripts.service.relay_sync.plan import catalog
from offlineDataManager.scripts.service.relay_sync.store import read
from offlineDataManager.scripts.service.relay_sync.minutes import (
    COLUMNS,
    MINUTE_APIS,
    read_minutes as get_relay_minutes,
)


def get_relay_partition(api, day, variant="", *, as_of=None, root=None):
    if api in MINUTE_APIS:
        if not variant:
            raise ValueError("Minute data requires a ts_code as variant")
        return get_relay_minutes(variant, day, day, api, root=root, as_of=as_of)
    return read(api, day, variant, as_of=as_of, root=root)


def get_relay_schema(api):
    """Parameter and field definitions, including optional fields and source units."""
    if api == "stk_mins":
        return dict(
            title="A股历史分钟",
            columns=COLUMNS,
            params=["ts_code", "freq", "start_date", "end_date"],
            page=8000,
            rpm=MINUTE_APIS[api],
            mode="minutes",
            doc="https://tushare.pro/document/2?doc_id=370",
        )
    return catalog()[api]

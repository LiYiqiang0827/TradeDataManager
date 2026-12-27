"""Read exact response partitions without triggering network access."""

from offlineDataManager.scripts.service.relay_sync.plan import catalog
from offlineDataManager.scripts.service.relay_sync.store import read, read_range
from offlineDataManager.scripts.service.relay_sync.minutes import (
    COLUMNS,
    MINUTE_APIS,
    read_minutes as get_relay_minutes_impl,
)


def get_relay_partition(api, day, variant="", *, as_of=None, root=None):
    if api in MINUTE_APIS:
        if not variant:
            raise ValueError("Minute data requires a ts_code as variant")
        return get_relay_minutes(variant, day, day, api, root=root, as_of=as_of)
    return read(api, day, variant, as_of=as_of, root=root)


def get_relay_range(
    api,
    start_date,
    end_date,
    variant="",
    *,
    as_of=None,
    root=None,
    control=None,
):
    """Read an inclusive date range from relay partitions without network access.

    For ``stk_mins`` and ``etf_mins``, ``variant`` is the required ``ts_code``
    and each published job is read from its own storage tier. Other APIs merge
    their exact daily partitions and attach available/no-event/failure coverage
    in ``DataFrame.attrs``. Missing archives and corrupt stored payloads raise.
    """
    if api in MINUTE_APIS:
        if not variant:
            raise ValueError("Minute data requires a ts_code as variant")
        return get_relay_minutes(
            variant, start_date, end_date, api, root=root, control=control, as_of=as_of
        )
    if api == "stk_auction_tick" and not variant:
        raise ValueError("stk_auction_tick range requires ts_code as variant")
    return read_range(api, start_date, end_date, variant, as_of=as_of, root=root)


def get_relay_minutes(
    ts_code,
    start_date,
    end_date,
    api="stk_mins",
    *,
    as_of=None,
    root=None,
    control=None,
):
    """Read 1-minute Tushare relay history across job/year/storage boundaries."""
    if api not in MINUTE_APIS:
        raise ValueError(f"unsupported minute relay API: {api}")
    return get_relay_minutes_impl(
        ts_code, start_date, end_date, api, root=root, control=control, as_of=as_of
    )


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
    from offlineDataManager.scripts.service.relay_sync import replay
    return replay.meta(api) if api in replay.RULES else catalog()[api]

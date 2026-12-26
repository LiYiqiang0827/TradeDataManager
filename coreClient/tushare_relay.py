"""Read exact response partitions without triggering network access."""

from offlineDataManager.scripts.service.relay_sync.plan import catalog
from offlineDataManager.scripts.service.relay_sync.store import read as get_relay_partition


def get_relay_schema(api):
    """Parameter and field definitions, including optional fields and source units."""
    return catalog()[api]

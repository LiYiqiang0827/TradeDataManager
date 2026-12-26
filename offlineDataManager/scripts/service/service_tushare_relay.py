"""Separate offline job. Run from the repository root with the manager's Python."""

from offlineDataManager.scripts.service.relay_sync.__main__ import main

if __name__ == "__main__":
    import sys

    try:
        rc = main()
    except Exception as exc:
        print("relay fatal:", type(exc).__name__, file=sys.stderr)
        rc = 1
    raise SystemExit(rc)

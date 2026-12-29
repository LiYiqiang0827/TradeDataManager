"""Read-only inventory of the local and archived stores for agents."""
from __future__ import annotations

import json
from pathlib import Path

from coreClient._paths import offline_data_dir
from coreClient.history_sqlite import MANIFEST


def storage_status() -> dict:
    """Check registration, volume identity and file presence without opening a writer."""
    offline = offline_data_dir()
    manifest = offline / MANIFEST
    if not manifest.is_file():
        return {"mode": "unconfigured", "local": str(offline), "archive_available": False}
    config = json.loads(manifest.read_text(encoding="utf-8"))
    mount = Path(config["mount"])
    base = Path(config["cold_root"])
    marker = mount / "TradingDatabase/.tdm-volume"
    ok = (str(config["cutoff"]) == "20260101" and mount.is_absolute()
          and (mount.parts[:2] != ("/", "Volumes") or mount.is_mount())
          and base.resolve().is_relative_to(mount.resolve())
          and bool(config.get("marker")) and marker.is_file()
          and marker.read_text(encoding="utf-8").strip() == config["marker"])
    files = [base / Path(name).name for name in config.get("sqlite", {})]
    files.extend(base / name for name in config.get("duckdb", []))
    if config.get("relay"):
        files.append(base / "tushare_relay.sqlite3")
    if (offline / "oneMinute/years/ACTIVE").exists():
        files.extend(base.parent / "oneMinute/years" / f"{year}.duckdb" for year in range(2019, 2026))
    from coreClient.closed_storage import registration
    closed = registration(offline.parent)
    if closed:
        folder = mount / "TradingDatabase" / closed["folder"]
        files.extend(folder / name for name in closed["files"])
    missing = [p.name for p in files if not ok or not p.is_file()]
    return {
        "mode": "split", "cutoff": config["cutoff"], "local": str(offline),
        "archive": str(base), "volume_verified": ok, "archive_available": ok and not missing,
        "missing_archive_files": missing,
        "sealed_databases": sorted(k for k in closed.get("files", {}) if k.endswith(".db")),
        "closed_archive": str(folder) if closed else None,
        "sqlite": {name: sorted(tables) for name, tables in config.get("sqlite", {}).items()},
        "duckdb": config.get("duckdb", []), "relay": bool(config.get("relay")),
        "tushare_minutes": (base.parent / "tushare_minutes").is_dir() if ok else False,
    }

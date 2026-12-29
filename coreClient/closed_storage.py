"""Read sealed monthly SQLite files and resume previously archived minute jobs.

The registration stays local. Unregistered months and new jobs need no external
disk. A registered archive must pass the same volume check as historical data.
"""
from __future__ import annotations

import json
from pathlib import Path
import shutil
import tempfile
import zipfile

MANIFEST = "closed_storage.json"


def registration(root: Path) -> dict:
    path = root / MANIFEST
    if not path.is_file():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("version") != 1 or not isinstance(data.get("files"), dict):
        raise ValueError(f"Invalid archive registration: {path}")
    return data


def archive_file(root: Path, relative: str, registry=None) -> Path | None:
    """Return a verified archive path, or None for unregistered local data."""
    data = registration(root) if registry is None else registry
    size = data.get("files", {}).get(relative)
    if size is None:
        return None
    from coreClient.history_sqlite import MANIFEST as SPLIT, _archive

    config = json.loads((root / "offline" / SPLIT).read_text(encoding="utf-8"))
    folder = Path(config["mount"]) / "TradingDatabase" / data["folder"]
    path = _archive(dict(config, cold_root=str(folder)), relative)
    if path.stat().st_size != size:
        raise OSError(f"归档文件大小异常: {path}")
    return path


def sealed_db(local: Path) -> Path | None:
    if local.parent.name == "online":
        root = local.parents[1]
    elif local.parent.name == "legacy" and local.parents[1].name == "offline":
        root = local.parents[2]
    else:
        return None
    target = archive_file(root, local.relative_to(root).as_posix())
    if local.is_symlink() and (not target or local.resolve() != target.resolve()):
        raise FileNotFoundError(f"未登记或指向错误的归档链接: {local}")
    return target


def restore_batch(batch: Path) -> int:
    """Resume only this range/date. Preserve newer files and validate ZIP CRC."""
    if (batch.parent.name not in {"tdx_stage", "provider_cache"}
            or batch.parents[1].name != "oneMinute" or batch.parents[2].name != "offline"):
        return 0
    root = batch.parents[3]
    source = archive_file(root, batch.relative_to(root).as_posix() + ".zip")
    if source is None:
        return 0
    if batch.resolve() != batch.absolute():
        raise ValueError(f"Unexpected cache link: {batch}")
    count = 0
    with zipfile.ZipFile(source) as z:
        for item in z.infolist():
            name = Path(item.filename)
            if name.is_absolute() or ".." in name.parts or item.is_dir():
                raise ValueError(f"Invalid cache entry: {name}")
            dest = batch / name
            if dest.resolve() != dest.absolute():
                raise ValueError(f"Unexpected cache link: {dest}")
            if dest.exists():
                continue
            dest.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=dest.parent) as temp:
                with z.open(item) as reader:
                    shutil.copyfileobj(reader, temp)
                temp.flush()
                try:
                    dest.hardlink_to(temp.name)
                except FileExistsError:
                    continue
                count += 1
    return count

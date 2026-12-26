"""Install only the independent user launchd job for TDM's Tushare relay."""

import os
from pathlib import Path
import plistlib
import subprocess

LABEL = "com.tradingdatamanager.scheduler.tushareRelay"


def plist(root, db):
    rt = root / ".runtime"
    return {
        "Label": LABEL,
        "WorkingDirectory": str(root),
        "ProgramArguments": [
            str(root / ".venv/bin/python"),
            "-B",
            "-u",
            "-m",
            "offlineDataManager.scripts.service.service_tushare_relay",
            "daily",
        ],
        "StartCalendarInterval": [{"Hour": h, "Minute": m} for h, m in [(9, 50), (21, 35)]],
        "RunAtLoad": True,
        "ProcessType": "Background",
        "EnvironmentVariables": {"TRADING_DATABASE_ROOT": str(db), "TZ": "Asia/Shanghai"},
        "StandardOutPath": str(rt / "relay-scheduler.log"),
        "StandardErrorPath": str(rt / "relay-scheduler.err"),
    }


def main():
    os.umask(0o077)
    root = Path(__file__).resolve().parents[1]
    db = Path(os.environ.get("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase"))
    rt = root / ".runtime"
    if not db.is_absolute() or not (db / "offline/db_cn_basic.db").is_file():
        raise SystemExit("Missing trading calendar")
    for f in [rt / "relay.token", rt / "relay.url"]:
        if (
            not f.is_file()
            or f.is_symlink()
            or f.stat().st_uid != os.getuid()
            or f.stat().st_mode & 0o077
        ):
            raise SystemExit("Expected private file: " + str(f))
    target = Path.home() / "Library/LaunchAgents" / (LABEL + ".plist")
    content = plistlib.dumps(plist(root, db))
    if target.exists():
        if target.read_bytes() != content:
            raise SystemExit("Existing job differs; preserved")
    else:
        with open(target, "xb") as file:
            file.write(content)
    domain = "gui/" + str(os.getuid())
    if subprocess.run(["launchctl", "print", domain + "/" + LABEL], capture_output=True).returncode:
        subprocess.run(["launchctl", "bootstrap", domain, str(target)], check=True)
    print("Registered", LABEL)


if __name__ == "__main__":
    main()

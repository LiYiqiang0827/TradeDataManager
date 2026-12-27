"""Install only the independent user launchd job for TDM's Tushare relay."""

import argparse
import os
from pathlib import Path
import plistlib
import subprocess

LABEL = "com.tradingdatamanager.scheduler.tushareRelay"


def plist(root, db, *, monitor=False, auction=None, minutes=False, supplement=False, history=False):
    rt = root / ".runtime"
    job = {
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

    if history or supplement:
        if minutes or monitor or auction or (history and supplement):
            raise ValueError("conflicting jobs")
        mode = "history" if history else "supplement"
        if history:
            # Keep normal timer resolution for the shared paced request queue.
            # All other services retain their original background scheduling.
            del job["ProcessType"]
        job["Label"] += "." + mode
        job["ProgramArguments"][-2:] = ["offlineDataManager.scripts.service.relay_sync." + mode]
        del job["StartCalendarInterval"]
        job["StartInterval"] = 120
        job["StandardOutPath"] = str(rt / f"relay-{mode}.log")
        job["StandardErrorPath"] = str(rt / f"relay-{mode}.err")
    if minutes:
        if monitor or auction:
            raise ValueError("conflicting jobs")
        job["Label"] += ".minutes"
        job["ProgramArguments"][-2:] = ["offlineDataManager.scripts.service.relay_sync.minutes"]
        del job["StartCalendarInterval"]
        job["StartInterval"] = 120
        job["StandardOutPath"] = str(rt / "relay-minutes.log")
        job["StandardErrorPath"] = str(rt / "relay-minutes.err")
    if monitor:
        job["Label"] += ".monitor"
        job["ProgramArguments"][-1] = "monitor"
        del job["StartCalendarInterval"]
        job["StartInterval"] = 300
        job["StandardOutPath"] = "/dev/null"
        job["StandardErrorPath"] = str(rt / "relay-monitor.err")
    if auction:
        if monitor or auction not in ("bars", "ticks"):
            raise ValueError("unknown job")
        job["Label"] += ".auction." + auction
        job["ProgramArguments"][-2:] = [
            "offlineDataManager.scripts.service.relay_sync.auction",
            auction,
        ]
        del job["StartCalendarInterval"]
        job["StartInterval"] = 120
        job["StandardOutPath"] = str(rt / ("relay-auction-" + auction + ".log"))
        job["StandardErrorPath"] = str(rt / ("relay-auction-" + auction + ".err"))
    return job


def main():
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--history", action="store_true")
    modes.add_argument("--dashboard", action="store_true", help="Install loopback read-only progress server")
    modes.add_argument("--supplement", action="store_true")
    modes.add_argument("--minutes", action="store_true")
    modes.add_argument("--auction", choices=["bars", "ticks"])
    modes.add_argument(
        "--monitor", action="store_true", help="Install only the local read-only monitor"
    )
    args = parser.parse_args()
    os.umask(0o077)
    root = Path(__file__).resolve().parents[1]
    db = Path(os.environ.get("TRADING_DATABASE_ROOT", Path.home() / "TradingDatabase"))
    rt = root / ".runtime"
    if not db.is_absolute() or not (db / "offline/db_cn_basic.db").is_file():
        raise SystemExit("Missing trading calendar")
    rt.mkdir(exist_ok=True)
    for f in [] if args.monitor or args.dashboard else [rt / "relay.token", rt / "relay.url"]:
        if (
            not f.is_file()
            or f.is_symlink()
            or f.stat().st_uid != os.getuid()
            or f.stat().st_mode & 0o077
        ):
            raise SystemExit("Expected private file: " + str(f))
    job = plist(root, db, monitor=args.monitor, auction=args.auction, minutes=args.minutes, supplement=args.supplement, history=args.history)
    if args.dashboard:
        job["Label"] += ".dashboard"
        job["ProgramArguments"][-2:] = ["offlineDataManager.scripts.service.relay_sync.dashboard"]
        del job["StartCalendarInterval"]
        job.update(KeepAlive=True, ThrottleInterval=30, StandardOutPath="/dev/null",
                   StandardErrorPath=str(rt / "relay-dashboard.err"))
    label = job["Label"]
    target = Path.home() / "Library/LaunchAgents" / (label + ".plist")
    content = plistlib.dumps(job)
    if target.exists():
        if target.read_bytes() != content:
            raise SystemExit("Existing job differs; preserved")
    else:
        with open(target, "xb") as file:
            file.write(content)
    domain = "gui/" + str(os.getuid())
    if subprocess.run(["launchctl", "print", domain + "/" + label], capture_output=True).returncode:
        subprocess.run(["launchctl", "bootstrap", domain, str(target)], check=True)
    print("Registered", label)


if __name__ == "__main__":
    main()

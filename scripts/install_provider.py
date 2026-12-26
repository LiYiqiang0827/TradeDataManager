"""Install the optional per-user read-only provider on the database Mac."""
from pathlib import Path
import plistlib
import subprocess
import os


def install():
    root = Path(__file__).resolve().parents[1]
    label = "com.tradingdatamanager.provider"
    target = f"gui/{os.getuid()}"
    plist = Path.home() / f"Library/LaunchAgents/{label}.plist"
    runtime = root / ".runtime"
    runtime.mkdir(exist_ok=True, mode=0o700)
    config = dict(
        Label=label,
        ProgramArguments=[str(root / ".venv/bin/python"), "-B", "-m", "coreClient.provider_service"],
        WorkingDirectory=str(root),
        StandardErrorPath=str(runtime / "provider.err"),
        StandardOutPath=str(runtime / "provider.log"),
        RunAtLoad=True,
        KeepAlive=True,
    )
    plist.write_bytes(plistlib.dumps(config))
    subprocess.run(["launchctl", "bootout", f"{target}/{label}"], check=False, capture_output=True)
    subprocess.run(["launchctl", "bootstrap", target, str(plist)], check=True)


if __name__ == "__main__":
    install()

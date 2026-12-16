"""Manage only collector processes started by this checkout, without installing launchd."""

import argparse
import os
import signal
import subprocess
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]
logs = root / "logs"
logs.mkdir(exist_ok=True)
parser = argparse.ArgumentParser()
parser.add_argument("action", choices=["start", "stop", "restart", "status"])
args = parser.parse_args()
for profile in ("daily", "realtime"):
    pidfile = logs / f"{profile}.pid"
    pid = int(pidfile.read_text()) if pidfile.exists() else None
    if pid:
        command = subprocess.run(
            ["ps", "-ww", "-p", str(pid), "-o", "command="],
            capture_output=True,
            text=True,
            check=False,
        ).stdout
        if f"ztm-collect loop --profile {profile}" not in command:
            pid = None
    if args.action in {"stop", "restart"} and pid:
        os.kill(pid, signal.SIGTERM)
        pidfile.unlink()
        pid = None
    if args.action in {"start", "restart"} and not pid:
        with (logs / f"{profile}.log").open("ab") as log:
            process = subprocess.Popen(
                [str(Path(sys.executable).with_name("ztm-collect")), "loop", "--profile", profile],
                cwd=root,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                start_new_session=True,
            )
            pid = process.pid
            pidfile.write_text(str(pid))
    print(profile, pid or "stopped")

import argparse
import plistlib
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from ztm.config import ROOT, Settings

from .endpoints import registry
from .manifest import Manifest
from .scheduler import PollLoop


def since_date(value):
    return (
        datetime.now(UTC).date() - timedelta(days=int(value[:-1]))
        if value.endswith("d")
        else date.fromisoformat(value)
    )


def report(raw, since):
    stats = {}
    for r in Manifest(raw).records(since):
        name = r["endpoint"]
        item = stats.setdefault(
            name, {"files": 0, "bytes": 0, "max_gap_s": 0, "from": r["fetched_at"]}
        )
        now = datetime.fromisoformat(r["fetched_at"])
        gap = (now - datetime.fromisoformat(item.get("to", r["fetched_at"]))).total_seconds()
        item.update(
            to=r["fetched_at"],
            status=r["http_status"],
            reason=r["skipped_reason"],
            max_gap_s=max(item["max_gap_s"], gap),
        )
        if not r["skipped_reason"] and r["path"]:
            item["files"] += 1
            item["bytes"] += r["bytes"]
    for k in registry():
        print(k, stats.get(k, "no observations"))


def main():
    parser = argparse.ArgumentParser(prog="ztm-collect")
    sub = parser.add_subparsers(dest="command", required=True)
    for action in ("once", "loop"):
        p = sub.add_parser(action)
        p.add_argument("--max-requests-per-run", type=int, default=150)
        p.add_argument("--dry-run", action="store_true")
        if action == "once":
            p.add_argument("--endpoints")
        else:
            p.add_argument("--profile", choices=["realtime", "daily"], required=True)
    sub.add_parser("doctor")
    sub.add_parser("stats").add_argument("--since", type=since_date, default="7d")
    sub.add_parser("install-agent")
    p = sub.add_parser("upload")
    p.add_argument("--volume", required=True)
    p.add_argument("--since", type=since_date)
    p.add_argument("--dry-run", action="store_true")
    p = sub.add_parser("prune")
    p.add_argument("--keep-days", type=int, default=30)
    p.add_argument("--keep-hourly-sample", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    raw = Settings().data_root / "raw"
    if args.command == "upload":
        from .uploader import upload

        for destination in upload(raw, args.volume, args.since, args.dry_run).values():
            print(destination)
    elif args.command == "prune":
        from .prune import prune

        prune(raw, args.keep_days, args.keep_hourly_sample, args.dry_run)
    elif args.command in ("doctor", "stats"):
        report(raw, getattr(args, "since", None))
    elif args.command == "install-agent":
        template = (ROOT / "tools/launchd/pl.ztm.collector.plist.template").read_bytes()
        plist = plistlib.loads(template)
        plist.update(
            WorkingDirectory=str(ROOT),
            ProgramArguments=[
                str(Path(sys.executable).with_name("ztm-collect")),
                "loop",
                "--profile",
                "realtime",
            ],
            StandardOutPath=str(ROOT / "logs/collector.log"),
            StandardErrorPath=str(ROOT / "logs/collector.log"),
        )
        print(plistlib.dumps(plist).decode())
    else:
        loop = PollLoop()
        try:
            if args.command == "loop" and not args.dry_run:
                loop.loop(args.profile, args.max_requests_per_run)
            else:
                names = (
                    args.endpoints.split(",")
                    if getattr(args, "endpoints", None)
                    else [
                        k
                        for k, e in registry().items()
                        if e.kind
                        in ([args.profile] if args.command == "loop" else ["realtime", "daily"])
                    ]
                )
                if set(names) - registry().keys():
                    parser.error(f"unknown endpoint: {set(names) - registry().keys()}")
                loop.once(names, args.max_requests_per_run, args.dry_run)
        finally:
            loop.client.session.close()


if __name__ == "__main__":
    main()

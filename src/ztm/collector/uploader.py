"""Upload immutable landing files via the standalone Databricks CLI."""

import argparse
import re
import subprocess
from datetime import date
from pathlib import Path

DEFAULT_VOLUME = "/Volumes/workspace/ztm_raw/landing"


def upload(raw: Path, volume: str, since: date | None, dry_run: bool = False) -> dict[Path, str]:
    """Return local-to-remote paths. The optional lower bound is inclusive."""
    volume = volume.rstrip("/")
    if not re.fullmatch(
        r"/Volumes/[\w.-]+/[\w.-]+/[\w.-]+(?:/[\w.-]+)*", volume
    ) or ".." in volume.split("/"):
        raise ValueError("Expected /Volumes/<catalog>/<schema>/<volume>[/prefix]")
    transfers = {}
    created = set()
    for partition in sorted(raw.glob("*/ingest_date=*")):
        if since and date.fromisoformat(partition.name.removeprefix("ingest_date=")) < since:
            continue
        for path in sorted(partition.rglob("*")):
            if (
                not path.is_file()
                or path.name.endswith(".tmp")
                or not path.resolve().is_relative_to(raw.resolve())
            ):
                continue
            destination = f"{volume}/{path.relative_to(raw).as_posix()}"
            transfers[path] = destination
            if dry_run:
                continue
            directory = destination.rsplit("/", 1)[0]
            if directory not in created:
                subprocess.run(["databricks", "fs", "mkdir", "dbfs:" + directory], check=True)
                created.add(directory)
            # Only the append-only manifest changes in place.
            command = ["databricks", "fs", "cp", str(path), "dbfs:" + destination]
            if path.name == "manifest.jsonl":
                command.append("--overwrite")
            subprocess.run(command, check=True)
    return transfers


def main():
    from ztm.config import Settings

    parser = argparse.ArgumentParser()
    parser.add_argument("--volume", default=DEFAULT_VOLUME)
    parser.add_argument("--since", type=date.fromisoformat)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    for destination in upload(
        Settings().data_root / "raw", args.volume, args.since, args.dry_run
    ).values():
        print(destination)


if __name__ == "__main__":
    main()

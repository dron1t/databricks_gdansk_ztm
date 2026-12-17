import json
import os


class Manifest:
    def __init__(self, raw):
        self.root = raw / "_manifest"

    def append(self, record):
        folder = self.root / ("ingest_date=" + record["fetched_at"][:10])
        folder.mkdir(parents=True, exist_ok=True)
        with (folder / "manifest.jsonl").open("a") as out:
            out.write(json.dumps(record, ensure_ascii=False) + "\n")
            out.flush()
            os.fsync(out.fileno())

    def records(self, since=None):
        for path in sorted(self.root.glob("ingest_date=*/manifest.jsonl")):
            if since and path.parent.name.split("=")[1] < since.isoformat():
                continue
            with path.open() as stream:
                for line in stream:
                    try:
                        yield json.loads(line)
                    except json.JSONDecodeError:
                        if line.endswith("\n"):
                            raise

    def latest(self):
        return {r["url"]: r for r in self.records() if r.get("path")}

    def latest_by_endpoint(self):
        """Most recent record per endpoint name, successful or not.

        `latest()` keys on URL, which never resolves for fan-out endpoints such as
        stop_times whose URLs carry a route and date. Records arrive in ingest-date
        order, so the last write wins.
        """
        return {r["endpoint"]: r for r in self.records() if r.get("endpoint")}

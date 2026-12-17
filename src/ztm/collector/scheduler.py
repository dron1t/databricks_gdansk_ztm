import gzip
import hashlib
import json
from datetime import UTC, datetime, timedelta
from threading import Event
from time import monotonic
from zoneinfo import ZoneInfo

import httpx

from ztm.config import Settings

from .endpoints import expand, registry
from .http import Client
from .landing import RawLander
from .manifest import Manifest


class PollLoop:
    def __init__(self):
        settings = Settings()
        self.zone = ZoneInfo(settings.tz)
        self.raw = settings.data_root / "raw"
        self.manifest = Manifest(self.raw)
        self.previous = self.manifest.latest()
        self.client = Client(settings.contact)
        self.lander = RawLander(self.raw)

    def poll(self, ep):
        start = monotonic()
        at = datetime.now(UTC)
        old = self.previous.get(ep.url, {})
        if old and not (self.raw / old["path"]).is_file():
            old = {}
        row = {
            "endpoint": ep.name,
            "url": ep.url,
            "fetched_at": at.isoformat(),
            "http_status": None,
            "etag": None,
            "last_modified": None,
            "payload_sha256": None,
            "bytes": 0,
            "path": None,
            "skipped_reason": None,
        }
        try:
            r = self.client.fetch(ep.url, old)
            row.update(
                http_status=r.status_code,
                etag=r.headers.get("etag"),
                last_modified=r.headers.get("last-modified"),
            )
            if r.status_code == 304 and old:
                row.update(
                    {
                        k: old.get(k)
                        for k in (
                            "etag",
                            "last_modified",
                            "payload_sha256",
                            "path",
                            "source_updated_at",
                        )
                    }
                )
                row["skipped_reason"] = "not_modified"
            elif r.status_code == 200:
                sha = hashlib.sha256(r.content).hexdigest()
                row.update(payload_sha256=sha, bytes=len(r.content))
                if ep.parser == "json":
                    value = json.loads(r.content)
                    if isinstance(value, dict):
                        row["source_updated_at"] = value.get("lastUpdate") or next(
                            (
                                v["lastUpdate"]
                                for v in value.values()
                                if isinstance(v, dict) and "lastUpdate" in v
                            ),
                            None,
                        )
                if old.get("payload_sha256") == sha:
                    row.update(path=old["path"], skipped_reason="duplicate")
                else:
                    row["path"] = self.lander.write(ep, at, r.content, sha)
            else:
                row["skipped_reason"] = f"HTTP {r.status_code}"
        except (httpx.HTTPError, ValueError) as exc:
            row["skipped_reason"] = str(exc)
            if isinstance(exc, httpx.HTTPStatusError):
                row["http_status"] = exc.response.status_code
        row["duration_ms"] = round((monotonic() - start) * 1000)
        self.manifest.append(row)
        if row["path"]:
            self.previous[ep.url] = row
        print(ep.name, row["http_status"], row["skipped_reason"] or row["path"], flush=True)
        return row

    def once(self, names, limit, dry=False):
        self.client.remaining = limit
        today = datetime.now(self.zone).date()
        for name in names:
            index = None
            if name == "stop_times" and not dry:
                current = self.previous.get(registry()["stoptimes"].url)
                if (
                    current
                    and current["fetched_at"][:10] == str(today)
                    and (self.raw / current["path"]).exists()
                ):
                    with gzip.open(self.raw / current["path"]) as stream:
                        index = {url for urls in json.load(stream).values() for url in urls}
            for ep in expand(registry()[name], today):
                if index is not None and ep.url not in index:
                    continue
                if self.client.remaining <= 0:
                    return
                if dry:
                    print(ep.url)
                    self.client.remaining -= 1
                else:
                    self.poll(ep)

    def stale_daily(self, due, today):
        """Daily endpoints with no capture recorded for today.

        A restart, a sleeping machine or a first start outside the 03:00 window must not
        cost a whole day of dimension snapshots: the feed publishes once per day, so a
        late fetch still gets that day's publication, and an already-captured day is a
        cheap conditional GET that lands as `not_modified` or `duplicate`.
        """
        seen = self.manifest.latest_by_endpoint()
        return [
            k
            for k in due
            if str(today) != (seen.get(k, {}).get("fetched_at") or "")[:10]
            and (registry()[k].kind != "weekly" or today.weekday() == 0)
        ]

    def loop(self, profile, limit):
        due = {
            k: 0
            for k, e in registry().items()
            if e.kind == profile or (profile == "daily" and e.kind == "weekly")
        }
        timer = Event()
        if profile == "daily":
            catch_up = self.stale_daily(due, datetime.now(self.zone).date())
            if catch_up:
                print("catch-up:", ",".join(catch_up), flush=True)
                self.once(catch_up, limit)
        while True:
            if profile == "daily":
                now = datetime.now(self.zone)
                target = now.replace(hour=3, minute=0, second=0, microsecond=0)
                if target <= now:
                    target += timedelta(days=1)
                timer.wait(target.timestamp() - now.timestamp())
                self.once(
                    [k for k in due if registry()[k].kind != "weekly" or target.weekday() == 0],
                    limit,
                )
            else:
                for k, when in due.items():
                    if when <= monotonic():
                        due[k] = monotonic() + registry()[k].min_interval_s
                        self.once([k], limit)
                timer.wait(max(0, min(due.values()) - monotonic()))

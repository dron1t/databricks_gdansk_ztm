"""Freshness and coverage are separate conditions for processing a snapshot."""

import gzip
import json
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
from pathlib import Path
from statistics import median
from zoneinfo import ZoneInfo

from selectolax.parser import HTMLParser

from ztm.collector.endpoints import registry
from ztm.collector.manifest import Manifest
from ztm.config import Settings
from ztm.lib.bronze import input_paths
from ztm.schemas.silver import FORWARD_LIMIT, TOLERANCE

READY_SCHEMA = "date DATE, agency_id BIGINT, rows BIGINT, expected_rows DOUBLE, is_complete BOOLEAN"


def parse_summary_html(html):
    """The resource UUID is stable across changes to Polish link labels."""
    result = {}
    for li in HTMLParser(html).css("li"):
        link = li.css_first("a")
        if link is None:
            continue
        key = link.attributes["href"].rstrip("/").split("/")[-1]
        stamp = li.text().removeprefix(link.text()).lstrip(": ")
        result[key] = datetime.fromisoformat(stamp.strip()).replace(tzinfo=UTC)
    return result


def source_staleness(spark, now, raw_path=None):
    raw = Path(raw_path) if raw_path is not None else Settings().data_root / "raw"
    latest = {}
    for record in Manifest(raw).records():
        if record.get("path"):
            latest[record["endpoint"]] = record
    updates = {}
    if "summary" in latest:
        with gzip.open(raw / latest["summary"]["path"], "rt", encoding="utf-8-sig") as stream:
            updates = parse_summary_html(stream.read())
    rows = []
    for name, endpoint in registry().items():
        resource = endpoint.url.split("/resource/")[-1].split("/")[0]
        record = latest.get(name, {})
        stamp = updates.get(resource)
        if stamp is None and record:
            stamp = datetime.fromisoformat(record.get("source_updated_at") or record["fetched_at"])
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=ZoneInfo("Europe/Warsaw"))
        age = max(0.0, (now - stamp).total_seconds()) if stamp else None
        rows.append((name, stamp, age, age is None or age > endpoint.min_interval_s))
    return spark.createDataFrame(
        rows, "endpoint STRING, last_seen TIMESTAMP, staleness_seconds DOUBLE, is_stale BOOLEAN"
    )


def _documents(raw, endpoint, as_of):
    for path in input_paths(raw, endpoint):
        if as_of is not None and Path(path).parent.name > f"ingest_date={as_of}":
            continue
        with gzip.open(path, "rb") as stream:
            yield json.load(stream)


def snapshot_readiness(spark, endpoint, raw_path=None, as_of=None):
    """Use only the first service date of each historical publication as a baseline."""
    if endpoint not in {"stops", "routes"}:
        raise ValueError("Readiness applies to date-keyed stops or routes")
    raw = Path(raw_path) if raw_path is not None else Settings().data_root / "raw"
    latest = {}
    history = defaultdict(dict)
    for doc in _documents(raw, endpoint, as_of):
        latest = {
            date.fromisoformat(day): Counter(row.get("agencyId") for row in block[endpoint])
            for day, block in doc.items()
        }
        baseline = min(latest)
        for agency, count in latest[baseline].items():
            history[agency, baseline.weekday()][baseline] = count
    if not latest:
        return spark.createDataFrame([], READY_SCHEMA)
    coverage = {}
    for doc in _documents(raw, "stoptimesspan", as_of):
        coverage = {
            r["agencyId"]: (date.fromisoformat(r["startDate"]), date.fromisoformat(r["endDate"]))
            for r in doc["stopTimesSpans"]
        }

    # Stops carry no agency key, so all contributing windows must overlap.
    agencies = {None} if endpoint == "stops" else set(coverage).union(*latest.values())
    result = []
    for agency in agencies:
        intervals = (
            list(coverage.values())
            if agency is None
            else ([coverage[agency]] if agency in coverage else [])
        )
        ready = bool(intervals)
        for day in sorted(latest):
            count = latest[day][agency]
            prior = [
                n for published, n in history[agency, day.weekday()].items() if published < day
            ]
            expected = float(median(prior) if prior else latest[baseline][agency])
            ready &= all(lo <= day <= hi for lo, hi in intervals)
            ready &= expected > 0 and abs(count - expected) <= TOLERANCE * expected
            ready &= (day - baseline).days <= FORWARD_LIMIT
            result.append((day, agency, count, expected, ready))
    return spark.createDataFrame(result, READY_SCHEMA)

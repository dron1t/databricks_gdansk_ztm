from collections import defaultdict
from datetime import date
from statistics import median

from tests.invariants.l01 import payload


def assert_staleness(frame, *, collected=False):
    from ztm.collector.endpoints import registry

    rows = frame.collect()
    assert {r.endpoint for r in rows} == set(registry())
    assert len(rows) == len(registry())
    assert any(r.last_seen is not None for r in rows) == collected
    for r in rows:
        if r.last_seen is None:
            assert r.staleness_seconds is None
            assert r.is_stale
        else:
            assert r.staleness_seconds >= 0
            assert r.is_stale == (r.staleness_seconds > registry()[r.endpoint].min_interval_s)


def assert_summary(updates, html):
    assert updates
    assert len(updates) == html.count("/resource/")
    for resource, stamp in updates.items():
        assert resource in html
        assert stamp.tzinfo is not None
        assert stamp.strftime("%Y-%m-%d %H:%M:%S") in html


def assert_readiness(result, files, span):
    from ztm.schemas.silver import FORWARD_LIMIT, TOLERANCE

    spans = payload(span)["stopTimesSpans"]
    history = defaultdict(dict)
    for path in files:
        snapshot = payload(path)
        # One observation per actual publication day, ignoring provisional counts.
        first = min(snapshot)
        day = date.fromisoformat(first)
        history[day.weekday()][day] = len(snapshot[first]["stops"])
    rows = result.orderBy("date").collect()
    assert len(rows) == len(snapshot)
    first = rows[0].date
    allowed = True
    for row in rows:
        assert row.agency_id is None
        assert row.rows == len(snapshot[row.date.isoformat()]["stops"])
        prior = [n for day, n in history[row.date.weekday()].items() if day < row.date]
        expected = median(prior) if prior else rows[0].rows
        assert row.expected_rows == expected
        covered = all(s["startDate"] <= row.date.isoformat() <= s["endDate"] for s in spans)
        allowed &= bool(spans) and covered and (row.date - first).days <= FORWARD_LIMIT
        allowed &= expected > 0 and abs(row.rows - expected) <= TOLERANCE * expected
        assert row.is_complete == allowed


def assert_route_windows(result, routes, span):
    from collections import Counter

    snapshot = payload(routes)
    spans = {s["agencyId"]: s for s in payload(span)["stopTimesSpans"]}
    counts = {
        day: Counter(r["agencyId"] for r in block["routes"]) for day, block in snapshot.items()
    }
    agencies = set(spans).union(*counts.values())
    rows = result.orderBy("date").collect()
    assert len(rows) == len(agencies) * len(counts)
    closed = set()
    for row in rows:
        day = row.date.isoformat()
        assert row.rows == counts[day][row.agency_id]
        if row.is_complete:
            window = spans[row.agency_id]
            assert window["startDate"] <= day <= window["endDate"]
            assert row.agency_id not in closed
        else:
            closed.add(row.agency_id)

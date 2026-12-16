import gzip
import json

from tests.invariants.l01 import payload


def assert_agencies(agencies, topology, files):
    raw = [a for path in files for a in payload(path)["agency"]]
    assert {r.agency_id for r in agencies.collect()} == {a["agencyId"] for a in raw}
    assert agencies.count() == len(raw)
    assert topology.count() == sum(
        len((a.get("topologyVersions") or {}).get("topologies") or []) for a in raw
    )
    assert topology.join(agencies, "agency_id", "left_anti").isEmpty()


def assert_categories(frame, path):
    with gzip.open(path, "rt", encoding="utf-8-sig") as stream:
        raw = json.load(stream)
    assert set(frame.columns) == set(raw)
    assert not any(c.startswith("\ufeff") for c in frame.columns)
    assert len(frame.first().results) == len(raw["results"])


def assert_spans(frame, path):
    actual = {(r.agency_id, str(r.start_date), str(r.end_date)) for r in frame.collect()}
    expected = {
        (r["agencyId"], r["startDate"], r["endDate"]) for r in payload(path)["stopTimesSpans"]
    }
    assert actual == expected

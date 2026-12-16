import gzip
from datetime import UTC, datetime

import pytest

from lessons.lesson_06 import solution
from tests.invariants.l06 import (
    assert_readiness,
    assert_route_windows,
    assert_staleness,
    assert_summary,
)


def test_registry_includes_unseen_sources(spark, tmp_path):
    assert_staleness(solution.source_staleness(spark, datetime.now(UTC), tmp_path))


@pytest.mark.requires_data("summary")
def test_publication_timestamps(spark, raw_files, raw_path):
    with gzip.open(raw_files("summary")[-1], "rt", encoding="utf-8-sig") as stream:
        html = stream.read()
    assert_summary(solution.parse_summary_html(html), html)
    assert_staleness(solution.source_staleness(spark, datetime.now(UTC), raw_path), collected=True)


@pytest.mark.requires_data("stops")
@pytest.mark.requires_data("stoptimesspan")
def test_forward_stop_coverage(spark, raw_files, raw_path):
    result = solution.snapshot_readiness(spark, "stops", raw_path)
    assert_readiness(result, raw_files("stops"), raw_files("stoptimesspan")[-1])


@pytest.mark.requires_data("routes")
@pytest.mark.requires_data("stoptimesspan")
def test_routes_by_agency(spark, raw_files, raw_path):
    result = solution.snapshot_readiness(spark, "routes", raw_path)
    assert_route_windows(result, raw_files("routes")[-1], raw_files("stoptimesspan")[-1])

from statistics import median_low

import pytest
from pyspark.sql import functions as F

from lessons.lesson_09 import solution
from tests.invariants.l09 import assert_latest, assert_punctuality, assert_segments, assert_window

TRIP = ["service_date", "route_id", "trip_id", "scheduled_trip_start_time"]


@pytest.fixture
def observations(spark, raw_files):
    from ztm.lib.observations import read_departures

    paths = raw_files("departures")
    sample = list(dict.fromkeys([paths[0], paths[median_low(range(len(paths)))], paths[-1]]))
    return (
        read_departures(spark, sample)
        .withColumn(
            "service_date",
            F.to_date(F.from_utc_timestamp("scheduled_trip_start_time", "Europe/Warsaw")),
        )
        .dropna(subset=[*TRIP, "delay_seconds", "observed_at", "stop_id"])
    )


@pytest.mark.requires_data("departures")
def test_latest_per_stop(observations):
    keys = [*TRIP, "stop_id"]
    assert_latest(observations, solution.latest_observation_per_grain(observations, keys), keys)


@pytest.mark.requires_data("departures")
def test_ordered_delays(observations):
    latest = solution.latest_observation_per_grain(observations, [*TRIP, "stop_id"])
    assert_window(latest, solution.delay_delta(latest, TRIP), TRIP)


@pytest.mark.requires_data("departures")
def test_gaps_and_islands(observations):
    keys = ["route_id", "trip_id"]
    assert_segments(observations, solution.segment_trips_by_gap(observations, keys), keys)


@pytest.mark.requires_data("stop_times")
@pytest.mark.requires_data("departures")
def test_trip_snapshot(spark, observations, raw_files):
    from ztm.lib.timeutil import read_stop_times

    files = raw_files("stop_times")
    # Prefer a matching route and service day over an incompletely published future feed.
    observed = {
        (row.service_date, row.route_id)
        for row in observations.select("service_date", "route_id").distinct().collect()
    }
    candidates = {(f"service_date={day}", f"route_id={route}") for day, route in observed}
    selected = next(
        (p for p in reversed(files) if (p.parent.name, p.parent.parent.name) in candidates),
        files[-1],
    )
    plan = read_stop_times(spark, [selected])
    assert_punctuality(observations, plan, solution.fct_trip_punctuality(observations, plan), TRIP)


def test_reject_unpartitioned_islands():
    with pytest.raises(ValueError):
        solution.segment_trips_by_gap(None, [])

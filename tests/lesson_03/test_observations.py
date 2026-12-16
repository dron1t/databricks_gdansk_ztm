import pytest

from lessons.lesson_03 import solution
from tests.invariants.l03 import assert_codes, assert_observations
from ztm.lib.bronze import build_bronze_vehicle_position


def test_empty_observations_have_stable_type(spark, tmp_path):
    gps = build_bronze_vehicle_position(spark, tmp_path)
    departures = solution.read_departures(spark, tmp_path)
    assert_codes(solution.conform_observations(gps, departures))


@pytest.mark.requires_data("gps_positions")
@pytest.mark.requires_data("departures")
def test_cross_feed_union(spark, raw_files):
    gps = build_bronze_vehicle_position(spark, raw_files("gps_positions")[-1:])
    departure_file = raw_files("departures")[-1]
    departures = solution.read_departures(spark, [departure_file])
    for frame in (gps, departures):
        assert_codes(solution.normalize_vehicle_code(frame))
    assert_observations(
        solution.conform_observations(gps, departures), gps, departures, departure_file
    )

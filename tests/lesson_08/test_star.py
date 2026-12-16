import pytest

from lessons.lesson_08 import solution
from tests.invariants.l08 import assert_star


def test_minute_dimension(spark):
    from tests.invariants.l08 import assert_clock

    assert_clock(solution.dim_time_of_day(spark))


@pytest.mark.requires_data("departures")
@pytest.mark.requires_data("gps_positions")
@pytest.mark.requires_data("stops")
@pytest.mark.requires_data("routes")
@pytest.mark.requires_data("trips")
@pytest.mark.requires_data("agencies")
@pytest.mark.requires_data("kategorie")
@pytest.mark.requires_data("stoptimesspan")
@pytest.mark.requires_data("stop_times")
def test_star(spark, raw_path, tmp_path):
    for path in raw_path.glob("endpoint=*/**/*.json.gz"):
        link = tmp_path / path.relative_to(raw_path)
        link.parent.mkdir(parents=True, exist_ok=True)
        link.symlink_to(path)
    raw_path = tmp_path
    model = solution.build_star(spark, raw_path)
    from ztm.lib.observations import read_departures

    model["silver_departures"] = read_departures(spark, raw_path)
    assert_star(model)

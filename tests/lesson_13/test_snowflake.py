import pytest

from lessons.lesson_13 import solution
from tests.invariants.l13 import assert_equivalence, assert_vehicle_depth


def test_missing_dimensions():
    with pytest.raises(KeyError):
        solution.conform_star_to_snowflake({})


@pytest.fixture
def models(spark, raw_path):
    from ztm.lib.dims import build_star

    star = build_star(spark, raw_path)
    return star


ready = [
    pytest.mark.requires_data(name)
    for name in (
        "gps_positions",
        "departures",
        "stop_times",
        "routes",
        "trips",
        "agencies",
        "stops",
        "stoptimesspan",
        "kategorie",
    )
]


@pytest.mark.usefixtures("raw_path")
def test_models(models):
    assert_equivalence(models, solution.conform_star_to_snowflake(models))


@pytest.mark.optional_source("vehicle_db")
def test_fleet(models):
    assert_vehicle_depth(models, solution.conform_star_to_snowflake(models))


for mark in ready:
    mark(test_models)
    mark(test_fleet)

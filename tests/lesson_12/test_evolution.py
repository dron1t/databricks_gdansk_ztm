import pytest

from lessons.lesson_12 import solution
from tests.invariants.l12 import assert_evolution, assert_quarantine, assert_versions


def test_void_is_rejected_before_write(spark, tmp_path):
    empty = spark.sql("SELECT NULL AS tripId WHERE FALSE")
    with pytest.raises(TypeError):
        solution.evolve_bronze(spark, tmp_path / "empty", empty, "add")


@pytest.mark.requires_data("gps_positions")
@pytest.mark.requires_data("gps_positions_v1")
def test_compare_version_keys(raw_files):
    paths = [raw_files(name)[-1] for name in ("gps_positions_v1", "gps_positions")]
    assert_versions(solution.compare_gps_versions, paths)


@pytest.mark.requires_data("gps_positions")
@pytest.mark.requires_data("departures")
def test_additive_history_and_conflicting_codes(spark, tmp_path, raw_files):
    assert_evolution(spark, solution, raw_files, tmp_path / "bronze")


@pytest.mark.requires_data("gps_positions")
def test_rescue_non_numeric_codes(spark, raw_files):
    assert_quarantine(spark, solution, raw_files("gps_positions")[-1])

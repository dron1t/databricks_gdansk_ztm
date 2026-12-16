import pytest

from lessons.lesson_15 import solution
from tests.invariants.l15 import assert_layout, assert_tuning


def test_tune_shuffle_partitions(spark):
    assert_tuning(spark, solution)


@pytest.mark.requires_data("gps_positions")
def test_layout_scan_and_broadcast(spark, tmp_path, raw_files):
    assert_layout(spark, solution, raw_files("gps_positions")[-1], tmp_path / "layout")

import pytest

from lessons.lesson_11 import solution
from lessons.lesson_11.constants import MIN_SNAPSHOTS
from tests.invariants.l11 import assert_append_and_state, assert_stateful_schema
from ztm.schemas.bronze import VEHICLE_POSITION_SCHEMA


def test_windowed_stream_contract(spark, tmp_path):
    source = spark.readStream.schema(VEHICLE_POSITION_SCHEMA).json(str(tmp_path))
    assert_stateful_schema(solution.windowed_delay_by_route(source))


@pytest.mark.requires_data("gps_positions", min_files=MIN_SNAPSHOTS, min_span_hours=1)
def test_append_and_late_data(spark, tmp_path, raw_files):
    files = raw_files("gps_positions")
    assert_append_and_state(spark, solution, files, tmp_path)


@pytest.mark.requires_data("gps_positions", min_files=MIN_SNAPSHOTS)
def test_short_replay(spark, tmp_path, raw_files):
    from lessons.lesson_11.constants import SHORT_WATERMARK_SECONDS, SHORT_WINDOW_SECONDS

    assert_append_and_state(
        spark,
        solution,
        raw_files("gps_positions"),
        tmp_path,
        SHORT_WATERMARK_SECONDS,
        SHORT_WINDOW_SECONDS,
    )

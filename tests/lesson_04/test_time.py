import pytest
from pyspark.sql import functions as F

from lessons.lesson_04 import solution
from tests.invariants.l04 import assert_offsets, assert_service_calendar, assert_ztm_instants


def test_warsaw_day_lengths(spark):
    assert_service_calendar(spark, solution.service_day)


@pytest.mark.requires_data("stop_times")
def test_service_offsets_and_static_updates(spark, raw_files):
    schedule = solution.read_stop_times(spark, raw_files("stop_times")[:1])
    assert_offsets(schedule, solution.ole_time_to_offset_seconds)
    assert_ztm_instants(schedule, solution.parse_ztm_timestamp, "static")


@pytest.mark.requires_data("gps_positions")
def test_utc_updates(spark, raw_files):
    raw = (
        spark.read.schema("lastUpdate STRING")
        .option("multiLine", True)
        .json(str(raw_files("gps_positions")[-1]))
    )
    assert_ztm_instants(
        raw.select(F.col("lastUpdate").alias("last_update")), solution.parse_ztm_timestamp, "live"
    )

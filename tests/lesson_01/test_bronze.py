import pytest

from lessons.lesson_01 import solution
from tests.invariants.l01 import assert_position_provenance
from tests.invariants.schema import assert_schema_conforms
from ztm.schemas.bronze import VEHICLE_POSITION_SCHEMA


def test_empty_landing_preserves_contract(spark, tmp_path):
    frame = solution.build_bronze_vehicle_position(spark, tmp_path)
    assert_schema_conforms(frame, VEHICLE_POSITION_SCHEMA)
    assert_position_provenance(frame, [])


@pytest.mark.requires_data("gps_positions")
def test_declared_schema_and_recount(spark, raw_files):
    files = raw_files("gps_positions")[:1]
    frame = solution.build_bronze_vehicle_position(spark, files)
    assert_schema_conforms(frame, VEHICLE_POSITION_SCHEMA)
    assert_position_provenance(frame, files)


@pytest.mark.requires_data("gps_positions")
def test_delta_round_trip(spark, raw_files, tmp_path):
    files = raw_files("gps_positions")[-1:]
    destination = tmp_path / "positions"
    solution.build_bronze_vehicle_position(spark, files, destination)
    saved = spark.read.format("delta").load(str(destination))
    assert_schema_conforms(saved, VEHICLE_POSITION_SCHEMA)
    assert_position_provenance(saved, files)

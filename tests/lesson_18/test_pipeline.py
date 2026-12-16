import pytest

from lessons.lesson_18 import solution
from tests.invariants.l18 import assert_events, assert_gold, assert_inputs


def test_pipeline_sources_resolve():
    assert_inputs(*solution.spec())


@pytest.mark.requires_data("departures")
@pytest.mark.requires_data("agencies")
@pytest.mark.requires_data("stop_times")
@pytest.mark.requires_data("kategorie")
@pytest.mark.requires_data("stoptimesspan")
@pytest.mark.requires_data("routes")
@pytest.mark.requires_data("stops")
@pytest.mark.requires_data("trips")
@pytest.mark.requires_data("gps_positions")
def test_dag_matches_lesson_eight(spark, raw_path, tmp_path):
    pytest.importorskip("grpc", reason="uv sync --extra dev --extra pipelines")
    assert_gold(*solution.execute_local(spark, raw_path, tmp_path))


@pytest.mark.databricks
@pytest.mark.requires_data("stops")
def test_auto_cdc_and_expectations(spark):
    assert_events(*solution.lakeflow(spark))

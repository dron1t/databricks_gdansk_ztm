import pytest

from lessons.lesson_17 import solution
from tests.invariants.l17 import assert_execution, assert_job


def test_serverless_file_arrival_chain():
    assert_job(solution.job())


@pytest.mark.databricks
@pytest.mark.requires_data("gps_positions")
@pytest.mark.requires_data("stops")
def test_replay_schema_restart_and_quarantine(raw_files):
    result = solution.exercise(raw_files("gps_positions")[-1], raw_files("stops")[-1])
    assert_execution(solution.job(), result)

import pytest

from lessons.lesson_10 import solution
from lessons.lesson_10.constants import RESTART_SNAPSHOTS
from tests.invariants.l10 import assert_stream_restart


@pytest.mark.requires_data("gps_positions", min_files=RESTART_SNAPSHOTS)
def test_restart_replay_and_batch_agreement(spark, raw_files, tmp_path):
    files = raw_files("gps_positions")
    assert_stream_restart(spark, solution, [files[0], files[-1]], tmp_path)


def test_empty_landing_is_a_typed_stream(spark, tmp_path):
    from tests.invariants.l10 import assert_stream_schema

    assert_stream_schema(solution.stream_bronze_positions(spark, tmp_path))

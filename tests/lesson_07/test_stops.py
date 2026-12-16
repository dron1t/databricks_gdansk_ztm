import pytest

from lessons.lesson_07 import solution
from tests.invariants.l07 import check_history


def test_missing_snapshot_is_not_a_delete(spark, tmp_path):
    with pytest.raises(FileNotFoundError):
        solution.build_dim_stop(spark, tmp_path, tmp_path / "dim")


@pytest.mark.requires_data("stops")
@pytest.mark.requires_data("stoptimesspan")
def test_ready_snapshots_and_replay(spark, raw_path, tmp_path):
    check_history(solution, spark, raw_path, tmp_path / "dim")

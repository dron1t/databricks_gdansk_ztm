import pytest

from lessons.lesson_14 import solution
from lessons.lesson_14.constants import HISTORY_DAYS
from tests.invariants.l14 import assert_cdf_rebuild


def test_cdf_rejects_negative_version(spark, tmp_path):
    with pytest.raises(ValueError):
        solution.scd2_from_cdf(spark, tmp_path, -1)


@pytest.mark.requires_data("stops", min_files=HISTORY_DAYS)
@pytest.mark.requires_data("stoptimesspan")
def test_incremental_history(spark, raw_path, raw_files, tmp_path):
    assert_cdf_rebuild(solution, spark, raw_path, raw_files("stops"), tmp_path)


@pytest.mark.requires_data("stops")
@pytest.mark.requires_data("stoptimesspan")
def test_first_cdf_publication(spark, raw_path, raw_files, tmp_path):
    assert_cdf_rebuild(solution, spark, raw_path, raw_files("stops")[:1], tmp_path, required=1)

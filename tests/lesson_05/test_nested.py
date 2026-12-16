import pytest

from lessons.lesson_05 import solution
from tests.invariants.l05 import assert_agencies, assert_categories, assert_spans


def test_empty_input_is_typed(spark):
    assert_agencies(*solution.flatten_agencies(spark, []), [])


@pytest.mark.requires_data("agencies")
def test_no_missing_parents_or_extra_versions(spark, raw_files):
    files = raw_files("agencies")[-1:]
    assert_agencies(*solution.flatten_agencies(spark, files), files)


@pytest.mark.requires_data("kategorie")
def test_bom_safe_columns(spark, raw_files):
    path = raw_files("kategorie")[-1]
    assert_categories(solution.read_bom_json(spark, path), path)


@pytest.mark.requires_data("stoptimesspan")
def test_published_intervals(spark, raw_files):
    path = raw_files("stoptimesspan")[-1]
    assert_spans(solution.read_spans(spark, path), path)

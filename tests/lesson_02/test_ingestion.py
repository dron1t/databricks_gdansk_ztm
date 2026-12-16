import pytest

from lessons.lesson_02 import solution
from tests.invariants.determinism import assert_recompute_agrees
from tests.invariants.l02 import assert_ledger_covers


def test_no_input_initializes_empty_tables(spark, tmp_path):
    target = tmp_path / "positions"
    solution.ingest_new_files(spark, [], target)
    assert_ledger_covers(spark, target, [])


@pytest.mark.requires_data("gps_positions")
def test_retry_increment_and_recovery(spark, raw_files, tmp_path):
    files = raw_files("gps_positions")
    # Keep the same bounded input even while the collector appends new files.
    batch = list(dict.fromkeys([files[0], files[-1]]))
    target = tmp_path / "positions"
    solution.ingest_new_files(spark, batch[:1], target)
    solution.ingest_new_files(spark, batch, target)
    before = spark.read.format("delta").load(str(target)).localCheckpoint(eager=True)
    solution.ingest_new_files(spark, batch, target)
    assert_ledger_covers(spark, target, batch)
    assert_recompute_agrees(before, spark.read.format("delta").load(str(target)))

    # Simulate loss of this test's bronze table while its ledger survives.
    target.rename(tmp_path / "detached")
    solution.ingest_new_files(spark, batch, target)
    assert_recompute_agrees(before, spark.read.format("delta").load(str(target)))
    assert_ledger_covers(spark, target, batch)

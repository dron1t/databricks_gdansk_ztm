from datetime import date

import pytest

from lessons.lesson_16 import solution
from tests.invariants.l16 import assert_namespace, assert_partition_plan, assert_workspace, snapshot


def test_grants_are_scoped_to_the_group():
    assert_namespace(solution.setup_sql("data analysts"))
    with pytest.raises(ValueError):
        solution.setup_sql("unsafe`name")


@pytest.mark.requires_data("gps_positions")
def test_upload_plan_preserves_partition_keys(raw_path, raw_files):
    sample = raw_files("gps_positions")[0]
    day = date.fromisoformat(
        next(p.split("=")[-1] for p in sample.parts if p.startswith("ingest_date="))
    )
    assert_partition_plan(
        raw_path, sample, solution.plan(raw_path, day), solution.plan(raw_path, date.max)
    )


@pytest.mark.databricks
@pytest.mark.requires_data("gps_positions")
def test_volume_bytes_catalog_and_lineage(raw_path, tmp_path):
    snapshot(raw_path, tmp_path)
    assert_workspace(tmp_path, *solution.provision(tmp_path))

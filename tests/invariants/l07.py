from datetime import timedelta

import pytest

from tests.invariants.determinism import assert_recompute_agrees
from tests.invariants.scd2 import assert_scd2_intervals
from ztm.schemas.gold import STOP_ATTRIBUTES


def check_history(solution, spark, raw, target):
    first = solution.build_dim_stop(spark, raw, target)
    from pyspark.sql import functions as F

    from ztm.lib.scd2 import stop_snapshots

    snapshots = list(stop_snapshots(spark, raw))
    if not snapshots:
        pytest.skip("No complete publication. Run ztm-collect once after next daily update")
    assert not first.isEmpty()
    assert_scd2_intervals(first, "stop_id")
    assert first.groupBy("stop_id").count().where(F.col("count") > len(snapshots)).isEmpty()
    assert first.filter("_sk=-1").count() == 1
    day, source = snapshots[-1]
    normal = first.where("_sk != -1")
    assert_recompute_agrees(
        normal,
        solution.apply_scd2(spark, target, source, "stop_id", STOP_ATTRIBUTES, day).where(
            "_sk != -1"
        ),
    )
    with pytest.raises(ValueError):
        solution.apply_scd2(
            spark, target, source, "stop_id", STOP_ATTRIBUTES, day - timedelta(days=1)
        )
    # Comparing all versions to a digest excluding the publication date catches false changes.
    from ztm.schemas.gold import HASH_BITS

    expected = F.sha2(
        F.to_json(F.struct(*STOP_ATTRIBUTES), {"ignoreNullFields": "false"}), HASH_BITS
    )
    assert "date" not in STOP_ATTRIBUTES
    assert normal.where(~F.col("_attr_hash").eqNullSafe(expected)).isEmpty()

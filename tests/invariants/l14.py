import pytest

from lessons.lesson_14.constants import HISTORY_DAYS
from tests.invariants.determinism import assert_recompute_agrees
from tests.invariants.scd2 import assert_scd2_intervals
from ztm.schemas.gold import STOP_ATTRIBUTES


def assert_cdf_rebuild(solution, spark, raw, files, tmp, required=HISTORY_DAYS):
    from datetime import date

    from pyspark.sql import functions as F

    from ztm.lib.scd2 import apply_scd2, stop_snapshots

    days = sorted({date.fromisoformat(p.parent.name.split("=")[-1]) for p in files})
    if len(days) < required:
        pytest.skip("ztm-collect loop --profile daily until three distinct publication days")
    path = str(tmp / "history")
    target = tmp / "reference"
    total = 0
    processed = set()
    for day in days:
        pair = next(stop_snapshots(spark, raw, as_of=day), None)
        if not pair or pair[0] in processed:
            continue
        effective, source = pair
        processed.add(effective)
        total += source.count()
        source.withColumn("effective_date", F.lit(effective)).write.format("delta").mode(
            "append"
        ).option("delta.enableChangeDataFeed", "true").save(path)
        reference = apply_scd2(spark, target, source, "stop_id", STOP_ATTRIBUTES, effective)
    if len(processed) < required:
        pytest.skip("Need three complete publications. Keep the daily profile running")
    actual = solution.scd2_from_cdf(spark, path, 0)
    assert_scd2_intervals(actual, "stop_id")
    assert_recompute_agrees(reference, actual)
    changes = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", 0)
        .load(path)
    )
    assert changes.where("_change_type='insert'").count() == total
    nk = source.first().stop_id
    missing = actual.where(~F.col("stop_id").eqNullSafe(nk))
    stub = solution.late_arriving_member(missing, nk)
    assert stub.where((F.col("stop_id") == nk) & F.col("is_current")).count() == 1
    assert_scd2_intervals(solution.late_arriving_member(stub, nk), "stop_id")
    repaired = solution.backfill_member(stub, actual.where(F.col("stop_id") == nk))
    assert_scd2_intervals(repaired, "stop_id")
    assert_recompute_agrees(actual, repaired)
    with pytest.raises(ValueError):
        solution.expire_missing_members(spark, target, source.limit(0), effective)

import pytest
from delta.tables import DeltaTable
from pyspark.sql import functions as F


def assert_tuning(spark, lesson):
    name = "spark.sql.shuffle.partitions"
    previous = spark.conf.get(name)
    try:
        lesson.tune_shuffle_partitions(spark, 1)
        assert int(spark.conf.get(name)) == 1
        with pytest.raises(ValueError):
            lesson.tune_shuffle_partitions(spark, 0)
    finally:
        spark.conf.set(name, previous)


def _scan_count(df):
    df.collect()
    plan = df._jdf.queryExecution().executedPlan()
    if plan.nodeName() == "AdaptiveSparkPlan":
        plan = plan.executedPlan()
    # Read Spark's actual scan counter after execution. Delta inputFiles() lists the snapshot.
    nodes = [plan]
    while nodes:
        node = nodes.pop()
        if node.metrics().contains("numFiles"):
            return node.metrics().apply("numFiles").value()
        children = node.children().iterator()
        while children.hasNext():
            nodes.append(children.next())
    raise AssertionError(plan.toString())


def assert_layout(spark, lesson, file, path):
    from tests.invariants.determinism import assert_recompute_agrees
    from ztm.lib.bronze import build_bronze_vehicle_position

    source = build_bronze_vehicle_position(spark, [file]).dropna(subset=["vehicle_id"])
    if source.count() <= 1:
        pytest.skip("Collect a GPS snapshot with multiple active vehicles")
    source.repartition(spark.sparkContext.defaultParallelism).write.format("delta").save(str(path))
    table = DeltaTable.forPath(spark, str(path))
    original = spark.read.format("delta").option("versionAsOf", 0).load(str(path))
    ranges = (
        original.groupBy(F.input_file_name())
        .agg(F.min("vehicle_id").alias("low"), F.max("vehicle_id").alias("high"))
        .collect()
    )
    low, high = max(r.low for r in ranges), min(r.high for r in ranges)
    if len(ranges) <= 1 or low > high:
        pytest.skip("Collect a larger GPS snapshot with overlapping file ranges")
    point = F.col("vehicle_id") == low
    scanned = _scan_count(original.filter(point))
    before = table.detail().first().numFiles
    lesson.compact(path, ["vehicle_id"])
    after = spark.read.format("delta").load(str(path))
    assert table.detail().first().numFiles < before
    assert _scan_count(after.filter(point)) < scanned
    assert_recompute_agrees(original, after)
    assert spark.sql(f"VACUUM delta.`{path}` DRY RUN").isEmpty()
    dimensions = source.select("vehicle_id", "vehicle_code").distinct()
    facts = after.drop("vehicle_code")
    result = lesson.with_broadcast_dims(facts, [(dimensions, "vehicle_id")])
    result.collect()
    assert "BroadcastHashJoin" in result._jdf.queryExecution().executedPlan().toString()
    assert_recompute_agrees(facts.join(dimensions, "vehicle_id", "left"), result)

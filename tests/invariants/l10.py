from shutil import copy2

from pyspark.sql import functions as F

from lessons.lesson_10.constants import STREAM_TIMEOUT_SECONDS


def finish(query):
    try:
        assert query.awaitTermination(STREAM_TIMEOUT_SECONDS), "AvailableNow query timed out"
        assert query.lastProgress is not None
        return query.lastProgress
    finally:
        if query.isActive:
            query.stop()


def assert_stream_restart(spark, lesson, files, root):
    from tests.invariants.determinism import assert_recompute_agrees
    from tests.invariants.grain import assert_unique_grain
    from ztm.lib.bronze import build_bronze_vehicle_position

    landing = root / "input" / "endpoint=gps_positions"
    landing.mkdir(parents=True)
    split = root / "split"
    single = root / "single"

    def run(target):
        source = lesson.stream_bronze_positions(spark, landing)
        assert source.isStreaming
        query = (
            source.writeStream.trigger(availableNow=True)
            .option("checkpointLocation", str(root / f"{target.name}-checkpoint"))
            .foreachBatch(lambda batch, epoch: lesson.upsert_silver_positions(batch, epoch, target))
            .start()
        )
        return finish(query)

    copy2(files[0], landing)
    initial = run(split)
    copy2(files[-1], landing)
    restarted = run(split)
    assert restarted["batchId"] > initial["batchId"]
    assert restarted["sources"][0]["endOffset"] != initial["sources"][0]["endOffset"]
    run(single)
    batch = build_bronze_vehicle_position(spark, sorted(landing.glob("*.json.gz")))
    grain = ["vehicle_id", "generated"]
    # Deterministic order even if two files share the same collection timestamp.
    expected = (
        batch.groupBy(*grain)
        .agg(F.max_by(F.struct("*"), F.struct("_ingested_at", "_source_file")).alias("r"))
        .select("r.*")
    )
    split_result = spark.read.format("delta").load(str(split))
    assert_unique_grain(split_result, grain)
    assert_recompute_agrees(expected, split_result.select(*expected.columns))
    assert_recompute_agrees(
        expected, spark.read.format("delta").load(str(single)).select(*expected.columns)
    )
    lesson.upsert_silver_positions(batch, restarted["batchId"], split)
    assert_recompute_agrees(
        expected, spark.read.format("delta").load(str(split)).select(*expected.columns)
    )


def assert_stream_schema(df):
    from ztm.schemas.bronze import VEHICLE_POSITION_SCHEMA

    assert df.isStreaming
    from tests.invariants.schema import assert_schema_conforms

    assert_schema_conforms(df, VEHICLE_POSITION_SCHEMA)

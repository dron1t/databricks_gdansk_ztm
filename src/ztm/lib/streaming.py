"""File discovery and a replay-safe foreachBatch sink."""

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

from ztm.config import Settings
from ztm.lib.bronze import flatten_positions
from ztm.schemas.bronze import GPS_SCHEMA


def stream_bronze_positions(spark, raw_path, max_files=100):
    if max_files < 1:
        raise ValueError("max_files must be positive")
    source = (
        spark.readStream.format("json")
        .schema(GPS_SCHEMA)
        .option("multiLine", True)
        .option("maxFilesPerTrigger", max_files)
        .option("pathGlobFilter", "*.json.gz")
        .load(str(raw_path))
    )
    return flatten_positions(source)


def upsert_silver_positions(batch_df, batch_id, path=None):
    """Order fixes by provenance, since batch ids are only local to one checkpoint."""
    path = str(path or Settings().data_root / "silver" / "vehicle_position")
    spark = batch_df.sparkSession
    order = Window.partitionBy("vehicle_id", "generated").orderBy(
        F.desc("_ingested_at"), F.desc("_source_file")
    )
    fixes = batch_df.withColumn("_rn", F.row_number().over(order)).filter("_rn = 1").drop("_rn")
    if not DeltaTable.isDeltaTable(spark, path):
        fixes.write.format("delta").save(path)
        return
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(fixes.alias("s"), "t.vehicle_id <=> s.vehicle_id AND t.generated <=> s.generated")
        .whenMatchedUpdateAll(
            condition="""
        s._ingested_at > t._ingested_at OR
        (s._ingested_at = t._ingested_at AND s._source_file > t._source_file)
     """
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

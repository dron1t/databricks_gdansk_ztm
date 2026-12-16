"""Process only the published day. Forward snapshots are partial."""

# ruff: noqa: F821
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table
@dp.expect_or_drop("known_stop", "stop_id IS NOT NULL AND effective_date IS NOT NULL")
def stop_changes():
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("cloudFiles.partitionColumns", "ingest_date")
        .option("wholetext", "true")
        .load("/Volumes/workspace/ztm_raw/landing/endpoint=stops/")
    )
    schema = "map<string,struct<stops:array<struct<stopId:bigint,stopName:string,zoneId:bigint,stopLat:double,stopLon:double>>>>"
    today = F.element_at(F.from_json("value", schema), F.col("ingest_date").cast("string"))
    return raw.select(
        F.to_date("ingest_date").alias("effective_date"), F.explode(today.stops).alias("s")
    ).selectExpr(
        "effective_date",
        "s.stopId as stop_id",
        "s.stopName as stop_name",
        "s.zoneId as zone_id",
        "s.stopLat as lat",
        "s.stopLon as lon",
    )


dp.create_streaming_table("dim_stop_history")
dp.create_auto_cdc_flow(
    target="dim_stop_history",
    source="stop_changes",
    keys=["stop_id"],
    sequence_by=F.col("effective_date"),
    except_column_list=["effective_date"],
    stored_as_scd_type=2,
)

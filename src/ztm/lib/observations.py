"""Preserve each observation, including scheduled departures without a vehicle."""

from pyspark.sql import functions as F

from ztm.lib.bronze import add_ingest_metadata, input_paths
from ztm.schemas.silver import DEPARTURE_FIELDS, DEPARTURES_SCHEMA


def read_departures(spark, raw_path):
    files = input_paths(raw_path, "departures")
    text = (
        spark.read.option("wholetext", True).text(files)
        if files
        else spark.createDataFrame([], "value string")
    )
    stops = add_ingest_metadata(text).select(
        F.explode(F.from_json("value", DEPARTURES_SCHEMA)).alias("stop", "data"),
        "_source_file",
        "_ingested_at",
        "_payload_sha",
    )
    rows = stops.select(
        F.col("stop").cast("long").alias("stop_id"),
        F.col("data.lastUpdate").alias("observed_at"),
        F.explode("data.departures").alias("d"),
        "_source_file",
        "_ingested_at",
        "_payload_sha",
    )
    return rows.select(
        "stop_id",
        "observed_at",
        *(F.col(f"d.{k}").alias(n) for k, n, _ in DEPARTURE_FIELDS),
        "_source_file",
        "_ingested_at",
        "_payload_sha",
    )


def normalize_vehicle_code(df):
    code = F.trim(F.col("vehicle_code").cast("string"))
    return df.withColumn("vehicle_code", F.when(~F.lower(code).isin("none", "null", ""), code))


def conform_observations(gps, departures):
    gps = normalize_vehicle_code(gps).withColumns(
        {"source": F.lit("gps"), "observed_at": F.col("last_update")}
    )
    departures = normalize_vehicle_code(departures).withColumn("source", F.lit("departures"))
    combined = gps.unionByName(departures, allowMissingColumns=True)
    # This provisional key is replaced by a dimension lookup in lesson 8.
    trip = F.when(F.col("trip_id").isNotNull(), F.xxhash64("route_id", "trip_id"))
    return combined.withColumn("trip_sk", F.coalesce(trip, F.lit(-1)))

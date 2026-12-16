"""Spark Pipelines injects the active Spark Connect session as spark."""

# ruff: noqa: F821
import os
from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from ztm.lib.facts import KEYS
from ztm.lib.timeutil import ole_time_to_offset_seconds, service_day
from ztm.schemas.gold import GRAINS

stage = Path(os.environ["ZTM_SDP_STAGE"])
location = str(stage / "departures")
# Pipeline query functions cannot call .schema, .columns or actions.
fields = spark.read.parquet(location).schema


@dp.table
def observed():
    return spark.readStream.schema(fields).parquet(location)


dp.create_streaming_table("silver_departures")


@dp.append_flow(target="silver_departures")
def append_observations():
    return spark.readStream.table("observed")


def register_dimension(name):
    @dp.materialized_view(name=name)
    def dimension():
        return spark.read.parquet(str(stage / name))


for path in sorted(stage.glob("dim_*")):
    register_dimension(path.name)


def latest(frame, table, *ordering):
    window = Window.partitionBy(*GRAINS[table]).orderBy(*ordering)
    return (
        frame.withColumn("_rank", F.row_number().over(window))
        .where("_rank=1")
        .selectExpr("* EXCEPT (_rank)")
    )


def conform(frame, *dimensions):
    for name in dimensions:
        keys = KEYS[name]
        surrogate = name + "_sk"
        members = spark.table("dim_" + name).where("is_current AND _sk <> -1")
        mapping = members.select(*keys, F.col("_sk").alias(surrogate))
        frame = frame.join(mapping, keys, "left").withColumn(
            surrogate, F.coalesce(F.col(surrogate), F.lit(-1))
        )
    return frame


@dp.materialized_view
def fct_departure_observation():
    observations = latest(
        spark.table("silver_departures"),
        "fct_departure_observation",
        F.desc("_ingested_at"),
        "_source_file",
        "departure_id",
    )
    local = F.from_utc_timestamp("observed_at", "Europe/Warsaw")
    valid = observations.where("observed_at IS NOT NULL AND stop_id IS NOT NULL").withColumns(
        {
            "minute": F.hour(local) * 60 + F.minute(local),
            "service_date": service_day(F.col("observed_at")),
            "minutes_to_departure": (
                F.unix_seconds("estimated_time") - F.unix_seconds("observed_at")
            )
            / 60,
            "estimated_minus_theoretical_s": F.unix_seconds("estimated_time")
            - F.unix_seconds("theoretical_time"),
        }
    )
    return conform(valid, "stop", "route", "trip", "vehicle", "date", "time_of_day")


@dp.materialized_view
def fct_vehicle_position():
    positions = latest(
        spark.read.parquet(str(stage / "positions")),
        "fct_vehicle_position",
        F.desc("_ingested_at"),
        "_source_file",
    )
    return conform(positions, "route", "trip", "vehicle")


@dp.materialized_view
def fct_scheduled_stop_time():
    schedule = latest(
        spark.read.parquet(str(stage / "plan")),
        "fct_scheduled_stop_time",
        F.desc("last_update"),
        "stop_id",
    )
    plan = schedule.withColumn(
        "scheduled_offset_seconds", ole_time_to_offset_seconds(F.col("departure_time"))
    )
    return conform(plan, "stop", "route", "trip", "date")

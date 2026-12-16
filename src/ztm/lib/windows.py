"""Ordered observations and one punctuality snapshot per service trip."""

from pyspark.sql import Window
from pyspark.sql import functions as F


def latest_observation_per_grain(df, keys):
    if not keys:
        raise ValueError("Supply the business grain")
    by_age = Window.partitionBy(*keys).orderBy(
        F.desc("observed_at"),
        F.desc("departure_id"),
        F.desc("delay_seconds"),
        F.desc("_source_file"),
    )
    return df.withColumn("_rn", F.row_number().over(by_age)).filter("_rn = 1").drop("_rn")


def delay_delta(df, keys):
    order = Window.partitionBy(*keys).orderBy("observed_at", "stop_id")
    prefix = order.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    return (
        df.withColumn("previous_delay_s", F.lag("delay_seconds").over(order))
        .withColumn("delta_s", F.col("delay_seconds") - F.col("previous_delay_s"))
        .withColumn("running_abs_delay_s", F.sum(F.abs("delay_seconds")).over(prefix))
    )


def segment_trips_by_gap(df, keys, gap_minutes=30):
    if not keys or gap_minutes < 0:
        raise ValueError("A partition key and a nonnegative gap are required")
    order = Window.partitionBy(*keys).orderBy(
        "observed_at", "stop_id", "departure_id", "_source_file"
    )
    ts = F.unix_micros("observed_at")
    prior = F.lag(ts).over(order)
    start = prior.isNull() | (ts - prior > gap_minutes * 60_000_000)
    return (
        df.withColumn("_start", start.cast("long"))
        .withColumn(
            "segment_id", F.sum("_start").over(order.rowsBetween(Window.unboundedPreceding, 0))
        )
        .drop("_start")
    )


def fct_trip_punctuality(observations, plan):
    keys = ["service_date", "route_id", "trip_id", "scheduled_trip_start_time"]
    usable = observations.dropna(subset=[*keys, "delay_seconds", "observed_at", "stop_id"])
    latest = latest_observation_per_grain(usable, [*keys, "stop_id"])
    order = Window.partitionBy(*keys).orderBy("observed_at", "stop_id")
    whole = order.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    trips = (
        latest.withColumn("first_delay_s", F.first("delay_seconds").over(whole))
        .withColumn("last_delay_s", F.last("delay_seconds").over(whole))
        .withColumn("max_delay_s", F.max("delay_seconds").over(whole))
        .withColumn("stops_observed", F.count("*").over(whole))
        .withColumn("_rank", F.row_number().over(order))
        .filter("_rank = 1")
        .select(*keys, "first_delay_s", "last_delay_s", "max_delay_s", "stops_observed")
    )
    schedule = plan.groupBy(*keys[:-1]).agg(F.countDistinct("stop_id").alias("stops_scheduled"))
    return (
        trips.join(schedule, keys[:-1], "left")
        .withColumn("delay_recovered_s", F.col("first_delay_s") - F.col("last_delay_s"))
        .withColumn(
            "coverage_pct", F.try_divide(F.col("stops_observed") * 100, F.col("stops_scheduled"))
        )
    )

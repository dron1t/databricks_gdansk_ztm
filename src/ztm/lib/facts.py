"""Conform natural keys to current members at a single snapshot boundary."""

from pyspark.sql import Window
from pyspark.sql import functions as F

from ztm.lib.timeutil import ole_time_to_offset_seconds, service_day
from ztm.schemas.gold import GRAINS

KEYS = {
    "stop": ["stop_id"],
    "route": ["route_id"],
    "trip": ["route_id", "trip_id"],
    "vehicle": ["vehicle_id"],
    "date": ["service_date"],
    "time_of_day": ["minute"],
}


def lookups(frame, dims):
    for name, keys in KEYS.items():
        if not set(keys) <= set(frame.columns):
            continue
        key = name + "_sk"
        mapping = (
            dims["dim_" + name]
            .where("is_current and _sk != -1")
            .select(*keys, F.col("_sk").alias(key))
        )
        frame = frame.join(F.broadcast(mapping), keys, "left").fillna({key: -1})
    return frame


def departure_fact(departures, dims):
    keys = GRAINS["fct_departure_observation"]
    window = Window.partitionBy(*keys).orderBy(
        F.desc("_ingested_at"), "_source_file", "departure_id"
    )
    ranked = departures.withColumn("_rank", F.row_number().over(window))
    valid = (F.col("_rank") == 1) & F.col("observed_at").isNotNull() & F.col("stop_id").isNotNull()
    local = F.from_utc_timestamp("observed_at", "Europe/Warsaw")
    frame = (
        ranked.where(valid)
        .drop("_rank")
        .withColumns(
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
    )
    return lookups(frame, dims), ranked.where(~valid).drop("_rank")


def other_facts(positions, plan, dims):
    def latest(df, table, order):
        w = Window.partitionBy(*GRAINS[table]).orderBy(*order)
        return df.withColumn("_rank", F.row_number().over(w)).where("_rank=1").drop("_rank")

    gps = latest(positions, "fct_vehicle_position", [F.desc("_ingested_at"), "_source_file"])
    schedule = latest(plan, "fct_scheduled_stop_time", [F.desc("last_update"), "stop_id"])
    schedule = schedule.withColumn(
        "scheduled_offset_seconds", ole_time_to_offset_seconds(F.col("departure_time"))
    )
    return {
        "fct_vehicle_position": lookups(gps, dims),
        "fct_scheduled_stop_time": lookups(schedule, dims),
    }

"""Civil time rules for Gdańsk service and OLE schedule values."""

from pyspark.sql import functions as F

from ztm.lib.bronze import input_paths

STOP_TIMES = """lastUpdate STRING, stopTimes ARRAY<STRUCT<
    date:DATE, routeId:BIGINT, tripId:BIGINT, variantId:BIGINT, stopId:BIGINT,
    stopSequence:BIGINT, departureTime:STRING, arrivalTime:STRING, passenger:BOOLEAN,
    onDemand:INT, topologyVersionId:BIGINT, agencyId:BIGINT, pickupType:INT,
    busServiceName:STRING, `order`:INT,
    dropOffType:INT, shapeDistTraveled:DOUBLE, timepoint:INT>>"""


def read_stop_times(spark, raw_path):
    files = input_paths(raw_path, "stop_times")
    raw = spark.read.schema(STOP_TIMES).option("multiLine", True).json(files)
    return raw.select("lastUpdate", F.explode("stopTimes").alias("s")).selectExpr(
        "lastUpdate AS last_update",
        "s.date AS service_date",
        "s.routeId AS route_id",
        "s.tripId AS trip_id",
        "s.variantId AS variant_id",
        "s.stopId AS stop_id",
        "s.stopSequence AS stop_sequence",
        "s.departureTime AS departure_time",
        "s.arrivalTime AS arrival_time",
        "s.passenger AS is_passenger_stop",
        "s.onDemand = 1 AS is_on_demand",
        "s.topologyVersionId AS topology_version_id",
        "s.agencyId AS agency_id",
        "s.pickupType AS pickup_type",
        "s.dropOffType AS drop_off_type",
        "s.busServiceName AS bus_service_name",
        "s.`order` AS service_order",
        "s.shapeDistTraveled AS shape_dist_traveled",
        "s.timepoint",
    )


def parse_ztm_timestamp(col, feed_kind):
    if feed_kind == "live":
        return F.to_timestamp(col)
    if feed_kind == "static":
        return F.to_utc_timestamp(F.to_timestamp(col, "yyyy-MM-dd HH:mm:ss"), "Europe/Warsaw")
    raise ValueError(f"Unknown feed kind {feed_kind!r}")


def ole_time_to_offset_seconds(col):
    # Both operands use the UTC session clock. Historical Warsaw offsets are irrelevant.
    return F.unix_seconds(F.to_timestamp(col)) - F.unix_seconds(
        F.lit("1899-12-30").cast("timestamp")
    )


def service_day(ts, tz="Europe/Warsaw"):
    return F.to_date(F.from_utc_timestamp(ts, tz))

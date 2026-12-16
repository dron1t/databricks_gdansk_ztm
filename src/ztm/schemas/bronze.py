"""Wire and Delta contracts for the GPS feed.

Delta columns are nullable. Required metadata is a data-quality constraint.
"""

from pyspark.sql.types import ArrayType, DoubleType, LongType, StringType, StructType, TimestampType

# Wire key, canonical name, explicit Spark type.
POSITION_FIELDS = (
    ("generated", "generated", TimestampType()),
    ("routeShortName", "route_short_name", StringType()),
    ("tripId", "trip_id", LongType()),
    ("routeId", "route_id", LongType()),
    ("headsign", "headsign", StringType()),
    ("vehicleCode", "vehicle_code", StringType()),
    ("vehicleService", "vehicle_service", StringType()),
    ("vehicleId", "vehicle_id", LongType()),
    ("speed", "speed_kmh", DoubleType()),
    ("direction", "heading_deg", LongType()),
    ("delay", "delay_seconds", LongType()),
    ("scheduledTripStartTime", "scheduled_trip_start_time", TimestampType()),
    ("lat", "lat", DoubleType()),
    ("lon", "lon", DoubleType()),
    ("gpsQuality", "gps_quality", LongType()),
)

_vehicle = StructType()
VEHICLE_POSITION_SCHEMA = StructType()
for key, name, dtype in POSITION_FIELDS:
    _vehicle.add(key, dtype)
    VEHICLE_POSITION_SCHEMA.add(name, dtype)

GPS_SCHEMA = StructType().add("lastUpdate", TimestampType()).add("vehicles", ArrayType(_vehicle))
VEHICLE_POSITION_SCHEMA.add("last_update", TimestampType()).add("_source_file", StringType()).add(
    "_ingested_at", TimestampType()
).add("_payload_sha", StringType())

"""The variable keys of the departures object are stop IDs."""

from pyspark.sql.types import ArrayType, LongType, MapType, StringType, StructType, TimestampType

# Snapshot admission policy. D+3 and beyond always remain provisional.
TOLERANCE = 0.03
FORWARD_LIMIT = 2

DEPARTURE_FIELDS = (
    ("id", "departure_id", StringType()),
    ("delayInSeconds", "delay_seconds", LongType()),
    ("estimatedTime", "estimated_time", TimestampType()),
    ("headsign", "headsign", StringType()),
    ("routeId", "route_id", LongType()),
    ("routeShortName", "route_short_name", StringType()),
    ("scheduledTripStartTime", "scheduled_trip_start_time", TimestampType()),
    ("tripId", "trip_id", LongType()),
    ("status", "status", StringType()),
    ("theoreticalTime", "theoretical_time", TimestampType()),
    ("timestamp", "reported_at", TimestampType()),
    ("trip", "trip", LongType()),
    ("vehicleCode", "vehicle_code", LongType()),
    ("vehicleId", "vehicle_id", LongType()),
    ("vehicleService", "vehicle_service", StringType()),
)
_item = StructType()
for key, _, dtype in DEPARTURE_FIELDS:
    _item.add(key, dtype)
DEPARTURES_SCHEMA = MapType(
    StringType(),
    StructType().add("lastUpdate", TimestampType()).add("departures", ArrayType(_item)),
)

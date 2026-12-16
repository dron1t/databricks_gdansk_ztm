from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import Window
from pyspark.sql import functions as F

WARSAW = "Europe/Warsaw"


def assert_service_calendar(spark, service_day):
    # Derive the entire civil calendar from the current year, independent of the feed.
    year = date.today().year
    start = datetime(year, 1, 1, tzinfo=ZoneInfo(WARSAW))
    end = start.replace(year=year + 1)
    hour = int(timedelta(hours=1).total_seconds())
    instants = spark.range(int(start.timestamp()), int(end.timestamp()), hour)
    calendar = instants.select(service_day(F.timestamp_seconds("id"), WARSAW).alias("day"))
    daily = {r.day: r["count"] for r in calendar.groupBy("day").count().collect()}
    expected = {}
    while start < end:
        tomorrow = start + timedelta(days=1)
        expected[start.date()] = (tomorrow.timestamp() - start.timestamp()) / hour
        start = tomorrow
    assert daily == expected


def assert_ztm_instants(frame, parse, kind):
    from_zone = ZoneInfo(WARSAW) if kind == "static" else UTC
    pairs = frame.select("last_update", parse(F.col("last_update"), kind).alias("utc")).distinct()
    for row in pairs.select("last_update", F.unix_seconds("utc").alias("instant")).collect():
        source = datetime.fromisoformat(row.last_update)
        assert row.instant == source.replace(tzinfo=from_zone).timestamp()
        local = datetime.fromtimestamp(row.instant, UTC).astimezone(ZoneInfo(WARSAW))
        assert local.astimezone(UTC).timestamp() == row.instant


def assert_offsets(schedule, offset):
    order = Window.partitionBy(
        "service_date", "route_id", "trip_id", "variant_id", "bus_service_name", "service_order"
    ).orderBy("stop_sequence")
    actual = schedule.withColumn("offset_s", offset(F.col("departure_time"))).withColumn(
        "prior", F.lag("offset_s").over(order)
    )
    assert not actual.isEmpty()
    assert actual.where("offset_s IS NULL OR prior > offset_s").isEmpty()
    epoch = datetime.fromisoformat("1899-12-30")
    for row in actual.select("departure_time", "offset_s").distinct().collect():
        assert row.offset_s == (datetime.fromisoformat(row.departure_time) - epoch).total_seconds()

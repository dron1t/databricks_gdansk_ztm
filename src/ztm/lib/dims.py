"""Dimension builders for the latest complete publication."""

from datetime import date

from pyspark.sql import functions as F

from ztm.lib.bronze import build_bronze_vehicle_position, input_paths
from ztm.lib.facts import departure_fact, other_facts
from ztm.lib.nested import flatten_agencies, read_bom_json
from ztm.lib.observations import read_departures
from ztm.lib.scd2 import dated_feed, stop_snapshots, version_rows, with_unknown
from ztm.lib.timeutil import read_stop_times, service_day
from ztm.schemas.gold import STOP_ATTRIBUTES


def dimension(frame, keys, day):
    attrs = [c for c in frame.columns if c not in keys and not c.startswith("_") and c != "date"]
    return with_unknown(version_rows(frame, keys, attrs, day))


def dim_time_of_day(spark):
    clock = spark.range(24 * 60).selectExpr("cast(id as int) minute", "int(id/60) hour")
    clock = clock.withColumns(
        {
            "is_peak": F.expr("hour between 6 and 8 or hour between 15 and 17"),
            "service_period": F.expr(
                "case when hour<5 or hour>=23 then 'night' when hour<12 then 'morning' else 'afternoon' end"
            ),
        }
    )
    return dimension(clock, ["minute"], date(1970, 1, 1))


def dim_date(departures):
    span = departures.select(service_day("observed_at").alias("d")).agg(
        F.min("d").alias("lo"), F.max("d").alias("hi")
    )
    days = span.select(F.explode(F.sequence("lo", "hi")).alias("service_date"))
    return dimension(
        days.selectExpr(
            "*",
            "year(service_date) year",
            "quarter(service_date) quarter",
            "month(service_date) month",
            "dayofweek(service_date) weekday",
        ),
        ["service_date"],
        date(1970, 1, 1),
    )


def static_dims(spark, raw, day):
    agencies, topo = flatten_agencies(spark, input_paths(raw, "agencies")[-1])
    ranges = read_bom_json(spark, input_paths(raw, "kategorie")[-1]).select(
        F.explode("results").alias("r")
    )
    cats = ranges.selectExpr("r.category category_name", "explode(r.routeIdRange) span")
    routes = dated_feed(
        spark,
        raw,
        "routes",
        "routeId LONG,agencyId LONG,routeShortName STRING,routeLongName STRING,routeType STRING",
        day,
    )
    routes = routes.selectExpr(
        "routeId route_id",
        "agencyId agency_id",
        "routeShortName short_name",
        "routeLongName long_name",
        "routeType route_type_code",
        "_source_file",
        "_ingested_at",
    )
    routes = (
        routes.join(F.broadcast(agencies), "agency_id", "left")
        .join(
            F.broadcast(cats), F.expr("route_id between span.startValue and span.endValue"), "left"
        )
        .drop("span")
    )
    trips = dated_feed(
        spark,
        raw,
        "trips",
        "routeId LONG,tripId LONG,tripHeadsign STRING,directionId INT,type STRING",
        day,
    )
    trips = trips.selectExpr(
        "routeId route_id",
        "tripId trip_id",
        "tripHeadsign headsign",
        "directionId direction_id",
        "type trip_type",
        "type='MAIN' is_main_route",
        "type='NON_PASSENGER' is_technical",
        "_source_file",
        "_ingested_at",
    )
    if input_paths(raw, "stopsintrip"):
        link = dated_feed(
            spark,
            raw,
            "stopsintrip",
            "routeId LONG,tripId LONG,agencyId LONG,topologyVersionId LONG",
            day,
            "stopsInTrip",
        )
        link = link.selectExpr(
            "routeId route_id",
            "tripId trip_id",
            "agencyId agency_id",
            "topologyVersionId version_number",
        ).distinct()
        trips = trips.join(link, ["route_id", "trip_id"], "left").join(
            topo, ["agency_id", "version_number"], "left"
        )
    else:
        trips = trips.selectExpr(
            "*",
            "cast(null as bigint) agency_id",
            "cast(null as bigint) version_number",
            "cast(null as date) start_date",
            "cast(null as date) end_date",
        )
    return {
        "dim_agency": dimension(agencies, ["agency_id"], day),
        "dim_route": dimension(routes, ["route_id"], day),
        "dim_trip": dimension(trips, ["route_id", "trip_id"], day),
    }


def dim_vehicle(spark, positions, raw, day):
    attributes = F.struct("vehicle_code", "vehicle_service", "_source_file", "_ingested_at")
    fleet = (
        positions.where("vehicle_id IS NOT NULL")
        .groupBy("vehicle_id")
        .agg(
            F.max_by(
                attributes, F.struct("_ingested_at", "generated", "vehicle_code", "vehicle_service")
            ).alias("v")
        )
        .select("vehicle_id", "v.*")
    )
    files = input_paths(raw, "vehicle_db")
    if files:
        schema = "results ARRAY<STRUCT<vehicleCode:STRING,brand:STRING,model:STRING,driveType:STRING,carrirer:STRING,seats:INT,standingPlaces:INT,floorHeight:STRING>>"
        detail = (
            spark.read.schema(schema)
            .option("multiLine", True)
            .json(files[-1])
            .select(F.explode("results").alias("r"))
        )
        detail = detail.selectExpr(
            "r.vehicleCode vehicle_code",
            "r.brand manufacturer_name",
            "r.model model_name",
            "r.driveType traction_name",
            "r.carrirer operator_name",
            "r.seats+r.standingPlaces capacity_total",
            "r.floorHeight floor_height",
        )
        # No model attribution when a fleet code is ambiguous.
        unique = detail.groupBy("vehicle_code").count().where("count=1").drop("count")
        fleet = fleet.join(detail.join(unique, "vehicle_code"), "vehicle_code", "left")
    return dimension(fleet, ["vehicle_id"], day)


def build_star(spark, raw_path):
    day, stops = next(stop_snapshots(spark, raw_path))
    gps = build_bronze_vehicle_position(spark, raw_path)
    departures = read_departures(spark, raw_path)
    dims = static_dims(spark, raw_path, day)
    dims.update(
        dim_stop=with_unknown(version_rows(stops, ["stop_id"], STOP_ATTRIBUTES, day)),
        dim_vehicle=dim_vehicle(spark, gps, raw_path, day),
        dim_time_of_day=dim_time_of_day(spark),
        dim_date=dim_date(departures),
    )
    dims = {k: v.cache() for k, v in dims.items()}
    fact, quarantine = departure_fact(departures, dims)
    return {
        **dims,
        "fct_departure_observation": fact,
        "quarantine": quarantine,
        **other_facts(gps, read_stop_times(spark, raw_path), dims),
    }

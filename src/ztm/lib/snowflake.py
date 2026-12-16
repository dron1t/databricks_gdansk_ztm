"""Normalize repeated attributes. Hold the fact grain and dimension SKs fixed."""

from pyspark.sql import functions as F

EDGES = {f"{k}_sk": f"dim_{k}_sf" for k in ("stop", "vehicle", "trip", "route", "agency")}
EDGES.update(parent_station_sk="dim_stop_sf", date_sk="dim_calendar")


def conform_star_to_snowflake(star):
    result = {
        "fct_departure_observation": star["fct_departure_observation"],
        "dim_time_of_day": star["dim_time_of_day"],
    }

    def split(frame, name, columns):
        key = name + "_sk"
        empty = F.lit(True)
        for column in columns:
            empty = empty & (
                F.col(column).isNull() | (F.col(column) == -1)
                if column.endswith("_sk")
                else F.col(column).isNull()
            )
        keyed = frame.withColumn(
            key, F.when((F.col("_sk") == -1) | empty, F.lit(-1)).otherwise(F.xxhash64(*columns))
        )
        # Retain exactly one unknown member even when an optional feed is absent.
        attrs = [
            F.when(F.col(key) != -1, F.col(c))
            .otherwise(F.lit(-1) if c.endswith("_sk") else None)
            .alias(c)
            for c in columns
        ]
        result["dim_" + name] = keyed.select(F.col(key).alias("_sk"), *attrs).distinct().cache()
        return keyed.drop(*columns)

    def lookup(frame, other, key, label):
        mapping = other.where("_sk<>-1").select(key, F.col("_sk").alias(label))
        return frame.join(mapping, key, "left").fillna({label: -1})

    stops = star["dim_stop"]
    stops = lookup(
        stops,
        stops.selectExpr("_sk", "stop_id parent_station"),
        "parent_station",
        "parent_station_sk",
    ).drop("parent_station")
    stops = split(stops, "municipality", ["municipality_name"])
    result["dim_municipality"] = result["dim_municipality"].withColumn(
        "is_core_city", F.col("municipality_name") == "Gdańsk"
    )
    stops = split(stops, "zone", ["zone_id", "zone_name", "municipality_sk"])
    stops = split(stops, "stop_type", ["type_code"])
    result["dim_stop_type"] = result["dim_stop_type"].selectExpr(
        "*", "type_code type_name", "type_code in ('TRAM','RAIL') is_rail_based"
    )
    stops = split(stops, "accessibility", ["wheelchair_boarding_code", "on_demand_flag"])
    result["dim_accessibility"] = result["dim_accessibility"].withColumn(
        "label", F.concat_ws("/", "wheelchair_boarding_code", "on_demand_flag")
    )
    result["dim_stop_sf"] = stops

    agency = star["dim_agency"].withColumn(
        "operator_group", F.regexp_replace("agency_name", " (Autobusy|Tramwaje)$", "")
    )
    agency = split(agency, "operator_group", ["operator_group"])
    result["dim_agency_sf"] = split(agency, "agency_contact", ["url", "phone", "email", "fare_url"])
    routes = lookup(star["dim_route"], agency, "agency_id", "agency_sk").drop(
        "agency_id", "agency_name", "url", "phone", "email", "fare_url", "language", "timezone"
    )
    routes = split(routes, "route_type", ["route_type_code"])
    result["dim_route_type"] = result["dim_route_type"].selectExpr(
        "*",
        "route_type_code route_type_name",
        "case route_type_code when 'TRAM' then 0 when 'BUS' then 3 end gtfs_route_type",
    )
    result["dim_route_sf"] = split(routes, "route_category", ["category_name"])

    vehicle = star["dim_vehicle"]
    if "model_name" not in vehicle.columns:
        vehicle = vehicle.selectExpr(
            "*",
            *[
                f"cast(null as string) {c}"
                for c in [
                    "manufacturer_name",
                    "model_name",
                    "traction_name",
                    "operator_name",
                    "floor_height",
                ]
            ],
            "cast(null as int) capacity_total",
        )
    vehicle = split(vehicle, "manufacturer", ["manufacturer_name"])
    vehicle = split(vehicle, "traction", ["traction_name"])
    vehicle = split(vehicle, "operator", ["operator_name"])
    result["dim_vehicle_sf"] = split(
        vehicle,
        "vehicle_model",
        ["model_name", "manufacturer_sk", "traction_sk", "floor_height", "capacity_total"],
    )
    result["dim_vehicle_model"] = result["dim_vehicle_model"].withColumn(
        "low_floor_pct", F.lit(None).cast("double")
    )
    result["dim_manufacturer"] = result["dim_manufacturer"].withColumn(
        "country", F.lit(None).cast("string")
    )

    trip = lookup(star["dim_trip"], agency, "agency_id", "agency_sk").drop("agency_id")
    trip = split(trip, "direction", ["direction_id"])
    trip = split(trip, "trip_type", ["trip_type", "is_main_route", "is_technical"])
    result["dim_trip_sf"] = split(
        trip, "topology_version", ["version_number", "agency_sk", "start_date", "end_date"]
    )
    cal = split(star["dim_date"], "year", ["year"])
    cal = split(cal, "quarter", ["quarter", "year_sk"])
    result["dim_calendar"] = split(cal, "month", ["month", "quarter_sk"])
    return result


def benchmarks(model):
    snow = "dim_stop_sf" in model
    fact = model["fct_departure_observation"]
    queries = {
        "stop": ["zone_name", "type_code"],
        "route": ["agency_name", "route_type_code", "category_name"],
    }
    sources = {
        "zone_name": "zone",
        "type_code": "stop_type",
        "agency_name": "agency",
        "route_type_code": "route_type",
        "category_name": "route_category",
    }
    results = {}
    for entity, columns in queries.items():
        key = entity + "_sk"
        dim = model["dim_" + entity + ("_sf" if snow else "")]
        for attr in columns:
            lookup = dim
            if snow:
                detail = sources[attr]
                fk = detail + "_sk"
                mapping = model[EDGES.get(fk, "dim_" + detail)].select(F.col("_sk").alias(fk), attr)
                lookup = dim.join(mapping, fk)
            rows = fact.select(key, "delay_seconds").join(
                lookup.select(F.col("_sk").alias(key), attr), key
            )
            results[attr] = (
                rows.groupBy(attr)
                .agg(F.count("*").alias("total"), F.sum("delay_seconds").alias("delay"))
                .orderBy(attr)
            )
    return results

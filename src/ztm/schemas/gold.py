GRAINS = {
    "fct_vehicle_position": ["vehicle_id", "generated"],
    "fct_departure_observation": [
        "stop_id",
        "route_id",
        "trip_id",
        "scheduled_trip_start_time",
        "observed_at",
    ],
    "fct_scheduled_stop_time": [
        "service_date",
        "route_id",
        "trip_id",
        "variant_id",
        "stop_sequence",
        "bus_service_name",
        "service_order",
    ],
}
HASH_BITS = 256
STOP_ATTRIBUTES = [
    "stop_code",
    "stop_name",
    "lat",
    "lon",
    "zone_id",
    "zone_name",
    "type_code",
    "wheelchair_boarding_code",
    "on_demand_flag",
    "parent_station",
    "municipality_name",
]

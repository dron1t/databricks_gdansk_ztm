def read_departures(spark, raw_path):
    from ztm.lib import observations

    return observations.read_departures(spark, raw_path)


def normalize_vehicle_code(df):
    from ztm.lib import observations

    return observations.normalize_vehicle_code(df)


def conform_observations(gps, departures):
    from ztm.lib import observations

    return observations.conform_observations(gps, departures)

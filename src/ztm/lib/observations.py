"""Preserve each observation, including scheduled departures without a vehicle."""

def read_departures(spark, raw_path):
    raise NotImplementedError

def normalize_vehicle_code(df):
    raise NotImplementedError

def conform_observations(gps, departures):
    raise NotImplementedError

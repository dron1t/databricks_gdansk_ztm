"""Dimension builders for the latest complete publication."""

def dimension(frame, keys, day):
    raise NotImplementedError

def dim_time_of_day(spark):
    raise NotImplementedError

def dim_date(departures):
    raise NotImplementedError

def static_dims(spark, raw, day):
    raise NotImplementedError

def dim_vehicle(spark, positions, raw, day):
    raise NotImplementedError

def build_star(spark, raw_path):
    raise NotImplementedError

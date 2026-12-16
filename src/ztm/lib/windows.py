"""Ordered observations and one punctuality snapshot per service trip."""

def latest_observation_per_grain(df, keys):
    raise NotImplementedError

def delay_delta(df, keys):
    raise NotImplementedError

def segment_trips_by_gap(df, keys, gap_minutes=30):
    raise NotImplementedError

def fct_trip_punctuality(observations, plan):
    raise NotImplementedError

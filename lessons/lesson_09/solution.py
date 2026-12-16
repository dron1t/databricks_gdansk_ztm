from ztm.lib import windows


def latest_observation_per_grain(df, keys):
    return windows.latest_observation_per_grain(df, keys)


def delay_delta(df, keys):
    return windows.delay_delta(df, keys)


def segment_trips_by_gap(df, keys, gap_minutes=30):
    return windows.segment_trips_by_gap(df, keys, gap_minutes)


def fct_trip_punctuality(observations, plan):
    return windows.fct_trip_punctuality(observations, plan)

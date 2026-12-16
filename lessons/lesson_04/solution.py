def read_stop_times(spark, raw_path):
    from ztm.lib import timeutil

    return timeutil.read_stop_times(spark, raw_path)


def parse_ztm_timestamp(col, feed_kind):
    from ztm.lib import timeutil

    return timeutil.parse_ztm_timestamp(col, feed_kind)


def ole_time_to_offset_seconds(col):
    from ztm.lib import timeutil

    return timeutil.ole_time_to_offset_seconds(col)


def service_day(ts, tz):
    from ztm.lib import timeutil

    return timeutil.service_day(ts, tz)

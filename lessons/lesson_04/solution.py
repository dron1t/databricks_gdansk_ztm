def read_stop_times(spark, raw_path):
    raise NotImplementedError

def parse_ztm_timestamp(col, feed_kind):
    raise NotImplementedError

def ole_time_to_offset_seconds(col):
    raise NotImplementedError

def service_day(ts, tz):
    raise NotImplementedError

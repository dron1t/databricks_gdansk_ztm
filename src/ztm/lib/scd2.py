"""Type 2 dimensions. Effective dates label snapshots, never tracked attributes."""
from datetime import date
END = date.max
STOP_FIELDS = 'stopId LONG, stopCode STRING, stopName STRING, stopLat DOUBLE, stopLon DOUBLE,\nzoneId LONG, zoneName STRING, type STRING, wheelchairBoarding INT, onDemand INT, parentStation LONG, date DATE'

def dated_feed(spark, root, name, fields, day, array=None):
    raise NotImplementedError

def stop_snapshots(spark, raw, as_of=None):
    raise NotImplementedError

def version_rows(source, keys, attrs, day):
    raise NotImplementedError

def with_unknown(df):
    raise NotImplementedError

def apply_scd2(spark, target, source, natural_key, tracked_attrs, effective_date):
    raise NotImplementedError

def build_dim_stop(spark, raw_path, target):
    raise NotImplementedError

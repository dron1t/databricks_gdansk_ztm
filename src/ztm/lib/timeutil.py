"""Civil time rules for Gdańsk service and OLE schedule values."""
STOP_TIMES = 'lastUpdate STRING, stopTimes ARRAY<STRUCT<\n    date:DATE, routeId:BIGINT, tripId:BIGINT, variantId:BIGINT, stopId:BIGINT,\n    stopSequence:BIGINT, departureTime:STRING, arrivalTime:STRING, passenger:BOOLEAN,\n    onDemand:INT, topologyVersionId:BIGINT, agencyId:BIGINT, pickupType:INT,\n    busServiceName:STRING, `order`:INT,\n    dropOffType:INT, shapeDistTraveled:DOUBLE, timepoint:INT>>'

def read_stop_times(spark, raw_path):
    raise NotImplementedError

def parse_ztm_timestamp(col, feed_kind):
    raise NotImplementedError

def ole_time_to_offset_seconds(col):
    raise NotImplementedError

def service_day(ts, tz='Europe/Warsaw'):
    raise NotImplementedError

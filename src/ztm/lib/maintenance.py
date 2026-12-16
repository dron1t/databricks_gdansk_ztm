"""Delta maintenance on the session that owns the lesson's scratch tables."""

def compact(path, zorder_by=()):
    raise NotImplementedError

def tune_shuffle_partitions(spark, partitions=None):
    raise NotImplementedError

def with_broadcast_dims(facts, dimensions):
    raise NotImplementedError

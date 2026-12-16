from ztm.lib import maintenance


def compact(path, zorder_by=()):
    return maintenance.compact(path, zorder_by)


def tune_shuffle_partitions(spark, partitions=None):
    return maintenance.tune_shuffle_partitions(spark, partitions)


def with_broadcast_dims(facts, dimensions):
    return maintenance.with_broadcast_dims(facts, dimensions)

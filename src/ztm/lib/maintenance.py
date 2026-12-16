"""Delta maintenance on the session that owns the lesson's scratch tables."""

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def compact(path, zorder_by=()):
    spark = SparkSession.getActiveSession()
    if spark is None:
        raise RuntimeError("Start a local Delta session first")
    builder = DeltaTable.forPath(spark, str(path)).optimize()
    if isinstance(zorder_by, str):
        zorder_by = [zorder_by]
    return builder.executeZOrderBy(*zorder_by) if zorder_by else builder.executeCompaction()


def tune_shuffle_partitions(spark, partitions=None):
    if partitions is None:
        partitions = max(1, spark.sparkContext.defaultParallelism)
    if partitions < 1:
        raise ValueError("The partition count must be positive")
    spark.conf.set("spark.sql.shuffle.partitions", partitions)
    return partitions


def with_broadcast_dims(facts, dimensions):
    for dimension, keys in dimensions:
        facts = facts.join(F.broadcast(dimension), keys, "left")
    return facts

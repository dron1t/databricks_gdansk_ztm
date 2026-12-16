from pyspark.sql import functions as F


def assert_unique_grain(df, keys):
    assert df.groupBy(*keys).count().filter("count > 1").isEmpty()


def assert_no_orphans(df, fk, dimension, pk="_sk"):
    assert dimension.filter(F.col(pk) == -1).count() == 1
    assert df.select(fk).join(dimension.select(F.col(pk).alias(fk)), fk, "left_anti").isEmpty()

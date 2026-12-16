def assert_fresh(df, max_seconds):
    from pyspark.sql import functions as F

    assert df.where(
        F.col("staleness_seconds").isNull() | ~F.col("staleness_seconds").between(0, max_seconds)
    ).isEmpty()

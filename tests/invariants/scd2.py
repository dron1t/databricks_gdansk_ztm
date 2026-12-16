from pyspark.sql import Window
from pyspark.sql import functions as F

from .grain import assert_unique_grain


def assert_scd2_intervals(df, keys):
    if isinstance(keys, str):
        keys = [keys]
    assert_unique_grain(df, ["_sk"])
    w = Window.partitionBy(*keys).orderBy("valid_from")
    checked = df.withColumn("next_date", F.lead("valid_from").over(w)).withColumn(
        "next_hash", F.lead("_attr_hash").over(w)
    )
    assert checked.where("""valid_from is null or valid_to is null or valid_from >= valid_to
        or _sk is null or is_current is null or _attr_hash is null
        or (is_current <> (next_date is null))
        or (valid_to <> coalesce(next_date,date '9999-12-31'))
        or (_attr_hash = next_hash)""").isEmpty()

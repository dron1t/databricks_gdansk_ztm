from ztm.lib.scd2 import apply_scd2 as update
from ztm.lib.scd2 import build_dim_stop as build


def apply_scd2(spark, target, source, natural_key, tracked_attrs, effective_date):
    return update(spark, target, source, natural_key, tracked_attrs, effective_date)


def build_dim_stop(spark, raw_path, target):
    return build(spark, raw_path, target)

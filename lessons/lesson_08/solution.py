from ztm.lib import dims


def dim_time_of_day(spark):
    return dims.dim_time_of_day(spark)


def build_star(spark, raw_path):
    return dims.build_star(spark, raw_path)

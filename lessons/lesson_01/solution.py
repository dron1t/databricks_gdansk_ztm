def build_bronze_vehicle_position(spark, raw_path, bronze_path=None):
    from ztm.lib import bronze

    return bronze.build_bronze_vehicle_position(spark, raw_path, bronze_path)

from ztm.lib import streaming


def stream_bronze_positions(spark, raw_path, max_files=100):
    return streaming.stream_bronze_positions(spark, raw_path, max_files)


def upsert_silver_positions(batch_df, batch_id, path=None):
    return streaming.upsert_silver_positions(batch_df, batch_id, path)

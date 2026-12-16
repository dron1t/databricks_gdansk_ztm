"""File discovery and a replay-safe foreachBatch sink."""

def stream_bronze_positions(spark, raw_path, max_files=100):
    raise NotImplementedError

def upsert_silver_positions(batch_df, batch_id, path=None):
    """Order fixes by provenance, since batch ids are only local to one checkpoint."""
    raise NotImplementedError

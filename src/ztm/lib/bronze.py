"""Read immutable landing files with a stable wire schema."""

def input_paths(raw_path, endpoint):
    """Freeze a raw root, endpoint directory, glob or explicit file selection."""
    raise NotImplementedError

def add_ingest_metadata(frame):
    raise NotImplementedError

def flatten_positions(raw_df):
    raise NotImplementedError

def build_bronze_vehicle_position(spark, raw_path, bronze_path=None):
    raise NotImplementedError

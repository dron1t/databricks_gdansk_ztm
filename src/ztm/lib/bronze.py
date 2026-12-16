"""Read immutable landing files with a stable wire schema."""

from glob import glob, has_magic
from pathlib import Path

from pyspark.sql import functions as F

from ztm.schemas.bronze import GPS_SCHEMA, POSITION_FIELDS


def input_paths(raw_path, endpoint):
    """Freeze a raw root, endpoint directory, glob or explicit file selection."""
    if isinstance(raw_path, (str, Path)):
        if has_magic(str(raw_path)):
            return sorted(glob(str(raw_path), recursive=True))
        path = Path(raw_path)
        if path.is_file():
            return [str(path)]
        if path.name != f"endpoint={endpoint}":
            path /= f"endpoint={endpoint}"
        return sorted(map(str, path.rglob("*.json.gz")))
    return sorted(map(str, raw_path))


def add_ingest_metadata(frame):
    # Replays must preserve fetch time. current_timestamp() would change on every run.
    source = F.input_file_name()
    pattern = r"_(\d{8}T\d{6}Z)_([0-9a-f]{8})\.json\.gz$"
    return frame.withColumns(
        {
            "_source_file": F.when(F.length(source) > 0, source),
            "_ingested_at": F.try_to_timestamp(
                F.regexp_extract(source, pattern, 1), F.lit("yyyyMMdd'T'HHmmssX")
            ),
            "_payload_sha": F.nullif(F.regexp_extract(source, pattern, 2), F.lit("")),
        }
    )


def flatten_positions(raw_df):
    rows = add_ingest_metadata(raw_df).select(
        F.explode("vehicles").alias("v"),
        F.col("lastUpdate").alias("last_update"),
        "_source_file",
        "_ingested_at",
        "_payload_sha",
    )
    return rows.select(
        *(F.col(f"v.{key}").alias(name) for key, name, _ in POSITION_FIELDS),
        "last_update",
        "_source_file",
        "_ingested_at",
        "_payload_sha",
    )


def build_bronze_vehicle_position(spark, raw_path, bronze_path=None):
    files = input_paths(raw_path, "gps_positions")
    raw = (
        spark.read.option("multiLine", True).schema(GPS_SCHEMA).json(files)
        if files
        else spark.createDataFrame([], GPS_SCHEMA)
    )
    result = flatten_positions(raw)
    if bronze_path is not None:
        result.write.format("delta").mode("overwrite").save(str(bronze_path))
    return result

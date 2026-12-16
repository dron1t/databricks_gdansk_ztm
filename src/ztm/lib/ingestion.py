"""Batch file ingestion for a single writer. Commit data before the ledger."""

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from ztm.collector.manifest import Manifest
from ztm.lib.bronze import build_bronze_vehicle_position, input_paths

LEDGER_SCHEMA = "_source_file STRING, _payload_sha STRING"


def _candidates(spark, files):
    paths = {Path(p).resolve() for p in files}
    roots = {
        parent.parent
        for p in paths
        for parent in p.parents
        if parent.name == "endpoint=gps_positions"
    }
    hashes = {}
    for root in roots:
        for record in Manifest(root).records():
            if record["endpoint"] != "gps_positions" or not record.get("path"):
                continue
            path = root / record["path"]
            if path in paths:
                hashes[path] = record["payload_sha256"]
    if paths - hashes.keys():
        raise ValueError("GPS input is missing from the collector manifest")
    # Use the full manifest SHA for deduplication. The filename only has a prefix.
    rows = [(f"file://{p}", sha) for p, sha in hashes.items()]
    return (
        spark.createDataFrame(rows, LEDGER_SCHEMA)
        .groupBy("_payload_sha")
        .agg(F.min("_source_file").alias("_source_file"))
    )


def ingest_new_files(spark, raw_glob, bronze_path):
    files = input_paths(raw_glob, "gps_positions")
    ledger = f"{bronze_path}_files"
    target = str(bronze_path)
    rebuilding = not (Path(target) / "_delta_log").is_dir()
    candidates = _candidates(spark, files)
    if not rebuilding and DeltaTable.isDeltaTable(spark, ledger):
        seen = spark.read.format("delta").load(ledger)
        candidates = candidates.join(seen, "_payload_sha", "left_anti")
    pending = candidates.collect()
    if not pending and not rebuilding:
        return spark.read.format("delta").load(target)

    batch = build_bronze_vehicle_position(
        spark, [r._source_file.removeprefix("file://") for r in pending]
    )
    keys = ["vehicle_id", "generated"]
    best = (
        batch.groupBy(*keys)
        .agg(F.max_by(F.struct("*"), F.struct("_ingested_at", "_source_file")).alias("winner"))
        .select("winner.*")
    )
    if rebuilding:
        best.write.format("delta").mode("overwrite").save(target)
    else:
        (
            DeltaTable.forPath(spark, target)
            .alias("old")
            .merge(
                best.alias("new"),
                "old.vehicle_id <=> new.vehicle_id AND old.generated <=> new.generated",
            )
            .whenMatchedUpdateAll(
                condition="""
            new._ingested_at > old._ingested_at OR
            (new._ingested_at = old._ingested_at AND new._source_file > old._source_file)"""
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
    # If interrupted here the next run repeats a safe MERGE.
    records = [(r._source_file, r._payload_sha) for r in pending]
    spark.createDataFrame(records, LEDGER_SCHEMA).write.format("delta").mode(
        "overwrite" if rebuilding else "append"
    ).save(ledger)
    return spark.read.format("delta").load(target)

"""Explicit contracts for additive Delta writes and evidence-based wire comparisons."""

import gzip
import json

from delta.tables import DeltaTable

from ztm.lib.quality import has_void_type


def compare_gps_versions(v1, v2):
    def fields(path):
        with gzip.open(path, "rt", encoding="utf-8-sig") as file:
            vehicles = json.load(file)["vehicles"]
        if not vehicles:
            raise ValueError("Capture a populated GPS response before comparing versions")
        return {key for vehicle in vehicles for key in vehicle}

    before, after = fields(v1), fields(v2)
    return {"added": after - before, "removed": before - after}


def evolve_bronze(spark, path, new_df, policy="strict"):
    if policy not in {"strict", "add"}:
        raise ValueError("Choose strict or add")
    if has_void_type(new_df.schema):
        raise TypeError("Every field needs a concrete Spark type")
    path = str(path)
    if DeltaTable.isDeltaTable(spark, path):
        previous = DeltaTable.forPath(spark, path).toDF().schema
        incoming = new_df.schema
        for field in previous:
            if field.name in incoming.names and incoming[field.name].dataType != field.dataType:
                raise TypeError(f"Incompatible type for {field.name}")
        if policy == "strict" and set(previous.names) != set(incoming.names):
            raise ValueError("Schema change requires the add policy")
    (
        new_df.write.format("delta")
        .mode("append")
        .option("mergeSchema", str(policy == "add").lower())
        .save(path)
    )

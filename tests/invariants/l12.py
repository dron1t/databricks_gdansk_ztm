import gzip
import json

import pytest
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import NullType


def assert_versions(compare, paths):
    keys = []
    for path in paths:
        with gzip.open(path, "rt", encoding="utf-8-sig") as file:
            vehicles = json.load(file)["vehicles"]
        if not vehicles:
            pytest.skip("Capture populated GPS versions before comparing keys")
        keys.append(set().union(*(row.keys() for row in vehicles)))
    assert compare(*paths) == {"removed": keys[0] - keys[1], "added": keys[1] - keys[0]}


def assert_evolution(spark, lesson, raw_files, path):
    from tests.invariants.determinism import assert_recompute_agrees
    from ztm.lib.bronze import build_bronze_vehicle_position

    gps = build_bronze_vehicle_position(spark, [raw_files("gps_positions")[-1]])
    old = gps.select("vehicle_id", "vehicle_code")
    new = gps.select("vehicle_id", "vehicle_code", "generated")
    lesson.evolve_bronze(spark, path, old, "strict")
    version = DeltaTable.forPath(spark, str(path)).history(1).first().version
    with pytest.raises(ValueError):
        lesson.evolve_bronze(spark, path, new, "strict")
    lesson.evolve_bronze(spark, path, new, "add")
    previous = spark.read.format("delta").option("versionAsOf", version).load(str(path))
    assert_recompute_agrees(old, previous)
    current = spark.read.format("delta").load(str(path))
    assert_recompute_agrees(old.unionByName(new, allowMissingColumns=True), current)
    assert not any(isinstance(field.dataType, NullType) for field in current.schema)
    # A numeric projection is the departures feed's wire type. It would narrow the GPS key.
    from ztm.lib.observations import read_departures

    narrow = read_departures(spark, [raw_files("departures")[-1]]).select(
        "vehicle_id", F.col("vehicle_code").try_cast("int").alias("vehicle_code")
    )
    with pytest.raises(TypeError):
        lesson.evolve_bronze(spark, path, narrow, "add")


def assert_quarantine(spark, lesson, path):
    from tests.invariants.determinism import assert_recompute_agrees
    from tests.invariants.reconcile import assert_layer_reconciles
    from ztm.lib.bronze import build_bronze_vehicle_position

    gps = build_bronze_vehicle_position(spark, [path])
    source = gps.select("vehicle_code", "generated", "trip_id")
    # Keep one genuine unrecognised field to ensure the rescue path runs even with numeric codes.
    rescued = lesson.with_rescued_data(source, {"vehicle_code": "int", "generated": "timestamp"})
    accepted, rejected = lesson.quarantine_failures(rescued)
    assert_layer_reconciles(source, accepted, rejected)
    assert accepted.where("_rescued_data IS NOT NULL").isEmpty()
    assert rejected.where("_rescued_data IS NULL").isEmpty()
    assert (
        rejected.count()
        == source.filter(
            "trip_id IS NOT NULL OR (vehicle_code IS NOT NULL AND try_cast(vehicle_code AS INT) IS NULL)"
        ).count()
    )
    assert_recompute_agrees(rescued, accepted.unionByName(rejected))

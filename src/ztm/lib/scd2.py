"""Type 2 dimensions. Effective dates label snapshots, never tracked attributes."""

from datetime import date
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from ztm.lib.bronze import add_ingest_metadata, input_paths
from ztm.lib.freshness import snapshot_readiness
from ztm.schemas.gold import HASH_BITS, STOP_ATTRIBUTES

END = date.max
STOP_FIELDS = """stopId LONG, stopCode STRING, stopName STRING, stopLat DOUBLE, stopLon DOUBLE,
zoneId LONG, zoneName STRING, type STRING, wheelchairBoarding INT, onDemand INT, parentStation LONG, date DATE"""


def dated_feed(spark, root, name, fields, day, array=None):
    files = input_paths(root, name)
    if not files:
        raise FileNotFoundError(name)
    array = array or name
    schema = f"MAP<STRING,STRUCT<{array}:ARRAY<STRUCT<{fields}>>>>"
    doc = add_ingest_metadata(spark.read.option("wholetext", True).text(files[-1]))
    rows = F.from_json("value", schema)[str(day)][array]
    return doc.select(F.explode(rows).alias("item"), "_source_file", "_ingested_at").select(
        "item.*", "_source_file", "_ingested_at"
    )


def stop_snapshots(spark, raw, as_of=None):
    if not input_paths(raw, "stops"):
        raise FileNotFoundError("stops")
    files = [
        p
        for p in input_paths(raw, "stops")
        if as_of is None or Path(p).parent.name <= f"ingest_date={as_of}"
    ]
    ready = (
        snapshot_readiness(spark, "stops", raw, as_of)
        .where("is_complete")
        .select("date")
        .distinct()
    )
    for row in ready.orderBy("date").collect():
        source = dated_feed(spark, files, "stops", STOP_FIELDS, row.date)
        yield (
            row.date,
            source.selectExpr(
                "stopId stop_id",
                "stopCode stop_code",
                "stopName stop_name",
                "stopLat lat",
                "stopLon lon",
                "zoneId zone_id",
                "zoneName zone_name",
                "type type_code",
                "wheelchairBoarding wheelchair_boarding_code",
                "onDemand=1 on_demand_flag",
                "parentStation parent_station",
                "zoneName municipality_name",
                "date",
                "_source_file",
                "_ingested_at",
            ),
        )


def version_rows(source, keys, attrs, day):
    if "date" in attrs or not attrs:
        raise ValueError("Track business attributes only")
    if "_source_file" not in source.columns:
        source = source.withColumn("_source_file", F.lit("generated"))
    if "_ingested_at" not in source.columns:
        source = source.withColumn("_ingested_at", F.lit(day).cast("timestamp"))
    hashed = F.sha2(F.to_json(F.struct(*attrs), {"ignoreNullFields": "false"}), HASH_BITS)
    return source.withColumns(
        {
            "_nk": F.to_json(F.struct(*keys)),
            "valid_from": F.lit(day).cast("date"),
            "valid_to": F.lit(END),
            "is_current": F.lit(True),
            "_attr_hash": hashed,
        }
    ).withColumn("_sk", F.xxhash64("_nk", "valid_from"))


def with_unknown(df):
    unknown = df.sparkSession.range(1).selectExpr(
        "-1L _sk",
        "'unknown' _nk",
        "date '0001-01-01' valid_from",
        "date '9999-12-31' valid_to",
        "true is_current",
        "'unknown' _attr_hash",
        "'unknown' _source_file",
        "timestamp '1970-01-01' _ingested_at",
    )
    return df.unionByName(unknown, allowMissingColumns=True)


def apply_scd2(spark, target, source, natural_key, tracked_attrs, effective_date):
    keys = [natural_key] if isinstance(natural_key, str) else list(natural_key)
    target = str(target)
    day = date.fromisoformat(str(effective_date))
    cursor = Path(target) / "_last_snapshot"
    if cursor.exists() and cursor.read_text() > day.isoformat():
        raise ValueError("Late snapshot: rebuild from history")
    updates = version_rows(source, keys, tracked_attrs, day)
    if (
        updates.groupBy(*keys)
        .count()
        .where("count>1 OR " + " OR ".join(k + " IS NULL" for k in keys))
        .take(1)
    ):
        raise ValueError("Source must have one row per non-null natural key")
    if not DeltaTable.isDeltaTable(spark, target):
        with_unknown(updates).write.format("delta").save(target)
    else:
        table = DeltaTable.forPath(spark, target)
        current = table.toDF().where("is_current AND _sk <> -1")
        if current.where(F.col("valid_from") > F.lit(day)).take(1):
            raise ValueError("Late snapshot")
        changed = (
            updates.alias("s")
            .join(current.alias("d"), "_nk")
            .where("s._attr_hash <> d._attr_hash AND s.valid_from > d.valid_from")
            .select("s.*")
        )
        staged = updates.withColumn("match_key", F.col("_nk")).unionByName(
            changed.withColumn("match_key", F.lit(None).cast("string"))
        )
        values = {c: "s." + c for c in updates.columns}
        (
            table.alias("d")
            .merge(staged.alias("s"), "d.is_current AND d._nk=s.match_key")
            .whenMatchedUpdate(
                condition="s._attr_hash<>d._attr_hash AND d.valid_from=s.valid_from", set=values
            )
            .whenMatchedUpdate(
                condition="s._attr_hash<>d._attr_hash",
                set={"valid_to": "s.valid_from", "is_current": "false"},
            )
            .whenNotMatchedInsert(values=values)
            .execute()
        )
    cursor.write_text(day.isoformat())
    return spark.read.format("delta").load(target)


def build_dim_stop(spark, raw_path, target):
    frame = None
    for day, source in stop_snapshots(spark, raw_path):
        frame = apply_scd2(spark, target, source, "stop_id", STOP_ATTRIBUTES, day)
    if frame is None:
        raise ValueError("No complete publication")
    return frame

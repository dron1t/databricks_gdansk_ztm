"""Build history from a Delta log of complete publication snapshots."""

from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

from ztm.lib.scd2 import END, version_rows, with_unknown
from ztm.schemas.gold import STOP_ATTRIBUTES


def scd2_from_cdf(spark, bronze_path, starting_version):
    if starting_version < 0:
        raise ValueError("Versions are nonnegative")
    source = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", starting_version)
        .load(str(bronze_path))
    )
    if starting_version:
        baseline = (
            spark.read.format("delta")
            .option("versionAsOf", starting_version - 1)
            .load(str(bronze_path))
        )
        source = source.unionByName(
            baseline.withColumn("_change_type", F.lit("insert")).withColumn(
                "_commit_version", F.lit(starting_version - 1)
            ),
            allowMissingColumns=True,
        )
    order = Window.partitionBy("stop_id", "effective_date").orderBy(F.desc("_commit_version"))
    events = (
        source.where("_change_type in ('insert','update_postimage','delete')")
        .withColumn("_rn", F.row_number().over(order))
        .where("_rn=1 and _change_type!='delete'")
        .drop("_change_type", "_commit_version", "_commit_timestamp", "_rn")
    )
    ranked = (
        version_rows(events, ["stop_id"], STOP_ATTRIBUTES, date.min)
        .withColumn("valid_from", F.col("effective_date"))
        .drop("effective_date")
    )
    w = Window.partitionBy("stop_id").orderBy("valid_from")
    changes = (
        ranked.withColumn("_prior", F.lag("_attr_hash").over(w))
        .where("NOT (_prior <=> _attr_hash)")
        .drop("_prior")
    )
    return with_unknown(
        changes.withColumns(
            {
                "_sk": F.xxhash64("_nk", "valid_from"),
                "valid_to": F.coalesce(F.lead("valid_from").over(w), F.lit(END)),
                "is_current": F.lead("valid_from").over(w).isNull(),
            }
        )
    )


def late_arriving_member(dim, nk):
    """Only add a stub when this member has no current version."""
    if dim.where((F.col("stop_id") == nk) & F.col("is_current")).take(1):
        return dim
    row = dim.sparkSession.range(1).select(F.lit(nk).cast("long").alias("stop_id"))
    stub = (
        row.withColumn("_nk", F.to_json(F.struct("stop_id")))
        .withColumns(
            {
                "_attr_hash": F.lit("pending"),
                "valid_from": F.lit(date.min),
                "valid_to": F.lit(END),
                "is_current": F.lit(True),
                "_source_file": F.lit("pending"),
                "_ingested_at": F.current_timestamp(),
            }
        )
        .withColumn("_sk", F.xxhash64("_nk", "valid_from"))
    )
    return dim.unionByName(stub, allowMissingColumns=True)


def backfill_member(dim, member):
    """Remove temporary attributes, then recalculate boundaries in effective order."""
    versions = dim.where("_sk <> -1").join(
        member.select("stop_id").distinct(), "stop_id", "left_anti"
    )
    affected = dim.join(member.select("stop_id").distinct(), "stop_id").where(
        "_attr_hash <> 'pending'"
    )
    all_rows = member.unionByName(affected).dropDuplicates(["stop_id", "valid_from"])
    next_date = F.lead("valid_from").over(Window.partitionBy("stop_id").orderBy("valid_from"))
    repaired = all_rows.withColumns(
        {"valid_to": F.coalesce(next_date, F.lit(END)), "is_current": next_date.isNull()}
    )
    return with_unknown(versions.unionByName(repaired))


def expire_missing_members(spark, target, complete_snapshot, effective_date):
    if complete_snapshot.isEmpty():
        raise ValueError("Do not expire against an empty snapshot")
    table = DeltaTable.forPath(spark, str(target))
    (
        table.alias("d")
        .merge(complete_snapshot.select("stop_id").distinct().alias("s"), "d.stop_id=s.stop_id")
        .whenNotMatchedBySourceUpdate(
            condition=F.expr("d.is_current AND d._sk <> -1")
            & (F.col("d.valid_from") < F.lit(effective_date)),
            set={"is_current": "false", "valid_to": F.lit(effective_date)},
        )
        .execute()
    )
    return table.toDF()

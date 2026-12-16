"""Small static JSON feeds. Keep parents and versions at separate grains."""

from pyspark.sql import functions as F

from ztm.lib.bronze import input_paths

AGENCIES = """agency ARRAY<STRUCT<
  agencyId:BIGINT, agencyName:STRING, agencyUrl:STRING, agencyTimezone:STRING,
  agencyLang:STRING, agencyPhone:STRING, agencyFareUrl:STRING, agencyEmail:STRING,
  topologyVersions:STRUCT<topologies:ARRAY<STRUCT<versionNumber:BIGINT,startDate:DATE,endDate:DATE>>>
>>"""


def flatten_agencies(spark, path):
    files = input_paths(path, "agencies")
    source = (
        spark.read.option("multiLine", True).schema(AGENCIES).json(files)
        if files
        else spark.createDataFrame([], AGENCIES)
    )
    parents = source.select(F.explode("agency").alias("a"))
    versions = parents.select(
        "a.*", F.posexplode_outer("a.topologyVersions.topologies").alias("ordinal", "v")
    )
    agencies = versions.where("ordinal = 0 OR ordinal IS NULL").selectExpr(
        "agencyId AS agency_id",
        "agencyName AS agency_name",
        "agencyUrl AS url",
        "agencyTimezone AS timezone",
        "agencyLang AS language",
        "agencyPhone AS phone",
        "agencyFareUrl AS fare_url",
        "agencyEmail AS email",
    )
    topology = versions.where("ordinal IS NOT NULL").selectExpr(
        "agencyId AS agency_id",
        "v.versionNumber AS version_number",
        "v.startDate AS start_date",
        "v.endDate AS end_date",
    )
    return agencies, topology


def read_bom_json(spark, path):
    # wholetext keeps each document together even when the publisher pretty-prints it.
    text = spark.read.option("wholetext", True).text(str(path))
    schema = """metadata STRUCT<title:STRING,generationDate:TIMESTAMP>, count BIGINT,
        results ARRAY<STRUCT<category:STRING,routeIdRange:ARRAY<STRUCT<startValue:INT,endValue:INT>>>>"""
    return text.select(
        F.from_json(F.regexp_replace("value", "^\ufeff", ""), schema).alias("doc")
    ).select("doc.*")


def read_spans(spark, path):
    schema = "stopTimesSpans ARRAY<STRUCT<agencyId:BIGINT,startDate:DATE,endDate:DATE>>"
    raw = spark.read.option("multiLine", True).schema(schema).json(str(path))
    return raw.select(F.explode("stopTimesSpans").alias("s")).selectExpr(
        "s.agencyId AS agency_id", "s.startDate AS start_date", "s.endDate AS end_date"
    )

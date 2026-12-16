# Databricks notebook source
# ruff: noqa: F821
import re

schema = dbutils.widgets.get("schema")
trial = dbutils.widgets.get("trial")
if not all(re.fullmatch(r"\w+", value) for value in (schema, trial)):
    raise ValueError("Invalid ingestion namespace")
volume = "/Volumes/workspace/ztm_raw/landing"
source = f"{volume}/endpoint=gps_positions" if trial == "live" else f"{volume}/experiments/{trial}"
state = f"{volume}/_state/{schema}/{trial}"

envelopes = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", state + "/schema")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.maxFilesPerTrigger", 100)
    .option("multiLine", "true")
    .option("rescuedDataColumn", "_rescued_data")
    .load(source)
    .selectExpr("*", "_metadata.file_path AS source_file")
)
query = (
    envelopes.writeStream.option("checkpointLocation", state + "/checkpoint")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(f"workspace.{schema}.bronze_{trial}")
)
if not query.awaitTermination(900):
    query.stop()
    raise TimeoutError("Ingestion exceeded 15 minutes")
print(query.lastProgress)

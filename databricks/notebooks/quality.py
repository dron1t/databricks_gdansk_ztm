# Databricks notebook source
# ruff: noqa: F821
import re

schema = dbutils.widgets.get("schema")
trial = dbutils.widgets.get("trial")
run_id = dbutils.widgets.get("run_id")
if not all(re.fullmatch(r"\w+", value) for value in (schema, trial, run_id)):
    raise ValueError("Invalid ingestion namespace")
spark.sql(f"USE SCHEMA workspace.{schema}")
spark.sql("""CREATE TABLE IF NOT EXISTS dq_results (
    run_id STRING, trial STRING, observed_at TIMESTAMP, status STRING, quarantined BIGINT)""")
missing = spark.sql(f"""SELECT b.source_file FROM bronze_{trial} b LEFT ANTI JOIN
    quarantine_{trial} q USING(source_file) WHERE b._rescued_data IS NOT NULL""")
status = "SUCCESS" if missing.isEmpty() else "FAILED"
spark.sql(f"""INSERT INTO dq_results SELECT '{run_id}', '{trial}', current_timestamp(),
    '{status}', count(*) FROM quarantine_{trial}""")
if status != "SUCCESS":
    raise ValueError("Rescued envelopes missing from quarantine")

# Databricks notebook source
# ruff: noqa: F821
import re

schema = dbutils.widgets.get("schema")
trial = dbutils.widgets.get("trial")
if not all(re.fullmatch(r"\w+", value) for value in (schema, trial)):
    raise ValueError("Invalid ingestion namespace")
spark.sql(f"USE SCHEMA workspace.{schema}")
spark.sql(f"""CREATE OR REPLACE TABLE quarantine_{trial} AS
    SELECT * FROM bronze_{trial} WHERE _rescued_data IS NOT NULL OR vehicles IS NULL""")
spark.sql(f"""CREATE OR REPLACE TABLE silver_{trial} AS
    SELECT source_file, explode(vehicles) AS vehicle
    FROM bronze_{trial} WHERE _rescued_data IS NULL""")

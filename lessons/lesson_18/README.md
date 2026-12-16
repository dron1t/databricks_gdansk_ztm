# 18 · Declarative pipelines · 90 minutes

**Part A, local Spark** · **Part B, Free Edition** · Associate transformation and Professional data quality.

## A · Recompute the star

Install `uv sync --extra dev --extra pipelines`. The CLI starts an independent Spark Connect session. In a scratch directory, `spark-pipelines init --name example` demonstrates the spec format.

Implement `spec()` returning the bundle directory and parsed `spark-pipeline.yml`. In `execute_local(spark, raw, stage)`, freeze the collector file list and build lesson 8 once. Stage its dimensions and the source observations, positions and timetable as Parquet. Use a temporary absolute storage URI. Register a streaming table, an append flow and materialized views for the dimensions and three facts. Recompute the facts from staged observations. Never stage the reference facts as pipeline inputs.

Run `spark-pipelines dry-run` and `spark-pipelines run --full-refresh-all` in the isolated stage. The first resolves dependencies. The second discards previous streaming state and rebuilds the tables. Return the hand-built and pipeline-produced mappings. The comparison checks multiplicity as well as values. Spark forbids actions and schema analysis inside dataset functions.

## B · Add managed quality and history

Reuse lesson 16's settings and uploaded stops. Register one triggered serverless pipeline in `databricks/resources/pipelines.yml`. Keep local and Lakeflow libraries separate. Parse the day of ingestion from the stop publication, ignore forward dates and drop invalid keys with `@dp.expect_or_drop`. The current `pyspark.pipelines` namespace replaces legacy `dlt` here. Use AUTO CDC type 2 keyed by stop ID, sequence by publication date, and fail invalid intervals in SQL.

In `lakeflow(spark)`, run the dev pipeline, query the update's event log and map AUTO CDC bounds to the exact lesson 7 interval contract. Review expectation metrics and dependencies in the pipeline UI. Development supports rapid edits. Production should use a scheduled triggered update after the daily upload. Stop the dev pipeline before attempting production on Free Edition.

**Definition of done** is all 3 tests green. Run `pytest tests/lesson_18` and `pytest -m databricks tests/lesson_18 --timeout=1800`. The second command deploys and runs one workspace pipeline.

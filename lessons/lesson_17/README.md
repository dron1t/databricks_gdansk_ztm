# 17 · Auto Loader and file arrivals · 60 minutes

**Free Edition** · Associate ingestion and Lakeflow Jobs.

Use lesson 16's profile, warehouse and Volume. Collect both GPS and stops. A file-arrival trigger schedules the job. Auto Loader tracks file discovery within the ingest task. Directory listing suits this small lab. File notifications reduce listing overhead at larger scale and require suitable storage support.

1. Define `arrivals` under `databricks/resources/jobs.yml`. Return its parsed settings from `job()`. Use three sequential serverless notebook tasks named `ingest`, `transform` and `quality`. Set retries, a Volume arrival trigger, a schema parameter, a run ID and a trial name. Development mode pauses triggers by default. Keep them paused during tests.
2. Ingest JSON envelopes with a durable schema location and a separate checkpoint. Bound files per trigger and use AvailableNow. In `rescue` mode new columns go into rescued data. In `addNewColumns` mode a new field updates the recorded schema and fails the current attempt so the next attempt can read it. Allow the Delta sink to evolve too.
3. Quarantine rescued or non-GPS envelopes. Write a quality record to `dq_results` and fail the task if rescued records escape. In the Jobs UI configure a failure notification to an address you control.
4. Implement `exercise(gps, other)` to deploy dev, isolate a trial directory, run the job on a real GPS file, overwrite that same path and rerun. Finally add a real date-keyed stops file. Inspect the new columns and the ingest attempt number. Keep this deliberate cross-feed experiment outside the production landing directory.

**Definition of done** is both tests green. Run `pytest tests/lesson_17` and `pytest -m databricks tests/lesson_17 --timeout=4200`. The latter creates dev resources and three runs. CLI waiting is the default. Use `--no-wait` when polling by run ID for cancellation. Inspect trial-specific tables and files before cleaning them up.

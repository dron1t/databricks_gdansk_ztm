## 6. Curriculum, 19 lessons

Ordering respects data accrual.
Lessons 0 to 8 need one `ztm-collect once`, under 60 seconds.
Lessons 9 and 10 need a few hours.
Lessons 11 and 12 need overnight.
Lessons 13 to 15 need two or three days.
Lessons 16 to 19 are Databricks.

Markers: `[L]` local, `[D]` Databricks Free Edition only, `[H]` hybrid.

### L0. Bootstrap and doctor `[L]`, on `main`, ungraded
Install Temurin 21, `uv sync`, `make doctor`, `ztm-collect once`, and **start `make collect-bg`
immediately** so the clock starts.
Tests: Java major is 17 or 21; `build_local_session()` creates a Delta table and reads it back;
`data/raw/` is non-empty; delta and pyspark versions agree.

### L1. Land and read raw JSON, bronze with an explicit schema `[L]`
Concepts: SparkSession with Delta, multiline JSON, `inferSchema` against an explicit `StructType`,
ingestion metadata, Delta write.
Exam: Associate, Data Ingestion and Loading, 21%.
Implement: `build_bronze_vehicle_position(spark, raw_path)` and `ztm.lib.bronze.add_ingest_metadata`.
Invariants: the schema matches `schemas.bronze.VEHICLE_POSITION_SCHEMA` exactly in names, types and
nullability; `_source_file`, `_ingested_at` and `_payload_sha` are non-null; **the row count equals a
plain-Python recount of `sum(len(vehicles))` over the same files**, which is cross-engine reconciliation
and needs no literal; zero `VoidType` columns.

### L2. Idempotent ingestion and the file ledger `[L]`
Concepts: exactly-once file ingestion without streaming, anti-join against an ingested-files table,
`MERGE` against `INSERT`, content-hash dedup, and why `lastUpdate` alone is insufficient.
Data: `_manifest/*.jsonl` plus GPS raw.
Implement: `ingest_new_files(spark, raw_glob, bronze_path)`, safe to call twice.
Invariants: two consecutive runs give an identical row count; no duplicate `(vehicle_id, generated)`;
every row's `_source_file` appears exactly once in the ledger; deleting bronze and replaying reproduces
it exactly.

### L3. Nulls, types, and cross-feed type conflicts `[L]`
Concepts: null semantics, `coalesce` and `nvl2`, `try_cast` under ANSI mode,
`unionByName(allowMissingColumns=True)`, the unknown-member pattern.
Data: the verified conflicts from 2.3(c).
Implement: `normalize_vehicle_code()` and `conform_observations()` producing one
`silver_vehicle_observation` from both feeds.
Invariants: the union is lossless, counts add; `vehicle_code` is StringType everywhere and never the
literal `"None"` or `"null"`; a null `trip_id` maps to `trip_sk = -1` and is never dropped;
`count(*) where vehicle_code is null and source='gps'` is 0, while `count(*) where trip_id is null` being
greater than zero is explicitly permitted.

### L4. Time: service days, the 1899 epoch, and timezones `[L]`
Concepts: multi-format timestamp parsing, `to_timestamp` and `to_utc_timestamp`,
`spark.sql.session.timeZone`, Europe/Warsaw against UTC, the service-day concept, after-midnight times, DST.
Data: `stopTimes` on the 1899 epoch, and the two `lastUpdate` formats.
Implement: `ztm.lib.timeutil.parse_ztm_timestamp(col, feed_kind)`, `ole_time_to_offset_seconds(col)`,
`service_day(ts, tz)`.
Invariants: zero parse failures; `offset_seconds` is monotonically non-decreasing within
`(trip_id, variant_id)` ordered by `stop_sequence`; rows with the `1899-12-31` prefix yield offsets of at
least 86400; a UTC to local to UTC round trip is the identity; **DST boundary dates have exactly 23 or 25
hours of coverage, never an assumed 24**.

### L5. Nested structures and the conformed-dimension bones `[L]`
Concepts: structs, arrays, `explode` against `explode_outer`, `posexplode`, `from_json`, encoding and BOM handling.
Data: `agencies.json` with its nested topologies, `kategorie.json` with its UTF-8 BOM, `stoptimesspan.json`.
Implement: `flatten_agencies()` producing `silver_agency` and `silver_agency_topology`, plus `read_bom_json()`.
Invariants: the exploded row count equals a Python recount of `sum(len(topologies))`; `explode_outer`
retains agencies with zero topologies; no orphan `agency_id`; the first `kategorie` column name carries
no BOM artifact.

### L6. Snapshot readiness: freshness against completeness `[L]`
This is the lesson that exists because of finding 2.3(a).
Concepts: freshness SLAs, staleness detection, **completeness is not recency**, source-side watermarks,
circuit-breaking on incomplete snapshots.
Exam: Associate Troubleshooting and Monitoring 10%; Professional Monitoring and Alerting 10%.
Data: `summary.html`, `stoptimesspan.json`, the date-keyed snapshots, and the collector manifest.
Implement: `ztm.lib.freshness.parse_summary_html()`, `source_staleness(spark, now)`, and crucially
`snapshot_readiness(spark, endpoint) -> DataFrame[date, agency_id, rows, expected_rows, is_complete]`,
combining `stoptimesspan` coverage with a trailing-median row-count band.
Invariants: for every snapshot date marked complete, the row count sits within a tolerance band of the
trailing median for the same weekday; **readiness is monotonically non-increasing as forward offset
grows**, so D+3 and D+4 are necessarily flagged incomplete, asserted as a property rather than against
the literal 1607; staleness is never negative; every registry endpoint appears in the staleness report.
**This is what stops L7 from fabricating 1147 deletes.**

### L7. SCD Type 2 on `dim_stop` `[L]`
Concepts: SCD2 mechanics, **attribute-hash selection**, the two-step expire-then-insert `MERGE INTO`,
`valid_from`, `valid_to`, `is_current`, surrogate keys.
Implement: `ztm.lib.scd2.apply_scd2(spark, target, source, natural_key, tracked_attrs, effective_date)`.
Invariants, all value-free:
exactly one `is_current = true` row per `stop_id`;
no overlapping `[valid_from, valid_to)` intervals per key;
intervals gapless and contiguous per key;
the current row's `valid_to` equals the sentinel `9999-12-31`;
**version count per key is at most the number of distinct processed effective dates**, which is the
assertion that fails when `date` is wrongly included in the hash, per finding 2.3(b);
surrogate keys unique and never reused;
re-applying the same snapshot adds zero versions;
out-of-order replay is rejected by a late-arrival guard.
Prerequisite: L6.

### L8. Build the star schema `[L]`
Concepts: fact and dimension separation, explicit grain declaration, surrogate-key lookup joins,
unknown members, degenerate dimensions, generated date and time dimensions.
Implement: `dim_date`, `dim_time_of_day`, `dim_route` reusing `apply_scd2`, `dim_trip`,
`fct_departure_observation`.
Invariants: the declared grain holds with zero duplicate grain tuples; **zero orphan foreign keys**,
with `-1` permitted; the `-1` member is present in every dimension; `fact + quarantine == silver`;
no NULL surrogate keys; `dim_date` is gapless with exactly one row per date in the fact's range.

### L9. Window functions on real punctuality `[L]`, needs 2 to 6 hours of data
Concepts: `Window.partitionBy().orderBy()`, `lag`, `lead`, `row_number`, `rank`, `dense_rank`,
`rowsBetween` against `rangeBetween`, running aggregates, dedup via `row_number`, gaps and islands for
trip segmentation.
Implement: `fct_trip_punctuality` via `ztm.lib.windows.latest_observation_per_grain()`, `delay_delta()`,
`segment_trips_by_gap()`.
Invariants: dedup leaves exactly one row per grain; `max_delay_s` is at least `first_delay_s` and at
least `last_delay_s`; running sums are monotone for non-negative measures; `lag` is null for exactly the
first row of each partition; **a `rowsBetween(unbounded, current)` implementation and a self-join
aggregate agree**, the two-implementations-agree pattern; segment ids are dense per partition.

### L10. Structured Streaming and micro-batching from the landing zone `[L]`, needs at least a day of files
Concepts: `readStream.format("json")` over `raw/`, `maxFilesPerTrigger`, `Trigger.AvailableNow` against
`processingTime`, checkpoints, exactly-once file sources, `foreachBatch` with `MERGE` upserts, restart semantics.
Implement: `ztm.lib.streaming.stream_bronze_positions()` and `upsert_silver_positions(batch_df, batch_id)`.
Invariants: **batch and stream agreement**, the streaming output equals a full batch recompute over the
same files; splitting the input and running two `AvailableNow` passes yields the same final table as one
pass, asserted programmatically with no sleeps; no duplicate grain rows after restart; committed offsets
advance; replaying a `batch_id` does not duplicate.

### L11. Watermarks, late data, and stateful aggregation `[L]`
This is where the Professional reach begins.
Concepts: event time against processing time, `withWatermark`, `groupBy(window(...))`, append, update and
complete output modes, `dropDuplicatesWithinWatermark`, state store growth.
Data: GPS positions carry real out-of-orderness, since per-vehicle `generated` trails `lastUpdate` by
several seconds.
Implement: `windowed_delay_by_route(stream_df, watermark="2 minutes", window="5 minutes")`.
Invariants: in append mode no window is emitted before the watermark passes, so
`window.end + watermark <= max_event_time` for every emitted window; emitted counts are at most input
rows, and the dropped count equals an independently recomputed count of rows whose event time preceded
the watermark on arrival; **the state row count stays bounded** across the run;
`dropDuplicatesWithinWatermark` leaves exactly one row per `(vehicle_id, generated)`.

### L12. Schema evolution, enforcement, and quarantine `[L]`
Concepts: `mergeSchema`, `overwriteSchema`, schema enforcement, the rescued-data pattern, type conflicts,
widening against narrowing, Delta column mapping, `PERMISSIVE` with `_corrupt_record` against `FAILFAST`.
Data: the verified conflicts in 2.3(c) only.
Include an explicit sub-task: **prove or disprove the documented claim that `?v=1` and `?v=2` differ.**
They currently do not, and verifying a documented claim rather than trusting it is the actual skill.
Implement: `ztm.lib.quality.with_rescued_data()`, `evolve_bronze(spark, path, new_df, policy)`,
`quarantine_failures()`.
Invariants: after evolution, time travel to the prior version shows all pre-existing rows readable and
unchanged; new columns are NULL for old rows and never defaulted; a type-narrowing write raises, asserted
on exception type rather than message; `quarantined + accepted == input`; the rescued column is never
non-empty without a corresponding quarantine row; no `VoidType` is ever persisted.

### L13. The snowflake schema, and star against snowflake equivalence `[L]`
Concepts: normalisation to 3NF, outriggers, hierarchies, self-referencing dimensions via `parentStation`,
join depth and cost, and when snowflaking is actually correct.
Implement: the full `gold_snow` model from section 5, plus `conform_star_to_snowflake()`.
Invariants: every outrigger satisfies a functional-dependency check, meaning
`count(distinct attr_tuple)` per key is 1 so no key maps to two attribute tuples;
zero orphans **at every depth**; the `parent_station_sk` graph is acyclic and terminates;
**the star and the snowflake answer the same five benchmark queries with identical sorted result sets**;
the snowflake stores strictly fewer attribute cells than the star for the same information.

### L14. Multi-day SCD2, late-arriving dimensions, Change Data Feed `[L]`, needs 3 or more real days
Concepts: Delta Change Data Feed via `delta.enableChangeDataFeed`, `readChangeFeed` and `_change_type`;
CDC-driven SCD2; late-arriving dimension members; retroactive back-dating;
`MERGE ... WHEN NOT MATCHED BY SOURCE`.
Implement: `scd2_from_cdf(spark, bronze_path, starting_version)`, `late_arriving_member(dim, nk)` as
stub-then-backfill, and `expire_missing_members()`.
Invariants: all L7 invariants still hold; **the CDF-driven dimension is identical to a full
snapshot-diff rebuild**, which is the strongest test available under live data; `_change_type` counts
reconcile with rows added and changed; a late-arriving member never creates a second current row;
back-dating preserves interval contiguity; a member that disappears and reappears gets a new version
rather than reviving the old one.

### L15. Performance, layout, and maintenance `[L]`
Concepts: partitioning against Z-ORDER and liquid clustering, file sizing, `OPTIMIZE`, `VACUUM`,
retention, data-skipping statistics, broadcast joins, AQE, shuffle partitions, `explain`, predicate
pushdown, applied to the roughly 6000 files per day the collector genuinely creates.
Implement: `ztm.lib.maintenance.compact(path, zorder_by)`, `tune_shuffle_partitions()`,
`with_broadcast_dims()`.
Invariants: after `OPTIMIZE` the file count strictly decreases while the row count is unchanged;
**files scanned for a point query on the Z-ORDER key decreases**, read from Delta scan metrics or
`explain` and **never from wall-clock**; `VACUUM DRY RUN` reports nothing inside retention; the
dimension-join physical plan contains `BroadcastHashJoin`; results are bit-identical before and after
every layout change.

### L16. Unity Catalog, Volumes, and getting the data up `[D]`
Concepts: the UC three-level namespace, managed against external tables, Volumes, `GRANT`, lineage,
`information_schema`, Catalog Explorer.
Exam: Associate Governance and Security 15% plus Platform 6%; Professional Governance 7% plus Security 10%.
Why it must be Free Edition: Unity Catalog, Volumes, grants, lineage and system tables have no OSS
equivalent, so the platform is the lesson. The egress restriction in 2.2 is itself lesson content.
Implement: `ztm.collector.uploader` driving the Files API through the `databricks` CLI to push `raw/`
into `/Volumes/workspace/ztm_raw/landing/`, the UC schema DDL, grants to a group, and a bundle target.
Invariants: pytest runs locally and drives the CLI and a serverless SQL warehouse. Every local raw
partition exists in the Volume with matching byte size and sha; `information_schema.tables` contains the
expected set; **no table resides in `hive_metastore`**; lineage edges exist for each bronze to silver pair.

### L17. Auto Loader and file-arrival-triggered Lakeflow Jobs `[D]`
Concepts: `cloudFiles` with `format`, `schemaLocation`, `schemaEvolutionMode` of `rescue` or
`addNewColumns`, `_rescued_data`, `maxFilesPerTrigger`; directory listing against file notification;
Lakeflow Jobs tasks, dependencies, retries, **file-arrival triggers**, parameters and alerts.
Exam: Associate Data Ingestion and Loading 21% plus Working with Lakeflow Jobs 16%, so **37% of the
Associate exam in one lesson**.
Why Free Edition: `cloudFiles` is a proprietary source with no OSS equivalent, and file-arrival triggers
and the Jobs scheduler are platform services.
Implement: an Auto Loader notebook over the Volume plus a three-task job of ingest, transform and quality
gate, deployed via a bundle.
Invariants: local pytest runs `databricks bundle deploy`, then `databricks jobs run-now --wait`, then
asserts via SQL that the run state is SUCCESS; `_rescued_data` is non-null only for rows that also appear
in quarantine; **re-uploading an identical file does not increase row counts**; adding a file with a new
column widens the schema and restarts the stream exactly once; retry configuration read back through
`databricks jobs get` matches the bundle spec.
Budget: the limit is 5 concurrent tasks, so use exactly 3 sequential ones.

### L18. Declarative pipelines, local first then Lakeflow `[H]`
**Part A, local `[L]`.**
Open-source Spark Declarative Pipelines ships in PySpark 4.2: `spark-pipeline.yml`,
`from pyspark import pipelines as dp`, `@dp.materialized_view`, `@dp.table`,
`@dp.append_flow(target=...)`, `dp.create_streaming_table()`, and
`spark-pipelines init|dry-run|run --full-refresh-all`.
That gives the declarative model, the DAG, materialized-view against streaming-table semantics, and
full-refresh mechanics **locally and for free**. Needs the `pipelines` extra.
**Part B, Free Edition only `[D]`.**
Port to Lakeflow Declarative Pipelines and add what OSS lacks: expectations via `@dlt.expect_or_drop` and
`EXPECT ... ON VIOLATION DROP|FAIL`, AUTO CDC via
`create_auto_cdc_flow(..., stored_as_scd_type=2)`, the pipeline event log, the pipeline UI, dev against
production mode, and the pipeline scheduler.
Invariants: Part A, `spark-pipelines dry-run` exits 0 and resolves the full DAG, and the SDP-produced gold
tables equal the L8 hand-built ones. Part B, query the pipeline event log by SQL and assert that
expectation metrics exist and `flow_progress` shows zero failed flows; and crucially, **point
`tests/invariants/scd2.py` unchanged at the AUTO CDC SCD2 table and require every L7 invariant to pass**,
which is the cleanest available proof that the hand-rolled `apply_scd2` was correct.
Budget: one active pipeline per type, so build exactly one.

### L19. CI/CD, Git folders, bundles, and a DQ dashboard `[D]`, optional
Concepts: Databricks Git folders, bundle targets for dev and prod, variable substitution,
`databricks bundle validate|deploy|run`, promotion, a data-quality dashboard over the DQ tables, alerts.
Invariants: `bundle validate` exits 0 for both targets; a deployed dev job's name is prefixed per the
target; a prod deploy without `--force` on a dirty tree is refused; the DQ table is queryable from the
dashboard's warehouse.

### Associate exam coverage check

| section | weight | lessons |
| --- | --- | --- |
| Databricks Intelligence Platform | 6% | L16 |
| Data Ingestion and Loading | 21% | L1, L2, L10, L12, L17 |
| Data Transformation and Modeling | 22% | L3, L4, L5, L7, L8, L9, L13, L14 |
| Working with Lakeflow Jobs | 16% | L17, L18B, L19 |
| Implementing CI/CD | 10% | L19, L17 bundles |
| Troubleshooting, Monitoring, Optimization | 10% | L6, L11, L15 |
| Governance and Security | 15% | L16, L18B, L19 |

Professional reach: L11 watermarks and state, L14 CDF and SCD2 depth, L15 cost and performance,
L18B declarative quality, L12 cleansing.
These map onto Developing Code 22%, Cost and Performance 13%, Transformation and Quality 10%,
Monitoring 10%, Data Modelling 6%.

### Suggested calendar

- Hour 1: L0 and start `collect-bg`.
- Day 0: L1 to L8, all satisfiable from one collector run.
- Day 1: L9 and L10, once overnight GPS files exist.
- Day 2: L11 and L12.
- Days 3 to 5: L13, L14 which needs three days of snapshots, and L15.
- Week 2: L16 to L19.

---


# Implementation prompt: Gdansk ZTM PySpark + Databricks learning repository

You are implementing a self-teaching repository that takes its author from zero to
**Databricks Certified Data Engineer Associate**, then into **Professional** territory,
using the live Gdansk ZTM public transport open data API as the only data source.

Work in `/Users/lukaszkedron/dev/gdansk_transport`.
The directory is empty apart from `.claude/` and this file.
It is **not** a git repository yet.

Read this whole document before writing anything.
Section 2 was established by fetching every endpoint and measuring the payloads.
Several obvious-sounding assumptions about this API are **false**, and section 2.3 says which.
Do not re-derive those. Do not invent fixture data.

---

## 1. Settled decisions

1. **Certification path.**
   DE Associate is the spine.
   Later lessons reach into Professional material: watermarks and state, Change Data Feed, cost and performance, deeper SCD2.

2. **Runtime.**
   Local-first.
   Lessons run on local PySpark plus `delta-spark`, driven by pytest, for a fast red and green loop.
   Four lessons are Databricks Free Edition only, reserved strictly for cases where the platform feature *is* the lesson.

3. **Data.**
   Live collector only.
   No committed fixtures. No synthetic data generator.
   The learner runs a collector against the real API, and the lake directory is gitignored.

4. **Lesson format.**
   Branch `lesson-N` carries a README brief plus **failing** pytest tests.
   The learner implements until green.
   Branch `lesson-N-answer` carries the reference implementation.
   `lesson-N` contains lessons 1 through N-1 already solved.

5. **Consequence of decision 3, and it governs every test in the repository.**
   Tests cannot assert fixed values, because the data changes on every fetch.
   Every test asserts **invariants and properties** instead.
   This is enforced mechanically, see section 8.

---

## 2. Verified facts

### 2.1 Dependency pins, and the trap

PyPI currently serves `pyspark` 4.3.0 and `delta-spark` 4.4.1.
But `delta-spark==4.4.1` declares `pyspark>=4.0.1,<=4.2.0`, and its Maven POM compiles against
`spark-sql_2.13:4.2.0` on Scala 2.13.17.
An unpinned `pip install pyspark delta-spark` either silently backtracks to an older delta-spark or
produces a Python and JAR mismatch that only fails at runtime with
`ClassNotFoundException: org.apache.spark.sql.delta.*` or a Scala `NoSuchMethodError`.

```toml
requires-python = ">=3.11,<3.14"          # local Python 3.13.4 is fine
dependencies = [
  "pyspark[sql]==4.2.0",                  # NOT 4.3.0
  "delta-spark==4.4.1",
  "httpx==0.28.*",
  "tenacity==9.*",
  "pydantic==2.*", "pydantic-settings==2.*",
  "pyyaml==6.*",
  "selectolax==0.3.*",                    # summary.html parsing
]
[project.optional-dependencies]
dev       = ["pytest==9.2.*", "pytest-timeout", "pytest-xdist", "chispa==0.12.*", "ruff", "mypy"]
pipelines = ["pyspark[pipelines]==4.2.0"] # lesson 18A, pulls grpcio and Spark Connect
```

- **JDK: Temurin 21 LTS.**
  **No JDK is installed on this machine**, so bootstrap must install one or every Spark call dies with
  "Unable to locate a Java Runtime".
  Spark 4.2.0 runs on Java 17, 21 or 25. Choose 21 because it matches DBR 17.x.
  `brew install --cask temurin@21`, then `export JAVA_HOME=$(/usr/libexec/java_home -v21)`.
- **Do not put `databricks-connect` in the main venv.**
  Version 19.4.0 pins `python==3.12.*`, which is incompatible with the local 3.13.4.
  Use the standalone CLI instead: `brew install databricks/tap/databricks`.
- Lock with `uv`. Install it, run `uv lock`, commit `uv.lock`.
- `tools/doctor.py` runs before any lesson and asserts: `java -version` major is 17 or 21, and the
  Spark version delta-spark expects equals `pyspark.__version__`.
- **Pre-warm the Ivy cache in `make setup`** with `spark.jars.packages=io.delta:delta-spark_2.13:4.4.1`,
  otherwise the first test run is a two minute Maven download that fails outright when offline.
- Test session config: `spark.sql.shuffle.partitions=4`, `spark.sql.session.timeZone=UTC`,
  `spark.databricks.delta.retentionDurationCheck.enabled=false` for the VACUUM lesson,
  `spark.ui.enabled=false` except in lesson 15.
  Note that Spark 4.x defaults `spark.sql.ansi.enabled=true`.
  Keep it on. It matches DBR and cast-failure behaviour is itself an exam topic.

### 2.2 Databricks Free Edition constraints

- **Outbound internet is restricted to a trusted-domain allowlist**, so the collector **cannot** reach
  the ZTM API from inside the workspace.
  The collector stays on the laptop and uploads to a Unity Catalog Volume.
  Design every Databricks lesson around an upload path, never a fetch path.
- Serverless compute only. No custom cluster configuration.
- One SQL warehouse, 2X-Small.
- Maximum 5 concurrent job tasks per account.
- One active Lakeflow pipeline per pipeline type.
- No Scala and no R, so all practice stays in Python and SQL.
- One workspace and one metastore. No account console or account-level APIs. Non-commercial use only.

### 2.3 What is actually true about this data, including three things that are not

CKAN package `c24aa637-3619-4dc2-a171-a23eec8f2172` on `https://ckan.multimediagdansk.pl`, 27 resources.
Terms of use are published as `regulamin-korzystania-z-danych.pdf` in the same package.
Read it, honour it, attribute the source in the README, and keep polling modest.

**(a) The five forward dates are NOT five clean dimension versions.**
The daily snapshots are JSON objects keyed by date, today plus four forward days, in one fetch.
Measured on `stops.json` and `routes.json` for 2026-12-10 through 2026-12-14:

| offset | stops | added | removed | changed | routes |
| --- | --- | --- | --- | --- | --- |
| D+0 | 2754 | 0 | 0 | 0 | 182 |
| D+1 | 2771 | 17 | 0 | 0 | 183 |
| D+2 | 2619 | 20 | 155 | 66 | 154 |
| D+3 | 2534 | 23 | 243 | 99 | 139 |
| D+4 | **1607** | 0 | **1147** | 0 | **93** |

Forward dates are **progressively published, therefore incomplete**.
Running SCD2 naively across all five fabricates roughly 1147 spurious expiries.
This becomes its own lesson rather than a bug, gated on `stoptimesspan.json`, which publishes
per-agency authoritative coverage windows. Agency 1 covered 12-10 to 12-14, agency 17 only to 12-13.

**(b) The only attribute that differs between forward snapshots of the same `stopId` is `date` itself.**
That accounts for all 66 and 99 "changed" rows above.
So the SCD2 change hash must **exclude** `date`.
A learner who includes it gets a new version per key per day forever, which is a perfect graded invariant.

**(c) `?v=1` and `?v=2` of `gpsPositions` are schema-identical today.**
Both return the same 15 keys.
**Do not build the schema evolution lesson on the version suffixes.**
The verified evolution material is instead:
- `vehicleCode` is **int** in `/departures` (`2778`) but **string** in `/gpsPositions` (`"2816"`), a genuine cross-feed type conflict.
- `pickupType`, `dropOffType`, `shapeDistTraveled` and `timepoint` are **100% null** in `stopTimes`, 6446 of 6446 rows, so JSON inference yields `VoidType`.
- `tripId` and `scheduledTripStartTime` are null in about 12% of GPS rows, so null-only micro-batches flip the inferred type.
- `lastUpdate` has **two formats**: `"2026-12-10 02:17:37"` on static feeds, naive and Europe/Warsaw, against `"2026-12-10T22:52:31Z"` on live feeds, UTC.
- `kategorie.json` is served with a **UTF-8 BOM**, so `json.load` raises `Unexpected UTF-8 BOM`.
- `agencies.json` carries a nested `topologyVersions.topologies[]` array, a struct of array that needs exploding.

**(d) `stopTimes` encodes time of day on the OLE epoch `1899-12-30`**, rolling to `1899-12-31` for
after-midnight service times. 18 of 6446 rows on route 6. This is the service-day arithmetic lesson.

**(e) Measured volumes, which force the collector to subset.**
`stopTimes` is 3.4 MB and 6446 rows **per route per date**, so all 182 routes times 5 dates is roughly
5.8M rows and 3 GB per fetch.
`stopsintrip.json` is 16.6 MB and 90,458 rows.
`/departures` is 547 KB per poll, 997 departure rows, with only 754 of 2783 stops populated, split
768 REALTIME against 229 SCHEDULED.
`/gpsPositions` is 16 KB and 51 vehicles at 23:00, rising to several hundred at peak.

**(f) `files.cloudgdansk.pl` could not be verified** from the research sandbox, which intercepts TLS and
returned a self-signed certificate error for that host while `ckan.multimediagdansk.pl` passed.
Assume it works on the real machine, but make `dim_vehicle` degrade gracefully if it does not.

**(g) `agencies.json` has 11 agencies, each with exactly one topology version right now.**
Topology history accrues over real wall-clock time.

### 2.4 Endpoint reference

Under `https://ckan.multimediagdansk.pl/dataset/c24aa637-3619-4dc2-a171-a23eec8f2172/resource/`:

| dataset | path suffix |
| --- | --- |
| stops | `4c4025f0-01bf-41f7-a39f-d156d201b82b/download/stops.json` |
| routes | `22313c56-5acf-41c7-a5fd-dc5dc72b3851/download/routes.json` |
| trips | `b15bb11c-7e06-4685-964e-3db7775f912f/download/trips.json` |
| stopsintrip | `3115d29d-b763-4af5-93f6-763b835967d6/download/stopsintrip.json` |
| stoptimes index | `a023ceb0-8085-45f6-8261-02e6fcba7971/download/stoptimes.json` |
| agencies | `dff5f71f-0134-4ef3-8116-73c1a8e929a5/download/agencies.json` |
| kategorie | `8b5175e6-7621-4149-a9f8-a29696c73d8d/download/kategorie.json` |
| shapes | `da610d2a-7f54-44d1-b409-c1a7bdb4d3a4/download/shapes.json` |
| expeditiondata | `f84afb16-a271-4dce-80a5-3ff20dfd4f97/download/expeditiondata.json` |
| stoptimesspan | `9c3d6fed-5394-4ef1-b2c6-c8716999149c/download/stoptimesspan.json` |
| summary | `78b5cd75-8184-4878-8704-7a622d84d709/download/summary.html` |
| GTFS zip | `30e783e4-2bec-4a7d-bb22-ee3e3b26ca96/download/gtfsgoogle.zip` |

Live: `https://ckan2.multimediagdansk.pl/gpsPositions?v=2`,
`https://ckan2.multimediagdansk.pl/departures`,
`https://ckan2.multimediagdansk.pl/displayMessages`,
`https://files.cloudgdansk.pl/d/otwarte-dane/ztm/baza-pojazdow.json?v=2`,
`https://files.cloudgdansk.pl/d/otwarte-dane/ztm/bsk.json`,
`https://files.cloudgdansk.pl/d/otwarte-dane/ztm/znt.json?v=1`.

`stops` fields: `stopId, stopCode, stopName, stopShortName, stopDesc, subName, date, zoneId, zoneName,
wheelchairBoarding, virtual, nonpassenger, depot, ticketZoneBorder, onDemand, activationDate, stopLat,
stopLon, type, stopUrl, locationType, parentStation, stopTimezone`.

`routes` fields: `routeId, agencyId, routeShortName, routeLongName, activationDate, routeType`.

GPS vehicle fields: `generated, routeShortName, tripId, routeId, headsign, vehicleCode, vehicleService,
vehicleId, speed, direction, delay, scheduledTripStartTime, lat, lon, gpsQuality`.

Departure fields: `id, delayInSeconds, estimatedTime, headsign, routeId, routeShortName,
scheduledTripStartTime, tripId, status, theoreticalTime, timestamp, trip, vehicleCode, vehicleId,
vehicleService`.

`/departures` broke its URL and payload once already, on 2021-12-21.
Treat the endpoint registry as data, not code.

---

## 3. Repository layout

```
gdansk_transport/
  README.md  CURRICULUM.md  pyproject.toml  uv.lock  Makefile  .python-version
  .gitignore                      # data/, logs/, .venv/, _checkpoints/, spark-warehouse/
  config/
    default.yaml                  # data_root, tz, spark conf
    collector.yaml                # endpoint registry overrides, cadences
    routes_allowlist.yaml         # stopTimes fan-out limit, default: the 11 tram routes
  src/ztm/
    config.py                     # Settings via pydantic-settings, env ZTM_DATA_ROOT
    paths.py                      # LakePaths.raw/bronze/silver/gold/checkpoint/quarantine
    session.py                    # build_local_session()
    collector/
      cli.py                      # ztm-collect
      endpoints.py                # Endpoint(name, url, kind, min_interval_s, parser, ...)
      http.py                     # fetch(), ETag and If-Modified-Since, TokenBucket, backoff
      landing.py                  # RawLander.write(), content-addressed path
      scheduler.py                # PollLoop
      manifest.py                 # append-only jsonl ledger
      uploader.py                 # push raw/ to a UC Volume via the databricks CLI
      prune.py
    schemas/{bronze,silver,gold}.py
    lib/                          # the shared library the learner grows lesson by lesson
      bronze.py quality.py scd2.py dims.py facts.py
      freshness.py timeutil.py windows.py streaming.py maintenance.py
  lessons/lesson_NN/solution.py   # the learner writes HERE
  tests/
    conftest.py                   # session-scoped spark fixture, data availability gates
    invariants/                   # reusable assertion helpers, the heart of the design
      scd2.py reconcile.py schema.py determinism.py grain.py
    lesson_NN/test_*.py
    contract/test_endpoints.py    # marked `network`, excluded from the default run
  databricks/
    databricks.yml  resources/{jobs,pipelines}.yml
    notebooks/  pipelines/transformations/  spark-pipeline.yml
  tools/
    lessonctl.py                  # branch chain authoring and verification
    doctor.py
    launchd/pl.ztm.collector.plist.template
```

**Load-bearing convention.**
Tests import only from `ztm.lib.*`, `ztm.schemas.*` and `lessons.lesson_NN.solution`.
Reference answers on `lesson-N-answer` occupy the **same paths**, so each test file is byte-identical
across `lesson-N` and `lesson-N-answer`.
That is what makes a chain of nearly 40 branches maintainable.

### Medallion on disk

```
$ZTM_DATA_ROOT, default ./data
  raw/
    endpoint=gps_positions/ingest_date=2026-12-16/ingest_hour=22/
        gps_positions_20261216T224501Z_<sha8>.json.gz
    endpoint=departures/ingest_date=.../ingest_hour=.../
    endpoint=stops/ingest_date=.../             # daily feeds, no hour dir
    endpoint=routes/... trips/... stopsintrip/... agencies/... kategorie/...
    endpoint=stop_times/ingest_date=.../route_id=6/service_date=2026-12-17/
    endpoint=summary/ingest_date=.../ingest_hour=.../
    _manifest/ingest_date=2026-12-16/manifest.jsonl
  bronze/<table>/  silver/<table>/  gold_star/<table>/  gold_snow/<table>/
  _checkpoints/<stream_name>/   _quarantine/<table>/
```

Why this shape.
Hive-style `endpoint=`, `ingest_date=` and `ingest_hour=` are picked up for free as partition columns by
both `spark.readStream.format("json")` locally and Auto Loader's `cloudFiles.partitionColumns` later.
Hour-level directories keep per-directory file counts sane, roughly 240 per hour at a 15 second cadence.

The filename `{endpoint}_{fetched_at:%Y%m%dT%H%M%SZ}_{payload_sha8}.json.gz` is **content addressed**.
If the payload is unchanged, and static feeds only refresh once at about 01:17 UTC, the target file
already exists and the write is skipped.
That single rule is the entire idempotency story, and it doubles as the `lastUpdate` change-detection demo.

---

## 4. Collector design

```
ztm-collect once   --endpoints gps_positions,departures
ztm-collect loop   --profile realtime|daily
ztm-collect doctor                      # per-endpoint health from the manifest
ztm-collect stats  --since 7d           # files, bytes, gaps, coverage
ztm-collect upload --volume /Volumes/workspace/ztm_raw/landing --since 2026-12-14
ztm-collect prune  --keep-days 30 --keep-hourly-sample
```

Cadences, chosen against the measured payload sizes in 2.3(e):

| endpoint | interval | daily volume gzipped |
| --- | --- | --- |
| `gps_positions` | 15 s, not 10, to leave one tick of headroom | ~5.8k files, ~95 MB |
| `departures` | 60 s | ~1.4k files, ~35 MB |
| `display_messages` | 120 s | small |
| `summary.html` | 30 min | tiny, and it is the freshness oracle |
| the eight daily static feeds | daily at 03:00 local, since they publish around 01:17 UTC | ~25 MB |
| `stop_times` | daily, **allowlist only**: 11 tram routes times today and tomorrow, 500 ms apart | ~70 MB |
| `gtfsgoogle.zip` | weekly | 20 MB |

That is roughly 130 MB per day and 4 GB per month.

**Anti-hammering.**
One `TokenBucket` per host, 2 rps for `ckan2` and 1 rps for `ckan`.
Conditional GETs with `If-None-Match` and `If-Modified-Since`.
`tenacity` exponential backoff with jitter on 5xx and timeouts.
A hard `--max-requests-per-run`.
`User-Agent: gdansk-transport-learning/<version> (+<repo url>)`.

**Crash safety and idempotency.**
Write to `*.tmp`, then `os.replace()` which is atomic on the same filesystem, then append the manifest line.
A manifest record is
`{endpoint, url, fetched_at, http_status, etag, payload_sha256, bytes, path, duration_ms, skipped_reason}`.
The manifest is itself a bronze source. Lessons 2 and 6 read it.

**Background execution.**
`make collect-bg` runs `ztm-collect install-agent`, which **prints** a launchd plist for
`pl.ztm.collector` and never installs it silently.
Documented fallback:
`caffeinate -i ztm-collect loop --profile realtime >> logs/collector.log 2>&1 &`.
Lesson 0 starts this in its first minute so long-horizon data accrues while lessons 1 to 8 are worked.

**Degradation.**
A dead endpoint records its HTTP status and the loop continues.
`tests/contract/`, marked `network` and excluded from the default run, asserts that each endpoint still
returns the expected top-level shape.

---

## 5. Dimensional models

### Star, in `gold_star`

Facts:

| table | grain | key measures |
| --- | --- | --- |
| `fct_vehicle_position` | one row per `(vehicle_id, generated)` GPS fix | `speed_kmh`, `delay_seconds`, `heading_deg`, `gps_quality`, `lat`, `lon` |
| `fct_departure_observation` | one row per `(stop_id, route_id, trip_id, scheduled_trip_start_time, observed_at)` | `delay_seconds`, `minutes_to_departure`, `estimated_minus_theoretical_s` |
| `fct_scheduled_stop_time` | one row per `(service_date, route_id, trip_id, variant_id, stop_sequence)`, a plan or factless fact | `scheduled_offset_seconds`, `is_passenger_stop`, `is_on_demand` |
| `fct_trip_punctuality` | one row per `(service_date, route_id, trip_id, scheduled_trip_start_time)`, an accumulating snapshot built by windowing | `first_delay_s`, `last_delay_s`, `max_delay_s`, `delay_recovered_s`, `stops_observed`, `stops_scheduled`, `coverage_pct` |

Dimensions, flat and denormalised:
`dim_date`;
`dim_time_of_day`, 1440 rows at minute grain with `is_peak` and `service_period`;
`dim_stop`, SCD2, natural key `stop_id`, with zone and municipality flattened in;
`dim_route`, SCD2, natural key `route_id`, with agency name, timezone and category flattened in;
`dim_trip`, natural key `(route_id, trip_id)`, with `trip_type` of MAIN, SIDE or NON_PASSENGER plus
`is_main_route` and `is_technical`;
`dim_vehicle`, SCD2, natural key `vehicle_id`;
`dim_agency`, SCD2.
Degenerate dimensions on the departure fact: `status` and `departure_id` such as `"T22R403"`.

Every dimension carries
`(_sk, _nk, valid_from, valid_to, is_current, _attr_hash, _source_file, _ingested_at)`
and a mandatory **`-1` unknown member**.
The unknown member is not optional here: `trip_id` is null in about 12% of GPS rows and `vehicle_code`
is null for all 229 SCHEDULED departures.

### Snowflake, in `gold_snow`, genuinely normalised three joins deep

```
fct_departure_observation
|- dim_stop_sf(stop_sk, stop_id, stop_name, stop_code, lat, lon,
|              zone_sk, stop_type_sk, accessibility_sk,
|              parent_station_sk -> dim_stop_sf)        <- self-referencing hierarchy
|   |- dim_zone(zone_sk, zone_id, zone_name, municipality_sk)
|   |   `- dim_municipality(municipality_sk, municipality_name, is_core_city)   <- depth 3
|   |- dim_stop_type(stop_type_sk, type_code, type_name, is_rail_based)
|   `- dim_accessibility(accessibility_sk, wheelchair_boarding_code, on_demand_flag, label)
|- dim_route_sf(route_sk, route_id, short_name, long_name, agency_sk, route_type_sk, category_sk)
|   |- dim_agency_sf(agency_sk, agency_id, agency_name, operator_group_sk, contact_sk)
|   |   |- dim_operator_group(...)        -- GAiT, PKS Gdansk, ZKM Gdynia
|   |   `- dim_agency_contact(contact_sk, url, phone, email, fare_url)
|   |- dim_route_type(route_type_sk, route_type_code, route_type_name, gtfs_route_type)
|   `- dim_route_category(category_sk, category_code, category_name)   -- kategorie.json
|- dim_vehicle_sf(vehicle_sk, vehicle_id, vehicle_code, model_sk, operator_sk)
|   `- dim_vehicle_model(model_sk, model_name, manufacturer_sk, traction_sk,
|                        capacity_total, low_floor_pct)
|       |- dim_manufacturer(manufacturer_sk, manufacturer_name, country)   <- depth 3
|       `- dim_traction(traction_sk, traction_code, traction_name)
|- dim_trip_sf(trip_sk, route_id, trip_id, headsign, direction_sk, trip_type_sk, topology_version_sk)
|   `- dim_topology_version(topology_version_sk, agency_sk, version_number, start_date, end_date)
`- dim_calendar(date_sk) - dim_month - dim_quarter - dim_year
```

Depth is real, not decorative:
`fct -> dim_vehicle_sf -> dim_vehicle_model -> dim_manufacturer` and
`fct -> dim_stop_sf -> dim_zone -> dim_municipality` are both three hops.

`dim_topology_version` is a genuine outrigger carrying ZTM's own validity intervals, built from
`agencies.json` and `stopsintrip.topologyVersionId`.
That makes it a **reference oracle for SCD2 correctness**, because the source literally ships a
type 2 table of its own.

---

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

## 7. Branch mechanics, solved by not rebasing

The problem: 19 lessons times 2 branches is 38 branches where `lesson-N` must contain lessons 1 to N-1
solved. Editing lesson 3 naively means rebasing 32 branches.

The solution: the public branches are pointers into one linear trunk.

1. Keep a single linear branch `course`.
   Each lesson contributes exactly two commits, in order:
   `lesson NN: task`, carrying the README brief, `tests/lesson_NN/`, and a `lessons/lesson_NN/solution.py`
   stub that raises `NotImplementedError`;
   then `lesson NN: answer`, which fills in the stub and any `src/ztm/lib/*` it needs.
2. Tag them: `git tag -f lNN-task <sha>` and `git tag -f lNN-answer <sha>`.
3. `tools/lessonctl.py publish` force-points the public branches at those tags with
   `git branch -f lesson-03 l03-task`. No rebase, ever.
   The "contains 1 to N-1 solved" property falls straight out of the trunk's linearity.
4. Fixing lesson 3 is `git commit --fixup l03-task` then
   `git rebase -i --autosquash l03-task~1` on `course`, a single rebase, then `lessonctl publish`
   re-points all 38 branches in one pass.
5. **`tools/lessonctl.py verify` is the real safety net.** For each N, in a scratch worktree:
   `git worktree add --detach $T lNN-task`, then `pytest tests/lesson_NN` must **fail**, and fail with an
   assertion or `NotImplementedError` rather than a collection error, while
   `pytest --ignore=tests/lesson_NN` must **pass** so earlier lessons stay green;
   then `git worktree add --detach $T lNN-answer`, where `pytest tests/` must pass entirely.
   Run this in CI on every push to `course`.
6. `lessonctl lint` enforces commit-message discipline and the no-magic-numbers rule in `tests/`.
7. `lessonctl new NN --title "..."` scaffolds both commits.
8. Learner ergonomics: `make lesson N` switches branch, `make answer N` shows
   `git diff lesson-N..lesson-N-answer`, and `make hint N` gives progressive disclosure.

Because test files are byte-identical between `lesson-N` and `lesson-N-answer`, and all assertions live in
`tests/invariants/`, changing an invariant is one commit on the trunk rather than 19 edits.

Rejected alternatives: stacked-PR tooling such as Graphite or `git machete` still requires a rebase and
adds a dependency; orphan branches per lesson lose the containment property and duplicate history.

---

## 8. Testing strategy

Four invariant families, all living in `tests/invariants/`:

- **Structural**: schema conformance, declared grain, foreign keys, unknown member present.
- **Algebraic**: counts reconcile, unions sum, `quarantined + accepted == input`.
- **Idempotence and determinism**: run twice, two independent implementations agree, batch equals stream,
  CDF equals snapshot diff.
- **Ordering and monotonicity**: interval contiguity, non-decreasing offsets, bounded state, readiness
  monotonicity.

The core vocabulary: `assert_unique_grain`, `assert_no_orphans`, `assert_scd2_intervals`,
`assert_schema_conforms`, `assert_layer_reconciles`, `assert_recompute_agrees`, `assert_fresh`.

Two hard rules.

1. **No magic numbers.** `lessonctl lint-tests` rejects any test file containing numeric literals other
   than `0`, `1` and sentinel dates. All assertions route through `tests/invariants/`.
   This is what keeps live data from making the suite flaky.
2. **Insufficient data skips, it does not fail.**
   `@pytest.mark.requires_data(min_files=..., min_span_hours=...)` plus a `--data-report` flag that prints
   exactly which command to run and how long to wait.
   A failure there would be indistinguishable from a broken implementation.

Streaming tests use `Trigger.AvailableNow` with `awaitTermination(timeout)` and `pytest-timeout`, and
inspect `query.lastProgress`. No `sleep` anywhere.

---

## 9. Build order

1. Bootstrap: Temurin 21 and `uv`, `pyproject.toml` with the exact pins from 2.1, Ivy pre-warm, and verify
   a trivial Spark job plus a Delta round trip actually run. Do not proceed until that is green.
2. `git init`, `.gitignore`, README with data attribution and the terms-of-use link.
3. `config.py`, `paths.py`, `session.py`, `tools/doctor.py`, `tests/conftest.py`.
4. The collector end to end, then **start it and leave it running**. Everything downstream needs
   accumulating data.
5. `tests/invariants/` and `src/ztm/lib/quality.py`.
6. Lessons 1 to 19 on `course`, in order, each as its task commit then its answer commit.
7. `tools/lessonctl.py`, then `publish` and `verify`.
8. The Databricks bundle and notebooks under `databricks/`.

---

## 10. Risks and mitigations

1. **Thin data on a fresh clone.** L1 to L8 need only one `ztm-collect once`, under 60 seconds.
   Tests gate on `requires_data` and L0 starts the collector in its first minute.
2. **Incomplete forward snapshots**, measured at 1607 against 2754 stops. L6 strictly precedes L7 and the
   readiness gate is graded.
3. **Value-dependent tests.** The no-magic-numbers lint rule in section 8.
4. **API change or endpoint death.** `/departures` already broke once, on 2021-12-21. The endpoint
   registry is config; the collector records status and continues; `ztm-collect doctor` reports health;
   `tests/contract/` asserts top-level shape. L6 and L12 are about exactly this.
5. **`files.cloudgdansk.pl` unverified.** `dim_vehicle` degrades to `vehicle_id`, `vehicle_code` and
   `vehicle_service` only, with a single unknown member in `dim_vehicle_model`. L13 asserts structure, and
   `@pytest.mark.optional_source("vehicle_db")` skips the model and manufacturer depth.
6. **Disk growth of roughly 4 GB per month.** `ztm-collect prune --keep-days 30 --keep-hourly-sample`,
   `data/` gitignored, and L15 turns the small-file problem into the compaction lesson.
7. **Hammering or being blocked.** Per-host token buckets, conditional GETs, the 15 and 60 second cadences,
   an identifying User-Agent with a contact URL, `--dry-run`, and the `stopTimes` allowlist of 11 routes
   times 2 dates rather than 182 times 5, which would be 3 GB.
8. **Offline JAR resolution failure.** Ivy pre-warm in `make setup`, a pinned `spark.jars.packages`, and a
   `doctor` check before any lesson runs.
9. **Free Edition quotas.** L17 uses exactly 3 sequential tasks against a limit of 5; L18 uses exactly one
   pipeline; tests cancel their runs.
10. **Free Edition egress.** Never assume the workspace can reach ZTM. The collector stays local and
    `ztm-collect upload` ships raw to a Volume.
11. **Flaky performance assertions.** L15 asserts plan shapes and Delta scan metrics, never wall-clock.
12. **Hanging streaming tests.** `AvailableNow`, `awaitTermination(timeout)`, `pytest-timeout`, no sleeps.
13. **Branch chain rot.** `lessonctl verify` in CI on every push to `course`.
14. **DST in Europe/Warsaw.** L4 asserts 23 or 25 hour days rather than assuming 24.
15. **pyspark and delta drift on a future `uv sync`.** Both pinned exactly, `uv.lock` committed, and
    `doctor.py` cross-checks delta's expected Spark version against the installed `pyspark.__version__`
    before every test session.
16. **Learner stalling.** Each README states "definition of done is these N tests green" plus an estimated
    minutes figure, and `make hint N` gives progressive hints without revealing the answer.

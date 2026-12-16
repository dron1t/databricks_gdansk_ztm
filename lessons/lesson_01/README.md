# 01 · GPS JSON to Delta bronze

Local PySpark · 35 minutes · Associate Data Ingestion and Loading

Run `ztm-collect once --endpoints gps_positions` if these feeds are missing. Start in `lessons/lesson_01/solution.py`.

A poll contains one document with a `lastUpdate` and an array called `vehicles`. The output grain is one vehicle per poll. Two polls may report the same fix.

1. Inspect a landed document and compare Spark's inferred schema with `GPS_SCHEMA` in `ztm.schemas.bronze`. Consider what inference does if every trip ID in a poll is missing.
2. Implement `build_bronze_vehicle_position(spark, raw_path, bronze_path=None)`. Accept the raw root or a list of paths, read multiline JSON with the explicit wire schema and explode the array. Use `POSITION_FIELDS` to produce the ordered columns of `VEHICLE_POSITION_SCHEMA`. An empty landing directory still has this schema.
3. Put `add_ingest_metadata(frame)` in `ztm.lib.bronze`. Preserve the source URI, UTC fetch instant and SHA prefix from each filename. Keep the Delta schema nullable while requiring actual metadata values on every row.
4. Return the DataFrame. If a target is supplied, overwrite that scratch Delta table. Verify that a Python recount of each file agrees with the rows Spark wrote.

Keep the reusable reader in `ztm.lib.bronze` too. Later lessons call it directly.

## Definition of done

All 3 tests pass with `uv run pytest tests/lesson_01 --data-report`. Resolve missing-data skips before moving on. Use `make hint 01` for progressive hints.

# 03 · Conform GPS and departure observations

Local PySpark · 35 minutes · Associate Data Transformation and Modeling

Run `ztm-collect once --endpoints gps_positions,departures` if these feeds are missing. Start in `lessons/lesson_03/solution.py`.

An identifier arrives as a number in departures and as text in GPS. Scheduled rows can lack vehicle details. A GPS row can lack its trip. Preserve these rows.

1. Implement `read_departures(spark, raw_path)` for the raw root or a list of paths. Use `DEPARTURES_SCHEMA` and `DEPARTURE_FIELDS` from `ztm.schemas.silver`. Turn map keys into long `stop_id` values and each stop's lastUpdate into `observed_at`. Explode departures, preserve the native code type and reuse bronze metadata.
2. Implement `normalize_vehicle_code(df)`. Return a DataFrame with a string code. Preserve SQL NULL and avoid textual null markers. Compare a regular cast with try_cast under ANSI mode.
3. Implement `conform_observations(gps, departures)` and return a lossless union by name with missing columns allowed. Set `source` to `gps` or `departures`. Use GPS last_update as observed_at. Derive a provisional long `trip_sk` from route and trip, reserving -1 for missing trips. Compare coalesce and nvl2 when building it.

Put the shared functions in `ztm.lib.observations`. Lesson 8 replaces the provisional key with a dimension lookup.

## Definition of done

All 2 tests pass with `uv run pytest tests/lesson_03 --data-report`. Resolve missing-data skips before moving on. Use `make hint 03` for progressive hints.

# 04 · Service clocks and civil time

Local PySpark · 40 minutes · Associate Data Transformation and Modeling

Run `ztm-collect once --endpoints stop_times,gps_positions` if these feeds are missing. Start in `lessons/lesson_04/solution.py`.

ZTM schedules encode local times as offsets from 1899-12-30. A ride after midnight can belong to the preceding service date. Keep the source service_date independent of the civil date of a timestamp.

Implement the following in `ztm.lib.timeutil` and expose them through the solution.

- `read_stop_times(spark, raw_path)` reads a root or a list of files. Explode stopTimes. Keep last_update, arrival_time and departure_time as strings. Select service_date, route_id, trip_id, variant_id, stop_id, stop_sequence, bus_service_name and service_order (the wire field order).
- `parse_ztm_timestamp(col, feed_kind)` returns a Spark timestamp expression. Static timestamps use Warsaw wall time. Live timestamps carry UTC offsets. Keep the Spark session in UTC.
- `ole_time_to_offset_seconds(col)` returns elapsed seconds including any next-day rollover. Retain the date portion during subtraction.
- `service_day(ts, tz)` returns the civil service date of an instant in the requested zone. For a schedule, the published service_date takes precedence.

Inspect repeated stop sequences. A trip and variant can represent several runs on one date. Include bus_service_name and service_order in the route, trip and variant window. The calendar check includes both the short and long Warsaw DST days.

## Definition of done

All 3 tests pass with `uv run pytest tests/lesson_04 --data-report`. Resolve missing-data skips before moving on. Use `make hint 04` for progressive hints.

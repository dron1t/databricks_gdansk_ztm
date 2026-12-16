# 09 · Where did the trip recover time?

Local · 60 minutes · Associate transformation and modeling

Run `ztm-collect loop --profile realtime` for two to six hours. Capture the timetable with
`ztm-collect once --endpoints stop_times`. A short sample can exercise the operators, but a
longer run makes gaps and repeated forecasts visible. Work in `solution.py` and extract shared
code to `ztm.lib.windows`.

1. Implement `latest_observation_per_grain(df, keys)`. Retain the newest observation per key.
   Break ties by descending departure ID, delay and source file. Compare the behavior of
   row number, rank and dense rank on observations sharing a timestamp.
2. Implement `delay_delta(df, keys)`. Within each trip order by observation time then stop ID.
   Return all original columns plus previous_delay_s, delta_s and running_abs_delay_s.
   Compare a row frame with a range frame when times tie. Try lead to see the next delay.
3. Implement `segment_trips_by_gap(df, keys, gap_minutes=30)`. Reject empty keys. Within
   each partition start segment_id at one and increment only after a strictly larger gap.
4. Implement `fct_trip_punctuality(observations, plan)`. Use the latest non-null delay per
   stop and trip. Group trips by service_date, route_id, trip_id and scheduled_trip_start_time.
   Compute first_delay_s, last_delay_s, max_delay_s, delay_recovered_s (first minus last),
   stops_observed and stops_scheduled (distinct stop IDs). Match the schedule by service date,
   route and trip. Leave coverage_pct null without a denominator. The public plan may combine
   variants, so treat coverage as an estimate.

**Done when all five tests pass** with `uv run pytest tests/lesson_09 --data-report`.
Explain why the running sum agrees with a self-join over the same ordered prefix.

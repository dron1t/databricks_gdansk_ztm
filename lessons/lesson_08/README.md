# 08 · An observation is a fact

Local · 80 minutes · Prerequisite L07

Run `ztm-collect once` if needed. Implement `dim_time_of_day(spark)` and `build_star(spark, raw_path)` in `solution.py` backed by `ztm.lib.dims` and `ztm.lib.facts`. Return a mapping from the seven dimension names and three fact names to DataFrames, plus `quarantine` for rejected departures. See section 5 of the implementation brief for measures and `ztm.schemas.gold.GRAINS` for the precise grain. L09 adds the accumulating snapshot.

Use the first complete service day in the latest publication for this snapshot model. Reuse L07 version construction and keep one unknown row in every dimension. Flatten agency, category ranges, vehicle details when unambiguous and trip topology. Preserve missing vehicle and trip observations with key −1. Generate a gapless local calendar over the departure range and one row per local clock minute. Keep status and departure identifiers on the fact. The two schedule fields bus_service_name and service_order distinguish repeated runs of a variant.

Compute departure measures in seconds or minutes as named. Separate duplicate observations from accepted rows with a stable tie breaker. Verify every foreign key and reconcile all inputs before persisting the model.

Definition of done is both tests green with `pytest tests/lesson_08 --data-report`.

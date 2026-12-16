# 12 · Test a schema change before accepting it

Local · 60 minutes · Associate ingestion and Professional cleansing

Run `ztm-collect once --endpoints gps_positions_v1,gps_positions,departures`. Use the captured
files to test the claim that the two GPS versions expose different vehicle fields.

Implement the following entry points in `solution.py`. Use `ztm.lib.quality` for rescue and
`ztm.lib.evolution` for the Delta policy and wire comparison.

1. `compare_gps_versions(v1, v2)` returns a dictionary with added and removed sets of keys,
   unioned across all vehicles in each gzip. Record the observed differences. Empty sets are
   valid evidence and a later API revision can change the result.
2. `with_rescued_data(df, contract)` projects the declared field-to-type mapping. Put non-null
   unknown values and failed conversions into _rescued_data as JSON, leaving it null on success.
   `quarantine_failures(df)` returns accepted and rejected frames without losing rows.
3. `evolve_bronze(spark, path, new_df, policy)` appends to Delta. With strict, reject a column
   set change with ValueError. With add, permit new nullable fields. Raise TypeError on incompatible
   types or unresolved void fields before writing. GPS supplies string codes while departures
   supply numbers. Preserve the strings and inspect the old version with time travel.

Compare mergeSchema with overwriteSchema, and explain when a rename would require column
mapping. Contrast PERMISSIVE plus _corrupt_record with FAILFAST for malformed JSON. A valid
JSON object with an unexpected key still needs a contract check.

**Done when all four tests pass** with `uv run pytest tests/lesson_12 --data-report`.

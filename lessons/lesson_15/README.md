# 15 · Measure a layout change

Local · 60 minutes · Professional cost and performance

Collect GPS with `ztm-collect loop --profile realtime`. Thousands of small files can arrive
each day. The test splits a real capture across small Delta files with overlapping key ranges
so the experiment is reproducible in a scratch directory.

Implement these functions in `solution.py` with reusable code in `ztm.lib.maintenance`.

* `compact(path, zorder_by)` runs Delta OPTIMIZE, optionally Z-ordering by the supplied keys.
* `tune_shuffle_partitions(spark, partitions=None)` chooses a positive count, rejects zero
  and updates the session setting. Compare the initial and final plans with AQE enabled.
* `with_broadcast_dims(facts, dimensions)` takes pairs of a small dimension and join keys.
  Preserve unmatched facts with left joins and request a broadcast for each small dimension.

Use explain and the Spark UI to inspect scan filters, shuffle exchanges and join selection.
Compare a selective vehicle lookup before and after maintenance using the executed scan's file
counter. Why could partitioning by vehicle create too many directories? How would you choose
between partitioning, Z-order and liquid clustering for an evolving query workload?

**Done when both tests pass** with `uv run pytest tests/lesson_15 --data-report`. File and
scan counts must drop while the full row multiset stays identical. Use VACUUM DRY RUN only.
Retaining old files protects readers, streaming restarts and time travel.

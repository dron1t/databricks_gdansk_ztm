# 10 · Restart a stream without duplicating fixes

Local · 60 minutes · Associate ingestion and loading

Keep `ztm-collect loop --profile realtime` running for a day. The test replays two distinct
GPS snapshots in isolated temporary directories, which also makes an early rehearsal possible.

Implement both entry points in `solution.py` and put the reusable code in `ztm.lib.streaming`.

* `stream_bronze_positions(spark, raw_path, max_files=100)` reads a GPS landing directory.
  Reuse the explicit wire schema and bronze transformation. Apply maxFilesPerTrigger, read
  each multiline file as one response and return the streaming DataFrame without starting it.
* `upsert_silver_positions(batch_df, batch_id, path=None)` is a foreachBatch callback. Use
  a Delta target at the supplied path or the silver vehicle_position table. Match by
  (vehicle_id, generated). Prefer the latest ingestion time, then the greatest source filename.
  Handle multiple candidates within the first batch as well as across separate runs.

Inspect the offsets in lastProgress before and after a checkpoint restart. Compare AvailableNow,
which drains a bounded backlog then stops, with a processingTime trigger for a continuing feed.
Checkpoint offsets track file discovery. A retried callback must also be safe to run twice.

**Done when both tests pass** with `uv run pytest tests/lesson_10 --data-report`. A single
pass, two passes and a replay must all agree with a full batch recomputation.

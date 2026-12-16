# 11 · When is a delay window final?

Local · 75 minutes · Professional stateful processing

Collect GPS overnight with `ztm-collect loop --profile realtime`. A short replay becomes
available after several captures. The longer test needs at least an hour of history.

In `solution.py` and `ztm.lib.watermarks`, build two independent streaming transformations.

* `windowed_delay_by_route(stream_df, watermark="2 minutes", window="5 minutes")` groups by
  route_id and a tumbling event-time window over generated. Output route_id, window,
  observations (all fixes) and avg_delay_s. Attach the watermark before aggregating.
* `deduplicate_positions(stream_df, watermark="2 minutes")` suppresses repeated
  (vehicle_id, generated) within the watermark while allowing old state to expire.

The replay stages an older capture last without editing its contents. Inspect each progress
record and compare each arriving event with that batch's watermark. In append mode Spark waits
for a closed window. In update mode it can revise an open window. Complete mode must retain the
entire result. Explain why the two queries use separate checkpoints and why a late fix can be
excluded from deduplication while its aggregation window is still open.

**Done when all three tests pass** with `uv run pytest tests/lesson_11 --data-report`.
Check both late-row accounting and the maximum state implied by the live event horizon.

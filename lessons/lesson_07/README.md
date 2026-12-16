# 07 · Tracking stop history

Local · 60 minutes · Prerequisite L06

Run `pytest tests/lesson_07 --data-report`. Both tests must pass. Start with `solution.py` and implement `ztm.lib.scd2`. Read the stop fields from the dated object in the latest publication. Expose a generator `stop_snapshots(spark, raw, as_of=None)` yielding (date, DataFrame) in effective order, restricted to complete dates from L06. An absent input must raise FileNotFoundError.

Use the contracts in `ztm.schemas.gold`. Keep source file and original ingestion time. Derive a stable natural key from the key columns and a deterministic version key from the natural key and valid_from. Use the SHA-256 digest of the tracked struct serialized as JSON with explicit nulls. The publication date must never change this digest.

In `apply_scd2`, handle changes, new keys, unchanged rows, same-day corrections, and late replay. Expire the former current row and insert the next version in one Delta transaction. Include a single unknown member. Reject dates older than the last processed snapshot, even when it added no versions. In `build_dim_stop`, apply the gated snapshots to a fresh target. Compare the output before and after replaying the latest date. Inspect half-open intervals in the Delta table.

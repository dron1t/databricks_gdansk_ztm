# 14 · Rebuild stop history from Change Data Feed

Local · 75 minutes plus three publication days · Prerequisite L07

Run `pytest tests/lesson_14 --data-report`. The first real publication is sufficient for the CDF and late-member smoke test. All three tests must pass to finish. Keep `ztm-collect loop --profile daily` active until three complete daily publications exist.

Implement `ztm.lib.cdf` and expose the four functions through `solution.py`. Use a Delta bronze log of complete dated stop snapshots with Change Data Feed enabled. Read changes starting at the requested nonnegative version. For a later start, include the preceding table snapshot. Resolve corrections by commit order, compress consecutive identical hashes, and derive validity intervals in date order. The independent L07 MERGE rebuild must agree with the resulting versions including metadata and surrogate keys.

Use a provisional member for an unknown stop, then replace it with actual history and recompute boundaries. Implement `expire_missing_members` for explicitly complete snapshots only, rejecting empty input. Treat reappearance as a new version. Expiration leaves a genuine period of absence. Do not feed an incomplete forward date into the expiration operation.

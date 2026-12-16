# 06 · Decide when snapshots are ready

Local PySpark · 45 minutes · Associate Troubleshooting, Monitoring and Optimization

Run `ztm-collect once --endpoints stops,routes,summary,stoptimesspan` if these feeds are missing. Start in `lessons/lesson_06/solution.py`.

A recently downloaded forward snapshot can still be incomplete. An apparent disappearance would prematurely expire a dimension member in lesson 7.

Implement `parse_summary_html(html)` as a mapping from CKAN resource UUID to aware UTC publication timestamp. Implement `source_staleness(spark, now, raw_path=None)` using the summary and successful manifest records. Prefer publication time, then the payload timestamp, then fetch time. Return endpoint, last_seen, nonnegative staleness_seconds and is_stale. Include every registry entry. Unknown times remain NULL and flag stale. Compare age with that endpoint's polling interval.

Implement `snapshot_readiness(spark, endpoint, raw_path=None)` in `ztm.lib.freshness`. Return date, agency_id, rows, expected_rows and is_complete for the latest date-keyed publication. Count routes by agency. Stops carry no agency key, so use one NULL agency and the intersection of all published spans. Require coverage and apply the admission policy in `ztm.schemas.silver`.

Use the median of prior first-day publications for that weekday and agency. Count each effective date once. During cold start use the latest publication's first day. Reject zero baselines, counts outside the tolerance and dates beyond the forward limit. Once a date fails, all later dates for that agency are provisional. The stop gate must stay closed even if a later count rebounds.

## Definition of done

All 4 tests pass with `uv run pytest tests/lesson_06 --data-report`. Resolve missing-data skips before moving on. Use `make hint 06` for progressive hints.

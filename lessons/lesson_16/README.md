# 16 · Unity Catalog and Volumes · 45 minutes

**Free Edition** · Associate governance, security and platform fundamentals.

The workspace cannot reliably reach the city API. Collect locally and copy the compressed bytes to a managed Volume. A Volume stores files. A managed table also gives those records a schema, a transaction log and lineage. An external table would leave storage management with the owner of the external location.

1. Authenticate the standalone CLI with `databricks auth login --host https://<your-workspace>`. Select your profile via `DATABRICKS_CONFIG_PROFILE`. Set `BUNDLE_VAR_warehouse_id` from `databricks warehouses list` and `ZTM_UC_GROUP` to an existing group entitled to read these public files. Use a disposable course workspace. The integration run grants this group access and replaces the two course tables.
2. In `solution.py`, implement `setup_sql(group)` and `plan(raw, since=None)`. Return an ordered list of statements and a mapping from local paths to Volume paths. Keep partition directories and skip temporary writes. Try `ztm-collect upload --volume /Volumes/workspace/ztm_raw/landing --since 1d --dry-run`.
3. Define a dev target in `databricks/databricks.yml`. Create schema `workspace.ztm_raw` and Volume `landing`, then upload before reading GPS envelopes. Explode vehicles into `bronze_gps`, project identifiers and timestamps into `silver_gps`, and grant read access. Return the SQL client and uploaded mapping from `provision(raw)`.
4. Inspect the managed tables and their edge in Catalog Explorer. The SQL check requires access to `system.access.table_lineage`. System tables can lag or be unavailable on some workspaces. In that case the lineage check remains unverified.

**Definition of done** is all 3 tests green. Run `pytest tests/lesson_16`, then `pytest -m databricks tests/lesson_16 --timeout=3600`. The latter freezes the file list and manifests, then uploads and downloads all selected files.

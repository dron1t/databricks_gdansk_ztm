# 02 · A replayable file ledger

Local PySpark · 45 minutes · Associate Data Ingestion and Loading

Run `ztm-collect once --endpoints gps_positions` if these feeds are missing. Start in `lessons/lesson_02/solution.py`.

One GPS fix can survive several polls. A process may also fail after writing positions but before updating its ledger. Design for both cases with a single writer.

Implement `ingest_new_files(spark, raw_glob, bronze_path)` for a local raw root, recursive glob or explicit paths. Match the files to the collector manifest. Anti-join on the full payload SHA against a Delta ledger at `<bronze_path>_files`, with columns `_source_file` and `_payload_sha`. Initialize both tables even when the selection is empty.

Use the lesson 1 reader, then keep the latest `(_ingested_at, _source_file)` per `(vehicle_id, generated)`. Merge the winners into Delta before recording the successful files. A retry or an older batch must never replace a newer fix. Return the Delta DataFrame. If bronze is lost, rebuild from the complete selection despite the surviving ledger.

Explain why an INSERT alone would fail after a crash and why a feed's lastUpdate is a poor file identifier.

## Definition of done

All 2 tests pass with `uv run pytest tests/lesson_02 --data-report`. Resolve missing-data skips before moving on. Use `make hint 02` for progressive hints.

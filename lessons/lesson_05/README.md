# 05 · Agencies, topologies and category ranges

Local PySpark · 30 minutes · Associate Data Transformation and Modeling

Run `ztm-collect once --endpoints agencies,kategorie,stoptimesspan` if these feeds are missing. Start in `lessons/lesson_05/solution.py`.

Keep agencies and topology versions at separate grains. The categories document also carries an invisible UTF-8 byte order mark.

Implement `flatten_agencies(spark, path)` for a single file or a file list. Return two DataFrames. The first carries one row per agency with agency_id, agency_name, url, timezone, language, phone, fare_url and email. The second carries agency_id, version_number, start_date and end_date for each actual topology version. Use typed empty frames on an empty input. Preserve parents even if their topology array is empty.

Implement `read_bom_json(spark, path)` to return the category document as one row with metadata, count and results. Decode before parsing and retain routeIdRange as an array of structs. Implement `read_spans(spark, path)` for the stopTimesSpans array, yielding agency_id and date-typed start_date and end_date.

Compare explode, explode_outer and posexplode_outer. Explain when an outer expansion introduces a placeholder that must be omitted from a child table.

## Definition of done

All 4 tests pass with `uv run pytest tests/lesson_05 --data-report`. Resolve missing-data skips before moving on. Use `make hint 05` for progressive hints.

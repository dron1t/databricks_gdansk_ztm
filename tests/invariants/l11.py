import os
from datetime import datetime
from shutil import copy2

import pytest
from pyspark.sql import functions as F

from lessons.lesson_11.constants import WATERMARK_SECONDS, WINDOW_SECONDS


def assert_stateful_schema(df):
    assert df.isStreaming
    assert set(df.columns) == {"route_id", "window", "observations", "avg_delay_s"}
    assert df.schema["window"].dataType.fieldNames() == ["start", "end"]


def _watermark(progress):
    return datetime.fromisoformat(progress["eventTime"]["watermark"]).timestamp()


def assert_append_and_state(
    spark, lesson, files, root, watermark=WATERMARK_SECONDS, window=WINDOW_SECONDS
):
    from tests.invariants.grain import assert_unique_grain
    from tests.invariants.l10 import finish
    from ztm.lib.bronze import build_bronze_vehicle_position
    from ztm.lib.streaming import stream_bronze_positions

    # Copy a genuine older snapshot last to make late arrival reproducible.
    landing = root / "input"
    landing.mkdir()
    selected = [files[0], files[:-1][-1], files[-1], files[1]]
    for index, file in enumerate(selected):
        path = copy2(file, landing)
        # The source orders by mtime. Use an increasing clock independent of the capture date.
        stamp = selected[0].stat().st_mtime + index
        os.utime(path, (stamp, stamp))

    source = stream_bronze_positions(spark, landing, max_files=1)
    events = []
    for path in selected:
        batch = build_bronze_vehicle_position(spark, [path])
        events.append(batch.select("vehicle_id", F.unix_seconds("generated").alias("ts")).collect())
    if not all(events):
        pytest.skip("Collect populated GPS snapshots with ztm-collect loop --profile realtime")

    max_event = max(row.ts for batch in events for row in batch)
    if max_event - min(row.ts for row in events[0]) < window + watermark:
        pytest.skip("Collect a wider event-time range with ztm-collect loop --profile realtime")

    def run(df, name):
        query = (
            df.writeStream.format("parquet")
            .outputMode("append")
            .option("checkpointLocation", str(root / f"{name}-checkpoint"))
            .trigger(availableNow=True)
            .start(str(root / name))
        )
        finish(query)
        progress = query.recentProgress
        assert [p["numInputRows"] for p in progress if p["numInputRows"]] == [1 for _ in events]
        return spark.read.parquet(str(root / name)), progress

    unique, stats = run(lesson.deduplicate_positions(source, f"{watermark} seconds"), "dedup")
    assert_unique_grain(unique, ["vehicle_id", "generated"])
    admitted = set()
    # Spark 4.2 uses the preceding eviction watermark for late-row admission.
    # Compute both independently from the maximum event time of earlier batches.
    admission = eviction = maximum = 0
    for batch, progress in zip(events, [p for p in stats if p["numInputRows"]], strict=True):
        assert _watermark(progress) == eviction
        state = progress["stateOperators"][0]
        assert state["numRowsDroppedByWatermark"] == sum(row.ts <= admission for row in batch)
        admitted.update((row.vehicle_id, row.ts) for row in batch if row.ts > admission)
        assert state["numRowsTotal"] <= sum(ts + watermark > eviction for _, ts in admitted)
        maximum = max(maximum, max(row.ts for row in batch))
        admission, eviction = eviction, maximum - watermark
    assert unique.count() == len(admitted)

    output, progress = run(
        lesson.windowed_delay_by_route(source, f"{watermark} seconds", f"{window} seconds"),
        "windows",
    )
    windows = output.select("observations", F.unix_seconds("window.end").alias("end")).collect()
    if not windows:
        pytest.fail("No windows closed despite adequate event-time coverage")
    assert sum(row.observations for row in windows) <= sum(map(len, events))
    assert all(row.end + watermark <= max_event for row in windows)
    for p in progress:
        state = p["stateOperators"][0]
        assert state["numRowsTotal"] <= sum(
            row.ts + window > _watermark(p) for batch in events for row in batch
        )

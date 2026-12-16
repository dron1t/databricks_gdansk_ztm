"""Keep independent state stores for event-time aggregation and duplicate suppression."""

from pyspark.sql import functions as F


def windowed_delay_by_route(stream_df, watermark="2 minutes", window="5 minutes"):
    return (
        stream_df.withWatermark("generated", watermark)
        .groupBy("route_id", F.window("generated", window))
        .agg(F.count("*").alias("observations"), F.avg("delay_seconds").alias("avg_delay_s"))
    )


def deduplicate_positions(stream_df, watermark="2 minutes"):
    return stream_df.withWatermark("generated", watermark).dropDuplicatesWithinWatermark(
        ["vehicle_id", "generated"]
    )

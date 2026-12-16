import math
from datetime import timedelta

from pyspark.sql import functions as F

from lessons.lesson_09.constants import GAP_MINUTES, PERCENT


def assert_latest(source, latest, keys):
    from tests.invariants.determinism import assert_recompute_agrees
    from tests.invariants.grain import assert_unique_grain

    assert_unique_grain(latest, keys)
    assert_recompute_agrees(
        source.groupBy(*keys).agg(F.max("observed_at").alias("observed_at")),
        latest.select(*keys, "observed_at"),
    )


def assert_window(source, actual, keys):
    from tests.invariants.determinism import assert_recompute_agrees

    # A range join is intentionally independent of Spark's analytic window implementation.
    left, right = source.alias("a"), source.alias("b")
    order = ["observed_at", "stop_id"]
    prefix = F.struct(*(F.col(f"a.{c}") for c in order)) >= F.struct(
        *(F.col(f"b.{c}") for c in order)
    )
    same = F.lit(True)
    for name in keys:
        same = same & (F.col(f"a.{name}") == F.col(f"b.{name}"))
    expected = (
        left.join(right, same & prefix)
        .groupBy(*(F.col(f"a.{c}") for c in keys + order))
        .agg(F.sum(F.abs(F.col("b.delay_seconds"))).alias("running_abs_delay_s"))
    )
    assert_recompute_agrees(expected, actual.select(*expected.columns))
    previous = {}
    for row in actual.orderBy(*(keys + order)).collect():
        key = tuple(row[k] for k in keys)
        prior = previous.get(key)
        assert row.previous_delay_s == (prior.delay_seconds if prior else None)
        assert row.delta_s == (row.delay_seconds - prior.delay_seconds if prior else None)
        assert row.running_abs_delay_s >= (prior.running_abs_delay_s if prior else 0)
        previous[key] = row


def assert_segments(source, actual, keys):
    assert source.count() == actual.count()
    previous = {}
    for row in actual.orderBy(*keys, "observed_at", "stop_id", "departure_id").collect():
        key = tuple(row[k] for k in keys)
        prior = previous.get(key)
        if prior:
            new = row.observed_at - prior.observed_at > timedelta(minutes=GAP_MINUTES)
            assert row.segment_id == prior.segment_id + int(new)
        else:
            assert row.segment_id == 1
        previous[key] = row


def assert_punctuality(source, plan, actual, keys):
    from tests.invariants.determinism import assert_recompute_agrees
    from tests.invariants.grain import assert_unique_grain

    assert_unique_grain(actual, keys)
    by_stop = source.groupBy(*keys, "stop_id").agg(
        F.max(F.struct("observed_at", "departure_id", "delay_seconds")).alias("latest")
    )
    order = F.struct("latest.observed_at", "stop_id")
    planned = plan.groupBy(*keys[:-1]).agg(F.countDistinct("stop_id").alias("stops_scheduled"))
    expected = (
        by_stop.groupBy(*keys)
        .agg(
            F.min_by("latest.delay_seconds", order).alias("first_delay_s"),
            F.max_by("latest.delay_seconds", order).alias("last_delay_s"),
            F.max("latest.delay_seconds").alias("max_delay_s"),
            F.count("*").alias("stops_observed"),
        )
        .join(planned, keys[:-1], "left")
    )
    assert_recompute_agrees(expected, actual.select(*expected.columns))
    for row in actual.collect():
        assert row.max_delay_s >= max(row.first_delay_s, row.last_delay_s)
        assert row.delay_recovered_s == row.first_delay_s - row.last_delay_s
        if row.stops_scheduled:
            assert math.isclose(
                row.coverage_pct, PERCENT * row.stops_observed / row.stops_scheduled
            )
        else:
            assert row.coverage_pct is None

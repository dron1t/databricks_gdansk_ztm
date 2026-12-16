from datetime import timedelta

from tests.invariants.grain import assert_no_orphans, assert_unique_grain


def assert_clock(frame):
    assert_unique_grain(frame, ["_sk"])
    assert frame.filter("_sk=-1").count() == 1
    assert frame.filter("_sk<>-1").count() == timedelta(days=1) / timedelta(minutes=1)


def assert_star(model):
    from pyspark.sql import functions as F

    from ztm.schemas.gold import GRAINS

    for name, keys in GRAINS.items():
        frame = model[name]
        assert_unique_grain(frame, keys)
        for key in frame.columns:
            if key.endswith("_sk"):
                assert_no_orphans(frame, key, model["dim_" + key[: -len("_sk")]])
    for name, dim in model.items():
        if name.startswith("dim_"):
            assert dim.filter("_sk=-1").count() == 1
            assert_unique_grain(dim, ["_sk"])
    fact = model["fct_departure_observation"]
    assert not fact.isEmpty()
    assert fact.count() + model["quarantine"].count() == model["silver_departures"].count()
    lo, hi = fact.select(F.min("service_date"), F.max("service_date")).first()
    dates = model["dim_date"].where("_sk != -1")
    assert dates.count() == (hi - lo).days + 1
    assert dates.filter(~F.col("service_date").between(lo, hi)).isEmpty()

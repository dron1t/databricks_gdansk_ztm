from tests.invariants.determinism import assert_recompute_agrees
from tests.invariants.grain import assert_no_orphans, assert_unique_grain


def assert_vehicle_depth(star, snow):
    assert "model_name" in star["dim_vehicle"].columns
    assert "manufacturer_sk" in snow["dim_vehicle_model"].columns
    assert_no_orphans(snow["dim_vehicle_model"], "manufacturer_sk", snow["dim_manufacturer"])


def assert_equivalence(star, snow):
    from ztm.lib.snowflake import EDGES, benchmarks

    for name, frame in snow.items():
        if name.startswith("dim_"):
            assert_unique_grain(frame, ["_sk"])
        for attr in frame.columns:
            if attr.endswith("_sk") and attr != "_sk":
                assert_no_orphans(frame, attr, snow[EDGES.get(attr, "dim_" + attr[: -len("_sk")])])
    graph = {
        r._sk: r.parent_station_sk
        for r in snow["dim_stop_sf"].select("_sk", "parent_station_sk").collect()
    }
    for key, parent in graph.items():
        seen = {key} if key != -1 else set()
        key = parent
        while key != -1:
            assert key not in seen
            seen.add(key)
            key = graph[key]
    expected = benchmarks(star)
    actual = benchmarks(snow)
    assert set(expected) == set(actual)
    for name in expected:
        assert_recompute_agrees(expected[name], actual[name])

    def cells(model):
        return sum(
            df.count()
            * len([c for c in df.columns if not c.startswith("_") and not c.endswith("_sk")])
            for name, df in model.items()
            if name.startswith("dim_")
        )

    assert cells(snow) < cells(star)

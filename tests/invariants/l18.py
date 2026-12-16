def assert_inputs(root, spec):
    files = [source for lib in spec["libraries"] for source in root.glob(lib["glob"]["include"])]
    assert files and all(path.is_file() for path in files)
    assert spec["storage"]


def assert_gold(reference, produced):
    from tests.invariants.determinism import assert_recompute_agrees

    assert "fct_departure_observation" in produced
    assert set(produced) == set(reference) - {"quarantine"}
    for name, actual in produced.items():
        assert_recompute_agrees(reference[name], actual)


def assert_events(events, stops):
    import json

    from tests.invariants.scd2 import assert_scd2_intervals

    assert events and any(metrics and json.loads(metrics) for status, metrics in events)
    assert all(status != "FAILED" for status, _ in events)
    assert not stops.isEmpty()
    assert_scd2_intervals(stops, ["stop_id"])

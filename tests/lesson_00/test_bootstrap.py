from tests.invariants.bootstrap import assert_delta_roundtrip


def test_local_runtime(spark, tmp_path):
    assert_delta_roundtrip(spark, tmp_path / "roundtrip")


def test_landing(raw_path):
    import pytest

    if not any(raw_path.glob("endpoint=*/**/*.*gz")):
        pytest.skip("Run ztm-collect once to populate raw/")
    from tests.invariants.bootstrap import assert_landed

    assert_landed(raw_path)

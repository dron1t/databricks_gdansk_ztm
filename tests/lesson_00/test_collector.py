import pytest

from tests.invariants.collector import assert_budget, assert_landing


@pytest.mark.requires_data("gps_positions")
def test_atomic_landing(tmp_path, raw_path, raw_files):
    assert_landing(tmp_path, raw_path, raw_files("gps_positions")[0])


def test_request_cap(monkeypatch, capsys, tmp_path):
    from ztm.collector.cli import main

    monkeypatch.setenv("ZTM_DATA_ROOT", str(tmp_path))
    monkeypatch.setattr(
        "sys.argv", ["ztm-collect", "once", "--dry-run", "--max-requests-per-run", str(1)]
    )
    main()
    assert_budget(capsys.readouterr().out, 1)

from datetime import datetime, timedelta
from pathlib import Path

import pytest

from ztm.config import Settings
from ztm.session import build_local_session, check_runtime


def pytest_addoption(parser):
    parser.addoption("--data-report", action="store_true", help="Explain missing real input")


def pytest_sessionstart(session):
    check_runtime()
    session.config.data_gaps = set()


@pytest.fixture(scope="session")
def spark(request):
    session = build_local_session(
        ui=any("lesson_15" in item.nodeid for item in request.session.items)
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def data_root():
    return Settings().data_root.resolve()


@pytest.fixture(scope="session")
def raw_path(data_root):
    return data_root / "raw"


@pytest.fixture(scope="session")
def raw_files(raw_path):
    snapshot = {}

    def files(endpoint):
        if endpoint not in snapshot:
            snapshot[endpoint] = sorted((raw_path / f"endpoint={endpoint}").rglob("*.gz"))
        return snapshot[endpoint]

    return files


@pytest.fixture(autouse=True)
def require_data(request, raw_files):
    for name in ("requires_data", "optional_source"):
        for marker in request.node.iter_markers(name):
            endpoint = (
                marker.args[0] if marker.args else marker.kwargs.get("endpoint", "gps_positions")
            )
            files = raw_files(endpoint)
            minimum = marker.kwargs.get("min_files", 1)
            hours = marker.kwargs.get("min_span_hours", 0)
            dates = [
                datetime.strptime(
                    Path(f).name.rsplit("_", 1)[0].rsplit("_", 1)[-1], "%Y%m%dT%H%M%SZ"
                )
                for f in files
            ]
            span = max(dates) - min(dates) if dates else timedelta()
            if len(files) < minimum or span < timedelta(hours=hours):
                profile = (
                    "realtime"
                    if endpoint in {"departures", "gps_positions", "summary", "display_messages"}
                    else "daily"
                )
                cmd = f"ztm-collect once --endpoints {endpoint}"
                if hours or minimum > 1:
                    cmd = f"ztm-collect loop --profile {profile}"
                wait = max(timedelta(), timedelta(hours=hours) - span)
                if minimum > len(files) and profile == "daily":
                    wait = max(wait, timedelta(days=minimum - max(1, len(files))))
                if minimum > len(files) and profile == "realtime":
                    from ztm.collector.endpoints import registry
                    interval = registry()[endpoint].min_interval_s
                    wait = max(wait, timedelta(seconds=interval * (minimum - max(1, len(files)))))
                reason = (
                    f"{endpoint}: {len(files)}/{minimum} files, need {hours}h "
                    f"(remaining {wait}). Run {cmd}"
                )
                request.config.data_gaps.add(reason)
                pytest.skip(reason)


def pytest_terminal_summary(terminalreporter, config):
    if config.getoption("--data-report"):
        for reason in sorted(config.data_gaps):
            terminalreporter.write_line(reason)

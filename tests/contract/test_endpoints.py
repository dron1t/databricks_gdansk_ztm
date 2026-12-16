"""Explicit opt-in. One request per configured source, including large exports."""

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from tests.invariants.collector import assert_contract
from ztm.collector.endpoints import expand, registry
from ztm.collector.http import Client
from ztm.config import Settings

pytestmark = pytest.mark.network


@pytest.fixture(scope="module")
def client():
    fetcher = Client(Settings().contact)
    fetcher.remaining = len(registry())
    yield fetcher
    fetcher.session.close()


@pytest.mark.parametrize("endpoint", registry().values(), ids=lambda ep: ep.name)
def test_shape(endpoint, client):
    ep = next(expand(endpoint, datetime.now(ZoneInfo(Settings().tz)).date()))
    response = client.fetch(ep.url, {})
    response.raise_for_status()
    assert_contract(ep, response.content)

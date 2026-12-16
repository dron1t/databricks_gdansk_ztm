import gzip
import json
from hashlib import sha256
from io import BytesIO
from zipfile import is_zipfile

from selectolax.parser import HTMLParser


def assert_contract(ep, body):
    if ep.parser == "zip":
        assert is_zipfile(BytesIO(body))
    elif ep.parser == "html":
        assert HTMLParser(body).css("li a")
    else:
        doc = json.loads(body)
        fields = {
            "gps_positions": "vehicles",
            "gps_positions_v1": "vehicles",
            "agencies": "agency",
            "display_messages": "displaysMsg",
            "stop_times": "stopTimes",
            "stoptimesspan": "stopTimesSpans",
            "kategorie": "results",
            "vehicle_db": "results",
        }
        nested = {
            "departures": "departures",
            "routes": "routes",
            "trips": "trips",
            "stops": "stops",
            "stopsintrip": "stopsInTrip",
        }
        if ep.name in fields:
            assert isinstance(doc[fields[ep.name]], list)
        elif ep.name in nested:
            assert doc and all(isinstance(d[nested[ep.name]], list) for d in doc.values())
        elif ep.name == "stoptimes":
            assert doc and all(isinstance(links, list) for links in doc.values())
        else:
            assert isinstance(doc, (dict, list))


def assert_landing(tmp, raw, source):
    from datetime import datetime

    from ztm.collector.endpoints import registry
    from ztm.collector.landing import RawLander
    from ztm.collector.manifest import Manifest

    event = next(
        r for r in Manifest(raw).records() if r.get("path") == str(source.relative_to(raw))
    )
    body = gzip.decompress(source.read_bytes())
    assert sha256(body).hexdigest() == event["payload_sha256"]
    destination = RawLander(tmp)
    for _ in ("first", "replay"):
        relative = destination.write(
            registry()[event["endpoint"]],
            datetime.fromisoformat(event["fetched_at"]),
            body,
            event["payload_sha256"],
        )
        assert gzip.decompress((tmp / relative).read_bytes()) == body
    assert len(list(tmp.rglob("*.gz"))) == 1
    assert not list(tmp.rglob("*.tmp"))


def assert_budget(output, allowed):
    assert len(output.splitlines()) == allowed

from dataclasses import dataclass, replace
from datetime import timedelta

from ztm.config import config


@dataclass(frozen=True)
class Endpoint:
    name: str
    url: str
    kind: str
    min_interval_s: int
    parser: str
    suffix: str = ""


def registry():
    return {name: Endpoint(name, **spec) for name, spec in config("collector")["endpoints"].items()}


def expand(endpoint, today):
    if endpoint.name != "stop_times":
        yield endpoint
        return
    allowed = config("routes_allowlist")
    for day in range(allowed["days"]):
        date = today + timedelta(days=day)
        for route in allowed["routes"]:
            yield replace(
                endpoint,
                url=endpoint.url.format(route=route, date=date),
                suffix=f"route_id={route}/service_date={date}",
            )

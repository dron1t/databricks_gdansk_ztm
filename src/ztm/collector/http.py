from threading import Event
from time import monotonic

import httpx
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_random_exponential

from ztm.config import config


class TokenBucket:
    """One token of capacity per origin. Retries also consume a token."""

    def __init__(self, rate):
        self.period = 1 / rate
        self.ready = 0

    def take(self):
        Event().wait(max(0, self.ready - monotonic()))
        self.ready = monotonic() + self.period


class BudgetExceeded(Exception):
    pass


class Client:
    def __init__(self, contact):
        self.buckets = {k: TokenBucket(v) for k, v in config("collector")["rates"].items()}
        self.session = httpx.Client(
            timeout=30,
            headers={
                "User-Agent": "gdansk-transport-learning/0.1.0"
                + (f" (+{contact})" if contact else "")
            },
        )
        self.remaining = 0

    def fetch(self, url, previous):
        headers = {
            h: previous[k]
            for h, k in (("If-None-Match", "etag"), ("If-Modified-Since", "last_modified"))
            if previous.get(k)
        }
        for attempt in Retrying(
            stop=stop_after_attempt(3),
            wait=wait_random_exponential(max=10),
            retry=retry_if_exception_type((httpx.TransportError, httpx.HTTPStatusError)),
            reraise=True,
        ):
            with attempt:
                if self.remaining <= 0:
                    raise BudgetExceeded
                self.buckets[httpx.URL(url).host].take()
                self.remaining -= 1
                response = self.session.get(url, headers=headers)
                if response.is_server_error and self.remaining:
                    response.raise_for_status()
                return response

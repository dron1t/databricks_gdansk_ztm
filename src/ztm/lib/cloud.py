"""CLI-only Databricks client. Authentication stays in the CLI profile."""

import json
import os
import subprocess
import time

from ztm.collector.http import TokenBucket
from ztm.config import ROOT

BUNDLE = ROOT / "databricks"


class Workspace:
    def __init__(self):
        self.warehouse = os.environ["BUNDLE_VAR_warehouse_id"]
        self.poll = TokenBucket(0.5)

    def cli(self, *args):
        return subprocess.check_output(["databricks", *args], cwd=BUNDLE, text=True, timeout=1200)

    def json(self, *args):
        return json.loads(self.cli(*args, "--output", "json"))

    def deploy(self, target="dev", force=False):
        self.cli("bundle", "deploy", "-t", target, *(["--force"] if force else []))
        return self.json("bundle", "summary", "-t", target)["resources"]

    def sql(self, statement):
        endpoint = "/api/2.0/sql/statements"
        body = {"warehouse_id": self.warehouse, "statement": statement, "wait_timeout": "50s"}
        data = self.json("api", "post", endpoint, "--json", json.dumps(body))
        deadline = time.monotonic() + 300
        while data["status"]["state"] in {"PENDING", "RUNNING"}:
            url = f"{endpoint}/{data['statement_id']}"
            if time.monotonic() >= deadline:
                self.cli("api", "post", url + "/cancel")
                raise TimeoutError(statement)
            self.poll.take()
            data = self.json("api", "get", url)
        if data["status"]["state"] != "SUCCEEDED":
            raise RuntimeError(data["status"])
        chunk = data.get("result") or {}
        rows = list(chunk.get("data_array", []))
        while link := chunk.get("next_chunk_internal_link"):
            chunk = self.json("api", "get", link)
            rows.extend(chunk["data_array"])
        return rows

    def wait(self, fetch, terminal, cancel):
        """Bounded polling for CLI operations with no synchronous waiter."""
        deadline = time.monotonic() + 1200
        complete = False
        try:
            while time.monotonic() < deadline:
                self.poll.take()
                item = fetch()
                if terminal(item):
                    complete = True
                    return item
            raise TimeoutError("Workspace run did not finish in time")
        finally:
            if not complete:
                cancel()

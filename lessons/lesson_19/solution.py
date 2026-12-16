"""Use the promotion entry point for production releases."""

import argparse
import json
import re
import subprocess

import yaml

from ztm.lib.cloud import BUNDLE, Workspace


def guard(target, root, force=False):
    if target == "prod" and not force:
        status = subprocess.check_output(["git", "status", "--porcelain"], cwd=root, text=True)
        if status.strip():
            raise PermissionError("Commit or stash changes before deploying to production")


def deploy(client, target, force=False, root=None):
    guard(target, root or BUNDLE.parent, force)
    return client.deploy(target, force)


def promote():
    client = Workspace()
    for target in ("dev", "prod"):
        client.cli("bundle", "validate", "-t", target)
    resources = deploy(client, "dev")
    job = client.json("jobs", "get", str(resources["jobs"]["arrivals"]["id"]))
    dashboard = client.json("lakeview", "get", resources["dashboards"]["quality"]["id"])
    observed = json.loads(dashboard["serialized_dashboard"])["datasets"][0]
    query = observed.get("query") or "".join(observed["queryLines"])
    schema = next(p["default"] for p in job["settings"]["parameters"] if p["name"] == "schema")
    spec = yaml.safe_load((BUNDLE / "resources/dashboard.yml").read_text())
    model = spec["resources"]["dashboards"]["quality"]["serialized_dashboard"]
    expected = "".join(model["datasets"][0]["queryLines"]).replace(
        "${resources.schemas.learning.name}", schema
    )
    if not re.fullmatch(r"\w+", schema) or query.strip() != expected:
        raise ValueError("Deployed dashboard query does not match the reviewed bundle")
    return (
        job["settings"]["name"],
        dashboard["warehouse_id"],
        client.warehouse,
        client.sql(expected),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("target", choices=["dev", "prod"])
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    deploy(Workspace(), args.target, args.force)

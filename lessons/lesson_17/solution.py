import json
from uuid import uuid4

import yaml

from ztm.collector.uploader import DEFAULT_VOLUME
from ztm.lib.cloud import BUNDLE, Workspace


def job():
    resources = yaml.safe_load((BUNDLE / "resources/jobs.yml").read_text())
    return resources["resources"]["jobs"]["arrivals"]


def exercise(gps, other):
    client = Workspace()
    resources = client.deploy()
    job_id = int(resources["jobs"]["arrivals"]["id"])
    settings = client.json("jobs", "get", str(job_id))["settings"]
    schema = next(p["default"] for p in settings["parameters"] if p["name"] == "schema")
    trial = "test_" + uuid4().hex
    source = f"dbfs:{DEFAULT_VOLUME}/experiments/{trial}"
    client.cli("fs", "mkdir", source)
    table = f"workspace.{schema}.bronze_{trial}"
    runs = []

    def ingest(path):
        client.cli("fs", "cp", str(path), f"{source}/{path.name}", "--overwrite")
        params = {"job_id": job_id, "job_parameters": {"trial": trial}}
        run = client.json("jobs", "run-now", "--no-wait", "--json", json.dumps(params))
        run_id = str(run["run_id"])
        result = client.wait(
            lambda: client.json("jobs", "get-run", run_id),
            lambda r: r["state"]["life_cycle_state"] in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"},
            lambda: client.cli("jobs", "cancel-run", run_id),
        )
        runs.append(result["state"].get("result_state"))
        if runs[-1] != "SUCCESS":
            raise RuntimeError(result["state"])
        return result

    def columns():
        return {
            row[0]
            for row in client.sql(f"""SELECT column_name FROM workspace.information_schema.columns
            WHERE table_schema='{schema}' AND table_name='bronze_{trial}'""")
        }

    def count():
        return int(client.sql(f"SELECT count(*) FROM {table}")[0][0])

    ingest(gps)
    initial, before = count(), columns()
    ingest(gps)
    replayed = count()
    # Real date-keyed JSON contributes unseen top-level columns, without inventing GPS data.
    result = ingest(other)
    attempt = max(t["attempt_number"] for t in result["tasks"] if t["task_key"] == "ingest")
    unmatched = client.sql(f"""SELECT count(*) FROM {table} b LEFT ANTI JOIN
        workspace.{schema}.quarantine_{trial} q USING (source_file) WHERE b._rescued_data IS NOT NULL""")
    gate = client.sql(f"""SELECT status FROM workspace.{schema}.dq_results
        WHERE run_id='{result["run_id"]}' AND trial='{trial}' ORDER BY observed_at DESC LIMIT 1""")
    return {
        "retries": {t["task_key"]: t["max_retries"] for t in settings["tasks"]},
        "initial": initial,
        "replayed": replayed,
        "before": before,
        "after": columns(),
        "attempt": attempt,
        "unquarantined": int(unmatched[0][0]),
        "states": runs,
        "gate": gate[0][0],
    }

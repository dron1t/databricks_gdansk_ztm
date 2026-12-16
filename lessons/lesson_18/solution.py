import os
import shutil
import subprocess
import sys
from pathlib import Path

import yaml

from ztm.lib.cloud import BUNDLE, Workspace


def spec():
    return BUNDLE, yaml.safe_load((BUNDLE / "spark-pipeline.yml").read_text())


def run_pipeline(stage):
    root, config = spec()
    config["storage"] = (stage / "state").as_uri()
    (stage / "spark-pipeline.yml").write_text(yaml.safe_dump(config))
    shutil.copytree(root / "pipelines", stage / "pipelines", dirs_exist_ok=True)
    env = os.environ.copy()
    # The CLI starts an independent Spark Connect driver.
    for key in (
        "PYSPARK_GATEWAY_PORT",
        "PYSPARK_GATEWAY_SECRET",
        "SPARK_REMOTE",
        "SPARK_CONNECT_MODE_ENABLED",
    ):
        env.pop(key, None)
    env.update(
        PYSPARK_PYTHON=sys.executable,
        PATH=str(Path(sys.executable).parent) + os.pathsep + env["PATH"],
        PYTHONPATH=str(root.parent / "src"),
        ZTM_SDP_STAGE=str(stage),
        SPARK_LOCAL_IP="127.0.0.1",
    )
    for args in (["dry-run"], ["run", "--full-refresh-all"]):
        subprocess.run(["spark-pipelines", *args], env=env, cwd=stage, check=True, timeout=180)


def execute_local(spark, raw, stage):
    from ztm.lib.bronze import build_bronze_vehicle_position
    from ztm.lib.dims import build_star
    from ztm.lib.observations import read_departures
    from ztm.lib.timeutil import read_stop_times

    # Freeze file membership across the two engines while the collector is still running.
    snapshot = stage / "raw"
    for source in raw.glob("endpoint=*/**/*.json.gz"):
        link = snapshot / source.relative_to(raw)
        link.parent.mkdir(parents=True, exist_ok=True)
        link.symlink_to(source.resolve())
    reference = build_star(spark, snapshot)
    for name, df in reference.items():
        if name.startswith("dim_"):
            df.write.parquet(str(stage / name))
    read_departures(spark, snapshot).write.parquet(str(stage / "departures"))
    build_bronze_vehicle_position(spark, snapshot).write.parquet(str(stage / "positions"))
    read_stop_times(spark, snapshot).write.parquet(str(stage / "plan"))
    run_pipeline(stage)
    warehouse = stage / "spark-warehouse"
    return reference, {
        name: spark.read.parquet(str(warehouse / name))
        for name in reference
        if name != "quarantine"
    }


def lakeflow(spark):
    client = Workspace()
    resources = client.deploy()
    pid = resources["pipelines"]["stops"]["id"]
    schema = client.json("pipelines", "get", pid)["spec"]["schema"]
    update = client.json("pipelines", "start-update", pid)["update_id"]
    result = client.wait(
        lambda: client.json("pipelines", "get-update", pid, update)["update"],
        lambda item: item["state"] in {"COMPLETED", "FAILED", "CANCELED"},
        lambda: client.cli("pipelines", "stop", pid),
    )
    if result["state"] != "COMPLETED":
        raise RuntimeError(result["state"])
    table = f"workspace.{schema}.dim_stop_history"
    events = client.sql(f"""SELECT details:flow_progress:status,
        details:flow_progress:data_quality:expectations
        FROM event_log(TABLE({table})) WHERE event_type='flow_progress'
        AND origin.update_id='{update}'""")
    rows = client.sql(f"""SELECT stop_id, __START_AT, __END_AT,
        sha2(to_json(named_struct('name',stop_name,'zone',zone_id,'lat',lat,'lon',lon)),256)
        FROM {table}""")
    history = spark.createDataFrame(rows, "id string, start string, end string, _attr_hash string")
    return events, history.selectExpr(
        "cast(id as bigint) as stop_id",
        "cast(start as date) as valid_from",
        "coalesce(cast(end as date), date '9999-12-31') as valid_to",
        "end is null as is_current",
        "xxhash64(id,start) as _sk",
        "_attr_hash",
    )

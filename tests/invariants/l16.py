import hashlib
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory


def assert_namespace(statements):
    sql = " ".join(statements)
    assert "CREATE VOLUME IF NOT EXISTS workspace.ztm_raw.landing" in sql
    assert "GRANT READ VOLUME" in sql and "TO `data analysts`" in sql
    assert "hive_metastore" not in sql.lower()


def assert_partition_plan(raw, sample, plan, excluded):
    assert plan[sample] == f"/Volumes/workspace/ztm_raw/landing/{sample.relative_to(raw)}"
    assert not excluded
    assert all(not path.name.endswith(".tmp") for path in plan)


def snapshot(raw, stage):
    """Keep manifests stable while the background collector appends more records."""
    for path in raw.glob("*/ingest_date=*/**/*"):
        if not path.is_file() or path.name.endswith(".tmp") or path.is_symlink():
            continue
        copy = stage / path.relative_to(raw)
        copy.parent.mkdir(parents=True, exist_ok=True)
        if path.name == "manifest.jsonl":
            shutil.copyfile(path, copy)
        else:
            try:
                copy.hardlink_to(path)
            except OSError:
                shutil.copyfile(path, copy)


def assert_workspace(stage, client, uploaded):
    expected = {p for p in stage.rglob("*") if p.is_file()}
    assert expected and set(uploaded) == expected
    with TemporaryDirectory() as temp:
        copy = Path(temp) / "download"
        for source, destination in uploaded.items():
            assert destination == f"/Volumes/workspace/ztm_raw/landing/{source.relative_to(stage)}"
            client.cli("fs", "cp", "dbfs:" + destination, str(copy), "--overwrite")
            assert copy.stat().st_size == source.stat().st_size
            assert (
                hashlib.sha256(copy.read_bytes()).digest()
                == hashlib.sha256(source.read_bytes()).digest()
            )
    tables = client.sql("""SELECT table_catalog,table_name FROM workspace.information_schema.tables
        WHERE table_schema='ztm_raw'""")
    assert {"bronze_gps", "silver_gps"} <= {
        name for catalog, name in tables if catalog == "workspace"
    }
    assert all(catalog != "hive_metastore" for catalog, _ in tables)
    edges = client.sql("""SELECT DISTINCT source_table_name, target_table_name
        FROM system.access.table_lineage WHERE target_table_schema='ztm_raw'
        AND source_table_schema='ztm_raw' AND target_table_catalog='workspace'
        AND source_table_catalog='workspace'""")
    assert ("bronze_gps", "silver_gps") in {tuple(edge) for edge in edges}

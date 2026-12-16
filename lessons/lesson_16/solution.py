import os
import re

from ztm.collector.uploader import DEFAULT_VOLUME, upload
from ztm.lib.cloud import BUNDLE, Workspace


def setup_sql(group):
    if not re.fullmatch(r"[\w .@-]+", group):
        raise ValueError("Expected a single group name")
    source = (BUNDLE / "notebooks/setup.sql").read_text()
    return [sql.strip().format(group=group) for sql in source.split(";") if sql.strip()]


def plan(raw, since=None):
    return upload(raw, DEFAULT_VOLUME, since, dry_run=True)


def provision(raw):
    client = Workspace()
    client.cli("bundle", "validate", "-t", "dev")
    statements = setup_sql(os.environ["ZTM_UC_GROUP"])
    for statement in statements:
        client.sql(statement)
        if statement.startswith("CREATE VOLUME"):
            uploaded = upload(raw, DEFAULT_VOLUME, None)
    return client, uploaded

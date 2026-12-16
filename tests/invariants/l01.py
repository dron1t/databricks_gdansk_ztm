import gzip
import json
from hashlib import sha256
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pyspark.sql import functions as F


def payload(path):
    with gzip.open(path, "rb") as stream:
        return json.load(stream)


def assert_position_provenance(frame, files):
    expected = {}
    for path in files:
        with gzip.open(path, "rb") as stream:
            content = stream.read()
        vehicles = json.loads(content)["vehicles"]
        if vehicles:
            expected[path.name] = (len(vehicles), sha256(content).hexdigest())
    grouped = (
        frame.groupBy("_source_file", "_payload_sha")
        .agg(F.count("*").alias("total"), F.count("_ingested_at").alias("timed"))
        .collect()
    )
    assert sum(row.total for row in grouped) == sum(n for n, _ in expected.values())
    assert len(grouped) == len(expected)
    for row in grouped:
        assert row._source_file and row._payload_sha
        name = Path(unquote(urlsplit(row._source_file).path)).name
        total, digest = expected.pop(name)
        assert row.timed == row.total == total
        assert digest.startswith(row._payload_sha)
        assert name.endswith(f"_{row._payload_sha}.json.gz")
    assert not expected

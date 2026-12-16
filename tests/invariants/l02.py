from pathlib import Path
from urllib.parse import unquote, urlsplit

from tests.invariants.grain import assert_unique_grain
from tests.invariants.l01 import payload


def assert_ledger_covers(spark, target, files):
    positions = spark.read.format("delta").load(str(target))
    ledger = spark.read.format("delta").load(f"{target}_files")
    assert_unique_grain(positions, ["vehicle_id", "generated"])
    assert_unique_grain(ledger, ["_source_file"])
    assert_unique_grain(ledger, ["_payload_sha"])
    assert positions.join(ledger, "_source_file", "left_anti").isEmpty()
    seen = {Path(unquote(urlsplit(row._source_file).path)).name for row in ledger.collect()}
    assert seen == {path.name for path in files}
    fixes = {
        (item["vehicleId"], item["generated"])
        for path in files
        for item in payload(path)["vehicles"]
    }
    assert positions.count() == len(fixes)

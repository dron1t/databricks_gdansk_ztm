from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from tests.invariants.l01 import payload
from tests.invariants.reconcile import assert_layer_reconciles


def assert_codes(frame):
    assert isinstance(frame.schema["vehicle_code"].dataType, StringType)
    assert frame.filter(F.lower(F.trim("vehicle_code")).isin("none", "null")).isEmpty()


def assert_observations(combined, gps, departures, departure_file):
    stops = payload(departure_file)
    assert departures.count() == sum(len(stop["departures"]) for stop in stops.values())
    assert_codes(combined)
    assert_layer_reconciles(combined, gps, departures)
    for name, source in [("gps", gps), ("departures", departures)]:
        side = combined.where(F.col("source") == name)
        expected = source.select("trip_id", F.col("vehicle_code").cast("string"))
        assert expected.exceptAll(side.select("trip_id", "vehicle_code")).isEmpty()
    assert combined.where("source = 'gps' AND vehicle_code IS NULL").isEmpty()
    assert combined.where("trip_sk IS NULL OR (trip_id IS NULL) != (trip_sk = -1)").isEmpty()
